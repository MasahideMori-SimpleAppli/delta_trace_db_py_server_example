import json
import logging
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

import uvicorn
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from delta_trace_db import (AndNode, DeltaTraceDatabase, DryRunQuery, EnumQueryType, FieldMatchesRegex, NotNode, OrNode,
                            Permission, Query, QueryNode, TransactionQuery, UtilQuery)
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, ConfigDict, RootModel

# ---------------------------
# Create scheduler
# ---------------------------
scheduler = AsyncIOScheduler()


@asynccontextmanager
async def lifespan_context(fastapi_app: FastAPI):
    # Startup processing
    global delta_trace_db
    delta_trace_db = _restore_db()
    if not scheduler.running:
        scheduler.add_job(_backup_db, 'cron', hour=1, minute=0, id="daily_backup")
        # TODO During testing, enabling this allows saving every 10 seconds.
        #  Old backups are deleted quickly (only the latest 7 files are kept), so do not use it with real data.
        # scheduler.add_job(_backup_db, 'interval', seconds=10, id="test_backup", replace_existing=True)
        scheduler.start()
    yield
    # Shutdown processing
    scheduler.shutdown()


# ---------------------------
# Create FastAPI app
# ---------------------------
app = FastAPI(lifespan=lifespan_context)

# CORS settings
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # TODO Allows all origins (for development). In production, list only your front-end origins.
    allow_credentials=False,  # Do not set this to True (cookies etc.) while all origins are allowed.
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---------------------------
# In-memory DB (global variable)
# ---------------------------
delta_trace_db = DeltaTraceDatabase()


# ---------------------------
# Request and response models
# ---------------------------
class QueryRequest(RootModel[dict[str, Any]]):
    """
    The JSON dict of a Query, a TransactionQuery or a DryRunQuery.
    The contents are checked by UtilQuery.convert_from_json.
    """


class QueryResultResponse(BaseModel):
    """
    The JSON dict of a QueryResult.
    Fields added in future versions of DeltaTraceDB are also returned.
    """
    model_config = ConfigDict(extra="allow")

    className: Literal["QueryResult"]
    version: str
    isSuccess: bool
    target: str
    type: str
    result: list[dict[str, Any]]
    dbLength: int
    updateCount: int
    hitCount: int
    errorMessage: str | None


class TransactionQueryResultResponse(BaseModel):
    """
    The JSON dict of a TransactionQueryResult.
    Fields added in future versions of DeltaTraceDB are also returned.
    """
    model_config = ConfigDict(extra="allow")

    className: Literal["TransactionQueryResult"]
    version: str
    isSuccess: bool
    results: list[QueryResultResponse]
    errorMessage: str | None


class DryRunResultResponse(BaseModel):
    """
    The JSON dict of a DryRunResult.
    Fields added in future versions of DeltaTraceDB are also returned.
    """
    model_config = ConfigDict(extra="allow")

    className: Literal["DryRunResult"]
    version: str
    isSuccess: bool


# ---------------------------
# Endpoints
# ---------------------------
def _queries(query: Query | TransactionQuery | DryRunQuery) -> list[Query]:
    """
    Get all the queries in it.

    Args:
        query: the query, the transaction query or the dry run
    Returns:
        The list of the queries
    """
    if isinstance(query, DryRunQuery):
        query = query.query
    return query.queries if isinstance(query, TransactionQuery) else [query]


def _is_permitted(query: Query | TransactionQuery | DryRunQuery, collection_permissions: dict[str, Permission]) -> bool:
    """
    Check whether all the queries are permitted.

    Args:
        query: the query or the transaction query
        collection_permissions: the permissions of the operating user
    Returns:
        True if all the queries are permitted
    Raises:
        ValueError: if a merge query has no parameters
    """
    return all(UtilQuery.check_permissions(q, collection_permissions=collection_permissions) for q in _queries(query))


def _contains_regex(node: QueryNode | None) -> bool:
    """
    Check whether a condition contains FieldMatchesRegex.

    Args:
        node: the condition of the query
    Returns:
        True if it contains FieldMatchesRegex
    """
    if isinstance(node, (AndNode, OrNode)):
        return any(_contains_regex(c) for c in node.conditions)
    if isinstance(node, NotNode):
        return _contains_regex(node.condition)
    return isinstance(node, FieldMatchesRegex)


def _check_query(query_json: dict[str, Any], query: Query | TransactionQuery | DryRunQuery) -> None:
    """
    Check that the query can be saved as a file and returned as a response after it is executed.
    Without this, a query that cannot be saved changes the DB, and the later backups also fail.
    Queries that contain a regular expression are also rejected.

    Args:
        query_json: the JSON dict of the query
        query: the query restored from query_json
    Raises:
        ValueError: if the query has an invalid character, NaN or Infinity that was not converted by to_dict,
            an item that is not a dict, or a regular expression
        TypeError: if a value that is converted by to_dict has a wrong type
        RecursionError: if the query is nested too deeply
    """
    json.dumps(query_json, ensure_ascii=False, allow_nan=False).encode("utf-8")
    for q in _queries(query):
        if q.add_data is not None and not (isinstance(q.add_data, list) and all(isinstance(i, dict) for i in q.add_data)):
            raise ValueError("addData must be a list of dicts.")
        if q.mask_fields is not None and not isinstance(q.mask_fields, list):
            raise ValueError("maskFields must be a list.")
        if q.with_warnings:
            # With withWarnings, to_dict is called after the execution, so check that it does not fail before the DB is changed.
            q.to_dict()
        # TODO A regular expression such as (a+)+$ can block the server for a long time.
        #  Remove this check only if all the users are trusted.
        if _contains_regex(q.query_node):
            raise ValueError("FieldMatchesRegex is not allowed.")


@app.post("/backend", response_model=QueryResultResponse | TransactionQueryResultResponse | DryRunResultResponse)
async def backend_db(body: QueryRequest) -> dict[str, Any]:
    """
    Execute a query sent from the front end.

    Args:
        body: the JSON dict of the query
    Returns:
        The JSON dict of the result. If the query itself fails, isSuccess is false.
    """
    # TODO First, verify the JWT to check if the user is valid.

    # TODO Restrict executable queries according to the permissions of the operating user.
    #  Always build the permissions on the server. Do not use permissions sent from the front end.
    # TODO Only the listed types are allowed. Note that collection_permissions=None (default) allows everything,
    #  so it is only for use in the front end.
    # TODO The key is the collection name. Access to collections that are not listed is denied.
    # TODO For example, with the following permissions, access to "users" with add, getAll or search is allowed,
    #  but clear cannot be used, and access to collections like "users2" is denied.
    # TODO The permissions of update, delete, renameField, mask, patch, patchOne and upsert also allow reading
    #  the collection. Allow them only for users who are allowed to read it.
    collection_permissions = {"users": Permission([EnumQueryType.add, EnumQueryType.getAll, EnumQueryType.search])}

    # If verification is fine, restore the query class from the JSON.
    query_json = body.root
    try:
        query = UtilQuery.convert_from_json(query_json)
        _check_query(query_json, query)
        permitted = _is_permitted(query, collection_permissions)
    except (TypeError, ValueError, RecursionError) as e:
        # Return the reason, so that the sender (e.g. an AI) can fix the query. It does not contain values of the DB.
        reason = str(e).encode("utf-8", "backslashreplace").decode("utf-8")
        raise HTTPException(status_code=400, detail=f"Unsupported query. {reason}")
    if not permitted:
        # Save rejected queries for investigation.
        _save_error_query(query=query_json)
        raise HTTPException(status_code=403, detail="Operation not permitted.")

    if isinstance(query, DryRunQuery):
        # A dry run does not change the DB, so it is not saved as a log.
        return delta_trace_db.execute_query_object(query, collection_permissions=collection_permissions).to_dict()

    # Write the log before executing, so that the DB is not changed if the log cannot be saved.
    log_path = _write_success_query(query=query_json)
    result = delta_trace_db.execute_query_object(query=query_json, collection_permissions=collection_permissions)
    # Only if successful, save the query as a log.
    # TODO The cause in the query is written by the front end. If you use it for auditing,
    #  check that cause.who matches the authenticated user.
    if result.is_success:
        os.replace(log_path + ".tmp", log_path)
    else:
        # Failures such as a missing target are returned with 200 OK (the front end checks isSuccess).
        os.remove(log_path + ".tmp")
        _save_error_query(query=query_json)
    return result.to_dict()


# ---------------------------
# Auto backup, log saving, etc.
# ---------------------------
def _save_log(log: str):
    # Error logs other than queries (adjust the limit depending on the OS type and log frequency)
    return save_json_file({"log": log}, folder="logs", prefix="log", max_files=100000, exp=".log")


def _write_success_query(query):
    # Query log (Save without limit. Please limit storage depending on the OS type and log frequency.)
    # The queries after the latest backup are needed to restore the DB, so do not delete them.
    return _write_temp_file(query, folder="success_query", prefix="q", exp=".q")


def _save_error_query(query):
    # Error query log (limited, because anyone who can send requests can add files. Adjust the limit if necessary.)
    return save_json_file(query, folder="error_query", prefix="q", max_files=10000, exp=".q")


async def _backup_db():
    # Scheduled backup (keep only latest 7 files, one week, extension .dtdb)
    # This must be async so that it runs on the event loop. If it runs in another thread, a query executed
    # during the backup may be in neither the backup nor the queries replayed by _restore_db.
    save_json_file(delta_trace_db.to_dict(), folder="backups", prefix="backup", max_files=7, exp=".dtdb")


# Query types that do not change the DB. They are saved as logs, but are skipped when restoring.
READ_ONLY_TYPES = {
    EnumQueryType.search, EnumQueryType.searchOne, EnumQueryType.getAll,
    EnumQueryType.count, EnumQueryType.aggregate, EnumQueryType.getKeys,
    EnumQueryType.getSchema, EnumQueryType.searchText,
}

TIMESTAMP_FORMAT = "%Y%m%dT%H%M%S%f"
_last_saved_at = datetime.min.replace(tzinfo=timezone.utc)


def _restore_db() -> DeltaTraceDatabase:
    """
    Restore the DB from the latest backup and the queries saved after it.
    If there is no backup, all the saved queries are executed again from an empty DB.

    Returns:
        The restored DB. If nothing is saved, an empty DB.
    Raises:
        RuntimeError: if a saved query fails. The server does not start, so that wrong data is not used.
    """
    global _last_saved_at
    # Delete temporary files left by a crash. The queries in them were not completed.
    for folder in ("backups", "success_query", "error_query", "logs"):
        for filename in _list_files(folder, ".tmp"):
            os.remove(os.path.join(folder, filename))
    backups = _list_files("backups", ".dtdb")
    queries = _list_files("success_query", ".q")
    db = DeltaTraceDatabase()
    backup_time = ""
    if backups:
        db = DeltaTraceDatabase.from_dict(_load_json_file("backups", backups[-1]))
        backup_time = _file_timestamp(backups[-1])
    for filename in queries:
        if _file_timestamp(filename) <= backup_time:
            continue
        query = UtilQuery.convert_from_json(_load_json_file("success_query", filename))
        if isinstance(query, Query) and query.type in READ_ONLY_TYPES:
            continue
        if not db.execute_query_object(query).is_success:
            raise RuntimeError(f"Failed to restore the DB: {filename}")
    # Continue from the newest file, so that new files are always later than the restored ones.
    times = [_file_timestamp(files[-1]) for files in (backups, queries) if files]
    if times:
        _last_saved_at = datetime.strptime(max(times), TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc)
    return db


def _list_files(folder: str, exp: str) -> list[str]:
    """
    Get the names of the saved files, from oldest to newest.

    Args:
        folder: folder of the files
        exp: file extension
    Returns:
        The file names. If the folder does not exist, an empty list.
    """
    if not os.path.isdir(folder):
        return []
    return sorted(f for f in os.listdir(folder) if f.endswith(exp))


def _file_timestamp(filename: str) -> str:
    # The timestamp in the name of a file saved by save_json_file.
    return filename.split("_")[1]


def _load_json_file(folder: str, filename: str) -> dict[str, Any]:
    """
    Load a file saved by save_json_file.

    Args:
        folder: folder of the file
        filename: name of the file
    Returns:
        The saved dictionary data
    """
    with open(os.path.join(folder, filename), encoding="utf-8") as f:
        # TODO If you encrypt the files in save_json_file, decrypt them here.
        return json.load(f)


def _next_timestamp() -> str:
    """
    Get the current time as a string for file names.
    It is always later than the previous one even if the clock goes back, because _restore_db uses the order.

    Returns:
        The timestamp (UTC)
    """
    global _last_saved_at
    # Keep this in UTC. With a time zone that has daylight saving time, the order of the files can be wrong.
    _last_saved_at = max(datetime.now(timezone.utc), _last_saved_at + timedelta(microseconds=1))
    return _last_saved_at.strftime(TIMESTAMP_FORMAT)


def _write_temp_file(data: dict, folder: str, prefix: str, exp: str) -> str:
    """
    Write JSON data to a temporary file (the returned path + ".tmp").
    Rename it to the returned path to complete saving. If writing fails, the temporary file is deleted.

    Args:
        data: dictionary data to save
        folder: destination folder
        prefix: filename prefix
        exp: file extension
    Returns:
        Path of the file after renaming
    """
    os.makedirs(folder, exist_ok=True)
    unique_id = uuid.uuid4().hex[:8]
    filepath = os.path.join(folder, f"{prefix}_{_next_timestamp()}_{unique_id}" + exp)
    try:
        with open(filepath + ".tmp", "w", encoding="utf-8") as f:
            # Save Japanese correctly.
            json_str = json.dumps(data, ensure_ascii=False, indent=2)
            # TODO If encryption is needed, encrypt json_str here.
            f.write(json_str)
            f.flush()
            os.fsync(f.fileno())
    except Exception:
        os.remove(filepath + ".tmp")
        raise
    return filepath


def save_json_file(data: dict, folder: str, prefix: str = "log", max_files: int | None = None, exp: str = ".q"):
    """
    Save JSON data to the specified folder, keeping only max_files old files.
    If max_files=None, do not delete (unlimited).

    Args:
        data: dictionary data to save
        folder: destination folder
        prefix: filename prefix
        max_files: maximum number of files to keep (None means no deletion)
        exp: file extension. Use ".q" for logs, ".dtdb" for DB.
    Returns:
        Path of the saved file
    """
    # Write to a temporary file and rename it, so that a crash does not leave a broken file.
    filepath = _write_temp_file(data, folder, prefix, exp)
    os.replace(filepath + ".tmp", filepath)
    # Delete old files if max_files specified
    if max_files is not None and max_files > 0:
        files = _list_files(folder, exp)
        if len(files) > max_files:
            for old_file in files[:-max_files]:
                try:
                    os.remove(os.path.join(folder, old_file))
                except Exception as e:
                    print(f"Old backup delete failed.: {old_file}, {e}")
    print("file saved: " + str(filepath))
    return filepath


class ErrorLogHandler(logging.Handler):
    """
    A handler to handle errors when they occur in db.
    """

    def __init__(self):
        super().__init__()

    def emit(self, record):
        try:
            log_entry = self.format(record)
            _save_log(log_entry)
        except Exception:
            self.handleError(record)


# ---------------------------
# Attach the Handler to the DeltaTraceDB logger
# ---------------------------
formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

dt_logger = logging.getLogger("delta_trace_db")  # Parent logger for the DeltaTraceDB package
dt_logger.setLevel(logging.DEBUG)
dt_logger.propagate = False

handler = ErrorLogHandler()
handler.setFormatter(formatter)
if not any(isinstance(h, ErrorLogHandler) for h in dt_logger.handlers):
    dt_logger.addHandler(handler)

# ---------------------------
# Server startup (with SSL, can run directly with python3 app.py)
# ---------------------------
if __name__ == "__main__":
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=8000,
        reload=False,  # TODO In production, reload must be False. True may cause multiple instances.
        workers=1,  # Single process
        loop="asyncio",  # Use asyncio event loop
        # TODO Refer to another project for SSL configuration. Not handled here.
        ssl_certfile="localhost.crt",  # SSL certificate
        ssl_keyfile="localhost.key"  # SSL private key
    )
