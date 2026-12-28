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
# スケジューラの作成
# ---------------------------
scheduler = AsyncIOScheduler()


@asynccontextmanager
async def lifespan_context(fastapi_app: FastAPI):
    # Startup 処理
    global delta_trace_db
    delta_trace_db = _restore_db()
    if not scheduler.running:
        scheduler.add_job(_backup_db, 'cron', hour=1, minute=0, id="daily_backup")
        # TODO テスト時はこちらを有効にすると10秒毎の保存ができます。
        #  最新7件しか残らず、古いバックアップがすぐに消えるため、実際のデータでは使わないでください。
        # scheduler.add_job(_backup_db, 'interval', seconds=10, id="test_backup", replace_existing=True)
        scheduler.start()
    yield
    # Shutdown 処理
    scheduler.shutdown()


# ---------------------------
# FastAPIアプリ作成
# ---------------------------
app = FastAPI(lifespan=lifespan_context)

# CORS設定
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # TODO すべてのオリジンを許可（開発用）。本番環境ではフロントエンドのオリジンだけを指定してください。
    allow_credentials=False,  # すべてのオリジンを許可している間は、True（Cookieなどを許可）にしないでください。
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---------------------------
# インメモリDB（グローバル変数）
# ---------------------------
delta_trace_db = DeltaTraceDatabase()


# ---------------------------
# リクエストとレスポンスのモデル
# ---------------------------
class QueryRequest(RootModel[dict[str, Any]]):
    """
    Query、TransactionQuery、または DryRunQuery の JSON 辞書。
    内容は UtilQuery.convert_from_json で確認します。
    """


class QueryResultResponse(BaseModel):
    """
    QueryResult の JSON 辞書。
    将来の DeltaTraceDB で追加されたフィールドも、そのまま返します。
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
    TransactionQueryResult の JSON 辞書。
    将来の DeltaTraceDB で追加されたフィールドも、そのまま返します。
    """
    model_config = ConfigDict(extra="allow")

    className: Literal["TransactionQueryResult"]
    version: str
    isSuccess: bool
    results: list[QueryResultResponse]
    errorMessage: str | None


class DryRunResultResponse(BaseModel):
    """
    DryRunResult の JSON 辞書。
    将来の DeltaTraceDB で追加されたフィールドも、そのまま返します。
    """
    model_config = ConfigDict(extra="allow")

    className: Literal["DryRunResult"]
    version: str
    isSuccess: bool


# ---------------------------
# エンドポイント
# ---------------------------
def _queries(query: Query | TransactionQuery | DryRunQuery) -> list[Query]:
    """
    中に含まれるすべてのクエリを取得します。

    Args:
        query: クエリ、トランザクションクエリ、または試し実行
    Returns:
        クエリのリスト
    """
    if isinstance(query, DryRunQuery):
        query = query.query
    return query.queries if isinstance(query, TransactionQuery) else [query]


def _is_permitted(query: Query | TransactionQuery | DryRunQuery, collection_permissions: dict[str, Permission]) -> bool:
    """
    すべてのクエリが許可されているかを確認します。

    Args:
        query: クエリまたはトランザクションクエリ
        collection_permissions: 操作中のユーザーの権限
    Returns:
        すべて許可されていれば True
    Raises:
        ValueError: merge クエリにパラメータがない場合
    """
    return all(UtilQuery.check_permissions(q, collection_permissions=collection_permissions) for q in _queries(query))


def _contains_regex(node: QueryNode | None) -> bool:
    """
    条件に FieldMatchesRegex が含まれているかを確認します。

    Args:
        node: クエリの条件
    Returns:
        FieldMatchesRegex が含まれていれば True
    """
    if isinstance(node, (AndNode, OrNode)):
        return any(_contains_regex(c) for c in node.conditions)
    if isinstance(node, NotNode):
        return _contains_regex(node.condition)
    return isinstance(node, FieldMatchesRegex)


def _check_query(query_json: dict[str, Any], query: Query | TransactionQuery | DryRunQuery) -> None:
    """
    クエリを、実行後にファイルへ保存でき、レスポンスとして返せるかを確認します。
    これがないと、保存できないクエリがDBを変更し、以後のバックアップも失敗します。
    正規表現を含むクエリも拒否します。

    Args:
        query_json: クエリの JSON 辞書
        query: query_json から復元したクエリ
    Raises:
        ValueError: 不正な文字、to_dict で変換されていない NaN や Infinity、辞書ではない要素、
            または正規表現が含まれている場合
        TypeError: to_dict で変換される値の型が正しくない場合
        RecursionError: ネストが深すぎる場合
    """
    json.dumps(query_json, ensure_ascii=False, allow_nan=False).encode("utf-8")
    for q in _queries(query):
        if q.add_data is not None and not (isinstance(q.add_data, list) and all(isinstance(i, dict) for i in q.add_data)):
            raise ValueError("addData must be a list of dicts.")
        if q.mask_fields is not None and not isinstance(q.mask_fields, list):
            raise ValueError("maskFields must be a list.")
        if q.with_warnings:
            # withWarnings を付けると実行後に to_dict が呼ばれるため、DB を変更する前に失敗しないことを確認します。
            q.to_dict()
        # TODO (a+)+$ のような正規表現は、サーバーを長時間止めることがあります。
        #  すべての利用者を信頼できる場合にだけ、この確認を外してください。
        if _contains_regex(q.query_node):
            raise ValueError("FieldMatchesRegex is not allowed.")


@app.post("/backend", response_model=QueryResultResponse | TransactionQueryResultResponse | DryRunResultResponse)
async def backend_db(body: QueryRequest) -> dict[str, Any]:
    """
    フロントエンドから送られたクエリを実行します。

    Args:
        body: クエリの JSON 辞書
    Returns:
        結果の JSON 辞書。クエリ自体が失敗した場合は isSuccess が false になります。
    """
    # TODO まずJWTの検証を行い、正しいユーザーかどうか確認します。

    # TODO 操作中のユーザーの権限に応じて、実行できるクエリは制限してください。
    #  権限は必ずサーバー側で用意し、フロントエンドから送られた権限は使わないでください。
    # TODO 許可するもののみを書く方式です。collection_permissions=None（デフォルト）は全て許可となるため、
    #  フロントエンド専用です。
    # TODO キーはコレクション名です。書かれていないコレクションへのアクセスは拒否されます。
    # TODO 例えば以下のパーミッションでは、usersへはadd, getAll, searchでアクセスできますが、
    #  clear等は使えず、users2などのコレクションにもアクセスできません。
    # TODO update、delete、renameField、mask、patch、patchOne、upsert の権限では、コレクションの中身を読むこともできます。
    #  読んでもよい利用者にだけ許可してください。
    collection_permissions = {"users": Permission([EnumQueryType.add, EnumQueryType.getAll, EnumQueryType.search])}

    # 検証が問題なければ、JSONからクエリクラスを復元します。
    query_json = body.root
    try:
        query = UtilQuery.convert_from_json(query_json)
        _check_query(query_json, query)
        permitted = _is_permitted(query, collection_permissions)
    except (TypeError, ValueError, RecursionError) as e:
        # 送った側（AI など）が直せるよう、理由を返します。DBの値は含まれません。
        reason = str(e).encode("utf-8", "backslashreplace").decode("utf-8")
        raise HTTPException(status_code=400, detail=f"Unsupported query. {reason}")
    if not permitted:
        # 拒否したクエリも調査のために保存しておきます。
        _save_error_query(query=query_json)
        raise HTTPException(status_code=403, detail="Operation not permitted.")

    if isinstance(query, DryRunQuery):
        # 試し実行はDBを変更しないので、ログには保存しません。
        return delta_trace_db.execute_query_object(query, collection_permissions=collection_permissions).to_dict()

    # ログを保存できないときにDBを変更しないよう、実行前にログを書き込みます。
    log_path = _write_success_query(query=query_json)
    result = delta_trace_db.execute_query_object(query=query_json, collection_permissions=collection_permissions)
    # 成功した場合のみ、クエリをログとして保存します。
    # TODO クエリの cause はフロントエンドが書いた内容です。監査に使う場合は、
    #  cause.who が認証済みのユーザーと一致するかを確認してください。
    if result.is_success:
        os.replace(log_path + ".tmp", log_path)
    else:
        # 対象がないなどの失敗は、200 OK のまま返します（フロントエンドで isSuccess を確認します）。
        os.remove(log_path + ".tmp")
        _save_error_query(query=query_json)
    return result.to_dict()


# ---------------------------
# 自動バックアップやログ保存など
# ---------------------------
def _save_log(log: str):
    # クエリ以外のエラーログなど（OSの種類やログの頻度によっては制限を調整してください）
    return save_json_file({"log": log}, folder="logs", prefix="log", max_files=100000, exp=".log")


def _write_success_query(query):
    # クエリログ（無制限に保存。OSの種類やログの頻度によっては制限を加えてください）
    # 最新のバックアップより後のクエリはDBの復元に必要なので、削除しないでください。
    return _write_temp_file(query, folder="success_query", prefix="q", exp=".q")


def _save_error_query(query):
    # エラーになったクエリログ（リクエストを送れる人なら誰でもファイルを増やせるため、件数を制限。必要に応じて調整してください）
    return save_json_file(query, folder="error_query", prefix="q", max_files=10000, exp=".q")


async def _backup_db():
    # 定期バックアップ（最新7件（一週間分）のみ、拡張子 .dtdb）
    # イベントループ上で動かすため、必ず async にします。別スレッドで動かすと、バックアップ中に実行されたクエリが、
    # バックアップにも _restore_db で再実行するクエリにも含まれないことがあります。
    save_json_file(delta_trace_db.to_dict(), folder="backups", prefix="backup", max_files=7, exp=".dtdb")


# DBを変更しないクエリの種類。ログには保存しますが、復元時には読み飛ばします。
READ_ONLY_TYPES = {
    EnumQueryType.search, EnumQueryType.searchOne, EnumQueryType.getAll,
    EnumQueryType.count, EnumQueryType.aggregate, EnumQueryType.getKeys,
    EnumQueryType.getSchema, EnumQueryType.searchText,
}

TIMESTAMP_FORMAT = "%Y%m%dT%H%M%S%f"
_last_saved_at = datetime.min.replace(tzinfo=timezone.utc)


def _restore_db() -> DeltaTraceDatabase:
    """
    最新のバックアップと、それより後に保存されたクエリからDBを復元します。
    バックアップがない場合は、空のDBから、保存されているすべてのクエリを再実行します。

    Returns:
        復元したDB。何も保存されていなければ空のDB
    Raises:
        RuntimeError: 保存されたクエリが失敗した場合。誤ったデータを使わないよう、サーバーは起動しません。
    """
    global _last_saved_at
    # クラッシュで残った一時ファイルを削除します。その中のクエリは完了していません。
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
    # 新しいファイルが必ず復元済みのファイルより後になるよう、最新のファイルの時刻から続けます。
    times = [_file_timestamp(files[-1]) for files in (backups, queries) if files]
    if times:
        _last_saved_at = datetime.strptime(max(times), TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc)
    return db


def _list_files(folder: str, exp: str) -> list[str]:
    """
    保存したファイルの名前を、古い順に取得します。

    Args:
        folder: ファイルのあるフォルダ
        exp: ファイルの拡張子
    Returns:
        ファイル名のリスト。フォルダがない場合は空のリスト
    """
    if not os.path.isdir(folder):
        return []
    return sorted(f for f in os.listdir(folder) if f.endswith(exp))


def _file_timestamp(filename: str) -> str:
    # save_json_file で保存したファイルの名前に含まれるタイムスタンプ。
    return filename.split("_")[1]


def _load_json_file(folder: str, filename: str) -> dict[str, Any]:
    """
    save_json_file で保存したファイルを読み込みます。

    Args:
        folder: ファイルのあるフォルダ
        filename: ファイル名
    Returns:
        保存されていた辞書データ
    """
    with open(os.path.join(folder, filename), encoding="utf-8") as f:
        # TODO save_json_file で暗号化した場合、ここで復号してください。
        return json.load(f)


def _next_timestamp() -> str:
    """
    現在時刻を、ファイル名用の文字列で取得します。
    _restore_db が順番を使うため、時計が戻った場合でも必ず前回より後の時刻になります。

    Returns:
        タイムスタンプ（UTC）
    """
    global _last_saved_at
    # UTC のまま使ってください。夏時間のあるタイムゾーンにすると、ファイルの順番が前後することがあります。
    _last_saved_at = max(datetime.now(timezone.utc), _last_saved_at + timedelta(microseconds=1))
    return _last_saved_at.strftime(TIMESTAMP_FORMAT)


def _write_temp_file(data: dict, folder: str, prefix: str, exp: str) -> str:
    """
    JSONデータを一時ファイル（戻り値のパス + ".tmp"）に書き込みます。
    戻り値のパスに名前を変えると保存が完了します。書き込みに失敗した場合、一時ファイルは削除します。

    Args:
        data: 保存する辞書データ
        folder: 保存先フォルダ
        prefix: ファイル名の接頭辞
        exp: ファイルの拡張子
    Returns:
        名前を変えた後のファイルのパス
    """
    os.makedirs(folder, exist_ok=True)
    unique_id = uuid.uuid4().hex[:8]
    filepath = os.path.join(folder, f"{prefix}_{_next_timestamp()}_{unique_id}" + exp)
    try:
        with open(filepath + ".tmp", "w", encoding="utf-8") as f:
            # 日本語を有効なまま保存。
            json_str = json.dumps(data, ensure_ascii=False, indent=2)
            # TODO 暗号化が必要な場合、ここのjson_strを暗号化してください。
            f.write(json_str)
            f.flush()
            os.fsync(f.fileno())
    except Exception:
        os.remove(filepath + ".tmp")
        raise
    return filepath


def save_json_file(data: dict, folder: str, prefix: str = "log", max_files: int | None = None, exp: str = ".q"):
    """
    JSONデータを指定フォルダに保存し、古いファイルは max_files 件だけ残して削除
    max_files=None の場合は削除なし（無制限）

    Args:
        data: 保存する辞書データ
        folder: 保存先フォルダ
        prefix: ファイル名の接頭辞
        max_files: 残す最大ファイル数（Noneなら削除なし）
        exp: ファイルの拡張子。ログなら「.q」、dbは「.dtdb」を指定する。
    Returns:
        保存したファイルのパス
    """
    # クラッシュしても壊れたファイルが残らないよう、一時ファイルに書いてから名前を変えます。
    filepath = _write_temp_file(data, folder, prefix, exp)
    os.replace(filepath + ".tmp", filepath)
    # max_files が指定されていれば古いファイルを削除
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
    DeltaTraceDB のエラーログを 発生ごとに処理して保存する Handler。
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
# Handler を DeltaTraceDB の logger にアタッチ
# ---------------------------
formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

dt_logger = logging.getLogger("delta_trace_db")  # DeltaTraceDB パッケージの親ロガー
dt_logger.setLevel(logging.DEBUG)
dt_logger.propagate = False

handler = ErrorLogHandler()
handler.setFormatter(formatter)
if not any(isinstance(h, ErrorLogHandler) for h in dt_logger.handlers):
    dt_logger.addHandler(handler)

# ---------------------------
# サーバー起動（SSL付き、python3 app_ja.pyで直接起動可能）
# ---------------------------
if __name__ == "__main__":
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=8000,
        reload=False,  # TODO 本番環境ではリロードしてはならないのでFalseにします。Trueだと多重起動する可能性があります。
        workers=1,  # シングルプロセス
        loop="asyncio",  # asyncioイベントループを使う
        # TODO SSLの設定は別のプロジェクト等を参照してください。この例では扱いません。
        ssl_certfile="localhost.crt",  # SSL証明書
        ssl_keyfile="localhost.key"  # SSL秘密鍵
    )
