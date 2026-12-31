## 0.12.0

* Updated delta-trace-db to 0.12.0. The code of the example has not changed.
* delta-trace-db 0.12.0 refuses values of a wrong kind in queries (e.g. `"returnData": "false"`), which earlier versions accepted.
  If such queries were saved after the latest backup, the server does not start.
  Make a backup with the old version just before updating. The steps are in the README.

## 0.11.4

* Updated delta-trace-db to 0.11.4. The code of the example has not changed.

## 0.11.3

* Updated delta-trace-db to 0.11.3. The code of the example has not changed.

## 0.11.2

* Updated delta-trace-db to 0.11.2. The code of the example has not changed.

## 0.11.1

* Updated delta-trace-db to 0.11.1.
* `DryRunQuery` is now accepted. It does not change the DB, so it is not saved in `success_query`.
* The 400 response now contains the reason, e.g. `"serch" cannot be used. Did you mean "search"?`, so that the sender
  (e.g. an AI) can correct the query.
* Unknown keys in a query are now reported if `withWarnings` is true.
* Saved `getSchema` and `searchText` queries are skipped when the DB is restored.
* Added `patch`, `patchOne` and `upsert` to the comment about the permissions that also allow reading.

## 0.10.1

* Updated delta-trace-db to 0.10.1. The code of the example has not changed.

## 0.10.0

* Updated delta-trace-db to 0.10.0.
* The results of some queries changed in delta-trace-db 0.10.0, so the server may not start if they are executed again.
  Make a backup with the old version just before updating. The steps were added to the README.
* Queries that contain `FieldMatchesRegex` are now rejected with 400, because a regular expression can block the server
  for a long time.
* `NaN` and `Infinity` can now be saved if they are converted by `toDict` / `to_dict` of delta-trace-db 0.10.0 or later.
* Added a comment that the permissions of `update`, `delete`, `renameField` and `mask` also allow reading.

## 0.9.0

* Updated delta-trace-db to 0.9.0. The code of the example has not changed.
* The results of some conditions changed in delta-trace-db 0.9.0. The queries saved after the latest backup are executed
  again at startup, so if you allow `update` or `delete` queries, make a backup with the old version just before updating.

## 0.8.1

* Updated delta-trace-db to 0.8.1, and updated the other dependencies.
* app.py now backs up the DB daily, the same as app_ja.py. Previously the 10-second test backup was enabled.
* The DB is now restored at startup from the latest backup and the queries saved after it.
* Backups now run on the event loop, so that no query is missed between a backup and the saved queries.
* Files are written to a temporary file and renamed, so that a crash does not leave a broken file.
* Queries are written to the log before they are executed, so that the DB is not changed if the log cannot be saved.
* Queries that cannot be saved or returned (invalid characters, NaN, items that are not a dict) are rejected with 400.
* Only the latest 10000 rejected or failed queries are kept.
* Invalid requests now return a 4xx error instead of 500, and permissions are checked before the query is executed.
* Added pydantic models for the request and the response. The request now needs the header
  `Content-Type: application/json`.
* CORS: credentials are no longer allowed together with all origins.
* README: added how to create the certificate for localhost.

## 0.0.19

* initial release. The version number is standardized for compatibility with versions in other languages.
