# delta-trace-db example.

This is a sample server implementation using the Python version of DeltaTraceDB.

* A sample with comments in English is app.py.
* 日本語のコメント入りのサンプルはapp_ja.pyです。

## Usage

Python 3.12 or later is required.

### Installing dependencies

```
python -m venv .venv
source .venv/bin/activate
pip install -U -r requirements.txt
```

On Windows, use `.venv\Scripts\activate` instead of `source .venv/bin/activate`.

### Creating a certificate for localhost

The sample uses HTTPS. Create a self-signed certificate for development in this folder:

```
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -keyout localhost.key -out localhost.crt -subj "/CN=localhost" -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
```

Do not use this certificate in production, and do not commit the key.

### Run code

```
python app.py
```

Queries are accepted by POST at `https://127.0.0.1:8000/backend`. Send them with the header `Content-Type: application/json`.
The API documentation is at `https://127.0.0.1:8000/docs`.

### Saved files and restoring

* `backups`: the whole DB, saved daily. The latest 7 files are kept.
* `success_query`: all successful queries. They are not deleted automatically. `DryRunQuery` is not saved, because it
  does not change the DB.
* `error_query`: rejected or failed queries. The latest 10000 files are kept.
* `logs`: error logs of DeltaTraceDB.

At startup, the DB is restored from the latest backup and the queries saved after it.
If a saved query fails, the server does not start, so that wrong data is not used.
To start with an empty DB, move `backups` and `success_query` to another place.

### Updating DeltaTraceDB

The results of some queries can change in a new version of DeltaTraceDB. If such a query is executed again at startup,
the server may not start. To avoid this, make a backup with the old version just before updating:

1. Stop the server.
2. Before updating the dependencies, run the following in this folder. It restores the DB with the old version and
   saves a backup.

   ```
   python -c "import app; app.save_json_file(app._restore_db().to_dict(), folder='backups', prefix='backup', exp='.dtdb')"
   ```

3. Run `pip install -U -r requirements.txt`, and start the server.

### Before using this in production

This is a minimal sample. The parts to change are marked with TODO in the code. In particular:

* Authenticate the user, and set the permissions for each user on the server.
* Limit the size of requests, for example with a reverse proxy.
* List only your front-end origins in the CORS settings.

## Support

There is essentially no support at this time, but bugs will likely be fixed.  
If you find any issues, please open an issue on GitHub.

## License

This software is released under the Apache-2.0 License, see LICENSE file.

Copyright 2025 Masahide Mori

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

## Trademarks

- “Dart” and “Flutter” are trademarks of Google LLC.  
  *This package is not developed or endorsed by Google LLC.*

- “Python” is a trademark of the Python Software Foundation.  
  *This package is not affiliated with the Python Software Foundation.*

- GitHub and the GitHub logo are trademarks of GitHub, Inc.  
  *This package is not affiliated with GitHub, Inc.*
