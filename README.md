# GraphLens

GraphLens is a team-built fraud investigation prototype. It turns a transaction CSV into a directed graph and surfaces accounts and groups for analyst review. The dashboard shows the transactions behind each finding so an analyst can inspect a flag before deciding what to do with it.

![Three-account transfer cycle detected in the bundled sample](docs/sample-graph.png)

The bundled synthetic sample returned **32 accounts analyzed, 7 accounts flagged, and 5 candidate rings** in a local run. The preview shows a detected cycle rendered from that API response. Detectors can flag the same accounts under different patterns.

## Run locally

Use Python 3.11 and Node.js 24. From the repository root, create a virtual environment and activate it.

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

On macOS or Linux, use `python3.11 -m venv .venv` and `source .venv/bin/activate`.

Start the API in the first terminal.

```sh
python -m pip install -r requirements.txt
python -m uvicorn backend.app.main:app --host 127.0.0.1 --port 8000
```

Start the React dashboard from the repository root in another terminal.

```sh
npm --prefix frontend ci
npm --prefix frontend run dev
```

Open [the local dashboard](http://localhost:5173) and upload [the bundled sample CSV](backend/data/money_muling_test_dataset.csv). Open the fraud rings view, select the cycle, and inspect the linked accounts in the network graph. The API docs are at [localhost:8000/docs](http://localhost:8000/docs).

To exercise the API directly from the repository root, run the command below. In PowerShell, use `curl.exe`.

```sh
curl --fail -F "file=@backend/data/money_muling_test_dataset.csv" http://127.0.0.1:8000/upload
```

## How it works

| Stage | Implementation |
| --- | --- |
| Ingest | FastAPI validates CSV columns, timestamps and row limits. |
| Build the graph | NetworkX represents accounts as nodes and directed transactions as edges. |
| Detect patterns | Detectors look for short cycles, fan-in and fan-out, rapid forwarding, and other structural or temporal signals. |
| Rank findings | Rule scores, suppression heuristics, and an optional classifier contribute to ranking. |
| Review | The API returns accounts, candidate rings, and graph evidence. React displays the result and exports the report. |

The required CSV columns are `transaction_id`, `sender_id`, `receiver_id`, `amount`, and `timestamp`. Uploads are limited to 8 MiB and 25,000 rows by default. Use synthetic inputs for public demos. The API disables upload history by default. On a trusted local instance, set `MULING_ENABLE_HISTORY=1` before starting the API to retain full reports in SQLite.

The dashboard shows mean risk scores for the current upload. Use a labeled dataset to evaluate precision, recall, and F1. The bundled sample is for demonstrating findings.

```sh
python backend/scripts/evaluate_labeled_csv.py --csv path/to/labeled.csv --label-column is_fraud
```

## Verify

```sh
python -m pip install pytest httpx
cd backend
python -m pytest -q
```

From the repository root, run `npm --prefix frontend ci` and `npm --prefix frontend run build` to verify the dashboard build. GitHub Actions runs both checks.

Shubh Kohli contributed the [account feature vectors and ML integration](https://github.com/rudraa2005/money-muling-detection-engine/commit/cbaf86c) and the [offline labeled-CSV evaluator](https://github.com/rudraa2005/money-muling-detection-engine/commit/504615b).
