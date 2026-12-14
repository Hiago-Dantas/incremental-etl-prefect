# incremental-etl-prefect

[![tests](https://github.com/Hiago-Dantas/incremental-etl-prefect/actions/workflows/tests.yml/badge.svg)](https://github.com/Hiago-Dantas/incremental-etl-prefect/actions)

[🇧🇷 Português](README.md) · 🇺🇸 English

An **incremental load** pipeline from a transactional system (ERP-like) to a Data Warehouse, orchestrated with **Prefect 3**.
It shows how to replace a *full reload* (delete everything and load again) with a load that reads **only what changed**, without losing late updates or rows deleted at the source.

> Study project with fake data. It follows a pattern I applied at work: tables that were fully reloaded several times a day started loading only the difference. Load time went from hours to minutes, with less pressure on the production ERP database.

## How it works

```mermaid
flowchart LR
    A[(Source<br/>ERP)] -->|updated_at > watermark - overlap| B[Extract changed rows]
    B --> C[Upsert into DW<br/>one transaction]
    C --> D[Reconcile deletes<br/>by key range]
    D --> E[Move watermark]
    E --> F{Unusual volume?}
    F -- yes --> G[Alert]
```

| Problem | Solution in this project |
|---|---|
| Reading the whole table on every run | **Watermark** on `updated_at`, stored in a control table in the DW |
| Row committed with an old `updated_at` after the last read (late commit) | **Overlap window** (`OVERLAP_MINUTES`): re-reads a few minutes back; the upsert makes it safe |
| Row deleted at the source stays in the DW | **Key range reconciliation**: compares counts per range and fetches keys only for ranges that differ |
| Partial load on errors | Upsert, deletes and watermark in the **same transaction** |
| A bug or mass update going unnoticed | **Anomaly alert** when a run touches more than X% of the table |
| Short network/database failures | Prefect `retries` on the load task |

## Running

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

python -m etl.seed create --rows 50000   # creates the fake "source"
python -m etl.flows                      # 1st run: full load
python -m etl.seed simulate              # simulates one ERP day (new, paid, deleted)
python -m etl.flows                      # incremental run
```

To schedule it every 15 minutes and watch it in the Prefect UI:

```bash
prefect server start          # in another terminal, UI at http://127.0.0.1:4200
python -m etl.flows --serve
```

SQLite is the default so nothing else is needed. For PostgreSQL (or SQL Server), change the URLs:

```bash
docker compose up -d && pip install "psycopg[binary]"
export SOURCE_URL=postgresql+psycopg://etl:etl@localhost:5433/erp
export DW_URL=postgresql+psycopg://etl:etl@localhost:5433/dw
```

## Tests

```bash
pytest
```

Covered: first full load, inserts/updates/deletes in incremental mode, a late commit caught by the overlap window, a run with no changes, and anomaly detection.

## Stack
Python · Prefect 3 · SQLAlchemy 2 · SQLite/PostgreSQL/SQL Server · pytest · Docker

## License
MIT
