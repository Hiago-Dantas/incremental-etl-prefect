import os
from pathlib import Path

DATA_DIR = Path(os.getenv("ETL_DATA_DIR", Path(__file__).resolve().parent.parent / "data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)

# Any SQLAlchemy URL works (SQL Server, PostgreSQL...). SQLite keeps the demo dependency-free.
SOURCE_URL = os.getenv("SOURCE_URL", f"sqlite:///{DATA_DIR / 'source.db'}")
DW_URL = os.getenv("DW_URL", f"sqlite:///{DATA_DIR / 'dw.db'}")

# Re-read a few minutes before the watermark: rows committed late with an older
# updated_at would be lost otherwise. Re-reading is safe because the load is an upsert.
OVERLAP_MINUTES = int(os.getenv("OVERLAP_MINUTES", "10"))
# Key range size used to find deleted rows without comparing every key.
RECONCILE_BUCKET = int(os.getenv("RECONCILE_BUCKET", "10000"))
# Alert when a run changes more than this share of the table (likely a bug or mass update).
ANOMALY_RATIO = float(os.getenv("ANOMALY_RATIO", "0.30"))
