"""Incremental load logic, independent of the orchestrator.

Steps of one run:
1. read the watermark (last `updated_at` loaded) from the control table;
2. extract source rows changed since `watermark - overlap`;
3. upsert them into the warehouse in a single transaction;
4. reconcile deletes: compare row counts per key range and fetch keys only for
   the ranges that differ (cheap even on tables with hundreds of millions of rows);
5. move the watermark forward to the max `updated_at` actually loaded.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import Engine, delete, func, insert, select, update

from .schema import dw_meta, dw_receivables as fact, etl_control, source_receivables as src

TABLE = "fact_receivables"
CHUNK = 900  # stays under the parameter limits of SQLite and SQL Server


@dataclass
class RunStats:
    mode: str
    extracted: int = 0
    deleted: int = 0
    watermark_from: datetime | None = None
    watermark_to: datetime | None = None
    dw_rows: int = 0


def ensure_dw(dw: Engine) -> None:
    dw_meta.create_all(dw)


def get_watermark(dw: Engine) -> datetime | None:
    with dw.connect() as conn:
        return conn.execute(select(etl_control.c.watermark).where(etl_control.c.table_name == TABLE)).scalar()


def set_watermark(conn, watermark: datetime, rows: int) -> None:
    values = {"watermark": watermark, "last_run_at": datetime.now(), "last_rows": rows}
    changed = conn.execute(update(etl_control).where(etl_control.c.table_name == TABLE).values(**values)).rowcount
    if not changed:
        conn.execute(insert(etl_control).values(table_name=TABLE, **values))


def extract_changed(source: Engine, since: datetime | None, overlap: timedelta) -> list[dict]:
    query = select(src)
    if since is not None:
        query = query.where(src.c.updated_at > since - overlap)
    with source.connect() as conn:
        return [dict(r._mapping) for r in conn.execute(query)]


def upsert(conn, rows: list[dict]) -> None:
    """Portable upsert: delete the incoming keys, then insert. Runs inside the caller's transaction."""
    now = datetime.now()
    for start in range(0, len(rows), CHUNK):
        batch = rows[start : start + CHUNK]
        conn.execute(delete(fact).where(fact.c.id.in_([r["id"] for r in batch])))
        conn.execute(insert(fact), [{**r, "loaded_at": now} for r in batch])


def _bucket_counts(conn, table, bucket: int) -> dict[int, int]:
    b = table.c.id // bucket  # key range number
    return {int(k): v for k, v in conn.execute(select(b, func.count()).group_by(b))}


def reconcile_deletes(source: Engine, dw_conn, bucket: int) -> int:
    """Remove from the warehouse rows that no longer exist in the source."""
    with source.connect() as s:
        src_counts = _bucket_counts(s, src, bucket)
        dw_counts = _bucket_counts(dw_conn, fact, bucket)
        suspects = [k for k, n in dw_counts.items() if src_counts.get(k, 0) != n]
        removed = 0
        for k in suspects:
            lo, hi = k * bucket, (k + 1) * bucket
            src_ids = {r[0] for r in s.execute(select(src.c.id).where(src.c.id >= lo, src.c.id < hi))}
            dw_ids = {r[0] for r in dw_conn.execute(select(fact.c.id).where(fact.c.id >= lo, fact.c.id < hi))}
            gone = sorted(dw_ids - src_ids)
            for start in range(0, len(gone), CHUNK):
                removed += dw_conn.execute(delete(fact).where(fact.c.id.in_(gone[start : start + CHUNK]))).rowcount
    return removed


def run(source: Engine, dw: Engine, *, full: bool = False, overlap_minutes: int = 10, bucket: int = 10_000) -> RunStats:
    ensure_dw(dw)
    watermark = None if full else get_watermark(dw)
    stats = RunStats(mode="full" if watermark is None else "incremental", watermark_from=watermark)

    rows = extract_changed(source, watermark, timedelta(minutes=overlap_minutes))
    stats.extracted = len(rows)

    with dw.begin() as conn:  # everything below commits or rolls back together
        if stats.mode == "full":
            conn.execute(delete(fact))
        upsert(conn, rows)
        stats.deleted = reconcile_deletes(source, conn, bucket) if stats.mode == "incremental" else 0
        new_mark = max((r["updated_at"] for r in rows), default=watermark)
        if new_mark is not None:
            set_watermark(conn, new_mark, len(rows))
        stats.watermark_to = new_mark
        stats.dw_rows = conn.execute(select(func.count()).select_from(fact)).scalar()
    return stats


def is_anomalous(stats: RunStats, ratio: float) -> bool:
    """A run touching a big share of the table usually means a bug or a mass update upstream."""
    return stats.mode == "incremental" and stats.dw_rows > 0 and (stats.extracted + stats.deleted) / stats.dw_rows > ratio
