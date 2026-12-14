from datetime import datetime, timedelta

import pytest
from sqlalchemy import create_engine, func, select, update

from etl.incremental import get_watermark, is_anomalous, run
from etl.schema import dw_receivables as fact, source_receivables as src
from etl.seed import create_source, simulate_activity

T0 = datetime(2026, 12, 1, 8, 0, 0)


@pytest.fixture
def engines(tmp_path):
    source = create_engine(f"sqlite:///{tmp_path / 'src.db'}")
    dw = create_engine(f"sqlite:///{tmp_path / 'dw.db'}")
    create_source(source, rows=3000, now=T0)
    return source, dw


def snapshot(engine, table):
    with engine.connect() as conn:
        cols = [table.c.id, table.c.balance, table.c.status, table.c.updated_at]
        return sorted(tuple(r) for r in conn.execute(select(*cols)))


def test_first_run_is_full_and_sets_watermark(engines):
    source, dw = engines
    stats = run(source, dw)
    assert stats.mode == "full"
    assert stats.dw_rows == 3000
    assert get_watermark(dw) == stats.watermark_to
    assert snapshot(source, src) == snapshot(dw, fact)


def test_incremental_applies_inserts_updates_and_deletes(engines):
    source, dw = engines
    run(source, dw)
    changes = simulate_activity(source, new=50, paid=120, deleted=15, seed=1, now=T0 + timedelta(hours=2))

    stats = run(source, dw, bucket=500, overlap_minutes=0)
    assert stats.mode == "incremental"
    assert stats.extracted == 170  # only new + paid rows were read
    assert stats.deleted == 15
    assert snapshot(source, src) == snapshot(dw, fact)
    assert set(changes["deleted"]).isdisjoint(r[0] for r in snapshot(dw, fact))


def test_overlap_catches_late_commits(engines):
    source, dw = engines
    run(source, dw)
    simulate_activity(source, new=10, paid=0, deleted=0, seed=2, now=T0 + timedelta(hours=1))
    run(source, dw)
    # A row committed after the last run but stamped 5 minutes before the watermark.
    late = T0 + timedelta(minutes=55)
    with source.begin() as conn:
        conn.execute(update(src).where(src.c.id == 1).values(status="PAID", balance=0, updated_at=late))
    run(source, dw, overlap_minutes=10)
    with dw.connect() as conn:
        assert conn.execute(select(fact.c.status).where(fact.c.id == 1)).scalar() == "PAID"


def test_run_without_changes_reads_only_the_overlap(engines):
    source, dw = engines
    run(source, dw)
    stats = run(source, dw, overlap_minutes=0)
    assert stats.extracted == 0 and stats.deleted == 0
    with dw.connect() as conn:
        assert conn.execute(select(func.count()).select_from(fact)).scalar() == 3000


def test_anomaly_detection(engines):
    source, dw = engines
    run(source, dw)
    simulate_activity(source, new=0, paid=2000, deleted=0, seed=3, now=T0 + timedelta(hours=3))
    assert is_anomalous(run(source, dw), ratio=0.3)
