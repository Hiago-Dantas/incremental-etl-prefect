"""Generate fake ERP data and simulate a day of activity (inserts, payments, deletes)."""
from __future__ import annotations

import random
from datetime import datetime, timedelta
from decimal import Decimal

from sqlalchemy import Engine, create_engine, delete, func, insert, select, update

from . import config
from .schema import source_meta, source_receivables as t


def _row(id_: int, now: datetime, rng: random.Random) -> dict:
    amount = Decimal(rng.randint(5_00, 5_000_00)) / 100
    return {
        "id": id_,
        "branch_id": rng.randint(1, 40),
        "customer_id": rng.randint(1, 3000),
        "due_date": now + timedelta(days=rng.randint(-60, 60)),
        "amount": amount,
        "balance": amount,
        "status": "OPEN",
        "updated_at": now,
    }


def create_source(engine: Engine, rows: int = 50_000, seed: int = 42, now: datetime | None = None) -> None:
    rng = random.Random(seed)
    now = now or datetime.now().replace(microsecond=0)
    source_meta.drop_all(engine)
    source_meta.create_all(engine)
    with engine.begin() as conn:
        batch = [_row(i, now - timedelta(days=rng.randint(1, 365)), rng) for i in range(1, rows + 1)]
        for start in range(0, len(batch), 5000):
            conn.execute(insert(t), batch[start : start + 5000])


def simulate_activity(engine: Engine, new: int = 500, paid: int = 800, deleted: int = 30,
                      seed: int | None = None, now: datetime | None = None) -> dict:
    """Mimic what an ERP does during a day. Returns what was changed (useful in tests)."""
    rng = random.Random(seed)
    now = now or datetime.now().replace(microsecond=0)
    with engine.begin() as conn:
        max_id = conn.execute(select(func.max(t.c.id))).scalar() or 0
        ids = [r[0] for r in conn.execute(select(t.c.id))]
        paid_ids = rng.sample(ids, min(paid, len(ids)))
        for id_ in paid_ids:
            conn.execute(update(t).where(t.c.id == id_).values(balance=0, status="PAID", updated_at=now))
        deleted_ids = rng.sample(sorted(set(ids) - set(paid_ids)), min(deleted, len(ids)))
        conn.execute(delete(t).where(t.c.id.in_(deleted_ids)))
        new_rows = [_row(max_id + i, now, rng) for i in range(1, new + 1)]
        if new_rows:
            conn.execute(insert(t), new_rows)
    return {"paid": paid_ids, "deleted": deleted_ids, "new": [r["id"] for r in new_rows]}


if __name__ == "__main__":
    import argparse

    p = argparse.ArgumentParser(description="Seed or change the demo source database")
    p.add_argument("action", choices=["create", "simulate"])
    p.add_argument("--rows", type=int, default=50_000)
    args = p.parse_args()
    eng = create_engine(config.SOURCE_URL)
    if args.action == "create":
        create_source(eng, rows=args.rows)
        print(f"Source created with {args.rows:,} rows at {config.SOURCE_URL}")
    else:
        changes = simulate_activity(eng)
        print({k: len(v) for k, v in changes.items()})
