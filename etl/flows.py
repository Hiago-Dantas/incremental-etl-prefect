"""Prefect 3 flows: wrap the incremental logic with retries, logging and alerts."""
from __future__ import annotations

from prefect import flow, get_run_logger, task
from sqlalchemy import create_engine

from . import config
from .incremental import RunStats, is_anomalous, run


@task(retries=3, retry_delay_seconds=60)
def load_receivables(full: bool) -> RunStats:
    source, dw = create_engine(config.SOURCE_URL), create_engine(config.DW_URL)
    try:
        return run(source, dw, full=full, overlap_minutes=config.OVERLAP_MINUTES, bucket=config.RECONCILE_BUCKET)
    finally:
        source.dispose()
        dw.dispose()


@task
def notify(subject: str, body: str) -> None:
    # Swap for e-mail (SendGrid/SMTP), Slack or Teams. Logging keeps the demo self-contained.
    get_run_logger().warning("ALERT: %s\n%s", subject, body)


@flow(name="receivables-incremental", log_prints=True)
def receivables_flow(full: bool = False) -> RunStats:
    logger = get_run_logger()
    stats = load_receivables(full)
    logger.info(
        "mode=%s extracted=%s deleted=%s dw_rows=%s watermark %s -> %s",
        stats.mode, stats.extracted, stats.deleted, stats.dw_rows, stats.watermark_from, stats.watermark_to,
    )
    if is_anomalous(stats, config.ANOMALY_RATIO):
        notify(
            "Unusual volume in receivables load",
            f"{stats.extracted + stats.deleted} changes for {stats.dw_rows} rows (limit {config.ANOMALY_RATIO:.0%}).",
        )
    return stats


if __name__ == "__main__":
    import sys

    if "--serve" in sys.argv:
        # Runs every 15 minutes; open http://127.0.0.1:4200 (prefect server start) to watch.
        receivables_flow.serve(name="every-15-min", cron="*/15 * * * *")
    else:
        receivables_flow(full="--full" in sys.argv)
