"""Scheduler otomatis berbasis APScheduler untuk rekonsiliasi lintas-database."""

import argparse
from apscheduler.schedulers.blocking import BlockingScheduler

from src.logger import get_logger
from src.reconcile_audit import run_reconciliation
from src.status_tracker import write_component_status

logger = get_logger("scheduler", "scheduler.log")


def job_reconcile() -> None:
    """Job berkala untuk memeriksa orphan record antara PostgreSQL dan MongoDB."""
    try:
        result = run_reconciliation()
        write_component_status(
            "scheduler",
            {
                "state": "running",
                "last_result": result,
            },
        )
        logger.info("Scheduled reconciliation selesai: %s", result)
    except Exception as exc:
        write_component_status(
            "scheduler",
            {
                "state": "error",
                "error": str(exc),
            },
        )
        logger.exception("Gagal menjalankan scheduled reconciliation: %s", exc)


def main():
    parser = argparse.ArgumentParser(
        description="APScheduler untuk rekonsiliasi berkala PostgreSQL <-> MongoDB."
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=60,
        help="Interval eksekusi dalam detik (default: 60 detik).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Jalankan satu kali lalu keluar (untuk pengujian).",
    )
    args = parser.parse_args()

    if args.once:
        job_reconcile()
        write_component_status("scheduler", {"state": "completed"})
        return

    scheduler = BlockingScheduler()
    scheduler.add_job(job_reconcile, "interval", seconds=args.interval, id="reconcile_cross_db")
    logger.info("APScheduler dimulai (interval=%d detik). Tekan Ctrl+C untuk berhenti.", args.interval)
    job_reconcile()
    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        logger.info("APScheduler dihentikan.")


if __name__ == "__main__":
    main()
