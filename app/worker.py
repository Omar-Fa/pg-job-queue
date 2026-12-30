import argparse
import logging
import os
import signal
import threading
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import psycopg

from app.config import Settings, get_settings
from app.db import connect
from app.queue import (
    DEFAULT_BACKOFF_BASE_SECONDS,
    DEFAULT_LEASE_SECONDS,
    claim_job,
    complete_job,
    extend_lease,
    fail_job,
    reclaim_expired_leases,
)

logger = logging.getLogger(__name__)

DEFAULT_POLL_SECONDS = 1.0

Handler = Callable[[dict[str, Any]], None]
HANDLERS: dict[str, Handler] = {}


def register_handler(job_type: str) -> Callable[[Handler], Handler]:
    def decorator(func: Handler) -> Handler:
        HANDLERS[job_type] = func
        return func

    return decorator


@register_handler("email.send")
def handle_send_email(payload: dict[str, Any]) -> None:
    """Demo handler. It does not send mail. It only logs that the job ran."""
    logger.info("demo handler email.send ran")


def _positive_float(raw: str) -> float:
    value = float(raw)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be greater than 0")
    return value


def _non_negative_float(raw: str) -> float:
    value = float(raw)
    if value < 0:
        raise argparse.ArgumentTypeError("must be 0 or greater")
    return value


def _heartbeat_loop(
    settings: Settings,
    job_id: Any,
    worker_id: str,
    lease_duration: timedelta,
    heartbeat_stop: threading.Event,
) -> None:
    interval = max(lease_duration.total_seconds() / 3.0, 0.1)
    while not heartbeat_stop.wait(interval):
        try:
            with connect(settings) as hb_conn:
                if not extend_lease(hb_conn, job_id, worker_id, lease_duration):
                    logger.warning(
                        "event=job_lease_lost job_id=%s worker_id=%s operation=heartbeat",
                        job_id,
                        worker_id,
                    )
                    return
        except psycopg.Error as exc:
            logger.warning(
                "event=heartbeat_error job_id=%s worker_id=%s error_class=%s",
                job_id,
                worker_id,
                type(exc).__name__,
            )


def process_one(
    settings: Settings,
    worker_id: str,
    *,
    lease_duration: timedelta = timedelta(seconds=DEFAULT_LEASE_SECONDS),
    backoff_base_seconds: float = DEFAULT_BACKOFF_BASE_SECONDS,
) -> bool:
    """Reclaim expired leases, claim one job, run its handler, and record the outcome.

    Return True if this call claimed a job, False if no job was ready.
    """
    with connect(settings) as conn:
        reclaim_expired_leases(conn)
        job = claim_job(conn, worker_id, lease_duration)

    if job is None:
        return False

    heartbeat_stop = threading.Event()
    heartbeat_thread = threading.Thread(
        target=_heartbeat_loop,
        args=(settings, job["id"], worker_id, lease_duration, heartbeat_stop),
        daemon=True,
        name=f"heartbeat-{job['id']}",
    )
    heartbeat_thread.start()

    handler = HANDLERS.get(job["job_type"])
    error_text: str | None = None
    try:
        if handler is None:
            raise LookupError(f"no handler registered for job_type {job['job_type']}")
        handler(job["payload"])
    except Exception as exc:
        logger.error(
            "event=job_handler_error job_id=%s worker_id=%s job_type=%s attempts=%d error_class=%s",
            job["id"],
            worker_id,
            job["job_type"],
            job["attempts"],
            type(exc).__name__,
        )
        error_text = f"{type(exc).__name__}: {exc}"
    finally:
        heartbeat_stop.set()
        heartbeat_thread.join(timeout=2.0)
        if heartbeat_thread.is_alive():
            logger.warning(
                "event=heartbeat_join_timeout job_id=%s worker_id=%s",
                job["id"],
                worker_id,
            )

    with connect(settings) as conn:
        if error_text is None:
            if complete_job(conn, job["id"], worker_id):
                logger.info(
                    "event=job_completed job_id=%s worker_id=%s job_type=%s attempts=%d",
                    job["id"],
                    worker_id,
                    job["job_type"],
                    job["attempts"],
                )
            else:
                logger.warning(
                    "event=job_lease_lost job_id=%s worker_id=%s operation=complete",
                    job["id"],
                    worker_id,
                )
        else:
            new_status = fail_job(
                conn,
                job["id"],
                worker_id,
                error_text,
                backoff_base_seconds=backoff_base_seconds,
            )
            if new_status is None:
                logger.warning(
                    "event=job_lease_lost job_id=%s worker_id=%s operation=fail",
                    job["id"],
                    worker_id,
                )
    return True


def run_worker(
    settings: Settings,
    worker_id: str,
    *,
    once: bool = False,
    poll_interval: float = DEFAULT_POLL_SECONDS,
    lease_duration: timedelta = timedelta(seconds=DEFAULT_LEASE_SECONDS),
    backoff_base_seconds: float = DEFAULT_BACKOFF_BASE_SECONDS,
    stop_event: threading.Event | None = None,
) -> None:
    """Poll for jobs until SIGINT/SIGTERM, stop_event is set, or one poll when once is True."""
    stop = stop_event if stop_event is not None else threading.Event()
    previous_handlers: dict[int, Any] = {}

    def request_stop(_signum: int, _frame: object) -> None:
        stop.set()

    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGINT, signal.SIGTERM):
            previous_handlers[sig] = signal.signal(sig, request_stop)

    logger.info("event=worker_started worker_id=%s", worker_id)
    try:
        while not stop.is_set():
            try:
                processed = process_one(
                    settings,
                    worker_id,
                    lease_duration=lease_duration,
                    backoff_base_seconds=backoff_base_seconds,
                )
            except psycopg.Error as exc:
                logger.warning(
                    "event=worker_db_error worker_id=%s error_class=%s",
                    worker_id,
                    type(exc).__name__,
                )
                processed = False

            if once:
                break
            if not processed:
                stop.wait(poll_interval)
    finally:
        if threading.current_thread() is threading.main_thread():
            for sig, previous in previous_handlers.items():
                signal.signal(sig, previous)
        logger.info(
            "event=worker_stopped worker_id=%s stop_requested=%s",
            worker_id,
            stop.is_set(),
        )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="pg-job-queue worker loop")
    parser.add_argument("--worker-id", default=f"worker-{os.getpid()}")
    parser.add_argument(
        "--once",
        action="store_true",
        help="claim and run at most one job, then exit",
    )
    parser.add_argument("--poll-interval", type=_positive_float, default=DEFAULT_POLL_SECONDS)
    parser.add_argument("--lease-seconds", type=_positive_float, default=DEFAULT_LEASE_SECONDS)
    parser.add_argument(
        "--backoff-base-seconds",
        type=_non_negative_float,
        default=DEFAULT_BACKOFF_BASE_SECONDS,
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    run_worker(
        get_settings(),
        args.worker_id,
        once=args.once,
        poll_interval=args.poll_interval,
        lease_duration=timedelta(seconds=args.lease_seconds),
        backoff_base_seconds=args.backoff_base_seconds,
    )


if __name__ == "__main__":
    main()
