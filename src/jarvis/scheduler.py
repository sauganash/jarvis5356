"""Periodic jobs: renew watches, and publish reconcile signals (push delivery is not
guaranteed, so an hourly incremental sync catches anything missed)."""

from __future__ import annotations

import asyncio
import logging
import re

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from googleapiclient.errors import HttpError

from jarvis.config import get_settings
from jarvis.db import engine
from jarvis.google import calendar_service, gmail_service, load_credentials
from jarvis.google.watch import renew_gcal_watch, renew_gmail_watch
from jarvis.mq import EX_SIGNALS
from jarvis.mq.publisher import Publisher
from jarvis.secretstore import read_secret
from jarvis.signals import Signal

log = logging.getLogger(__name__)

_EMAIL = re.compile(r"[\w.+-]+@[\w-]+(\.[\w-]+)+")


def _log_renew_failure(msg: str, exc: Exception) -> None:
    """Google's error reason is config feedback (e.g. wrong topic) and is safe to log once
    any email address is masked (L3 data; rule: never log personal data unwrapped)."""
    extra: dict[str, object] = {"exc_type": type(exc).__name__}
    if isinstance(exc, HttpError):
        extra["http_status"] = exc.resp.status
        extra["google_reason"] = _EMAIL.sub("<email>", str(exc.reason))[:300]
    log.error(msg, extra=extra)


def renew_watches() -> None:
    s = get_settings()
    eng = engine("app")
    creds = load_credentials()
    try:
        renew_gmail_watch(eng, gmail_service(creds), s.need("gmail_pubsub_topic"))
    except Exception as e:  # noqa: BLE001 - keep the other watch going
        _log_renew_failure("gmail watch renewal failed", e)
    try:
        renew_gcal_watch(
            eng,
            calendar_service(creds),
            calendar_id=s.gcal_calendar_id,
            address=f"{s.need('public_base_url')}/hooks/gcal",
            hmac_key=read_secret("gcal_channel_hmac_key"),
        )
    except Exception as e:  # noqa: BLE001
        _log_renew_failure("gcal watch renewal failed", e)


async def publish_reconcile(publisher: Publisher) -> None:
    for source in ("gmail", "gcal"):
        signal = Signal(source=source, reason="reconcile")
        await publisher.publish(signal, message_id=signal.delivery_id)
    log.info("reconcile signals published")


async def run_scheduler() -> None:
    s = get_settings()
    publisher = Publisher("scheduler", EX_SIGNALS)
    await publisher.start()

    async def _renew() -> None:
        await asyncio.to_thread(renew_watches)

    async def _reconcile() -> None:
        try:
            await publish_reconcile(publisher)
        except Exception:  # noqa: BLE001
            log.error("reconcile publish failed", exc_info=True)

    sched = AsyncIOScheduler(timezone="UTC")
    # Gmail recommends renewing daily; gcal renews only when <2 days remain.
    sched.add_job(
        _renew,
        "interval",
        hours=12,
        next_run_time=_now(),
        id="renew_watches",
        max_instances=1,
        coalesce=True,
    )
    sched.add_job(
        _reconcile,
        "interval",
        minutes=s.reconcile_minutes,
        id="reconcile",
        max_instances=1,
        coalesce=True,
    )
    sched.start()
    log.info("scheduler started")
    try:
        await asyncio.Event().wait()
    finally:
        sched.shutdown(wait=False)
        await publisher.close()


def _now():
    from datetime import UTC, datetime

    return datetime.now(UTC)
