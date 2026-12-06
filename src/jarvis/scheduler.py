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


def cold_path_step() -> None:
    """Apply finished LLM batches and merge candidates. Skipped until an API key exists."""
    from jarvis.memory import llm, pipeline
    from jarvis.secretstore import store

    if not store().exists(llm.API_KEY_NAME):
        log.info("cold path idle: no anthropic_api_key")
        return
    rep = pipeline.step(engine("app"), get_settings(), llm.client())
    log.info(
        "cold path step",
        extra={
            "applied": len(rep.applied_batches),
            "running": rep.still_running,
            "adjudication_submitted": rep.adjudication_batch is not None,
            "purged": rep.purged_candidates,
        },
    )


def cold_path_nightly() -> None:
    """Extract memories from the day's new events. Off unless JARVIS_COLD_PATH_AUTO=true,
    because it spends money; capped by JARVIS_EXTRACT_MAX_REQUESTS_PER_RUN."""
    from jarvis.memory import llm, pipeline

    s = get_settings()
    if not s.cold_path_auto:
        return
    eng = engine("app")
    plan = pipeline.plan_extraction(eng, s, max_requests=s.extract_max_requests_per_run)
    batch_id = pipeline.submit_extraction(eng, s, llm.client(), plan)
    log.info(
        "nightly extraction",
        extra={
            "batch_id": batch_id,
            "requests": plan.estimate.requests,
            "events": plan.estimate.events,
            "est_usd": round(plan.estimate.usd, 2),
            "remaining_events": plan.remaining_events,
        },
    )


def agent_housekeeping() -> None:
    """Retry approved actions that did not run, and expire proposals whose time passed."""
    from jarvis.agent import actions

    s = get_settings()
    eng = engine("app")
    creds = load_credentials()
    done = actions.execute_approved(eng, lambda: calendar_service(creds), s.gcal_calendar_id)
    expired = actions.expire_proposals(eng)
    if done or expired:
        log.info("agent housekeeping", extra={"executed": done, "expired": expired})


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

    def _guarded(fn):  # type: ignore[no-untyped-def]
        async def _run() -> None:
            try:
                await asyncio.to_thread(fn)
            except Exception as exc:  # noqa: BLE001 - keep the scheduler alive
                log.error(f"{fn.__name__} failed", extra={"exc_type": type(exc).__name__})

        return _run

    sched.add_job(
        _guarded(cold_path_step),
        "interval",
        minutes=15,
        id="cold_path_step",
        max_instances=1,
        coalesce=True,
    )
    sched.add_job(
        _guarded(cold_path_nightly),
        "cron",
        hour=s.cold_path_hour_utc,
        minute=0,
        id="cold_path_nightly",
        max_instances=1,
        coalesce=True,
    )
    sched.add_job(
        _guarded(agent_housekeeping),
        "interval",
        minutes=15,
        id="agent_housekeeping",
        max_instances=1,
        coalesce=True,
    )
    sched.start()
    log.info("scheduler started", extra={"cold_path_auto": s.cold_path_auto})
    try:
        await asyncio.Event().wait()
    finally:
        sched.shutdown(wait=False)
        await publisher.close()


def _now():
    from datetime import UTC, datetime

    return datetime.now(UTC)
