"""``jarvis`` command line."""

from __future__ import annotations

import asyncio
import secrets as pysecrets
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table

from jarvis.config import get_settings
from jarvis.logs import e_tag, setup_logging
from jarvis.secretstore import SecretError, store

app = typer.Typer(no_args_is_help=True, add_completion=False)
secrets_app = typer.Typer(no_args_is_help=True, help="Local secret files")
auth_app = typer.Typer(no_args_is_help=True, help="Google OAuth")
db_app = typer.Typer(no_args_is_help=True, help="Database migrations")
mq_app = typer.Typer(no_args_is_help=True, help="RabbitMQ users and topology")
watch_app = typer.Typer(no_args_is_help=True, help="Google push watches")
sync_app = typer.Typer(no_args_is_help=True, help="Trigger syncs")
failed_app = typer.Typer(no_args_is_help=True, help="Parked (failed) signals")
for sub, name in [
    (secrets_app, "secrets"),
    (auth_app, "auth"),
    (db_app, "db"),
    (mq_app, "mq"),
    (watch_app, "watch"),
    (sync_app, "sync"),
    (failed_app, "failed"),
]:
    app.add_typer(sub, name=name)

console = Console()

GENERATED = [
    "pg_superuser_password",
    "pg_owner_password",
    "pg_app_password",
    "rabbit_admin_password",
    "rabbit_webhook_password",
    "rabbit_scheduler_password",
    "rabbit_worker_password",
    "rabbit_agent_password",
    "gcal_channel_hmac_key",
]


@app.callback()
def _main() -> None:
    setup_logging(get_settings().log_level)


# --------------------------------------------------------------------------- secrets
@secrets_app.command("init")
def secrets_init() -> None:
    """Generate random passwords/keys (never overwrites existing ones)."""
    st = store()
    for name in GENERATED:
        if st.exists(name):
            console.print(f"[dim]keep[/dim]  {name}")
            continue
        st.write(name, pysecrets.token_urlsafe(32))
        console.print(f"[green]new[/green]   {name}")
    if not st.exists("rabbitmq_admin.conf"):
        # Read by RabbitMQ on first boot only (empty data dir).
        st.write(
            "rabbitmq_admin.conf",
            f"default_user = jarvis_admin\ndefault_pass = {st.read('rabbit_admin_password')}\n",
        )
        console.print("[green]new[/green]   rabbitmq_admin.conf")
    for name in ("google_oauth_client.json", "google_refresh_token"):
        if not st.exists(name):
            console.print(f"[yellow]todo[/yellow]  {name}  (see README: Google setup)")


@secrets_app.command("check")
def secrets_check() -> None:
    """Verify every secret exists and has safe permissions (values are never printed)."""
    st = store()
    ok = True
    for name in [
        *GENERATED,
        "rabbitmq_admin.conf",
        "google_oauth_client.json",
        "google_refresh_token",
    ]:
        try:
            st.read(name)
            console.print(f"[green]ok[/green]    {name}")
        except SecretError as exc:
            ok = False
            console.print(f"[red]fail[/red]  {exc}")
    raise typer.Exit(0 if ok else 1)


# --------------------------------------------------------------------------- auth
@auth_app.command("google")
def auth_google(
    client_file: Annotated[Path | None, typer.Option(help="Downloaded OAuth client JSON")] = None,
) -> None:
    """Run the OAuth consent flow in a browser and store the refresh token."""
    import json

    from google_auth_oauthlib.flow import InstalledAppFlow

    from jarvis.google import (
        CLIENT_SECRET_NAME,
        REFRESH_TOKEN_NAME,
        SCOPES,
        gmail_service,
        load_client_config,
    )

    st = store()
    if client_file is not None:
        raw = client_file.expanduser().read_text(encoding="utf-8")
        json.loads(raw)  # must be JSON
        st.write(CLIENT_SECRET_NAME, raw, overwrite=True)
        console.print(f"stored {CLIENT_SECRET_NAME}; you can now delete {client_file}")
    flow = InstalledAppFlow.from_client_config(
        load_client_config(), SCOPES, autogenerate_code_verifier=True
    )
    creds = flow.run_local_server(
        host="localhost", port=0, open_browser=True, access_type="offline", prompt="consent"
    )
    if not creds.refresh_token:
        raise typer.BadParameter("Google returned no refresh token; revoke access and retry")
    email = gmail_service(creds).users().getProfile(userId="me").execute()["emailAddress"].lower()
    expected = get_settings().google_account
    if expected and email != expected:
        raise typer.BadParameter(f"signed in as {e_tag(email)} but JARVIS_GOOGLE_ACCOUNT differs")
    st.write(REFRESH_TOKEN_NAME, creds.refresh_token, overwrite=True)
    console.print(f"[green]stored refresh token for[/green] {email}")


# --------------------------------------------------------------------------- db / mq
@db_app.command("upgrade")
def db_upgrade(revision: str = "head") -> None:
    """Apply migrations (runs as jarvis_owner)."""
    from alembic import command
    from alembic.config import Config

    cfg = Config()
    cfg.set_main_option("script_location", str(Path(__file__).parent / "migrations"))
    command.upgrade(cfg, revision)
    console.print("[green]database at[/green]", revision)


@mq_app.command("init")
def mq_init() -> None:
    """Create vhost, least-privilege users, exchanges and streams (idempotent)."""
    from jarvis.mq.bootstrap import ensure_topology, ensure_users

    ensure_users()
    asyncio.run(ensure_topology())
    console.print("[green]rabbitmq ready[/green]")


# --------------------------------------------------------------------------- services
@app.command()
def webhook(host: str | None = None, port: int | None = None) -> None:
    """Run the public webhook service."""
    import uvicorn

    from jarvis.mq import EX_SIGNALS
    from jarvis.mq.publisher import Publisher
    from jarvis.secretstore import read_secret
    from jarvis.webhook.app import create_app
    from jarvis.webhook.verify import GcalChannelVerifier, PubSubOidcVerifier

    s = get_settings()
    s.need("google_account")
    gmail_verifier = None
    if s.pubsub_push_audience and s.pubsub_push_sa_email:
        gmail_verifier = PubSubOidcVerifier(s.pubsub_push_audience, s.pubsub_push_sa_email)
    else:
        console.print(
            "[yellow]gmail hook disabled: set JARVIS_PUBSUB_PUSH_AUDIENCE/_SA_EMAIL[/yellow]"
        )
    app_ = create_app(
        s,
        Publisher("webhook", EX_SIGNALS),
        gmail_verifier=gmail_verifier,
        gcal_verifier=GcalChannelVerifier(read_secret("gcal_channel_hmac_key")),
    )
    uvicorn.run(
        app_,
        host=host or s.webhook_host,
        port=port or s.webhook_port,
        log_config=None,
        access_log=False,
        server_header=False,
        proxy_headers=False,
    )


@app.command()
def worker(which: Annotated[str, typer.Argument(help="gmail | gcal | all")] = "all") -> None:
    """Run fetch consumers."""
    from jarvis.workers import run_workers

    if which not in ("gmail", "gcal", "all"):
        raise typer.BadParameter("gmail | gcal | all")
    asyncio.run(run_workers(["gmail", "gcal"] if which == "all" else [which]))  # type: ignore[list-item]


@app.command()
def scheduler() -> None:
    """Run periodic jobs (watch renewal, reconciliation)."""
    from jarvis.scheduler import run_scheduler

    asyncio.run(run_scheduler())


# --------------------------------------------------------------------------- ops
@watch_app.command("renew")
def watch_renew() -> None:
    """Register/renew Gmail and Calendar watches now."""
    from jarvis.scheduler import renew_watches

    renew_watches()


@sync_app.command("now")
def sync_now() -> None:
    """Publish reconcile signals for both sources (fetch consumers do the work)."""
    from jarvis.mq import EX_SIGNALS
    from jarvis.mq.publisher import Publisher
    from jarvis.scheduler import publish_reconcile

    async def _run() -> None:
        pub = Publisher("scheduler", EX_SIGNALS)
        await pub.start()
        try:
            await publish_reconcile(pub)
        finally:
            await pub.close()

    asyncio.run(_run())


@app.command()
def status() -> None:
    """Show sync cursors age, watch expiry, offsets and counts (no content)."""
    from sqlalchemy import func, select

    from jarvis.db import (
        engine,
        failed_signals,
        raw_events,
        stream_offsets,
        sync_state,
        watch_channels,
    )

    with engine("app").connect() as conn:
        t = Table("source", "last success", "events")
        counts = dict(
            conn.execute(
                select(raw_events.c.source, func.count()).group_by(raw_events.c.source)
            ).all()
        )
        for r in conn.execute(select(sync_state.c.source, sync_state.c.last_success_at)):
            t.add_row(r.source, str(r.last_success_at), str(counts.get(r.source, 0)))
        console.print(t)
        t = Table("watch", "expires", "stopped")
        for r in conn.execute(
            select(
                watch_channels.c.channel_id,
                watch_channels.c.expires_at,
                watch_channels.c.stopped_at,
            )
            .order_by(watch_channels.c.id.desc())
            .limit(5)
        ):
            t.add_row(r.channel_id, str(r.expires_at), str(r.stopped_at or ""))
        console.print(t)
        t = Table("consumer", "stream", "offset")
        for r in conn.execute(select(stream_offsets)):
            t.add_row(r.consumer, r.stream, str(r.offset))
        console.print(t)
        n = conn.execute(
            select(func.count())
            .select_from(failed_signals)
            .where(failed_signals.c.replayed_at.is_(None))
        ).scalar_one()
        console.print(f"parked signals: {n}")


@failed_app.command("ls")
def failed_ls(limit: int = 20) -> None:
    from sqlalchemy import select

    from jarvis.db import engine, failed_signals

    t = Table("id", "consumer", "offset", "error", "attempts", "failed_at", "replayed")
    with engine("app").connect() as conn:
        for r in conn.execute(
            select(failed_signals).order_by(failed_signals.c.id.desc()).limit(limit)
        ):
            t.add_row(
                str(r.id),
                r.consumer,
                str(r.offset),
                r.error_type,
                str(r.attempts),
                str(r.failed_at),
                str(r.replayed_at or ""),
            )
    console.print(t)


@failed_app.command("replay")
def failed_replay(signal_id: int) -> None:
    """Re-publish a parked signal as a reconcile signal for its source."""
    from sqlalchemy import select, update

    from jarvis.db import engine, failed_signals, utcnow
    from jarvis.mq import EX_SIGNALS
    from jarvis.mq.publisher import Publisher
    from jarvis.signals import Signal

    eng = engine("app")
    with eng.connect() as conn:
        row = conn.execute(
            select(failed_signals).where(failed_signals.c.id == signal_id)
        ).one_or_none()
    if row is None or not row.signal:
        raise typer.BadParameter("no replayable signal with that id")
    source = row.signal.get("source")
    if source not in ("gmail", "gcal"):
        raise typer.BadParameter("parked signal has no valid source")

    async def _run() -> None:
        pub = Publisher("scheduler", EX_SIGNALS)
        await pub.start()
        try:
            sig = Signal(source=source, reason="reconcile")
            await pub.publish(sig, message_id=sig.delivery_id)
        finally:
            await pub.close()

    asyncio.run(_run())
    with eng.begin() as conn:
        conn.execute(
            update(failed_signals)
            .where(failed_signals.c.id == signal_id)
            .values(replayed_at=utcnow())
        )
    console.print("[green]replayed[/green]")


if __name__ == "__main__":
    app()
