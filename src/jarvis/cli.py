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
backfill_app = typer.Typer(no_args_is_help=True, help="Import history for the cold path")
memory_app = typer.Typer(no_args_is_help=True, help="Long-term memory (cold path)")
agent_app = typer.Typer(no_args_is_help=True, help="Proactive agent (hot path)")
actions_app = typer.Typer(no_args_is_help=True, help="What the agent did or proposes")
for sub, name in [
    (secrets_app, "secrets"),
    (auth_app, "auth"),
    (db_app, "db"),
    (mq_app, "mq"),
    (watch_app, "watch"),
    (sync_app, "sync"),
    (failed_app, "failed"),
    (backfill_app, "backfill"),
    (memory_app, "memory"),
    (agent_app, "agent"),
    (actions_app, "actions"),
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


# Secrets a person must supply (cannot be generated). Allowlist: no arbitrary file names.
SETTABLE = {"anthropic_api_key": "Anthropic API key (console.anthropic.com > API keys)"}
OPTIONAL = ["anthropic_api_key"]  # only needed from milestone 3 (memory)


@secrets_app.command("set")
def secrets_set(name: Annotated[str, typer.Argument(help=", ".join(SETTABLE))]) -> None:
    """Store a secret from a hidden prompt (never pass secrets as arguments or env vars)."""
    if name not in SETTABLE:
        raise typer.BadParameter(f"settable secrets: {', '.join(SETTABLE)}")
    value = typer.prompt(SETTABLE[name], hide_input=True).strip()
    if not value or len(value) > 4_096 or any(c.isspace() for c in value):
        raise typer.BadParameter("empty, too long, or contains whitespace")
    store().write(name, value, overwrite=True)
    console.print(f"[green]stored[/green] {name}")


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
    for name in OPTIONAL:
        if store().exists(name):
            console.print(f"[green]ok[/green]    {name}")
        else:
            console.print(f"[yellow]todo[/yellow]  {name}  (jarvis secrets set {name})")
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
        from jarvis.memory import store as mstore

        t = Table("memory type", "active", "pending", "superseded")
        c = mstore.counts(conn)
        for typ in ("episodic", "semantic", "goal", "procedural"):
            t.add_row(
                typ, *(str(c.get((typ, st), 0)) for st in ("active", "pending", "superseded"))
            )
        console.print(t)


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


# --------------------------------------------------------------------------- backfill
@backfill_app.command("gmail")
def backfill_gmail_cmd(
    days: Annotated[int, typer.Option(min=1, max=3_650)] = 180,
    limit: Annotated[int, typer.Option(min=1, max=100_000, help="Max messages")] = 20_000,
    rate: Annotated[float, typer.Option(min=0.5, max=40, help="Messages per second")] = 5.0,
) -> None:
    """Store mail from the last N days (resumable; old mail never reaches the hot path)."""
    from jarvis.db import engine
    from jarvis.google import gmail_service, load_credentials
    from jarvis.google.backfill import BackfillPaused, backfill_gmail

    s = get_settings()

    def _progress(st) -> None:  # type: ignore[no-untyped-def]
        console.print(
            f"listed {st.listed}  already {st.already}  inserted {st.inserted}  "
            f"skipped {st.skipped}",
            end="\r",
        )

    try:
        st = backfill_gmail(
            engine("app"),
            gmail_service(load_credentials()),
            days=days,
            limit=limit,
            max_body_chars=s.gmail_max_body_chars,
            per_second=rate,
            progress=_progress,
        )
    except BackfillPaused as exc:
        st = getattr(exc, "stats", None)
        done = f"inserted {st.inserted} this run. " if st else ""
        console.print(
            f"\n[yellow]Gmail is rate-limiting this account.[/yellow] {done}Progress is saved: "
            f"wait a few minutes, then run the same command (try --rate {max(rate / 2, 0.5):g})."
        )
        raise typer.Exit(2) from None
    console.print(
        f"\n[green]done[/green]: listed {st.listed}, inserted {st.inserted}, "
        f"already stored {st.already}, skipped (spam/draft/trash) {st.skipped}, "
        f"vanished {st.vanished}"
    )


# --------------------------------------------------------------------------- memory
def _short(text: str, n: int = 110) -> str:
    text = " ".join(text.split())
    return text if len(text) <= n else text[: n - 1] + "…"


@memory_app.command("extract")
def memory_extract(
    max_requests: Annotated[int | None, typer.Option(min=1, max=10_000)] = None,
    dry_run: Annotated[bool, typer.Option(help="Only show the estimate")] = False,
    yes: Annotated[bool, typer.Option("--yes", "-y", help="Skip the cost confirmation")] = False,
) -> None:
    """Send unprocessed events to Claude (Message Batches) to extract memories."""
    from jarvis.db import engine
    from jarvis.memory import llm, pipeline

    s = get_settings()
    eng = engine("app")
    plan = pipeline.plan_extraction(
        eng, s, max_requests=max_requests or s.extract_max_requests_per_run
    )
    e = plan.estimate
    console.print(
        f"events {e.events} in {e.requests} request(s) to {s.llm_model} (batch, 50% off)\n"
        f"estimated tokens: ~{e.input_tokens:,} in, ~{e.output_tokens:,} out "
        f"-> roughly ${e.usd:.2f} (rough estimate; actual usage is recorded per batch)"
    )
    if plan.remaining_events:
        console.print(
            f"[yellow]{plan.remaining_events} more events wait for later runs "
            f"(raise --max-requests to include them)[/yellow]"
        )
    if dry_run or not plan.chunks:
        return
    if not yes:
        typer.confirm("Submit this batch? It is billed to your Anthropic account", abort=True)
    batch_id = pipeline.submit_extraction(eng, s, llm.client(), plan)
    console.print(
        f"[green]submitted[/green] batch {batch_id}. Most finish within an hour; then run "
        f"`jarvis memory run` (the scheduler also does this every 15 minutes)."
    )


@memory_app.command("run")
def memory_run(
    followups: Annotated[
        bool, typer.Option(help="Submit adjudication batches for ambiguous merges")
    ] = True,
) -> None:
    """Apply finished batches, merge candidates into memory, adjudicate ambiguous ones."""
    from jarvis.db import engine
    from jarvis.memory import llm, pipeline

    rep = pipeline.step(engine("app"), get_settings(), llm.client(), submit_followups=followups)
    m = rep.merge
    console.print(
        f"applied batches {rep.applied_batches or '-'}; still running {rep.still_running}\n"
        f"merge: {m.inserted} new, {m.reinforced} reinforced, {m.review} need review"
        if m
        else ""
    )
    if rep.adjudication_batch:
        console.print(f"submitted adjudication batch {rep.adjudication_batch}")


@memory_app.command("batches")
def memory_batches(limit: int = 10) -> None:
    """Recent LLM batches with token usage (no content)."""
    from sqlalchemy import select

    from jarvis.db import engine, llm_batches

    t = Table("id", "kind", "status", "requests", "created", "results", "tokens in/out (cached)")
    with engine("app").connect() as conn:
        for r in conn.execute(select(llm_batches).order_by(llm_batches.c.id.desc()).limit(limit)):
            u = r.usage or {}
            tok = (
                f"{u.get('input_tokens', 0):,}/{u.get('output_tokens', 0):,} "
                f"({u.get('cache_read_input_tokens', 0):,})"
                if u
                else ""
            )
            t.add_row(
                str(r.id),
                r.kind,
                r.status,
                str(r.request_count),
                r.created_at.strftime("%Y-%m-%d %H:%M"),
                ", ".join(f"{k}={v}" for k, v in (r.result_counts or {}).items()),
                tok,
            )
    console.print(t)


@memory_app.command("ls")
def memory_ls(
    type_: Annotated[
        str | None, typer.Option("--type", help="episodic|semantic|goal|procedural")
    ] = None,
    status: Annotated[str, typer.Option(help="active|pending|superseded|all")] = "active",
    limit: Annotated[int, typer.Option(min=1, max=1_000)] = 50,
) -> None:
    """List memories, strongest first (decay applied)."""
    from sqlalchemy import select

    from jarvis.db import MEMORY_STATUSES, MEMORY_TYPES, engine, memories, utcnow
    from jarvis.memory.store import strength

    if type_ is not None and type_ not in MEMORY_TYPES:
        raise typer.BadParameter(f"type must be one of {', '.join(MEMORY_TYPES)}")
    if status != "all" and status not in MEMORY_STATUSES:
        raise typer.BadParameter("status must be active, pending, superseded or all")
    s = get_settings()
    stmt = select(memories)
    if type_:
        stmt = stmt.where(memories.c.type == type_)
    if status != "all":
        stmt = stmt.where(memories.c.status == status)
    now = utcnow()
    with engine("app").connect() as conn:
        rows = list(conn.execute(stmt.order_by(memories.c.last_confirmed_at.desc()).limit(limit)))
    rows.sort(
        key=lambda r: strength(r.last_confirmed_at, now, s.memory_half_life_days) * r.confidence,
        reverse=True,
    )
    t = Table("id", "type", "status", "conf", "strength", "last confirmed", "text")
    for r in rows:
        t.add_row(
            str(r.id),
            r.type,
            r.status,
            f"{r.confidence:.2f}",
            f"{strength(r.last_confirmed_at, now, s.memory_half_life_days):.2f}",
            r.last_confirmed_at.date().isoformat(),
            _short(r.text),
        )
    console.print(t)


@memory_app.command("show")
def memory_show(memory_id: int) -> None:
    """Show one memory and the records it came from (ids, dates, subjects)."""
    from sqlalchemy import select

    from jarvis.db import engine, raw_events
    from jarvis.memory import store as mstore

    with engine("app").connect() as conn:
        r = mstore.get(conn, memory_id)
        if r is None:
            raise typer.BadParameter("no such memory")
        console.print(f"[bold]#{r.id}[/bold] {r.type} / {r.status} / confidence {r.confidence:.2f}")
        console.print(r.text)
        console.print(
            f"about: {r.about or '-'}   evidence: {r.evidence_count}   "
            f"first seen {r.first_seen_at}   last confirmed {r.last_confirmed_at}"
            + (f"   superseded by #{r.superseded_by}" if r.superseded_by else "")
            + ("   (edited by you)" if r.user_edited else "")
        )
        src = conn.execute(
            select(
                raw_events.c.id, raw_events.c.source, raw_events.c.occurred_at, raw_events.c.payload
            )
            .where(raw_events.c.id.in_(list(r.source_event_ids) or [-1]))
            .order_by(raw_events.c.occurred_at)
        )
        t = Table("event", "source", "date", "subject / title")
        for e in src:
            title = (
                (e.payload.get("headers") or {}).get("subject") or e.payload.get("summary") or ""
            )
            t.add_row(
                str(e.id),
                e.source,
                str(e.occurred_at.date() if e.occurred_at else ""),
                _short(title, 80),
            )
        console.print(t)


@memory_app.command("search")
def memory_search(
    query: str,
    k: Annotated[int, typer.Option(min=1, max=100)] = 10,
    pending: Annotated[bool, typer.Option(help="Include unconfirmed rules")] = False,
) -> None:
    """Semantic search ranked by similarity x decay strength (computed locally)."""
    from jarvis.db import engine
    from jarvis.memory import store as mstore
    from jarvis.memory.embed import get_embedder

    if not query.strip() or len(query) > 2_000:
        raise typer.BadParameter("query must be 1-2000 characters")
    s = get_settings()
    q = get_embedder().query(query)
    with engine("app").connect() as conn:
        hits = mstore.search(
            conn, q, half_life_days=s.memory_half_life_days, k=k, include_pending=pending
        )
    t = Table("id", "type", "score", "sim", "strength", "text")
    for h in hits:
        t.add_row(
            str(h.id),
            h.type,
            f"{h.score:.3f}",
            f"{h.similarity:.3f}",
            f"{h.strength:.2f}",
            _short(h.text),
        )
    console.print(t)


@memory_app.command("add")
def memory_add(
    text: str,
    mem_type: Annotated[str, typer.Option("--type", help="episodic|semantic|goal|procedural")] = (
        "procedural"
    ),
) -> None:
    """Write a memory yourself, e.g. a standing rule the agent may act on without asking:
    jarvis memory add "Add open houses in Saratoga to my calendar"."""
    from jarvis.db import MEMORY_TYPES, engine, memories
    from jarvis.memory import store as mstore
    from jarvis.memory.embed import get_embedder

    if mem_type not in MEMORY_TYPES:
        raise typer.BadParameter(f"--type must be one of {', '.join(MEMORY_TYPES)}")
    text = " ".join(text.split())
    if not 3 <= len(text) <= 600:
        raise typer.BadParameter("text must be 3-600 characters")
    emb = get_embedder().passages([text])[0]
    with engine("app").begin() as conn:
        mid = mstore.insert_memory(
            conn,
            mem_type=mem_type,
            text=text,
            about="user",
            confidence=1.0,
            embedding=emb,
            source_event_ids=[],
            evidence_at=None,
            attrs={"origin": "user"},
            status="active",  # written by the user: confirmed by definition
        )
        conn.execute(memories.update().where(memories.c.id == mid).values(user_edited=True))
    console.print(f"[green]added[/green] #{mid} ({mem_type}, active)")


@memory_app.command("edit")
def memory_edit(memory_id: int, text: str) -> None:
    """Replace a memory's text (marks it confirmed by you; merges never overwrite it)."""
    from jarvis.db import engine
    from jarvis.memory import store as mstore
    from jarvis.memory.embed import get_embedder

    text = " ".join(text.split())
    if not 3 <= len(text) <= 600:
        raise typer.BadParameter("text must be 3-600 characters")
    emb = get_embedder().passages([text])[0]
    with engine("app").begin() as conn:
        if not mstore.edit(conn, memory_id, text, emb):
            raise typer.BadParameter("no active or pending memory with that id")
    console.print(f"[green]updated[/green] #{memory_id}")


@memory_app.command("confirm")
def memory_confirm(memory_id: int) -> None:
    """Confirm a memory (pending rules become active)."""
    from jarvis.db import engine
    from jarvis.memory import store as mstore

    with engine("app").begin() as conn:
        if not mstore.confirm(conn, memory_id):
            raise typer.BadParameter("no active or pending memory with that id")
    console.print(f"[green]confirmed[/green] #{memory_id}")


@memory_app.command("forget")
def memory_forget(
    memory_id: int,
    yes: Annotated[bool, typer.Option("--yes", "-y")] = False,
) -> None:
    """Permanently delete a memory, its older versions and staged copies."""
    from jarvis.db import engine
    from jarvis.memory import store as mstore

    if not yes:
        typer.confirm(f"Permanently delete memory #{memory_id}?", abort=True)
    with engine("app").begin() as conn:
        n = mstore.forget(conn, memory_id)
    if n == 0:
        raise typer.BadParameter("no such memory")
    console.print(f"[green]deleted[/green] {n} memor{'y' if n == 1 else 'ies'}")


@memory_app.command("reset")
def memory_reset(
    yes: Annotated[bool, typer.Option("--yes", "-y")] = False,
) -> None:
    """Delete ALL memories and start extraction over (raw events are kept)."""
    from jarvis.db import engine
    from jarvis.memory import llm, pipeline

    if not yes:
        typer.confirm(
            "Permanently delete every memory (including ones you edited or confirmed) and "
            "mark all events for re-extraction?",
            abort=True,
        )
    rep = pipeline.reset(engine("app"), llm.client())
    console.print(
        f"[green]reset[/green]: deleted {rep.memories} memories and {rep.candidates} "
        f"candidates, canceled {rep.canceled_batches} open batch(es), "
        f"{rep.events} events ready for `jarvis memory extract`"
    )


# --------------------------------------------------------------------------- agent
@agent_app.command("run")
def agent_run() -> None:
    """Consume newly ingested events and act on them (the hot path service)."""
    from jarvis.agent.service import run_agent

    asyncio.run(run_agent())


@agent_app.command("try")
def agent_try(
    raw_event_id: int,
    save: Annotated[
        bool, typer.Option(help="Store the run and its actions (approved ones then execute)")
    ] = False,
) -> None:
    """Run the hot path on one stored email, ignoring its age and the local filter.
    Calls Claude once (about a cent). Without --save nothing is stored or executed."""
    from jarvis.agent.service import try_event
    from jarvis.db import engine

    o = try_event(engine("app"), raw_event_id, dry_run=not save)
    gate = f"{o.gate_score:.3f}" if o.gate_score is not None else "-"
    console.print(
        f"status {o.status}; filter score {gate} (threshold "
        f"{get_settings().agent_gate_similarity}); {o.actions} action(s), "
        f"{o.approved} auto-approved\n{o.reason or ''}"
    )
    if o.summary:
        console.print(f"why: {o.summary}")
    if o.usage:
        console.print(f"tokens: {o.usage['input_tokens']:,} in, {o.usage['output_tokens']:,} out")
    if save and o.approved:
        console.print(
            "approved actions run when `jarvis agent run` is up, or now via "
            "`jarvis actions execute`"
        )


@agent_app.command("runs")
def agent_runs_cmd(limit: int = 20) -> None:
    """Recent agent runs (scores and outcomes; no content)."""
    from sqlalchemy import select

    from jarvis.db import agent_runs, engine

    t = Table("id", "raw event", "status", "reason", "filter score", "when")
    with engine("app").connect() as conn:
        for r in conn.execute(select(agent_runs).order_by(agent_runs.c.id.desc()).limit(limit)):
            t.add_row(
                str(r.id),
                str(r.raw_event_id),
                r.status,
                r.reason or "",
                f"{r.gate_score:.3f}" if r.gate_score is not None else "",
                r.created_at.strftime("%Y-%m-%d %H:%M"),
            )
    console.print(t)


def _embed_passage():  # type: ignore[no-untyped-def]
    from jarvis.memory.embed import get_embedder

    emb = get_embedder()
    return lambda text: emb.passages([text])[0]


@actions_app.command("ls")
def actions_ls(
    status: Annotated[str | None, typer.Option(help="e.g. proposed, done")] = None,
    limit: int = 30,
) -> None:
    """Actions, newest first."""
    from sqlalchemy import select

    from jarvis.db import agent_actions, engine

    t = Table("id", "status", "when", "title", "conf", "notes")
    q = select(agent_actions).order_by(agent_actions.c.id.desc()).limit(limit)
    if status:
        q = q.where(agent_actions.c.status == status)
    with engine("app").connect() as conn:
        for r in conn.execute(q):
            t.add_row(
                str(r.id),
                r.status,
                str(r.params.get("start", ""))[:16].replace("T", " "),
                _short(str(r.params.get("title", "")), 60),
                f"{r.confidence:.2f}",
                ", ".join(r.policy_notes),
            )
    console.print(t)


@actions_app.command("show")
def actions_show(action_id: int) -> None:
    from sqlalchemy import select

    from jarvis.db import agent_actions, engine

    with engine("app").connect() as conn:
        r = conn.execute(select(agent_actions).where(agent_actions.c.id == action_id)).one_or_none()
    if r is None:
        raise typer.BadParameter("no such action")
    p = r.params
    console.print(
        f"#{r.id} [bold]{r.status}[/bold] ({', '.join(r.policy_notes)})\n"
        f"title:     {p.get('title')}\nstart:     {p.get('start')}\nend:       {p.get('end')}\n"
        f"location:  {p.get('location') or '-'}\nnotes:     {p.get('notes') or '-'}\n"
        f"reminders: {p.get('reminders')} min before\nconfidence {r.confidence:.2f}; rule "
        f"{r.rule_memory_id or '-'}; memories {list(r.memory_ids)}; from raw event "
        f"{r.raw_event_id}\nwhy:       {r.reasoning or '-'}"
    )


@actions_app.command("approve")
def actions_approve(action_id: int) -> None:
    """Approve a proposed action and add it to the calendar now."""
    from jarvis.agent import actions as acts
    from jarvis.db import engine
    from jarvis.google import calendar_service, load_credentials

    eng = engine("app")
    with eng.begin() as conn:
        if not acts.approve(conn, action_id, _embed_passage()):
            raise typer.BadParameter("no proposed action with that id")
    status = acts.execute_one(
        eng, action_id, calendar_service(load_credentials()), get_settings().gcal_calendar_id
    )
    console.print(f"[green]approved[/green] #{action_id}: {status}")


@actions_app.command("reject")
def actions_reject(
    action_id: int,
    reason: Annotated[str | None, typer.Option(help="Why; remembered for next time")] = None,
) -> None:
    """Reject a proposed action (remembered, so similar ones are less likely)."""
    from jarvis.agent import actions as acts
    from jarvis.db import engine

    if reason is not None and len(reason) > 300:
        raise typer.BadParameter("reason: at most 300 characters")
    with engine("app").begin() as conn:
        if not acts.reject(conn, action_id, _embed_passage(), reason):
            raise typer.BadParameter("no proposed action with that id")
    console.print(f"[yellow]rejected[/yellow] #{action_id}")


@actions_app.command("execute")
def actions_execute() -> None:
    """Execute approved actions now (the agent also does this after each event)."""
    from jarvis.agent import actions as acts
    from jarvis.db import engine
    from jarvis.google import calendar_service, load_credentials

    creds = load_credentials()
    n = acts.execute_approved(
        engine("app"), lambda: calendar_service(creds), get_settings().gcal_calendar_id
    )
    console.print(f"executed {n}")


if __name__ == "__main__":
    app()
