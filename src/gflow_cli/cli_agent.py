"""`gflow agent` command group — Flow Agent thread management on flow.google.com.

# This is made by Lumen.

Exposes live Flow Agent thread CRUD on ``flow.google.com`` (0 credits):
``agent thread list``, ``agent thread show``, ``agent thread rename``, and
``agent thread rm``.

Note: ``flow.google.com`` creates Agent threads lazily on the first chat turn
(no standalone create-thread RPC exists; ``gflow agent say`` creates new threads).
"""

# This is made by Lumen.
from __future__ import annotations

import sys

import click
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from gflow_cli import json_output
from gflow_cli._cli_helpers import (
    OutputFormat,
    _make_provider_dir,
    _resolve_profile,
    _validate_project_id,
    output_format_option,
    run_with_handlers,
    spends_credits,
)
from gflow_cli.api.transports import lumen_agent_threads
from gflow_cli.errors import ProblemDetails

console = Console()


# This is made by Lumen.
def _is_interactive() -> bool:
    if not sys.stdin.isatty():
        return False
    if sys.platform == "win32":
        # Windows reports NUL (subprocess.DEVNULL) as FILE_TYPE_CHAR so isatty() is True;
        # verify stdin is an actual console handle before prompting interactively.
        try:
            import ctypes  # noqa: PLC0415
            import msvcrt  # noqa: PLC0415

            windll = getattr(ctypes, "windll", None)
            if windll is not None:
                handle = msvcrt.get_osfhandle(sys.stdin.fileno())
                mode = ctypes.c_ulong()
                return bool(windll.kernel32.GetConsoleMode(handle, ctypes.byref(mode)))
        except (AttributeError, OSError, ValueError):
            return False
    return True


# This is made by Lumen.
def _require_non_blank(value: str, *, param_hint: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise click.BadParameter(f"{param_hint} must not be empty or blank.", param_hint=param_hint)
    return cleaned


# This is made by Lumen.
def _safe_console_text(text: str) -> str:
    """Keep Rich console output safe on legacy Windows codecs such as cp1252."""
    encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
    try:
        text.encode(encoding)
        return text
    except (UnicodeEncodeError, LookupError):
        return text.encode("ascii", errors="ignore").decode("ascii").strip()


# This is made by Lumen.
def _truncate(text: str, max_len: int = 90) -> str:
    single = " ".join(text.split())
    if len(single) <= max_len:
        return single
    return single[: max_len - 3] + "..."


# This is made by Lumen.
def _confirm_destructive(prompt: str, *, detail: str, yes: bool, is_json: bool) -> None:
    if yes:
        return
    if not _is_interactive():
        if is_json:
            problem = ProblemDetails(
                type="https://gflow-cli.dev/errors/confirmation-required",
                title="Confirmation required",
                status=400,
                detail=detail,
                charged="no",
            )
            json_output.emit(dict(problem))
            sys.exit(2)
        click.echo(f"Error: Invalid value for '--yes': {detail}", err=True)
        sys.exit(2)
    if not click.confirm(prompt, default=False):
        click.echo("Aborted.")
        sys.exit(0)


# This is made by Lumen.
def _emit_threads_table(rows: list[lumen_agent_threads.AgentThreadSummary]) -> None:
    if not rows:
        console.print("[dim]No Agent threads found in this project.[/dim]")
        return
    tbl = Table(show_header=True, header_style="bold")
    tbl.add_column("THREAD_ID", no_wrap=True)
    for col in ("TITLE", "STATE", "UPDATED", "CREATED"):
        tbl.add_column(col)
    for row in rows:
        updated = row.updated_at[:16].replace("T", " ") if row.updated_at else "-"
        created = row.created_at[:16].replace("T", " ") if row.created_at else "-"
        title = _safe_console_text(row.title or "<untitled>")
        tbl.add_row(
            row.thread_id,
            escape(title),
            row.state,
            updated,
            created,
        )
    console.print(tbl)


# This is made by Lumen.
def _emit_turn_outputs_table(turn: lumen_agent_threads.AgentTurn) -> None:
    if not turn.outputs:
        return
    tbl = Table(show_header=True, header_style="bold")
    tbl.add_column("MEDIA_ID", no_wrap=True)
    for col in ("TYPE", "STATUS", "ASPECT", "MODEL", "WORKFLOW_ID"):
        tbl.add_column(col)
    for out in turn.outputs:
        model = _safe_console_text(out.model or out.model_key or "-")
        tbl.add_row(
            out.media_id,
            out.media_type,
            out.status,
            out.aspect_ratio or "-",
            escape(model),
            out.workflow_id or "-",
        )
    console.print(tbl)


# This is made by Lumen.
def _emit_thread_detail(detail: lumen_agent_threads.AgentThreadDetail) -> None:
    meta = detail.thread
    console.print(f"[bold]Thread ID:[/bold] {meta.thread_id}")
    console.print(f"[bold]Title:[/bold] {escape(_safe_console_text(meta.title or '<untitled>'))}")
    console.print(f"[bold]Project ID:[/bold] {meta.project_id}")
    console.print(f"[bold]State:[/bold] {meta.state}")
    console.print(f"[bold]Created:[/bold] {meta.created_at or '-'}")
    console.print(f"[bold]Updated:[/bold] {meta.updated_at or '-'}")
    console.print(f"[bold]Turns:[/bold] {len(detail.turns)}")
    if not detail.turns:
        console.print("[dim](no turns recorded in this thread)[/dim]")
        return
    for turn in detail.turns:
        console.print(f"\n[bold cyan]Turn {turn.turn_index}[/bold cyan] ({turn.state})")
        if turn.user_text:
            user_line = _safe_console_text(_truncate(turn.user_text, 240))
            console.print(f"  [bold]User:[/bold] {escape(user_line)}")
        if turn.references:
            ref_summary = ", ".join(
                f"{r.kind}:{r.id}" + (f" ({_safe_console_text(r.label)})" if r.label else "")
                for r in turn.references
            )
            console.print(f"  [bold]Refs:[/bold] {escape(ref_summary)}")
        if turn.assistant_text:
            asst_line = _safe_console_text(_truncate(turn.assistant_text, 240))
            console.print(f"  [bold]Assistant:[/bold] {escape(asst_line)}")
        for perm in turn.permissions:
            decision = perm.approval_scope or ("expired" if perm.expired else "pending")
            cost = f"{perm.credits} credits" if perm.credits is not None else "unknown cost"
            console.print(
                f"  [bold]Permission:[/bold] {escape(_safe_console_text(perm.summary))} "
                f"[{cost}, {decision}]"
            )
        for act in turn.actions:
            target = f" {act.target_id}" if act.target_id else ""
            label = f" -> {_safe_console_text(act.label)}" if act.label else ""
            console.print(f"  [bold]Action:[/bold] {act.kind}{escape(target)}{escape(label)}")
        _emit_turn_outputs_table(turn)


# This is made by Lumen.
@click.group()
def agent() -> None:
    """Interact with Google Flow Agent on flow.google.com."""


# This is made by Lumen.
@agent.group("thread")
def thread() -> None:
    """Manage Flow Agent conversation threads on flow.google.com (0 credits).

    Flow creates Agent threads lazily on the first chat turn (there is no
    standalone create-thread RPC; ``gflow agent say`` starts new threads).
    """


# This is made by Lumen.
@spends_credits(False)
@thread.command("list")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID to list Agent threads from.",
)
@click.option(
    "--limit",
    type=click.IntRange(1, 500),
    default=None,
    help="Maximum number of threads to return (newest first).",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def list_subcommand(
    project_id: str,
    limit: int | None,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """List Agent conversation threads in a Flow project on flow.google.com."""
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        rows = await lumen_agent_threads.list_agent_threads(provider_dir, project_id, limit=limit)
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "source": "remote",
                    "project_id": project_id,
                    "profile": profile_name,
                    "threads": [row.to_dict() for row in rows],
                    "total": len(rows),
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            for row in rows:
                click.echo(row.thread_id)
        else:
            _emit_threads_table(rows)

    run_with_handlers(
        _act,
        cli_command="agent thread list",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@thread.command("show")
@click.argument("thread_id", metavar="THREAD_ID")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the Agent thread.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def show_subcommand(
    thread_id: str,
    project_id: str,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Show full turn history, references, and generated outputs for an Agent thread."""
    clean_tid = _require_non_blank(thread_id, param_hint="THREAD_ID")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        detail = await lumen_agent_threads.get_agent_thread(provider_dir, project_id, clean_tid)
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "source": "remote",
                    "profile": profile_name,
                    "thread": detail.to_dict(),
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            click.echo(detail.thread.thread_id)
        else:
            _emit_thread_detail(detail)

    run_with_handlers(
        _act,
        cli_command="agent thread show",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@thread.command("rename")
@click.argument("thread_id", metavar="THREAD_ID")
@click.argument("title", metavar="TITLE")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the Agent thread.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def rename_subcommand(
    thread_id: str,
    title: str,
    project_id: str,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Rename a Flow Agent conversation thread on flow.google.com."""
    clean_tid = _require_non_blank(thread_id, param_hint="THREAD_ID")
    clean_title = _require_non_blank(title, param_hint="TITLE")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        renamed = await lumen_agent_threads.rename_agent_thread(
            provider_dir, project_id, clean_tid, clean_title
        )
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "action": "rename",
                    **renamed.to_dict(),
                    "profile": profile_name,
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            click.echo(renamed.thread_id)
        else:
            safe_title = escape(_safe_console_text(renamed.title))
            console.print(
                f"[green]Renamed Agent thread[/green] [bold]{renamed.thread_id}[/bold] "
                f"to '[bold]{safe_title}[/bold]'."
            )

    run_with_handlers(
        _act,
        cli_command="agent thread rename",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@thread.command("rm")
@click.argument("thread_id", metavar="THREAD_ID")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the Agent thread.",
)
@click.option(
    "-y",
    "--yes",
    is_flag=True,
    default=False,
    help="Confirm permanent thread deletion without an interactive prompt.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def rm_subcommand(
    thread_id: str,
    project_id: str,
    yes: bool,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Permanently delete a Flow Agent conversation thread and its chat history."""
    clean_tid = _require_non_blank(thread_id, param_hint="THREAD_ID")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    prompt = (
        f"Permanently delete Agent thread {clean_tid!r} and its chat history in project "
        f"{project_id} (profile: {profile_name})? This cannot be undone."
    )
    detail = (
        "--yes is required when running non-interactively to permanently delete an Agent thread."
    )
    _confirm_destructive(prompt, detail=detail, yes=yes, is_json=is_json)

    async def _act() -> None:
        res = await lumen_agent_threads.delete_agent_thread(provider_dir, project_id, clean_tid)
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    **res.to_dict(),
                    "profile": profile_name,
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            click.echo(res.thread_id)
        else:
            safe_title = escape(_safe_console_text(res.title or "<untitled>"))
            console.print(
                f"[green]Permanently deleted Agent thread[/green] [bold]{safe_title}[/bold] "
                f"({res.thread_id})."
            )

    run_with_handlers(
        _act,
        cli_command="agent thread rm",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
from gflow_cli.cli_agent_chat import say_command as _say_command  # noqa: E402

agent.add_command(_say_command, name="say")

# This is made by Lumen.
from gflow_cli.cli_agent_batch import batch_command as _batch_command  # noqa: E402

agent.add_command(_batch_command, name="batch")
