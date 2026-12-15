"""`gflow agent say` CLI command — live Flow Agent chat turn on flow.google.com.

# This is made by Lumen.

Registered on the ``agent`` Click group via a minimal hook in :mod:`gflow_cli.cli_agent`.
Supports structured ``{ref}``/``{refN}`` media mentions, ``--character`` / ``@Character``
mentions, thread continuation (``--thread``), collection context (``--collection``),
before/after ``Zzl0ze`` workspace diffing, optional ``--download <dir>``, and strict
fail-closed credit-spend confirmation (``--approve-spend`` + ``--max-credits``).
"""

# This is made by Lumen.
from __future__ import annotations

import sys
from pathlib import Path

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
    refuse_image_prompts,
    run_with_handlers,
    spends_credits,
)
from gflow_cli.api.transports import lumen_agent_chat
from gflow_cli.errors import ProblemDetails

console = Console()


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
def _reject_usage(detail: str, *, is_json: bool) -> None:
    if is_json:
        problem = ProblemDetails(
            type="https://gflow-cli.dev/errors/invalid-arguments",
            title="Invalid arguments",
            status=400,
            detail=detail,
            charged="no",
            next_action="fix_input",
        )
        json_output.emit(dict(problem))
        sys.exit(2)
    click.echo(f"Error: {detail}", err=True)
    sys.exit(2)


# This is made by Lumen.
def _emit_outputs_table(result: lumen_agent_chat.AgentSayResult) -> None:
    if not result.outputs:
        return
    tbl = Table(show_header=True, header_style="bold")
    tbl.add_column("MEDIA_ID", no_wrap=True)
    for col in ("TYPE", "STATUS", "ASPECT", "MODEL", "WORKFLOW_ID"):
        tbl.add_column(col)
    for out in result.outputs:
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
def _emit_workspace_diff(diff: lumen_agent_chat.WorkspaceDiff) -> None:
    if not diff.has_changes:
        return
    console.print("\n[bold]Workspace Changes:[/bold]")
    for item in diff.added_media:
        title = _safe_console_text(item.title or "<untitled>")
        console.print(f"  + media {item.media_id} ({item.media_type}: {escape(title)})")
    for item in diff.removed_media:
        title = _safe_console_text(item.title or "<untitled>")
        console.print(f"  - media {item.media_id} ({item.media_type}: {escape(title)})")
    for ren in diff.renamed_media:
        old_t = _safe_console_text(ren.old_title or "<untitled>")
        new_t = _safe_console_text(ren.new_title or "<untitled>")
        console.print(f"  ~ rename media {ren.media_id}: {escape(old_t)} -> {escape(new_t)}")
    for col in diff.added_collections:
        console.print(
            f"  + collection {col.collection_id} ({escape(_safe_console_text(col.name))})"
        )
    for col in diff.removed_collections:
        console.print(
            f"  - collection {col.collection_id} ({escape(_safe_console_text(col.name))})"
        )
    for cren in diff.renamed_collections:
        old_n = _safe_console_text(cren.old_name)
        new_n = _safe_console_text(cren.new_name)
        console.print(
            f"  ~ rename collection {cren.collection_id}: {escape(old_n)} -> {escape(new_n)}"
        )
    for chg in diff.membership_changes:
        before_c = ", ".join(chg.old_collection_names or chg.old_collection_ids) or "root"
        after_c = ", ".join(chg.new_collection_names or chg.new_collection_ids) or "root"
        console.print(
            f"  ~ move media {chg.media_id}: "
            f"{escape(_safe_console_text(before_c))} -> {escape(_safe_console_text(after_c))}"
        )


# This is made by Lumen.
def _emit_permissions(result: lumen_agent_chat.AgentSayResult) -> None:
    if not result.pending_permissions:
        return
    console.print("\n[bold yellow]Permission Gate Refused (0 credits spent):[/bold yellow]")
    for perm in result.pending_permissions:
        cost = f"{perm.credits} credits" if perm.credits is not None else "unknown credits"
        summary = _safe_console_text(perm.summary or perm.permission_id)
        console.print(f"  [yellow]- {escape(summary)} [{cost}] (id: {perm.permission_id})[/yellow]")
    console.print(
        "[dim]Re-run with --approve-spend --max-credits <N> to explicitly approve spend.[/dim]"
    )


# This is made by Lumen.
def _emit_say_table(result: lumen_agent_chat.AgentSayResult) -> None:
    console.print(f"[bold]Thread ID:[/bold] {result.thread_id}")
    if result.turn_id:
        console.print(f"[bold]Turn ID:[/bold] {result.turn_id}")
    console.print(f"[bold]Status:[/bold] {result.status} ({result.turn_state})")
    if result.credits_approved > 0:
        console.print(f"[bold]Credits Approved:[/bold] {result.credits_approved}")
    if result.assistant_text:
        safe_reply = escape(_safe_console_text(result.assistant_text))
        console.print(f"\n[bold cyan]Assistant:[/bold cyan]\n{safe_reply}")
    _emit_permissions(result)
    if result.actions:
        console.print("\n[bold]Actions:[/bold]")
        for act in result.actions:
            target = f" {act.target_id}" if act.target_id else ""
            label = f" -> {_safe_console_text(act.label)}" if act.label else ""
            console.print(f"  - {act.kind}{escape(target)}{escape(label)}")
    _emit_outputs_table(result)
    _emit_workspace_diff(result.workspace_diff)
    if result.downloaded_paths:
        console.print("\n[bold]Downloaded:[/bold]")
        for path in result.downloaded_paths:
            console.print(f"  - {escape(_safe_console_text(str(path)))}")


# This is made by Lumen.
@spends_credits(True)
@click.command("say")
@click.argument("prompt", metavar="PROMPT", callback=refuse_image_prompts)
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID to run the Agent turn in.",
)
@click.option(
    "--thread",
    "thread_id",
    default=None,
    help="Continue an existing Agent thread ID in this project.",
)
@click.option(
    "--ref",
    "refs",
    multiple=True,
    help=(
        "Reference image (local file path or project media/workflow UUID). "
        "Repeatable; use {ref} or {ref1}, {ref2}, ... in PROMPT."
    ),
)
@click.option(
    "--character",
    "characters",
    multiple=True,
    help=(
        "Project character name or entity UUID to attach/mention. "
        "Repeatable; @CharacterName in PROMPT also resolves automatically."
    ),
)
@click.option(
    "--collection",
    "collection_ref",
    default=None,
    help="Optional collection ID or display name for turn context.",
)
@click.option(
    "--approve-spend",
    is_flag=True,
    default=False,
    help="Explicitly allow approving paid credit gates up to --max-credits (default: refuse all).",
)
@click.option(
    "--max-credits",
    type=int,
    default=0,
    show_default=True,
    help=(
        "Maximum cumulative credits allowed when --approve-spend is set "
        "(must be > 0 with --approve-spend)."
    ),
)
@click.option(
    "--download",
    "download_dir",
    type=click.Path(file_okay=False, dir_okay=True, path_type=Path),
    default=None,
    help="Optional directory to download newly generated turn outputs into.",
)
@click.option(
    "--timeout",
    "timeout_s",
    type=click.IntRange(10, 900),
    default=180,
    show_default=True,
    help="Maximum seconds to wait for the Agent turn to complete (10..900).",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def say_command(
    prompt: str,
    project_id: str,
    thread_id: str | None,
    refs: tuple[str, ...],
    characters: tuple[str, ...],
    collection_ref: str | None,
    approve_spend: bool,
    max_credits: int,
    download_dir: Path | None,
    timeout_s: int,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Send a chat turn to Flow Agent on flow.google.com."""
    is_json = as_json or output_format == OutputFormat.JSON.value
    cleaned_prompt = prompt.strip()
    if not cleaned_prompt:
        _reject_usage("PROMPT must not be empty or blank.", is_json=is_json)
    if thread_id is not None and not thread_id.strip():
        _reject_usage("--thread must not be empty or blank.", is_json=is_json)
    try:
        lumen_agent_chat.validate_spend_options(
            approve_spend=approve_spend,
            max_credits=max_credits,
        )
    except ValueError as exc:
        _reject_usage(str(exc), is_json=is_json)

    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)
    request = lumen_agent_chat.AgentSayRequest(
        prompt=prompt,
        project_id=project_id,
        thread_id=thread_id.strip() if thread_id else None,
        refs=refs,
        characters=characters,
        collection_id=collection_ref.strip() if collection_ref else None,
        approve_spend=approve_spend,
        max_credits=max_credits,
        download_dir=download_dir,
        timeout_s=float(timeout_s),
    )

    async def _act() -> None:
        result = await lumen_agent_chat.say_agent(provider_dir, request)
        if is_json:
            json_output.emit(
                {
                    **result.to_dict(),
                    "profile": profile_name,
                    "charged": "yes" if result.credits_approved > 0 else "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            click.echo(result.thread_id)
        else:
            _emit_say_table(result)

    run_with_handlers(
        _act,
        cli_command="agent say",
        as_json=is_json,
        output_format=output_format,
    )
