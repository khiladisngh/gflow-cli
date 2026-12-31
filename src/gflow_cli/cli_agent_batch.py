"""`gflow agent batch` CLI command — multi-image Flow Agent batch workflows on flow.google.com.

# This is made by Lumen.

Registered on the ``agent`` Click group via a minimal hook in :mod:`gflow_cli.cli_agent`.
Supports JSON/TOML manifests or repeatable ``--prompt`` inputs, ``auto|single-turn|per-item``
execution modes, deterministic prompt-matched output downloads, automated rename / collection
organization / optional unmatched trash, atomic ``--report`` export, and fail-closed credit
guarding (``--approve-spend`` + ``--max-credits``).
"""

# This is made by Lumen.
from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

import click
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from gflow_cli import _cli_lumen_helpers, json_output
from gflow_cli._cli_helpers import (
    OutputFormat,
    _make_provider_dir,
    _resolve_profile,
    _validate_project_id,
    output_format_option,
    run_with_handlers,
    spends_credits,
)
from gflow_cli.api.transports import lumen_agent_batch, lumen_agent_chat
from gflow_cli.errors import GFlowError, TransportTimeoutError

console = Console()

_safe_console_text = _cli_lumen_helpers.safe_console_text
_reject_usage = _cli_lumen_helpers.reject_usage


# This is made by Lumen.
def _write_report_atomic(report_path: Path, payload: dict[str, Any]) -> None:
    target = report_path.expanduser()
    target.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
    except OSError:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


# This is made by Lumen.
def _emit_batch_items_table(result: lumen_agent_batch.AgentBatchResult) -> None:
    tbl = Table(show_header=True, header_style="bold")
    tbl.add_column("ITEM_ID", no_wrap=True)
    tbl.add_column("STATUS", no_wrap=True)
    tbl.add_column("MEDIA_ID", no_wrap=True)
    for col in ("MATCH", "SCORE", "OUTPUT"):
        tbl.add_column(col)
    for item in result.items:
        detail_parts: list[str] = []
        if item.downloaded_path:
            detail_parts.append(item.downloaded_path.name)
        if item.renamed_title:
            detail_parts.append(f"title={item.renamed_title}")
        if item.collection_name:
            detail_parts.append(f"col={item.collection_name}")
        if item.error:
            detail_parts.append(item.error)
        output_col = _safe_console_text("; ".join(detail_parts) or "-")
        tbl.add_row(
            escape(_safe_console_text(item.item_id)),
            item.status,
            item.media_id or "-",
            item.match_method or "-",
            f"{item.match_score:.2f}" if item.media_id else "-",
            escape(output_col),
        )
    console.print(tbl)


# This is made by Lumen.
def _emit_batch_table(
    result: lumen_agent_batch.AgentBatchResult,
    *,
    report_path: Path | None,
) -> None:
    s = result.summary
    console.print(f"[bold]Status:[/bold] {result.status} (mode: {result.mode_used})")
    if result.thread_id:
        console.print(f"[bold]Thread ID:[/bold] {result.thread_id}")
    console.print(
        f"[bold]Summary:[/bold] {s.matched}/{s.total} matched"
        + (f", {s.downloaded} downloaded" if s.downloaded else "")
        + (f", {s.renamed} renamed" if s.renamed else "")
        + (f", {s.organized} organized" if s.organized else "")
        + (f", {s.unmatched_outputs} extra unmatched" if s.unmatched_outputs else "")
        + (f", {s.trashed_unmatched} trashed" if s.trashed_unmatched else "")
    )
    if result.credits_approved > 0:
        console.print(f"[bold]Credits Approved:[/bold] {result.credits_approved}")
    _emit_batch_items_table(result)
    if result.pending_permissions:
        console.print("\n[bold yellow]Permission Gate Refused (0 credits spent):[/bold yellow]")
        for perm in result.pending_permissions:
            cost = f"{perm.credits} credits" if perm.credits is not None else "unknown credits"
            summary = _safe_console_text(perm.summary or perm.permission_id)
            console.print(
                f"  [yellow]- {escape(summary)} [{cost}] (id: {perm.permission_id})[/yellow]"
            )
    if report_path is not None:
        console.print(f"[bold]Report:[/bold] {escape(_safe_console_text(str(report_path)))}")


# This is made by Lumen.
def _load_validated_inputs(
    *,
    manifest_file: Path | None,
    prompts: tuple[str, ...],
    mode: str,
    separate_threads: bool,
    refs: tuple[str, ...],
    characters: tuple[str, ...],
    thread_id: str | None,
    approve_spend: bool,
    max_credits: int,
    pool_refs: bool = False,
    chunk_size: int = lumen_agent_batch.DEFAULT_CHUNK_SIZE,
    is_json: bool,
) -> tuple[tuple[lumen_agent_batch.AgentBatchItem, ...], lumen_agent_batch.AgentBatchMode]:
    if (manifest_file is not None) == bool(prompts):
        _reject_usage(
            "Provide either --file <manifest.json|toml> or --prompt <text>, not both.",
            is_json=is_json,
        )
    if thread_id is not None and not thread_id.strip():
        _reject_usage("--thread must not be empty or blank.", is_json=is_json)
    mode_norm: lumen_agent_batch.AgentBatchMode = mode.lower()  # type: ignore[assignment]
    try:
        lumen_agent_chat.validate_spend_options(
            approve_spend=approve_spend,
            max_credits=max_credits,
        )
        items = (
            lumen_agent_batch.load_batch_manifest(manifest_file)
            if manifest_file is not None
            else lumen_agent_batch.build_items_from_prompts(prompts)
        )
        lumen_agent_batch.resolve_batch_mode(
            items,
            mode=mode_norm,
            separate_threads=separate_threads,
            shared_refs=refs,
            shared_characters=characters,
            pool_refs=pool_refs,
            chunk_size=chunk_size,
        )
    except ValueError as exc:
        _reject_usage(str(exc), is_json=is_json)
    return items, mode_norm


# This is made by Lumen.
@spends_credits(True)
@click.command("batch")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID to run the Agent batch in.",
)
@click.option(
    "--file",
    "manifest_file",
    type=click.Path(exists=True, dir_okay=False, readable=True, path_type=Path),
    default=None,
    help="JSON or TOML batch manifest file (mutually exclusive with --prompt).",
)
@click.option(
    "--prompt",
    "prompts",
    multiple=True,
    help="Repeatable image prompt (mutually exclusive with --file).",
)
@click.option(
    "--mode",
    type=click.Choice(["auto", "single-turn", "per-item"], case_sensitive=False),
    default="auto",
    show_default=True,
    help="Batch execution strategy (auto selects single-turn for uniform bindings).",
)
@click.option(
    "--chunk-size",
    type=click.IntRange(1, lumen_agent_batch.MAX_CHUNK_SIZE),
    default=4,
    show_default=True,
    help=f"Items per turn in single-turn mode (1..{lumen_agent_batch.MAX_CHUNK_SIZE}).",
)
@click.option(
    "--pool-refs",
    is_flag=True,
    default=False,
    help=(
        f"Pool differing per-item refs per turn (up to "
        f"{lumen_agent_batch.MAX_TURN_REFS} unique refs) and bind inline {{refN}} chips."
    ),
)
@click.option(
    "--recover-stragglers/--no-recover-stragglers",
    default=True,
    show_default=True,
    help=(
        "Re-query remote Agent thread (mrlkwd) when WebChannel closes "
        "before all async outputs finish."
    ),
)
@click.option(
    "--thread",
    "thread_id",
    default=None,
    help="Continue an existing Agent thread ID in this project.",
)
@click.option(
    "--separate-threads",
    is_flag=True,
    default=False,
    help="Start a fresh Agent thread per item in per-item mode.",
)
@click.option(
    "--model",
    "default_model",
    default=lumen_agent_batch.DEFAULT_BATCH_MODEL,
    show_default=True,
    help="Default Flow image model for items without an explicit model.",
)
@click.option(
    "--aspect",
    "default_aspect",
    default=None,
    help="Default aspect ratio (e.g. 16:9, 9:16, 1:1, 4:3, 3:4).",
)
@click.option(
    "--ref",
    "refs",
    multiple=True,
    help="Shared reference image (local file path or project media/workflow UUID). Repeatable.",
)
@click.option(
    "--character",
    "characters",
    multiple=True,
    help="Shared project character name or entity UUID. Repeatable.",
)
@click.option(
    "--out",
    "out_dir",
    type=click.Path(file_okay=False, dir_okay=True, path_type=Path),
    default=None,
    help="Directory to download prompt-matched outputs into.",
)
@click.option(
    "--rename-outputs",
    is_flag=True,
    default=False,
    help="Rename each matched Flow workflow to its item name (or item id).",
)
@click.option(
    "--collection",
    "collection",
    default=None,
    help="Collection ID or display name to organize matched outputs into (created if absent).",
)
@click.option(
    "--trash-unmatched",
    is_flag=True,
    default=False,
    help="Move extra unmatched image outputs generated during the batch to Flow Trash.",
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
    help="Maximum cumulative credits allowed when --approve-spend is set.",
)
@click.option(
    "--timeout",
    "timeout_s",
    type=click.IntRange(10, 900),
    default=240,
    show_default=True,
    help="Per-turn timeout in seconds (10..900).",
)
@click.option(
    "--report",
    "report_path",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Optional path to write a JSON batch report atomically.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def batch_command(
    project_id: str,
    manifest_file: Path | None,
    prompts: tuple[str, ...],
    mode: str,
    chunk_size: int,
    pool_refs: bool,
    recover_stragglers: bool,
    thread_id: str | None,
    separate_threads: bool,
    default_model: str,
    default_aspect: str | None,
    refs: tuple[str, ...],
    characters: tuple[str, ...],
    out_dir: Path | None,
    rename_outputs: bool,
    collection: str | None,
    trash_unmatched: bool,
    approve_spend: bool,
    max_credits: int,
    timeout_s: int,
    report_path: Path | None,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Run a multi-image Flow Agent batch workflow with matching and housekeeping."""
    is_json = as_json or output_format == OutputFormat.JSON.value
    items, mode_norm = _load_validated_inputs(
        manifest_file=manifest_file,
        prompts=prompts,
        mode=mode,
        separate_threads=separate_threads,
        refs=refs,
        characters=characters,
        thread_id=thread_id,
        approve_spend=approve_spend,
        max_credits=max_credits,
        pool_refs=pool_refs,
        chunk_size=chunk_size,
        is_json=is_json,
    )
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)
    request = lumen_agent_batch.AgentBatchRequest(
        project_id=project_id,
        items=items,
        mode=mode_norm,
        chunk_size=chunk_size,
        thread_id=thread_id.strip() if thread_id else None,
        separate_threads=separate_threads,
        default_model=default_model.strip() or lumen_agent_batch.DEFAULT_BATCH_MODEL,
        default_aspect=default_aspect.strip() if default_aspect else None,
        refs=refs,
        characters=characters,
        out_dir=out_dir,
        rename_outputs=rename_outputs,
        collection=collection.strip() if collection else None,
        trash_unmatched=trash_unmatched,
        approve_spend=approve_spend,
        max_credits=max_credits,
        timeout_s=float(timeout_s),
        profile_name=profile_name,
        pool_refs=pool_refs,
        recover_stragglers=recover_stragglers,
    )

    async def _act() -> None:
        try:
            result = await lumen_agent_batch.run_agent_batch(provider_dir, request)
        except GFlowError as exc:
            if report_path is not None:
                fallback_payload: dict[str, Any] = {
                    "status": "failed",
                    "project_id": project_id,
                    "thread_id": exc.operation_id or (thread_id.strip() if thread_id else None),
                    "thread_ids": [exc.operation_id] if exc.operation_id else [],
                    "turn_ids": [],
                    "mode_used": mode_norm,
                    "items": [
                        {
                            "item_id": item.id,
                            "prompt": lumen_agent_batch._strip_signed_urls(item.prompt),  # noqa: SLF001
                            "status": "failed",
                            "error": lumen_agent_batch._strip_signed_urls(exc.detail),  # noqa: SLF001
                        }
                        for item in items
                    ],
                    "unmatched_outputs": [],
                    "trashed_unmatched_ids": [],
                    "pending_permissions": [],
                    "credits_approved": 0,
                    "timed_out": isinstance(exc, TransportTimeoutError),
                    "timeout_detail": (
                        lumen_agent_batch._strip_signed_urls(exc.detail)  # noqa: SLF001
                        if isinstance(exc, TransportTimeoutError)
                        else None
                    ),
                    "completed_media_ids": list(getattr(exc, "completed_media_ids", None) or []),
                    "error": lumen_agent_batch._strip_signed_urls(exc.detail),  # noqa: SLF001
                    "charged": exc.charged,
                    "next_action": exc.next_action,
                    "profile": profile_name,
                    "summary": {
                        "total": len(items),
                        "matched": 0,
                        "unmatched_items": 0,
                        "failed": len(items),
                        "awaiting_approval": 0,
                        "skipped": 0,
                        "downloaded": 0,
                        "renamed": 0,
                        "organized": 0,
                        "unmatched_outputs": 0,
                        "trashed_unmatched": 0,
                    },
                }
                _write_report_atomic(report_path, fallback_payload)
            raise
        payload: dict[str, Any] = {
            **result.to_dict(),
            "profile": profile_name,
            "charged": "yes" if result.credits_approved > 0 else "no",
        }
        if report_path is not None:
            _write_report_atomic(report_path, payload)
        if is_json:
            json_output.emit(payload)
        elif output_format == OutputFormat.ID.value:
            for item in result.items:
                if item.media_id:
                    click.echo(item.media_id)
        else:
            _emit_batch_table(result, report_path=report_path)
        if result.timed_out and result.summary.matched == 0:
            sys.exit(9)
        if result.status in ("error", "failed"):
            sys.exit(1)

    run_with_handlers(
        _act,
        cli_command="agent batch",
        as_json=is_json,
        output_format=output_format,
    )
