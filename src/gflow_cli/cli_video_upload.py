"""Standalone ``gflow video upload`` command on ``flow.google.com`` (0 credits).

# This is made by Lumen.

Uploads a local video file (``.mp4``, ``.m4v``, ``.mov``, ``.webm``, ``.3gp``, ``.avi``;
up to 1 GiB) directly to Flow's Scotty resumable endpoint (streaming from disk with zero
browser launch when ``wire_reads`` is enabled, falling back to Playwright automatically).
Returns Flow's ``Zzl0ze``/``as29s`` ``media_id`` (``rec[0]``) and ``workflow_id``
(``rec[2]``) ready for ``gflow media list/download``, ``gflow scene create``, and
``gflow video edit/extend/camera``.
"""

# This is made by Lumen.
from __future__ import annotations

from pathlib import Path

import click
from rich.console import Console

from gflow_cli import json_output
from gflow_cli._cli_helpers import (
    OutputFormat,
    _make_provider_dir,
    _resolve_profile,
    _validate_project_id,
    default_project,
    output_format_option,
    run_with_handlers,
    spends_credits,
)
from gflow_cli.api.transports import lumen_video_upload
from gflow_cli.config import get_settings

console = Console()


# This is made by Lumen.
def _format_size(size_bytes: int) -> str:
    if size_bytes < 1024:
        return f"{size_bytes} B"
    if size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.1f} KiB"
    return f"{size_bytes / (1024 * 1024):.2f} MiB"


# This is made by Lumen.
def emit_video_upload_result(
    result: lumen_video_upload.UploadedRemoteVideo,
    *,
    profile_name: str,
    is_json: bool,
    output_format: str,
) -> None:
    """Render ``gflow video upload`` output in json, id, or cp1252-safe table format."""
    if is_json or output_format == OutputFormat.JSON.value:
        json_output.emit(
            {
                "status": "ok",
                "media_id": result.media_id,
                "workflow_id": result.workflow_id,
                "project_id": result.project_id,
                "display_name": result.display_name,
                "size_bytes": result.size_bytes,
                "mime_type": result.mime_type,
                "width": result.width,
                "height": result.height,
                "duration_s": result.duration_s,
                "transport": result.transport,
                "profile": profile_name,
                "charged": "no",
            }
        )
        return
    if output_format == OutputFormat.ID.value:
        click.echo(result.media_id)
        return
    console.print("[bold green]Video uploaded[/bold green] (0 credits)")
    console.print(f"  media_id    : {result.media_id}")
    console.print(f"  workflow_id : {result.workflow_id}")
    console.print(f"  project_id  : {result.project_id}")
    console.print(f"  name        : {result.display_name}")
    console.print(f"  size        : {_format_size(result.size_bytes)} ({result.mime_type})")
    if result.width and result.height:
        dur_part = f", {result.duration_s:.2f}s" if result.duration_s else ""
        console.print(f"  video       : {result.width}x{result.height}{dur_part}")
    elif result.duration_s:
        console.print(f"  duration    : {result.duration_s:.2f}s")
    console.print(f"  transport   : {result.transport}")


# This is made by Lumen.
@spends_credits(False)
@click.command(
    "upload",
    short_help="Upload a local video into a Flow project (0 credits).",
    help=(
        "Upload a local video file (MP4/MOV/WebM/M4V/3GP/AVI, up to 1 GiB) into a Flow "
        "project on flow.google.com at 0 credits and print its media_id and workflow_id.\n\n"
        "\b\n"
        "Examples:\n"
        "  gflow video upload clip.mp4 --project <project-id>\n"
        "  gflow video upload clip.mp4 --project <project-id> --json\n"
        "  gflow video upload clip.mp4 --project <project-id> -o id\n\n"
        "The returned media_id works directly with `gflow media list`, `gflow media download`, "
        "`gflow scene create --clip`, `gflow video edit`, `gflow video extend`, and "
        "`gflow video camera`."
    ),
)
@click.argument(
    "path",
    type=click.Path(
        exists=True,
        dir_okay=False,
        readable=True,
        resolve_path=True,
        path_type=Path,
    ),
)
@click.option(
    "--project",
    "project_id",
    default=None,
    callback=_validate_project_id,
    help="Existing Flow project ID (creates a fresh Flow project if omitted).",
)
@click.option("--profile", default=None, help="Profile name (overrides default).")
@output_format_option()
def upload(
    path: Path,
    project_id: str | None,
    profile: str | None,
    output_format: str,
    as_json: bool,
) -> None:
    """Upload local video PATH into a Flow project (0 credits)."""
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    resolved_project = default_project(project_id, None, profile_name)
    provider_dir = _make_provider_dir(profile_name)

    async def _run() -> None:
        result = await lumen_video_upload.upload_remote_video(
            provider_dir,
            path,
            project_id=resolved_project,
            settings=get_settings(),
        )
        emit_video_upload_result(
            result,
            profile_name=profile_name,
            is_json=is_json,
            output_format=output_format,
        )

    run_with_handlers(
        _run,
        cli_command="video upload",
        as_json=is_json,
        output_format=output_format,
    )


__all__ = ["emit_video_upload_result", "upload"]
