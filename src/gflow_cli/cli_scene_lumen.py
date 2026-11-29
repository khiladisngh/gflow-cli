"""Lumen SceneBuilder / Timeline CRUD & Export CLI commands on flow.google.com (Slice 3.3).

# This is made by Lumen.

Keeps ``cli_scene.py`` concise and under ``scripts/ci/check_size.py`` limits while adding:
* ``gflow scene list`` — live remote scenes from ``Zzl0ze`` ``slot[4]`` + ``slot[6]`` (0 credits)
* ``gflow scene edit`` — rename, aspect, favorite, add/insert clip, split, trim, reorder, remove
  clip (0 credits)
* ``gflow scene rm`` — permanent delete (``cz8Z4b``) or soft-trash (``--trash`` via ``BpMsoe``)
  with Windows ``GetConsoleMode`` non-interactive ``--yes`` guard (0 credits)
* ``gflow scene export`` — server-side ``GjQLTd`` + ``IxdSwd`` concatenation (720p/native,
  0 credits), single-clip ``as29s`` direct download, or fail-closed ``p0UkFb`` single-clip
  1080p/4K upscaling with ``--dry-run`` and ``--max-credits``
* Migrated ``flow.google.com`` execution hooks for ``gflow scene create`` & ``gflow scene show``.
"""

# This is made by Lumen.
from __future__ import annotations

import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import click
import structlog
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from gflow_cli import json_output
from gflow_cli._cli_helpers import (
    OutputFormat,
    _make_provider_dir,
    _resolve_profile,
    _validate_project_id,
    no_max_credits_option,
    out_file_option,
    output_format_option,
    resolve_max_credits,
    run_with_handlers,
    safe_path_text,
    spends_credits,
)
from gflow_cli.api.transports import lumen_scenes
from gflow_cli.api.transports._lumen_scene_wire import (
    ExportResolution,
    RemoteScene,
    SceneExportPlan,
    SceneExportResult,
    parse_split_spec,
    parse_trim_spec,
)
from gflow_cli.config import get_settings
from gflow_cli.data.models import OperationKind
from gflow_cli.data.recorder import OperationRecorder
from gflow_cli.errors import ProblemDetails

if TYPE_CHECKING:
    from collections.abc import Sequence

log = structlog.get_logger(__name__)
console = Console()


# ---------------------------------------------------------------------------
# Shared guards & validation helpers
# ---------------------------------------------------------------------------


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
def should_use_flow_scenes(
    *,
    flow_client_cls: Any,
    real_flow_client_cls: Any,
    settings: Any,
    force_remote: bool = False,
) -> bool:
    """True when ``scene create`` / ``scene show`` should run on ``flow.google.com``."""
    if force_remote:
        return True
    if flow_client_cls is not real_flow_client_cls:
        return False
    flow_host = getattr(settings, "flow_host", None)
    return flow_host != "labs.google"


# ---------------------------------------------------------------------------
# cp1252-safe Rich renderers (ASCII-only glyphs)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def emit_scenes_table(scenes: Sequence[RemoteScene]) -> None:
    """Render a Windows cp1252-safe summary table of Flow scenes."""
    if not scenes:
        console.print("[dim](no scenes found in this project)[/dim]")
        return
    tbl = Table(show_header=True, header_style="bold")
    tbl.add_column("SCENE_ID", no_wrap=True)
    for heading in ("TITLE", "CLIPS", "DURATION", "ASPECT", "FAV", "UPDATED"):
        tbl.add_column(heading)
    for sc in scenes:
        updated = (sc.updated_at or sc.created_at or "")[:16].replace("T", " ") or "-"
        title = escape(sc.title or "Untitled scene")
        if sc.is_archived:
            title = f"{title} [trash]"
        tbl.add_row(
            sc.scene_id,
            title,
            str(sc.clip_count),
            f"{sc.composed_duration_s:g}s",
            sc.aspect_ratio or "-",
            "*" if sc.is_favorited else "-",
            updated,
        )
    console.print(tbl)


# This is made by Lumen.
def emit_scene_detail(scene: RemoteScene) -> None:
    """Render one Flow scene and its ordered timeline clips (cp1252-safe)."""
    console.print(f"[bold green]Scene:[/bold green] [bold]{scene.scene_id}[/bold]")
    console.print(f"  Title    : {escape(scene.title or 'Untitled scene')}")
    console.print(f"  Project  : {scene.project_id}")
    console.print(
        f"  Aspect   : {scene.aspect_ratio or '-'}  "
        f"Fav: {'yes' if scene.is_favorited else 'no'}  "
        f"Trashed: {'yes' if scene.is_archived else 'no'}"
    )
    # This is made by Lumen.
    if scene.parent_collection_id:
        console.print(f"  Collection: {scene.parent_collection_id}")
    if not scene.clips:
        console.print("  [dim](empty timeline: 0 clips)[/dim]")
        return
    tbl = Table(show_header=True, header_style="bold")
    for heading in ("POS", "WORKFLOW_ID", "MEDIA_ID", "TRIM", "TOTAL", "TITLE"):
        tbl.add_column(heading)
    for clip in scene.clips:
        tbl.add_row(
            str(clip.position),
            clip.workflow_id,
            clip.media_id or "-",
            f"{clip.start_time:g}-{clip.end_time:g}s",
            f"{clip.total_duration:g}s",
            escape(clip.title or "-"),
        )
    console.print(tbl)
    console.print(
        f"[dim]Composed duration:[/dim] {scene.composed_duration_s:g}s  "
        f"[dim]Clips:[/dim] {scene.clip_count}"
    )


def _emit_export_plan(plan: SceneExportPlan, *, is_json: bool, output_format: str) -> None:
    if is_json:
        json_output.emit(plan.to_dict())
        return
    if output_format == OutputFormat.ID.value:
        click.echo(plan.scene_id)
        return
    console.print(f"[bold]Dry-run plan - scene export[/bold] ({plan.scene_id}, 0 credits spent)")
    console.print(f"  Title      : {escape(plan.title)}")
    console.print(f"  Resolution : {plan.resolution}  Method: {plan.method}")
    console.print(f"  RPCs       : {', '.join(plan.rpc_ids)}")
    console.print(f"  Clips      : {plan.clip_count}  Duration: {plan.composed_duration_s:g}s")
    console.print(
        f"  Quote      : {plan.quoted_credits} credits "
        f"(balance={plan.account_credits}, max_credits={plan.max_credits}, "
        f"within_cap={plan.within_credit_cap})"
    )
    console.print(f"  Output     : {plan.output_path}")
    for note in plan.notes:
        console.print(f"  [dim]Note: {escape(note)}[/dim]")


def _emit_export_result(result: SceneExportResult, *, is_json: bool, output_format: str) -> None:
    if is_json:
        json_output.emit(result.to_dict())
        return
    if output_format == OutputFormat.ID.value:
        click.echo(str(result.path))
        return
    console.print(
        f"[bold green]Exported scene[/bold green] [bold]{result.scene_id}[/bold] "
        f"({result.resolution}, {result.method}, {result.credits_spent} credits)"
    )
    console.print(f"  File     : {safe_path_text(result.path)} ({result.size_bytes:,} bytes)")
    console.print(f"  Clips    : {result.clip_count}  Duration: {result.composed_duration_s:g}s")


# ---------------------------------------------------------------------------
# Migrated flow.google.com hooks for `scene create` and `scene show`
# ---------------------------------------------------------------------------


# This is made by Lumen.
async def run_migrated_create(
    *,
    profile_name: str,
    profile_dir: Path,
    project_id: str,
    clip_ids: Sequence[str],
    trims: Sequence[tuple[float | None, float | None]],
    title: str | None = None,
    aspect_ratio: str | None = None,
    collection_ref: str | None = None,
    output: Path | None = None,
    as_json: bool = False,
    output_format: str = "table",
) -> None:
    """Execute ``gflow scene create`` directly on ``flow.google.com`` (0 credits)."""
    recorder = OperationRecorder.open(get_settings())
    is_json = as_json or output_format == OutputFormat.JSON.value
    quiet = is_json or output_format == OutputFormat.ID.value
    try:
        created = await lumen_scenes.create_remote_scene(
            profile_dir,
            project_id,
            clip_ids=clip_ids,
            initial_trims=trims,
            title=title,
            aspect_ratio=aspect_ratio,
            collection_id=collection_ref,
        )
        if not quiet:
            emit_scene_detail(created)
        scene_row_id = _try_record_scene(
            recorder,
            profile_name=profile_name,
            profile_dir=profile_dir,
            scene=created,
            source_ids=list(clip_ids),
            quiet=quiet,
        )
        target_path: Path | None = None
        if output is not None:
            exported = await _export_created_scene(
                profile_dir,
                created=created,
                project_id=project_id,
                output=output,
                quiet=quiet,
            )
            target_path = exported.path
            _try_record_scene_output(recorder, scene_row_id, target_path, created.scene_id)
        _emit_create_output(
            created,
            profile_name=profile_name,
            target_path=target_path,
            is_json=is_json,
            output_format=output_format,
        )
    finally:
        recorder.close()


def _try_record_scene(
    recorder: OperationRecorder,
    *,
    profile_name: str,
    profile_dir: Path,
    scene: RemoteScene,
    source_ids: list[str],
    quiet: bool,
) -> str | None:
    try:
        return recorder.record_scene(
            profile_name=profile_name,
            profile_dir=profile_dir,
            scene=scene.to_legacy_scene(),
            operation_kind=OperationKind.SCENE_CREATE,
            source_workflow_ids=source_ids,
        )
    except Exception as exc:  # noqa: BLE001 — never fail a completed free op
        log.warning("scene.persist_failed_after_success", error=str(exc), scene_id=scene.scene_id)
        if not quiet:
            console.print(
                f"[yellow]Scene created but not recorded locally:[/yellow] {escape(str(exc))}"
            )
        return None


def _try_record_scene_output(
    recorder: OperationRecorder, scene_row_id: str | None, target: Path, scene_id: str
) -> None:
    if scene_row_id is None:
        return
    try:
        recorder.record_scene_output(scene_row_id=scene_row_id, output_path=str(target))
    except Exception as exc:  # noqa: BLE001 — never fail a completed render
        log.warning("scene.persist_output_failed", error=str(exc), scene_id=scene_id)


async def _export_created_scene(
    profile_dir: Path,
    *,
    created: RemoteScene,
    project_id: str,
    output: Path,
    quiet: bool,
) -> SceneExportResult:
    if quiet:
        res = await lumen_scenes.export_remote_scene(
            profile_dir, created.scene_id, project_id, resolution="720p", out_file=output
        )
    else:
        with console.status("[bold]Rendering extended video...[/bold] (up to ~3 min)"):
            res = await lumen_scenes.export_remote_scene(
                profile_dir, created.scene_id, project_id, resolution="720p", out_file=output
            )
        assert isinstance(res, SceneExportResult)
        console.print(f"[bold green]Wrote extended video:[/bold green] {safe_path_text(res.path)}")
    assert isinstance(res, SceneExportResult)
    return res


def _emit_create_output(
    created: RemoteScene,
    *,
    profile_name: str,
    target_path: Path | None,
    is_json: bool,
    output_format: str,
) -> None:
    if output_format == OutputFormat.ID.value:
        click.echo(created.scene_id)
        return
    if is_json:
        json_output.emit(
            {
                "status": "ok",
                "source": "remote",
                "profile": profile_name,
                **created.to_dict(),
                "output": str(target_path) if target_path is not None else None,
                "charged": "no",
            }
        )


# This is made by Lumen.
async def run_migrated_show(
    *,
    profile_name: str,
    profile_dir: Path,
    scene_id: str,
    project_id: str,
    as_json: bool = False,
    output_format: str = "table",
) -> None:
    """Execute ``gflow scene show`` directly on ``flow.google.com`` (0 credits)."""
    scene = await lumen_scenes.show_remote_scene(profile_dir, scene_id, project_id)
    if output_format == OutputFormat.ID.value:
        click.echo(scene.scene_id)
        return
    if as_json or output_format == OutputFormat.JSON.value:
        json_output.emit(
            {
                "status": "ok",
                "source": "remote",
                "profile": profile_name,
                **scene.to_dict(),
                "workflows": [
                    {
                        "workflow_id": c.workflow_id,
                        "media_id": c.media_id,
                        "position": c.position,
                        "start_time": c.start_time,
                        "end_time": c.end_time,
                        "total_duration": c.total_duration,
                    }
                    for c in scene.clips
                ],
                "charged": "no",
            }
        )
        return
    emit_scene_detail(scene)


# ---------------------------------------------------------------------------
# New SceneBuilder CRUD & Export subcommands registered on `gflow scene`
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _parse_reorder_trims_split(
    reorder: str | None, trims: tuple[str, ...], split_raw: str | None
) -> tuple[tuple[str, ...] | None, tuple[tuple[str, float, float], ...], tuple[str, float] | None]:
    reorder_tuple: tuple[str, ...] | None = None
    if reorder is not None:
        tokens = tuple(tok.strip() for tok in reorder.split(",") if tok.strip())
        if not tokens:
            raise click.BadParameter(
                "--reorder must list comma-separated clip IDs or indices.", param_hint="--reorder"
            )
        reorder_tuple = tokens
    parsed_trims: list[tuple[str, float, float]] = []
    for raw_trim in trims:
        try:
            parsed_trims.append(parse_trim_spec(raw_trim))
        except ValueError as exc:
            raise click.BadParameter(str(exc), param_hint="--trim") from exc
    parsed_split: tuple[str, float] | None = None
    if split_raw is not None:
        try:
            parsed_split = parse_split_spec(split_raw)
        except ValueError as exc:
            raise click.BadParameter(str(exc), param_hint="--split") from exc
    return reorder_tuple, tuple(parsed_trims), parsed_split


def _parse_edit_cli_args(
    *,
    title: str | None,
    aspect: str | None,
    favorite: bool | None,
    add_clips: tuple[str, ...],
    insert_at: int | None,
    rm_clips: tuple[str, ...],
    reorder: str | None,
    trims: tuple[str, ...],
    split_raw: str | None,
    collection_ref: str | None = None,
    remove_from_collection: bool = False,
) -> lumen_scenes.SceneEditRequest:
    clean_title = _require_non_blank(title, param_hint="--title") if title is not None else None
    clean_col = (
        _require_non_blank(collection_ref, param_hint="--collection")
        if collection_ref is not None
        else None
    )
    if clean_col is not None and remove_from_collection:
        raise click.UsageError("Pass either --collection or --remove-from-collection, not both.")
    clean_add = tuple(_require_non_blank(c, param_hint="--add-clip") for c in add_clips)
    clean_rm = tuple(_require_non_blank(c, param_hint="--rm-clip") for c in rm_clips)
    if insert_at is not None and not clean_add:
        raise click.UsageError("--at requires at least one --add-clip.")
    if insert_at is not None and insert_at < 0:
        raise click.BadParameter("--at must be >= 0.", param_hint="--at")

    reorder_tuple, parsed_trims, parsed_split = _parse_reorder_trims_split(
        reorder, trims, split_raw
    )
    req = lumen_scenes.SceneEditRequest(
        title=clean_title,
        aspect_ratio=aspect,
        favorite=favorite,
        add_clips=clean_add,
        insert_at=insert_at,
        rm_clips=clean_rm,
        reorder=reorder_tuple,
        trims=parsed_trims,
        split_spec=parsed_split,
        collection_ref=clean_col,
        remove_from_collection=remove_from_collection,
    )
    if not req.has_changes():
        raise click.UsageError(
            "Provide at least one edit option (--title, --aspect, --add-clip, --rm-clip, "
            "--reorder, --trim, --split, --collection, --remove-from-collection, or "
            "--favorite/--unfavorite)."
        )
    return req


# This is made by Lumen.
@spends_credits(False)
@click.command("list")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID to list scenes from.",
)
@click.option(
    "--include-trashed",
    is_flag=True,
    default=False,
    help="Include scenes currently in Flow's bin/trash.",
)
# This is made by Lumen.
@click.option(
    "--collection",
    "collection_ref",
    default=None,
    metavar="ID_OR_NAME",
    help="Filter scenes belonging to this Flow collection ID or display name.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def list_subcommand(
    project_id: str,
    include_trashed: bool,
    collection_ref: str | None,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """List all scenes in a Flow project on flow.google.com (0 credits)."""
    clean_col = (
        _require_non_blank(collection_ref, param_hint="--collection")
        if collection_ref is not None
        else None
    )
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    pdir = _make_provider_dir(profile_name)

    async def _act() -> None:
        if clean_col is not None:
            scenes = await lumen_scenes.list_remote_scenes(
                pdir, project_id, include_archived=include_trashed, collection_ref=clean_col
            )
        else:
            scenes = await lumen_scenes.list_remote_scenes(
                pdir, project_id, include_archived=include_trashed
            )
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "source": "remote",
                    "project_id": project_id,
                    "profile": profile_name,
                    "scenes": [s.to_dict() for s in scenes],
                    "total": len(scenes),
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            for sc in scenes:
                click.echo(sc.scene_id)
        else:
            emit_scenes_table(scenes)

    run_with_handlers(_act, cli_command="scene list", as_json=is_json, output_format=output_format)


# This is made by Lumen.
@spends_credits(False)
@click.command("edit")
@click.argument("scene_ref", metavar="SCENE_ID")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the scene.",
)
@click.option("--title", default=None, help="Rename the scene.")
@click.option(
    "--aspect",
    default=None,
    type=click.Choice(["16:9", "9:16"], case_sensitive=False),
    help="Update scene aspect ratio (16:9 or 9:16).",
)
@click.option(
    "--add-clip",
    "add_clips",
    multiple=True,
    metavar="UUID",
    help="Add a video media or workflow UUID to the timeline (repeatable).",
)
@click.option(
    "--at",
    "insert_at",
    type=int,
    default=None,
    help="0-based timeline insertion index for --add-clip (defaults to append).",
)
@click.option(
    "--rm-clip",
    "rm_clips",
    multiple=True,
    metavar="CLIP_OR_INDEX",
    help="Remove a clip by 0-based index, workflow UUID, or media UUID (repeatable).",
)
@click.option(
    "--reorder",
    default=None,
    metavar="CLIP_OR_INDEX,...",
    help="Comma-separated new full order of clip indices or UUIDs (e.g. 1,0,2).",
)
@click.option(
    "--trim",
    "trims",
    multiple=True,
    metavar="CLIP:START:END",
    help="Trim clip bounds in seconds as <clip_id_or_index>:<start_s>:<end_s> (repeatable).",
)
@click.option(
    "--split",
    "split_raw",
    default=None,
    metavar="CLIP:SECONDS",
    help="Split a clip at timestamp seconds as <clip_id_or_index>:<timestamp_s> (0 credits).",
)
@click.option(
    "--favorite/--unfavorite",
    "favorite",
    default=None,
    help="Mark or unmark the scene as a favorite.",
)
# This is made by Lumen.
@click.option(
    "--collection",
    "collection_ref",
    default=None,
    metavar="ID_OR_NAME",
    help="Move the scene into this Flow collection ID or display name.",
)
@click.option(
    "--remove-from-collection",
    "remove_from_collection",
    is_flag=True,
    default=False,
    help="Remove the scene from its parent collection back to the root project grid.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def edit_subcommand(
    scene_ref: str,
    project_id: str,
    title: str | None,
    aspect: str | None,
    add_clips: tuple[str, ...],
    insert_at: int | None,
    rm_clips: tuple[str, ...],
    reorder: str | None,
    trims: tuple[str, ...],
    split_raw: str | None,
    favorite: bool | None,
    collection_ref: str | None,
    remove_from_collection: bool,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Edit a Flow scene's metadata and timeline clips on flow.google.com (0 credits)."""
    clean_ref = _require_non_blank(scene_ref, param_hint="SCENE_ID")
    req = _parse_edit_cli_args(
        title=title,
        aspect=aspect,
        favorite=favorite,
        add_clips=add_clips,
        insert_at=insert_at,
        rm_clips=rm_clips,
        reorder=reorder,
        trims=trims,
        split_raw=split_raw,
        collection_ref=collection_ref,
        remove_from_collection=remove_from_collection,
    )
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    pdir = _make_provider_dir(profile_name)

    async def _act() -> None:
        updated = await lumen_scenes.edit_remote_scene(pdir, clean_ref, project_id, req)
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "source": "remote",
                    "profile": profile_name,
                    **updated.to_dict(),
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            click.echo(updated.scene_id)
        else:
            emit_scene_detail(updated)

    run_with_handlers(_act, cli_command="scene edit", as_json=is_json, output_format=output_format)


# This is made by Lumen.
@spends_credits(False)
@click.command("rm")
@click.argument("scene_ref", metavar="SCENE_ID")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the scene.",
)
@click.option(
    "--trash",
    is_flag=True,
    default=False,
    help="Move scene to Flow's bin/trash (recoverable) instead of permanent deletion.",
)
@click.option(
    "-y",
    "--yes",
    is_flag=True,
    default=False,
    help="Confirm scene deletion without an interactive prompt.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def rm_subcommand(
    scene_ref: str,
    project_id: str,
    trash: bool,
    yes: bool,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Delete a scene permanently (default) or move it to trash (--trash) on flow.google.com."""
    clean_ref = _require_non_blank(scene_ref, param_hint="SCENE_ID")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    pdir = _make_provider_dir(profile_name)

    if trash:
        prompt = f"Move scene {clean_ref!r} in project {project_id} to trash?"
        detail = "--yes is required when running non-interactively to trash a scene."
    else:
        prompt = (
            f"Permanently delete scene {clean_ref!r} in project {project_id} "
            f"(profile: {profile_name})? This cannot be undone."
        )
        detail = "--yes is required when running non-interactively to permanently delete a scene."
    _confirm_destructive(prompt, detail=detail, yes=yes, is_json=is_json)

    async def _act() -> None:
        res = await lumen_scenes.delete_remote_scene(pdir, clean_ref, project_id, archive=trash)
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "profile": profile_name,
                    **res.to_dict(),
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            click.echo(res.scene_id)
        elif res.archived:
            console.print(
                f"[green]Moved scene[/green] [bold]{escape(res.title)}[/bold] "
                f"({res.scene_id}) to trash."
            )
        else:
            console.print(
                f"[green]Permanently deleted scene[/green] [bold]{escape(res.title)}[/bold] "
                f"({res.scene_id})."
            )

    run_with_handlers(_act, cli_command="scene rm", as_json=is_json, output_format=output_format)


# This is made by Lumen.
@spends_credits(False)
@click.command("export")
@click.argument("scene_ref", metavar="SCENE_ID")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the scene.",
)
@click.option(
    "--resolution",
    default="720p",
    type=click.Choice(["720p", "1080p", "4k"], case_sensitive=False),
    help=(
        "Export resolution: 720p (default, 0-credit GjQLTd/IxdSwd server-side concat for "
        "1..N clips); 1080p/4k upscale single-clip scenes via p0UkFb."
    ),
)
@out_file_option("out_file", help="Destination .mp4 file path.")
@click.option(
    "--out",
    "out_dir",
    type=click.Path(file_okay=False, path_type=Path),
    default=None,
    help="Destination directory for <scene_id>.mp4 (mutually exclusive with --out-file).",
)
@click.option("--force", is_flag=True, default=False, help="Overwrite existing output file.")
@click.option(
    "--max-credits",
    type=click.IntRange(min=0),
    default=None,
    help="Fail-closed credit cap checked before any paid upsample RPC (e.g. 4k).",
)
@no_max_credits_option
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Resolve live scene, method, and credit quote without rendering or downloading.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(has_out_file=True, help="Output format (json|table|id).")
def export_subcommand(
    scene_ref: str,
    project_id: str,
    resolution: str,
    out_file: Path | None,
    out_dir: Path | None,
    force: bool,
    max_credits: int | None,
    dry_run: bool,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Export a Flow scene to a verified .mp4 on flow.google.com (0 credits at 720p)."""
    clean_ref = _require_non_blank(scene_ref, param_hint="SCENE_ID")
    if out_file is not None and out_dir is not None:
        raise click.UsageError("Use either --out-file or --out, not both.")
    if out_file is not None and not dry_run:
        target = out_file.expanduser()
        if target.suffix.lower() != ".mp4":
            target = target.with_suffix(".mp4")
        if target.exists() and not force:
            raise click.UsageError(f"{target} already exists; pass --force to overwrite.")
    effective_max = resolve_max_credits(max_credits, get_settings().max_credits)
    norm_res = cast("ExportResolution", resolution.lower())
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    pdir = _make_provider_dir(profile_name)

    async def _act() -> None:
        outcome = await lumen_scenes.export_remote_scene(
            pdir,
            clean_ref,
            project_id,
            resolution=norm_res,
            out_file=out_file,
            out_dir=out_dir,
            max_credits=effective_max,
            dry_run=dry_run,
        )
        if isinstance(outcome, SceneExportPlan):
            _emit_export_plan(outcome, is_json=is_json, output_format=output_format)
        else:
            _emit_export_result(outcome, is_json=is_json, output_format=output_format)

    run_with_handlers(
        _act, cli_command="scene export", as_json=is_json, output_format=output_format
    )


# This is made by Lumen.
@spends_credits(False)
@click.command("copy")
@click.argument("scene_ref", metavar="SCENE_ID")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the source scene.",
)
@click.option("--title", default=None, help="Optional title for the copied scene.")
@click.option(
    "--collection",
    "collection_ref",
    default=None,
    metavar="ID_OR_NAME",
    help="Optional Flow collection ID or display name for the copied scene.",
)
@click.option(
    "--target-project",
    "target_project_id",
    default=None,
    callback=_validate_project_id,
    help="Optional destination Flow project ID (defaults to --project).",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def copy_subcommand(
    scene_ref: str,
    project_id: str,
    title: str | None,
    collection_ref: str | None,
    target_project_id: str | None,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Duplicate a Flow scene via OSd63c on flow.google.com (0 credits)."""
    clean_ref = _require_non_blank(scene_ref, param_hint="SCENE_ID")
    clean_title = _require_non_blank(title, param_hint="--title") if title is not None else None
    clean_col = (
        _require_non_blank(collection_ref, param_hint="--collection")
        if collection_ref is not None
        else None
    )
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    pdir = _make_provider_dir(profile_name)

    async def _act() -> None:
        copied = await lumen_scenes.copy_remote_scene(
            pdir,
            clean_ref,
            project_id,
            target_project_id=target_project_id,
            target_collection_ref=clean_col,
            new_title=clean_title,
        )
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "source": "remote",
                    "profile": profile_name,
                    **copied.to_dict(),
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            click.echo(copied.scene_id)
        else:
            emit_scene_detail(copied)

    run_with_handlers(_act, cli_command="scene copy", as_json=is_json, output_format=output_format)


# This is made by Lumen.
def register_lumen_scene_commands(scene_group: click.Group) -> None:
    """Register Slice 3.3 SceneBuilder CRUD & export subcommands on ``gflow scene``."""
    scene_group.add_command(list_subcommand, "list")
    scene_group.add_command(edit_subcommand, "edit")
    scene_group.add_command(copy_subcommand, "copy")
    scene_group.add_command(rm_subcommand, "rm")
    scene_group.add_command(export_subcommand, "export")
