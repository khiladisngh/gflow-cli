"""Lumen video studio CLI commands, option decorators, and Slice 3.2 wrapper hooks.

# This is made by Lumen.

Keeps ``cli_video.py`` strictly within its ``scripts/ci/check_size.py`` line and complexity
ratchets while adding Slice 3.2 capabilities on ``flow.google.com``:

* Remote UUID frames/refs, ``--character``, ``@Name`` mentions, honest ``--seed`` policy,
  ``--camera-motion`` / ``--camera-position``, and ``--dry-run`` on ``t2v`` / ``i2v`` / ``r2v``.
* Existing remote clip UUID + ``--ref`` (local/UUID) + ``--character`` + ``360p`` + ``--dry-run``
  on ``video edit``.
* Multi-segment ``video extend`` chains (``--segments N``, multiple prompts, ``--prompts-file``,
  cumulative pre-submit ``--max-credits``, ``--ref`` UUIDs, ``--character``, ``--resolution``,
  ``--out-dir``, ``--stitch``, live ``--dry-run``).
* Native Flow Camera Controls command ``gflow video camera`` (including ``--list-presets``).
"""

# This is made by Lumen.
from __future__ import annotations

import functools
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, TypeVar, cast

import click
from rich.console import Console
from rich.table import Table

from gflow_cli import json_output
from gflow_cli._cli_helpers import (
    OutputFormat,
    _make_provider_dir,
    _resolve_profile,
    _validate_project_id,
    apply_tool_option,
    default_project,
    no_max_credits_option,
    out_file_option,
    output_format_option,
    resolve_max_credits,
    run_with_handlers,
    safe_path_text,
    spends_credits,
)
from gflow_cli.api.transports import lumen_video_studio
from gflow_cli.api.transports._common import migrated_route
from gflow_cli.api.transports._lumen_video_wire import (
    CAMERA_MOTION_CHOICES,
    CAMERA_MOTION_PRESETS,
    CAMERA_POSITION_CHOICES,
    CAMERA_POSITION_PRESETS,
    CAMERA_WIRE_STATUS,
    ExtendChainStudioResult,
    VideoCameraResult,
    VideoDryRunPlan,
    camera_presets_payload,
    extract_at_mentions,
)
from gflow_cli.api.video import (
    EDIT_DEFAULT_MODEL,
    I2V_DEFAULT_MODEL,
    MAX_EDIT_REFERENCE_IMAGES,
    Aspect,
    GenerateVideoRequest,
    Mode,
    VideoModel,
    VideoResult,
    VideoStartedCallback,
    is_media_uuid,
    reference_cap_for,
)
from gflow_cli.cli_video_extend import refuse_unported_extend, resolve_extend_project
from gflow_cli.config import get_settings
from gflow_cli.errors import ConfigurationError
from gflow_cli.image_batch import resolve_jitter_range

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

console = Console()

_CmdFn = TypeVar("_CmdFn", bound="Callable[..., Any]")

# This is made by Lumen.
_CAMERA_MODELS: tuple[str, ...] = ("omni-1.2", "omni-1.2-flash", "omni-flash")
_VIDEO_ASPECT_TO_CLI: dict[Aspect, str] = {
    Aspect.PORTRAIT: "9:16",
    Aspect.LANDSCAPE: "16:9",
    Aspect.SQUARE: "1:1",
}


# ---------------------------------------------------------------------------
# Reusable option decorators
# ---------------------------------------------------------------------------


# This is made by Lumen.
def lumen_video_gen_options(func: _CmdFn) -> _CmdFn:
    """Attach Slice 3.2 options to ``video t2v`` / ``i2v`` / ``r2v`` (and bridged ``generate``)."""
    func = click.option(
        "--dry-run",
        "dry_run",
        is_flag=True,
        default=False,
        help="Resolve remote UUIDs/characters & live HTrJv quote, show wire plan, spend 0 credits.",
    )(func)
    func = click.option(
        "--camera-position",
        "camera_position",
        default=None,
        type=click.Choice(CAMERA_POSITION_CHOICES, case_sensitive=False),
        help="Verified Flow camera position preset (see `gflow video camera --list-presets`).",
    )(func)
    func = click.option(
        "--camera-motion",
        "camera_motion",
        default=None,
        type=click.Choice(CAMERA_MOTION_CHOICES, case_sensitive=False),
        help="Verified Flow camera motion preset (see `gflow video camera --list-presets`).",
    )(func)
    func = click.option(
        "--seed",
        "seed",
        default=None,
        type=int,
        help="Fixed seed (refused pre-submit on flow.google.com; video RPCs have no seed slot).",
    )(func)
    return click.option(
        "--character",
        "characters",
        multiple=True,
        help="Character entity UUID or display name to reference on flow.google.com (repeatable).",
    )(func)


# This is made by Lumen.
def lumen_video_edit_options(func: _CmdFn) -> _CmdFn:
    """Attach Slice 3.2 options (``--character``, ``--dry-run``) to ``video edit``."""
    func = click.option(
        "--dry-run",
        "dry_run",
        is_flag=True,
        default=False,
        help="Resolve clip/refs/characters & live HTrJv quote, show jIps6 plan, spend 0 credits.",
    )(func)
    return click.option(
        "--character",
        "characters",
        multiple=True,
        help="Character entity UUID or display name to reference in the edit (repeatable).",
    )(func)


# This is made by Lumen.
def lumen_r2v_ref_option(func: _CmdFn) -> _CmdFn:
    """Attach Lumen's local-or-UUID ``--ref`` option to ``video r2v``."""
    return click.option(
        "--ref",
        "refs",
        multiple=True,
        required=False,
        type=str,
        help=(
            "Reference image (local path or UUID; repeat). Caps: omni-1.2=10, omni-flash=7, veo=3."
        ),
    )(func)


# This is made by Lumen.
def lumen_extend_ref_option(func: _CmdFn) -> _CmdFn:
    """Attach Lumen's local-or-UUID ``--ref`` option to ``video extend``."""
    return click.option(
        "--ref",
        "refs",
        multiple=True,
        type=str,
        help="Reference image (local path or Flow UUID; repeatable, up to 3 on flow.google.com).",
    )(func)


# This is made by Lumen.
def lumen_video_extend_options(func: _CmdFn) -> _CmdFn:
    """Attach Slice 3.2/3.3 options to ``video extend`` (multi-segment & in-scene chains)."""
    func = click.option(
        "--at",
        "insert_at",
        type=int,
        default=None,
        help="0-based timeline insertion index when extending inside a Flow --scene.",
    )(func)
    func = click.option(
        "--stitch",
        "stitch",
        is_flag=True,
        default=False,
        help="Locally concatenate downloaded multi-segment clips (credit-free) into --out-file.",
    )(func)
    func = click.option(
        "--out-dir",
        "out_dir",
        default=None,
        type=click.Path(file_okay=False, path_type=Path),
        help="Directory to save each extended segment mp4. Defaults to tmp/.",
    )(func)
    func = click.option(
        "--resolution",
        "resolution",
        default=None,
        type=click.Choice(["360p", "720p"], case_sensitive=False),
        help="Output resolution on flow.google.com ('360p' or '720p'; Omni extend models).",
    )(func)
    func = click.option(
        "--prompts-file",
        "prompts_file",
        default=None,
        type=click.Path(exists=True, dir_okay=False, path_type=Path),
        help="Text (one prompt/line) or JSONL ({'prompt': ...}) file for multi-segment extend.",
    )(func)
    return click.option(
        "--character",
        "characters",
        multiple=True,
        help="Character entity UUID or display name to keep across extend segments (repeatable).",
    )(func)


# ---------------------------------------------------------------------------
# Input validation helpers
# ---------------------------------------------------------------------------


# This is made by Lumen.
def validate_video_ref_inputs(
    refs: Sequence[str], *, max_refs: int | None, command: str
) -> tuple[str, ...]:
    """Validate repeatable ``--ref`` values accepting Flow media/workflow UUIDs OR local files."""
    if max_refs is not None and len(refs) > max_refs:
        raise click.UsageError(
            f"{command} accepts at most {max_refs} --ref image(s) (got {len(refs)})."
        )
    validated: list[str] = []
    for raw in refs:
        cleaned = raw.strip()
        if is_media_uuid(cleaned):
            validated.append(cleaned)
            continue
        try:
            resolved = Path(cleaned).resolve(strict=True)
        except (OSError, RuntimeError, ValueError) as exc:
            raise click.UsageError(
                f"--ref {raw!r} is neither a valid Flow UUID nor an existing local image file."
            ) from exc
        if not resolved.is_file():
            raise click.UsageError(f"--ref {raw!r} is not a file.")
        validated.append(str(resolved))
    return tuple(validated)


# This is made by Lumen.
def load_extend_prompts(prompts: Sequence[str], prompts_file: Path | None) -> tuple[str, ...]:
    """Combine positional ``PROMPT`` arguments and optional ``--prompts-file`` entries."""
    collected: list[str] = [p.strip() for p in prompts if p.strip()]
    if prompts_file is not None:
        for idx, raw_line in enumerate(prompts_file.read_text(encoding="utf-8").splitlines(), 1):
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("{"):
                try:
                    parsed: Any = json.loads(line)
                except ValueError as exc:
                    raise click.BadParameter(
                        f"--prompts-file line {idx}: invalid JSON ({exc}).",
                        param_hint="'--prompts-file'",
                    ) from exc
                if not isinstance(parsed, dict):
                    raise click.BadParameter(
                        f"--prompts-file line {idx}: JSON object must contain a string 'prompt'.",
                        param_hint="'--prompts-file'",
                    )
                raw_prompt = cast("dict[str, Any]", parsed).get("prompt")
                if not isinstance(raw_prompt, str):
                    raise click.BadParameter(
                        f"--prompts-file line {idx}: JSON object must contain a string 'prompt'.",
                        param_hint="'--prompts-file'",
                    )
                text = raw_prompt.strip()
                if text:
                    collected.append(text)
            else:
                collected.append(line)
    if not collected:
        raise click.UsageError("Provide at least one PROMPT argument or --prompts-file.")
    return tuple(collected)


# ---------------------------------------------------------------------------
# Output formatters (table / json / id)
# ---------------------------------------------------------------------------


def _print_dry_run_inputs(plan: VideoDryRunPlan) -> None:
    if plan.source_video is not None:
        console.print(
            f"  source clip : {plan.source_video.media_id} "
            f"(workflow={plan.source_video.workflow_id}, dur={plan.source_video.duration_s}s)"
        )
    if plan.start_frame is not None:
        sf = plan.start_frame
        console.print(f"  start frame : {sf.media_id} ({sf.source_kind})")
    if plan.end_frame is not None:
        console.print(f"  end frame   : {plan.end_frame.media_id} ({plan.end_frame.source_kind})")
    if plan.references:
        ref_list = ", ".join(f"{r.media_id} ({r.source_kind})" for r in plan.references)
        console.print(f"  references  : {ref_list}")
    if plan.characters:
        char_list = ", ".join(f"{c.display_name} ({c.entity_id})" for c in plan.characters)
        console.print(f"  characters  : {char_list}")
    if plan.camera_motion is not None:
        console.print(
            f"  cam motion  : {plan.camera_motion.label} "
            f"({plan.camera_motion.flow_key}, mq={plan.camera_motion.wire_enum})"
        )
    if plan.camera_position is not None:
        console.print(
            f"  cam pos     : {plan.camera_position.label} "
            f"({plan.camera_position.flow_key}, mq={plan.camera_position.wire_enum})"
        )


def _emit_dry_run_plan(plan: VideoDryRunPlan, *, is_json: bool, output_format: str) -> None:
    if is_json:
        json_output.emit(plan.to_dict())
        return
    if output_format == OutputFormat.ID.value:
        console.print(plan.quote.wire_key)
        return
    q = plan.quote
    console.print(f"[bold]Dry-run plan — video {plan.operation}[/bold] (0 credits spent)")
    console.print(f"  rpc         : {q.rpc_id}")
    console.print(f"  wire key    : {q.wire_key} ({q.family_id})")
    console.print(f"  aspect/res  : {q.aspect} / {q.resolution} (duration={q.duration_s}s)")
    console.print(
        f"  quote       : {q.unit_credits} x {q.quantity} = {q.total_credits} credits "
        f"(balance={q.account_credits}, max_credits={plan.max_credits}, "
        f"within_cap={plan.within_credit_cap})"
    )
    _print_dry_run_inputs(plan)
    if plan.segment_prompts:
        console.print(f"  segments    : {len(plan.segment_prompts)}")
    # This is made by Lumen.
    if plan.scene_id is not None:
        console.print(f"  scene       : {plan.scene_id} (position={plan.scene_position})")
    for note in plan.notes:
        console.print(f"  [dim]note: {note}[/dim]")


def _emit_direct_video_result(
    command: str, result: VideoResult, *, prompt: str, is_json: bool, output_format: str
) -> None:
    succeeded = result.status.status == "MEDIA_GENERATION_STATUS_SUCCESSFUL"
    if is_json:
        json_output.emit(
            {
                "status": "ok" if succeeded else "failed",
                "command": command,
                "transport": result.transport,
                "project_id": result.project_id,
                "media_id": result.status.media_id,
                "workflow_id": result.workflow_id,
                "local_path": str(result.local_path) if result.local_path else None,
                "prompt": prompt,
                "error": result.status.error_message,
            }
        )
        if not succeeded:
            sys.exit(1)
        return
    if output_format == OutputFormat.ID.value:
        console.print(result.status.media_id)
        if not succeeded:
            sys.exit(1)
        return
    if succeeded:
        console.print(f"[green]{command} succeeded[/green]")
        console.print(f"  media_id   : {result.status.media_id}")
        console.print(f"  workflow   : {result.workflow_id}")
        if result.local_path is not None:
            console.print(f"  saved to   : {safe_path_text(result.local_path)}")
    else:
        console.print(f"[red]{command} failed:[/red] {result.status.error_message}")
        sys.exit(1)


def _emit_extend_chain_result(
    result: ExtendChainStudioResult, *, is_json: bool, output_format: str
) -> None:
    if is_json:
        json_output.emit(result.to_dict())
        if result.partial:
            sys.exit(21)
        return
    if output_format == OutputFormat.ID.value:
        console.print(result.final_media_id)
        if result.partial:
            sys.exit(21)
        return
    label = (
        "[yellow]Partial extend chain[/yellow]"
        if result.partial
        else "[green]Extend chain complete[/green]"
    )
    console.print(
        f"{label} ({len(result.segments)}/{result.segments_requested} segment(s), "
        f"{result.total_credits} credits)"
    )
    for seg in result.segments:
        path_txt = seg.local_path or "-"
        console.print(f"  seg {seg.segment_index:02d}: media={seg.media_id} path={path_txt}")
    if result.stitched_path:
        console.print(f"  stitched : {result.stitched_path}")
    # This is made by Lumen.
    if result.scene_id:
        console.print(f"  scene    : {result.scene_id} (start_pos={result.scene_position})")
    if result.scene_export_path:
        console.print(f"  exported : {result.scene_export_path}")
    if result.partial:
        console.print(f"[red]Stopped early:[/red] {result.error_detail}")
        sys.exit(21)


def _emit_camera_result(result: VideoCameraResult, *, is_json: bool, output_format: str) -> None:
    if is_json:
        json_output.emit(result.to_dict())
        return
    if output_format == OutputFormat.ID.value:
        console.print(result.media_id)
        return
    console.print("[green]Video camera move complete[/green]")
    console.print(f"  media_id   : {result.media_id}")
    console.print(f"  workflow   : {result.workflow_id}")
    console.print(f"  wire key   : {result.wire_key} ({result.rpc_id})")
    if result.motion is not None:
        console.print(f"  motion     : {result.motion.label} (mq={result.motion.wire_enum})")
    if result.position is not None:
        console.print(f"  position   : {result.position.label} (mq={result.position.wire_enum})")
    if result.local_path is not None:
        console.print(f"  saved to   : {result.local_path}")


def _emit_camera_presets(*, is_json: bool, output_format: str) -> None:
    payload = camera_presets_payload()
    if is_json:
        json_output.emit(payload)
        return
    if output_format == OutputFormat.ID.value:
        for preset in (*CAMERA_MOTION_PRESETS, *CAMERA_POSITION_PRESETS):
            console.print(preset.cli_name)
        return
    table = Table(title="Verified Flow Camera Presets (flow.google.com)")
    table.add_column("Kind", style="cyan")
    table.add_column("CLI Flag Value", style="bold")
    table.add_column("Flow Key")
    table.add_column("Label")
    table.add_column("Wire Enum (mq)", justify="right")
    for preset in (*CAMERA_MOTION_PRESETS, *CAMERA_POSITION_PRESETS):
        table.add_row(
            preset.kind, preset.cli_name, preset.flow_key, preset.label, str(preset.wire_enum)
        )
    console.print(table)
    console.print(f"[dim]{CAMERA_WIRE_STATUS}[/dim]")


# ---------------------------------------------------------------------------
# Slice 3.2 Dispatch Helpers & Click-Preserving Command Wrappers
# ---------------------------------------------------------------------------


def _is_migrated_host() -> bool:
    return migrated_route(None, get_settings().flow_host, prefer_migrated=True) == "migrated"


# This is made by Lumen.
def needs_lumen_video_generate(
    *,
    mode: Literal["t2v", "i2v", "r2v"],
    prompt: str,
    start_ref_id: str | None = None,
    end_ref_id: str | None = None,
    refs: Sequence[str] = (),
    characters: Sequence[str] = (),
    seed: int | None = None,
    camera_motion: str | None = None,
    camera_position: str | None = None,
    dry_run: bool = False,
    project_id: str | None = None,
) -> bool:
    """True when a Slice 3.2 capability should run through Lumen's direct video studio path."""
    if not _is_migrated_host():
        return False
    has_uuid_ref = any(is_media_uuid(r.strip()) for r in refs)
    has_uuid_frame = start_ref_id is not None or end_ref_id is not None
    has_inline_mention = bool(project_id and extract_at_mentions(prompt))
    return bool(
        dry_run
        or seed is not None
        or camera_motion is not None
        or camera_position is not None
        or characters
        or has_uuid_ref
        or has_uuid_frame
        or (has_inline_mention and mode in ("t2v", "i2v", "r2v"))
    )


# This is made by Lumen.
def dispatch_lumen_video_generate(
    *,
    mode: Literal["t2v", "i2v", "r2v"],
    prompt: str,
    aspect: str,
    model: str | None,
    duration: int | None,
    resolution: str | None,
    count: int,
    start_frame: str | None = None,
    end_frame: str | None = None,
    refs: tuple[str, ...] = (),
    characters: tuple[str, ...] = (),
    reference_entities: tuple[str, ...] = (),
    reference_entity_names: tuple[str, ...] = (),
    seed: int | None = None,
    camera_motion: str | None = None,
    camera_position: str | None = None,
    dry_run: bool = False,
    max_credits: int | None = None,
    profile_dir: Path,
    project_id: str | None,
    project_name: str | None,
    tool_specs: tuple[str, ...] = (),
    out_dir: Path | None = None,
    output_file: Path | None = None,
    as_json: bool = False,
    output_format: str = "table",
) -> None:
    """Execute ``video t2v`` / ``i2v`` / ``r2v`` via Lumen's Slice 3.2 direct runner."""
    is_json = as_json or output_format == OutputFormat.JSON.value
    quiet = is_json or output_format == OutputFormat.ID.value
    prompt_to_send = prompt
    if tool_specs:
        prompt_to_send, _, _ = apply_tool_option(prompt, tool_specs, category="video", quiet=quiet)
    effective_max = resolve_max_credits(max_credits, get_settings().max_credits)
    resolved_model = (
        VideoModel.from_cli(model)
        if model is not None
        else (I2V_DEFAULT_MODEL if mode == "i2v" else None)
    )
    req = lumen_video_studio.LumenVideoGenerateRequest(
        mode=mode,
        prompt=prompt_to_send,
        aspect=aspect,
        model=resolved_model,
        duration=duration,
        resolution=resolution,
        count=count,
        start_frame=start_frame,
        end_frame=end_frame,
        refs=refs,
        characters=characters,
        reference_entities=reference_entities,
        reference_entity_names=reference_entity_names,
        seed=seed,
        camera_motion=camera_motion,
        camera_position=camera_position,
        max_credits=effective_max,
        dry_run=dry_run,
    )
    cli_command = f"video {mode}"

    async def _run() -> None:
        outcome = await lumen_video_studio.run_lumen_video_generate(
            req,
            profile_dir=profile_dir,
            project_id=project_id,
            project_name=project_name,
            out_dir=out_dir,
            output_file=output_file,
        )
        if isinstance(outcome, VideoDryRunPlan):
            _emit_dry_run_plan(outcome, is_json=is_json, output_format=output_format)
        else:
            _emit_direct_video_result(
                cli_command,
                outcome,
                prompt=prompt_to_send,
                is_json=is_json,
                output_format=output_format,
            )

    run_with_handlers(_run, cli_command=cli_command, as_json=is_json, output_format=output_format)


# This is made by Lumen.
async def execute_or_lumen_video_generate(
    client: Any,
    *,
    profile_dir: Path,
    project_id: str | None,
    request: GenerateVideoRequest,
    out_dir: Path | None,
    on_started: VideoStartedCallback | None,
    resolver_kw: dict[str, Any],
) -> VideoResult:
    """Route UUID frames, characters, or ``@Name`` mentions via Lumen direct on flow.google.com."""
    if _is_migrated_host() and lumen_video_studio.supports_lumen_video_direct(client):
        has_uuid_frame = bool(request.start_image_ref_id or request.end_image_ref_id)
        has_entity_gap = bool(
            request.reference_entities
            and (
                request.mode in (Mode.T2V, Mode.I2V)
                or len(request.reference_entity_names) < len(request.reference_entities)
            )
        )
        has_mention = bool(project_id and extract_at_mentions(request.prompt))
        if has_uuid_frame or has_entity_gap or has_mention:
            start_arg = request.start_image_ref_id or (
                str(request.start_image) if request.start_image is not None else None
            )
            end_arg = request.end_image_ref_id or (
                str(request.end_image) if request.end_image is not None else None
            )
            ref_args = tuple(str(p) for p in request.reference_images)
            lumen_req = lumen_video_studio.LumenVideoGenerateRequest(
                mode=request.mode.value,
                prompt=request.prompt,
                aspect=_VIDEO_ASPECT_TO_CLI.get(request.aspect, request.aspect.value),
                model=request.model,
                duration=request.duration,
                resolution=request.resolution,
                count=request.count,
                start_frame=start_arg,
                end_frame=end_arg,
                refs=ref_args,
                reference_entities=request.reference_entities,
                reference_entity_names=request.reference_entity_names,
                max_credits=request.max_credits,
                dry_run=False,
            )
            outcome = await lumen_video_studio.run_lumen_video_generate(
                lumen_req,
                profile_dir=profile_dir,
                project_id=project_id,
                out_dir=out_dir,
                active_client=client,
                on_started=on_started,
            )
            assert isinstance(outcome, VideoResult)
            return outcome
    return await client.generate_video(
        req=request,
        project_id=project_id,
        out_dir=out_dir,
        download=True,
        on_started=on_started,
        **resolver_kw,
    )


# This is made by Lumen.
def lumen_t2v(func: _CmdFn) -> _CmdFn:
    """Wrap ``cli_video.t2v`` with Slice 3.2 options & migrated-host intercept."""

    @lumen_video_gen_options
    @functools.wraps(func)
    def wrapper(
        *args: Any,
        characters: tuple[str, ...] = (),
        seed: int | None = None,
        camera_motion: str | None = None,
        camera_position: str | None = None,
        dry_run: bool = False,
        **kwargs: Any,
    ) -> Any:
        prompt: str = kwargs["prompt"]
        if not needs_lumen_video_generate(
            mode="t2v",
            prompt=prompt,
            characters=characters,
            seed=seed,
            camera_motion=camera_motion,
            camera_position=camera_position,
            dry_run=dry_run,
            project_id=None,
        ):
            return func(*args, **kwargs)
        from gflow_cli import cli_video as _cv

        profile_name = _cv._resolve_profile(kwargs.get("profile"))  # pyright: ignore[reportPrivateUsage]
        pid = default_project(kwargs.get("project_id"), kwargs.get("project_name"), profile_name)
        dur = kwargs.get("duration")
        dispatch_lumen_video_generate(
            mode="t2v",
            prompt=prompt,
            aspect=kwargs["aspect"],
            model=kwargs.get("model"),
            duration=int(dur) if dur is not None else None,
            resolution=kwargs.get("resolution"),
            count=kwargs["count"],
            characters=tuple(characters),
            reference_entities=tuple(kwargs.get("reference_entities") or ()),
            reference_entity_names=tuple(kwargs.get("reference_entity_names") or ()),
            seed=seed,
            camera_motion=camera_motion,
            camera_position=camera_position,
            dry_run=dry_run,
            max_credits=kwargs.get("max_credits"),
            profile_dir=_cv._make_provider_dir(profile_name),  # pyright: ignore[reportPrivateUsage]
            project_id=pid,
            project_name=kwargs.get("project_name"),
            tool_specs=tuple(kwargs.get("tool_specs") or ()),
            out_dir=kwargs.get("out_dir"),
            output_file=kwargs.get("output_file"),
            as_json=bool(kwargs.get("as_json")),
            output_format=kwargs.get("output_format", "table"),
        )
        return None

    return wrapper  # type: ignore[return-value]


# This is made by Lumen.
def lumen_i2v(func: _CmdFn) -> _CmdFn:
    """Wrap ``cli_video.i2v`` with Slice 3.2 options & migrated-host UUID/character intercept."""

    @lumen_video_gen_options
    @functools.wraps(func)
    def wrapper(
        *args: Any,
        characters: tuple[str, ...] = (),
        seed: int | None = None,
        camera_motion: str | None = None,
        camera_position: str | None = None,
        dry_run: bool = False,
        **kwargs: Any,
    ) -> Any:
        if not needs_lumen_video_generate(
            mode="i2v",
            prompt=kwargs.get("prompt") or "",
            characters=characters,
            seed=seed,
            camera_motion=camera_motion,
            camera_position=camera_position,
            dry_run=dry_run,
            project_id=None,
        ):
            return func(*args, **kwargs)
        from gflow_cli import cli_video as _cv

        resolved_image, resolved_prompt = _cv._resolve_i2v_args(  # pyright: ignore[reportPrivateUsage]
            kwargs.get("image"), kwargs.get("prompt"), kwargs.get("initial_frame")
        )
        end_frame = kwargs.get("end_frame") or kwargs.get("end_image_deprecated")
        start_path, start_ref_id = _cv._classify_frame(  # pyright: ignore[reportPrivateUsage]
            resolved_image, "'IMAGE' / '--initial-frame'"
        )
        end_path, end_ref_id = _cv._classify_frame(  # pyright: ignore[reportPrivateUsage]
            end_frame, "'--end-frame'"
        )
        profile_name = _cv._resolve_profile(kwargs.get("profile"))  # pyright: ignore[reportPrivateUsage]
        pid = default_project(kwargs.get("project_id"), kwargs.get("project_name"), profile_name)
        dur = kwargs.get("duration")
        dispatch_lumen_video_generate(
            mode="i2v",
            prompt=resolved_prompt,
            aspect=kwargs["aspect"],
            model=kwargs.get("model"),
            duration=int(dur) if dur is not None else None,
            resolution=kwargs.get("resolution"),
            count=kwargs["count"],
            start_frame=start_ref_id or start_path,
            end_frame=end_ref_id or end_path,
            characters=tuple(characters),
            seed=seed,
            camera_motion=camera_motion,
            camera_position=camera_position,
            dry_run=dry_run,
            max_credits=kwargs.get("max_credits"),
            profile_dir=_cv._make_provider_dir(profile_name),  # pyright: ignore[reportPrivateUsage]
            project_id=pid,
            project_name=kwargs.get("project_name"),
            tool_specs=tuple(kwargs.get("tool_specs") or ()),
            out_dir=kwargs.get("out_dir"),
            output_file=kwargs.get("output_file"),
            as_json=bool(kwargs.get("as_json")),
            output_format=kwargs.get("output_format", "table"),
        )
        return None

    return wrapper  # type: ignore[return-value]


# This is made by Lumen.
def lumen_r2v(func: _CmdFn) -> _CmdFn:
    """Wrap ``cli_video.r2v`` accepting UUID/local ``--ref`` + ``--character`` + camera/dry-run."""

    @lumen_video_gen_options
    @functools.wraps(func)
    def wrapper(
        *args: Any,
        characters: tuple[str, ...] = (),
        seed: int | None = None,
        camera_motion: str | None = None,
        camera_position: str | None = None,
        dry_run: bool = False,
        **kwargs: Any,
    ) -> Any:
        raw_refs: tuple[str, ...] = tuple(kwargs.get("refs") or ())
        ref_entities: tuple[str, ...] = tuple(kwargs.get("reference_entities") or ())
        if not raw_refs and not characters and not ref_entities:
            raise click.UsageError(
                "Missing option '--ref' (provide at least one --ref image/UUID or --character)."
            )
        validated_refs = validate_video_ref_inputs(raw_refs, max_refs=None, command="video r2v")
        kwargs["refs"] = validated_refs
        if not needs_lumen_video_generate(
            mode="r2v",
            prompt=kwargs["prompt"],
            refs=validated_refs,
            characters=characters,
            seed=seed,
            camera_motion=camera_motion,
            camera_position=camera_position,
            dry_run=dry_run,
            project_id=None,
        ):
            return func(*args, **kwargs)
        model = kwargs.get("model")
        if model is not None:
            model_enum = VideoModel.from_cli(model)
            assert model_enum is not None
            cap = reference_cap_for(model_enum)
            if cap == 0:
                raise click.UsageError(f"{model} does not support R2V (reference-to-video).")
            if len(validated_refs) > cap:
                raise click.UsageError(
                    f"{model} accepts at most {cap} reference image(s) (got {len(validated_refs)})."
                )
        from gflow_cli import cli_video as _cv

        profile_name = _cv._resolve_profile(kwargs.get("profile"))  # pyright: ignore[reportPrivateUsage]
        pid = default_project(kwargs.get("project_id"), kwargs.get("project_name"), profile_name)
        dur = kwargs.get("duration")
        dispatch_lumen_video_generate(
            mode="r2v",
            prompt=kwargs["prompt"],
            aspect=kwargs["aspect"],
            model=model,
            duration=int(dur) if dur is not None else None,
            resolution=kwargs.get("resolution"),
            count=kwargs["count"],
            refs=validated_refs,
            characters=tuple(characters),
            reference_entities=ref_entities,
            reference_entity_names=tuple(kwargs.get("reference_entity_names") or ()),
            seed=seed,
            camera_motion=camera_motion,
            camera_position=camera_position,
            dry_run=dry_run,
            max_credits=kwargs.get("max_credits"),
            profile_dir=_cv._make_provider_dir(profile_name),  # pyright: ignore[reportPrivateUsage]
            project_id=pid,
            project_name=kwargs.get("project_name"),
            tool_specs=tuple(kwargs.get("tool_specs") or ()),
            out_dir=kwargs.get("out_dir"),
            output_file=kwargs.get("output_file"),
            as_json=bool(kwargs.get("as_json")),
            output_format=kwargs.get("output_format", "table"),
        )
        return None

    return wrapper  # type: ignore[return-value]


# This is made by Lumen.
def needs_lumen_video_edit(
    *,
    source_media_id: str | None,
    refs: Sequence[str],
    characters: Sequence[str],
    resolution: str | None,
    aspect: str | None,
    dry_run: bool,
) -> bool:
    """True when ``video edit`` should use Lumen's direct ``jIps6`` runner."""
    if not _is_migrated_host():
        return False
    has_uuid_ref = any(is_media_uuid(r.strip()) for r in refs)
    remote_clip_gap = source_media_id is not None and bool(
        refs or resolution == "360p" or aspect is not None
    )
    return bool(dry_run or characters or has_uuid_ref or remote_clip_gap)


# This is made by Lumen.
def lumen_edit(func: _CmdFn) -> _CmdFn:
    """Wrap ``cli_video_edit.edit`` with UUID/local ``--ref``, ``--character``, ``--dry-run``."""

    @lumen_video_edit_options
    @functools.wraps(func)
    def wrapper(
        *args: Any,
        characters: tuple[str, ...] = (),
        dry_run: bool = False,
        **kwargs: Any,
    ) -> Any:
        raw_refs: tuple[str, ...] = tuple(kwargs.get("refs") or ())
        validated_refs = validate_video_ref_inputs(
            raw_refs, max_refs=MAX_EDIT_REFERENCE_IMAGES, command="video edit"
        )
        source: str = kwargs["source"]
        source_media_id = source.strip() if is_media_uuid(source.strip()) else None
        if needs_lumen_video_edit(
            source_media_id=source_media_id,
            refs=validated_refs,
            characters=characters,
            resolution=kwargs.get("resolution"),
            aspect=kwargs.get("aspect"),
            dry_run=dry_run,
        ):
            prompt: str = kwargs["prompt"]
            if not prompt.strip():
                raise click.BadParameter("PROMPT must not be empty.", param_hint="PROMPT")
            from gflow_cli import cli_video_edit as _cve

            is_json = bool(kwargs.get("as_json")) or (
                kwargs.get("output_format") == OutputFormat.JSON.value
            )
            profile_name = _cve._resolve_profile(kwargs.get("profile"))  # pyright: ignore[reportPrivateUsage]
            try:
                pid = resolve_extend_project(
                    project_id=kwargs.get("project_id"),
                    project_name=kwargs.get("project_name"),
                    profile_name=profile_name,
                    media_id=source_media_id,
                    command="video edit",
                )
            except ConfigurationError as exc:
                refuse_unported_extend(
                    exc, is_json, kwargs.get("output_format", "table"), cli_command="video edit"
                )
                return None
            quiet = is_json or kwargs.get("output_format") == OutputFormat.ID.value
            prompt_to_send, _, _ = apply_tool_option(
                prompt, tuple(kwargs.get("tool_specs") or ()), category="video", quiet=quiet
            )
            effective_max = resolve_max_credits(
                kwargs.get("max_credits"), get_settings().max_credits
            )
            req = lumen_video_studio.LumenVideoEditRequest(
                source=source,
                prompt=prompt_to_send,
                refs=validated_refs,
                characters=tuple(characters),
                model=VideoModel.from_cli(kwargs["model"]) or EDIT_DEFAULT_MODEL,
                aspect=kwargs.get("aspect"),
                resolution=kwargs["resolution"].lower() if kwargs.get("resolution") else None,
                max_credits=effective_max,
                dry_run=dry_run,
            )

            async def _run() -> None:
                outcome = await lumen_video_studio.run_lumen_video_edit(
                    req,
                    profile_dir=_cve._make_provider_dir(profile_name),  # pyright: ignore[reportPrivateUsage]
                    project_id=pid,
                    project_name=kwargs.get("project_name"),
                    out_dir=kwargs.get("out_dir"),
                    output_file=kwargs.get("output_file"),
                )
                if isinstance(outcome, VideoDryRunPlan):
                    _emit_dry_run_plan(
                        outcome, is_json=is_json, output_format=kwargs.get("output_format", "table")
                    )
                else:
                    _emit_direct_video_result(
                        "video edit",
                        outcome,
                        prompt=prompt_to_send,
                        is_json=is_json,
                        output_format=kwargs.get("output_format", "table"),
                    )

            run_with_handlers(
                _run,
                cli_command="video edit",
                as_json=is_json,
                output_format=kwargs.get("output_format", "table"),
            )
            return None

        kwargs["refs"] = tuple(Path(r) for r in validated_refs)
        return func(*args, **kwargs)

    return wrapper  # type: ignore[return-value]


# This is made by Lumen.
def lumen_extend(func: _CmdFn) -> _CmdFn:
    """Wrap ``cli_video.extend`` with multi-segment & in-scene ``fZytfe`` chaining."""

    @lumen_video_extend_options
    @functools.wraps(func)
    def wrapper(
        *args: Any,
        characters: tuple[str, ...] = (),
        prompts_file: Path | None = None,
        resolution: str | None = None,
        out_dir: Path | None = None,
        stitch: bool = False,
        insert_at: int | None = None,
        **kwargs: Any,
    ) -> Any:
        raw_refs: tuple[str, ...] = tuple(kwargs.get("refs") or ())
        validated_refs = validate_video_ref_inputs(raw_refs, max_refs=3, command="video extend")
        scene_id = kwargs.get("resume_from") or kwargs.get("scene_id")
        if insert_at is not None and scene_id is None:
            raise click.UsageError("--at requires --scene or --resume-from.")
        if insert_at is not None and insert_at < 0:
            raise click.BadParameter("--at must be >= 0.", param_hint="--at")
        prompts = load_extend_prompts(tuple(kwargs.get("prompts") or ()), prompts_file)
        count = kwargs["segments"] if kwargs.get("segments") is not None else len(prompts)
        has_uuid_ref = any(is_media_uuid(r) for r in validated_refs)
        uses_lumen = bool(
            _is_migrated_host()
            and kwargs.get("seed") is None
            and (
                scene_id is not None
                or insert_at is not None
                or count > 1
                or prompts_file is not None
                or characters
                or resolution is not None
                or out_dir is not None
                or stitch
                or has_uuid_ref
                or bool(kwargs.get("dry_run"))
            )
        )
        if uses_lumen:
            _run_cli_lumen_extend(
                source=kwargs["source"],
                prompts=prompts,
                count=count,
                aspect=kwargs.get("aspect"),
                duration=kwargs.get("duration"),
                resolution=resolution,
                refs=validated_refs,
                characters=tuple(characters),
                scene_id=scene_id,
                scene_position=insert_at,
                jitter=kwargs.get("jitter"),
                stitch=stitch,
                yes=bool(kwargs.get("yes")),
                dry_run=bool(kwargs.get("dry_run")),
                profile=kwargs.get("profile"),
                project_id=kwargs.get("project_id"),
                project_name=kwargs.get("project_name"),
                max_credits=kwargs.get("max_credits"),
                out_dir=out_dir,
                output_file=kwargs.get("output_file"),
                as_json=bool(kwargs.get("as_json")),
                output_format=kwargs.get("output_format", "table"),
            )
            return None

        kwargs["prompts"] = prompts
        kwargs["refs"] = tuple(Path(r) for r in validated_refs)
        return func(*args, **kwargs)

    return wrapper  # type: ignore[return-value]


def _run_cli_lumen_extend(
    *,
    source: str,
    prompts: tuple[str, ...],
    count: int,
    aspect: str | None,
    duration: int | None,
    resolution: str | None,
    refs: tuple[str, ...],
    characters: tuple[str, ...],
    scene_id: str | None,
    scene_position: int | None,
    jitter: str | None,
    stitch: bool,
    yes: bool,
    dry_run: bool,
    profile: str | None,
    project_id: str | None,
    project_name: str | None,
    max_credits: int | None,
    out_dir: Path | None,
    output_file: Path | None,
    as_json: bool,
    output_format: str,
) -> None:
    from gflow_cli import cli_video as _cv

    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _cv._resolve_profile(profile)  # pyright: ignore[reportPrivateUsage]
    media_uuid = source.strip() if is_media_uuid(source.strip()) else None
    try:
        resolved_project = resolve_extend_project(
            project_id=project_id,
            project_name=project_name,
            profile_name=profile_name,
            media_id=media_uuid or (scene_id if scene_id else None),
            command="video extend",
        )
    except ConfigurationError as exc:
        refuse_unported_extend(exc, is_json=is_json, output_format=output_format)
        return
    if not dry_run and not yes and not is_json:
        click.confirm(f"Submit {count} extend segment(s) on flow.google.com?", abort=True)

    req = lumen_video_studio.LumenVideoExtendChainRequest(
        source=source,
        prompts=prompts,
        segments=count,
        aspect=aspect,
        duration=duration,
        resolution=resolution.lower() if resolution is not None else None,
        refs=refs,
        characters=characters,
        scene_id=scene_id,
        scene_position=scene_position,
        jitter_range=resolve_jitter_range(jitter),
        max_credits=resolve_max_credits(max_credits, get_settings().max_credits),
        stitch=stitch,
        dry_run=dry_run,
    )

    pdir = _cv._make_provider_dir(profile_name)  # pyright: ignore[reportPrivateUsage]

    async def _run() -> None:
        outcome = await lumen_video_studio.run_lumen_video_extend_chain(
            req,
            profile_dir=pdir,
            project_id=resolved_project,
            project_name=project_name,
            out_dir=out_dir,
            output_file=output_file,
        )
        if isinstance(outcome, VideoDryRunPlan):
            _emit_dry_run_plan(outcome, is_json=is_json, output_format=output_format)
        else:
            _emit_extend_chain_result(outcome, is_json=is_json, output_format=output_format)

    run_with_handlers(
        _run, cli_command="video extend", as_json=is_json, output_format=output_format
    )


# ---------------------------------------------------------------------------
# `gflow video camera` Click command (Native Flow Camera Controls)
# ---------------------------------------------------------------------------


def _validate_camera_source(source: str | None) -> tuple[str, bool]:
    if source is None or not source.strip():
        raise click.UsageError("SOURCE (Flow video UUID or local video path) is required.")
    cleaned = source.strip()
    if is_media_uuid(cleaned):
        return cleaned, False
    try:
        resolved = Path(cleaned).resolve(strict=True)
    except (OSError, RuntimeError, ValueError) as exc:
        raise click.UsageError(
            f"SOURCE {source!r} is neither a valid Flow UUID nor an existing local video file."
        ) from exc
    if not resolved.is_file():
        raise click.UsageError(f"SOURCE {source!r} is not a file.")
    return str(resolved), True


# This is made by Lumen.
@spends_credits(True)
@click.command(
    "camera",
    short_help="Apply verified Flow camera motion/position controls to a video clip.",
    help=(
        "Apply verified Google Flow camera motion and/or position presets to an existing "
        "Flow video UUID or local video file on flow.google.com.\n\n"
        "Use --list-presets to inspect all 8 motion presets (_.Qjb) and 7 position presets "
        "(_.Pjb) with zero credits spent.\n\n"
        "\b\n"
        "Examples:\n"
        "  gflow video camera --list-presets\n"
        "  gflow video camera <VIDEO_UUID> --project <PID> --motion dolly-in --dry-run\n"
        "  gflow video camera <VIDEO_UUID> --project <PID> --motion orbit-left --position high "
        "--max-credits 30"
    ),
)
@click.argument("source", required=False, default=None)
@click.option(
    "--list-presets",
    "list_presets",
    is_flag=True,
    default=False,
    help="List all bundle-verified Flow camera motion and position presets (0 credits).",
)
@click.option(
    "--motion",
    "motion",
    default=None,
    type=click.Choice(CAMERA_MOTION_CHOICES, case_sensitive=False),
    help="Verified Flow camera motion preset (_.Qjb).",
)
@click.option(
    "--position",
    "position",
    default=None,
    type=click.Choice(CAMERA_POSITION_CHOICES, case_sensitive=False),
    help="Verified Flow camera position preset (_.Pjb).",
)
@click.option(
    "--prompt",
    "prompt",
    default=None,
    help="Optional extra camera/scene direction appended after the verified preset directive.",
)
@click.option(
    "--ref",
    "refs",
    multiple=True,
    type=str,
    help=(
        f"Optional reference image (local path or UUID; repeat, up to {MAX_EDIT_REFERENCE_IMAGES})."
    ),
)
@click.option(
    "--character",
    "characters",
    multiple=True,
    help="Optional character entity UUID or display name (repeatable).",
)
@click.option(
    "--model",
    "model",
    default="omni-1.2",
    show_default=True,
    type=click.Choice(_CAMERA_MODELS),
    help="Flow V2V edit model for clip camera moves (default omni-1.2).",
)
@click.option(
    "--aspect",
    "aspect",
    default=None,
    type=click.Choice(["9:16", "16:9"]),
    help="Output aspect ratio (defaults to source clip aspect).",
)
@click.option(
    "--resolution",
    "resolution",
    default=None,
    type=click.Choice(["360p", "720p"], case_sensitive=False),
    help="Output resolution ('360p' or '720p').",
)
@click.option(
    "--project",
    "project_id",
    default=None,
    callback=_validate_project_id,
    help="Flow project ID (required when SOURCE is an uncatalogued remote video UUID).",
)
@click.option(
    "--project-name",
    "--project-title",
    "project_name",
    default=None,
    envvar="GFLOW_CLI_PROJECT_NAME",
    type=str,
    help="Human-readable project title when creating a fresh project for a local video.",
)
@click.option(
    "--max-credits",
    type=click.IntRange(min=0),
    default=None,
    help="Refuse before submit if Flow's live HTrJv quote exceeds this cap.",
)
@no_max_credits_option
@click.option(
    "--dry-run",
    "dry_run",
    is_flag=True,
    default=False,
    help="Resolve source/presets & live HTrJv credit quote without spending credits.",
)
@click.option(
    "--out",
    "--out-dir",
    "out_dir",
    default=None,
    type=click.Path(file_okay=False, path_type=Path),
    help="Directory to save the output mp4. Defaults to tmp/.",
)
@out_file_option(help="Explicit output file path for the camera-adjusted clip.")
@click.option("--profile", default=None, help="Profile name (overrides default).")
@output_format_option(has_out_file=True)
def camera(  # noqa: PLR0913
    source: str | None,
    list_presets: bool,
    motion: str | None,
    position: str | None,
    prompt: str | None,
    refs: tuple[str, ...],
    characters: tuple[str, ...],
    model: str,
    aspect: str | None,
    resolution: str | None,
    project_id: str | None,
    project_name: str | None,
    max_credits: int | None,
    dry_run: bool,
    out_dir: Path | None,
    output_file: Path | None,
    profile: str | None,
    as_json: bool,
    output_format: str = "table",
) -> None:
    """Apply verified Flow camera motion/position controls to SOURCE."""
    is_json = as_json or output_format == OutputFormat.JSON.value
    if list_presets:
        _emit_camera_presets(is_json=is_json, output_format=output_format)
        return

    resolved_source, is_local = _validate_camera_source(source)
    if motion is None and position is None:
        raise click.UsageError(
            "Provide --motion and/or --position (run `gflow video camera --list-presets`)."
        )
    validated_refs = validate_video_ref_inputs(
        refs, max_refs=MAX_EDIT_REFERENCE_IMAGES, command="video camera"
    )
    profile_name = _resolve_profile(profile)
    resolved_project = default_project(project_id, project_name, profile_name)
    if not is_local and resolved_project is None:
        try:
            resolved_project = resolve_extend_project(
                project_id=project_id,
                project_name=project_name,
                profile_name=profile_name,
                media_id=resolved_source,
                command="video camera",
            )
        except ConfigurationError as exc:
            refuse_unported_extend(
                exc, is_json=is_json, output_format=output_format, cli_command="video camera"
            )
            return

    req = lumen_video_studio.LumenVideoCameraRequest(
        source=resolved_source,
        motion=motion,
        position=position,
        prompt=prompt,
        refs=validated_refs,
        characters=characters,
        model=VideoModel.from_cli(model) or EDIT_DEFAULT_MODEL,
        aspect=aspect,
        resolution=resolution.lower() if resolution is not None else None,
        max_credits=resolve_max_credits(max_credits, get_settings().max_credits),
        dry_run=dry_run,
    )

    async def _run() -> None:
        outcome = await lumen_video_studio.run_lumen_video_camera(
            req,
            profile_dir=_make_provider_dir(profile_name),
            project_id=resolved_project,
            project_name=project_name,
            out_dir=out_dir,
            output_file=output_file,
        )
        if isinstance(outcome, VideoDryRunPlan):
            _emit_dry_run_plan(outcome, is_json=is_json, output_format=output_format)
        else:
            _emit_camera_result(outcome, is_json=is_json, output_format=output_format)

    run_with_handlers(
        _run, cli_command="video camera", as_json=is_json, output_format=output_format
    )


# This is made by Lumen.
def register_lumen_video_commands(video_group: click.Group) -> None:
    """Register Lumen video subcommands (``video camera``, ``video upload``) on ``gflow video``."""
    from gflow_cli.cli_video_upload import upload as video_upload

    video_group.add_command(camera)
    video_group.add_command(video_upload, name="upload")


__all__ = [
    "camera",
    "dispatch_lumen_video_generate",
    "load_extend_prompts",
    "lumen_edit",
    "lumen_extend",
    "lumen_i2v",
    "lumen_r2v",
    "lumen_t2v",
    "lumen_video_edit_options",
    "lumen_video_extend_options",
    "lumen_video_gen_options",
    "needs_lumen_video_edit",
    "needs_lumen_video_generate",
    "register_lumen_video_commands",
    "validate_video_ref_inputs",
]
