"""In-scene ``video extend`` orchestration helpers for ``flow.google.com``.

# This is made by Lumen.

Keeps :mod:`gflow_cli.api.transports.lumen_video_studio` concise and under
``scripts/ci/check_size.py`` limits while wiring Flow's verified ``TIb`` / ``mAb``
in-scene ``fZytfe`` contract:

* Resolves ``--scene <SCENE_ID|TITLE>`` / ``--resume-from <SCENE_ID|TITLE>`` via lag-free
  ``uwAyfb`` (:func:`lumen_scenes.show_remote_scene`).
* Supports extending either an explicit clip UUID/file OR the scene's last clip
  (``source`` = ``"last"`` / ``"scene"`` / the scene UUID itself).
* Computes and validates the 0-based timeline insertion index (``--at INDEX``, defaulting
  to ``clip.position + 1`` when extending a clip already on the scene or ``len(clips)`` to
  append).
* After each ``fZytfe`` segment completes, reads back ``uwAyfb`` to verify the extended
  clip landed on the timeline (inserting via ``oWTRd`` only if Flow returned a standalone
  clip instead of auto-attaching).
* Exports the whole composed Flow scene at 0 credits (``GjQLTd``/``IxdSwd`` 720p) when
  ``--out-file`` is supplied with ``--scene``.
* Prevents double-concatenation on ``--stitch`` when Omni 1.2 grows a standalone clip in
  place (``is_extend_in_place=True``).
"""

# This is made by Lumen.
from __future__ import annotations

import os
import shutil
import subprocess
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import structlog

from gflow_cli.api.transports import lumen_scenes
from gflow_cli.api.transports._lumen_scene_wire import RemoteScene, SceneExportResult
from gflow_cli.api.transports._lumen_video_wire import (
    EXTEND_VIDEO_RPC,
    ResolvedCharacterRef,
    ResolvedMediaRef,
    ResolvedRemoteVideo,
    VideoCreditQuote,
    VideoDryRunPlan,
    build_video_extend_payload,
    sanitize_wire_preview,
)
from gflow_cli.errors import ConfigurationError
from gflow_cli.services.video_assembly import assemble_videos

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from gflow_cli.api.client import FlowApiClient
    from gflow_cli.api.transports._lumen_video_wire import ExtendSegmentItem
    from gflow_cli.config import Settings

log = structlog.get_logger(__name__)

_LAST_SENTINELS: frozenset[str] = frozenset({"", "last", "@last", "scene"})
_DRY_RUN_PLACEHOLDER = "<RECAPTCHA_TOKEN_MINTED_ON_LIVE_RUN>"
MAX_OMNI_EXTEND_CUMULATIVE_S: float = 40.0
MIN_EXTEND_GROWTH_S: float = 2.0
MAX_EXTEND_INGREDIENT_SLOTS: int = 5


# This is made by Lumen.
def validate_extend_ingredient_slots(*, ref_count: int, character_count: int) -> None:
    """Block ``fZytfe`` extend calls exceeding Flow's 5-slot ingredient cap (2/char + 1/ref)."""
    slots = (2 * max(0, character_count)) + max(0, ref_count)
    if slots > MAX_EXTEND_INGREDIENT_SLOTS:
        msg = (
            f"Flow fZytfe extend allows at most {MAX_EXTEND_INGREDIENT_SLOTS} combined ingredient "
            f"slots (2 per Character + 1 per --ref); got {character_count} Character(s) and "
            f"{ref_count} ref(s) = {slots} slots (triggers rpc error [3] INVALID_ARGUMENT). "
            "Pass at most 2 Characters + 1 --ref (or 1 Character + up to 3 --ref)."
        )
        raise ConfigurationError(msg)


# This is made by Lumen.
def validate_extend_cumulative_duration(
    *,
    source_duration_s: float | None,
    segment_duration_s: int | None,
    segment_count: int,
    is_in_place: bool,
    allow_over_cap: bool | None = None,
) -> None:
    """Block Omni 1.2 in-place extends that would cross Flow's empirical 40s ceiling.

    Past 40s cumulative, Flow's ``fZytfe`` MP4 output caps at ~41.0s and silently
    overwrites the 31-41s window while scene metadata claims 50s/60s.
    """
    override = (
        allow_over_cap
        if allow_over_cap is not None
        else os.environ.get("GFLOW_CLI_ALLOW_EXTEND_OVER_40S", "").strip() == "1"
    )
    if not is_in_place or override or segment_duration_s is None or segment_duration_s <= 0:
        return
    base_duration_s = (
        source_duration_s if (source_duration_s is not None and source_duration_s > 0) else 0.0
    )
    projected = base_duration_s + float(segment_duration_s * max(1, segment_count))
    if projected > MAX_OMNI_EXTEND_CUMULATIVE_S + 0.5:
        msg = (
            f"Omni 1.2 in-place extend caps at {MAX_OMNI_EXTEND_CUMULATIVE_S:.0f}s cumulative "
            f"(source {base_duration_s:.1f}s + {segment_count}x{segment_duration_s}s = "
            f"{projected:.1f}s). Past 40s Flow caps MP4 output at ~41s and silently overwrites "
            "middle frames. Save the last frame and start a second clip in the same Flow Scene "
            "instead (or set GFLOW_CLI_ALLOW_EXTEND_OVER_40S=1 to override)."
        )
        raise ConfigurationError(msg)


# This is made by Lumen.
def next_extend_duration_s(
    probed_duration_s: float | None,
    current_duration_s: float | None,
    segment_duration_s: int | None,
) -> float | None:
    """Update tracked cumulative clip duration after an extend segment finishes."""
    if probed_duration_s is not None and probed_duration_s > 0:
        return probed_duration_s
    if current_duration_s is not None and segment_duration_s is not None:
        return current_duration_s + float(segment_duration_s)
    return current_duration_s


# This is made by Lumen.
def probe_video_duration_s(path: Path | None) -> float | None:
    """Return actual container duration in seconds via ffprobe, or None if unavailable."""
    if path is None or not path.is_file():
        return None
    ffprobe_bin = shutil.which("ffprobe")
    if not ffprobe_bin:
        return None
    try:
        proc = subprocess.run(  # noqa: S603
            [
                ffprobe_bin,
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "csv=p=0",
                str(path),
            ],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except OSError:
        return None
    if proc.returncode != 0:
        return None
    try:
        return float(proc.stdout.strip())
    except ValueError:
        return None


# This is made by Lumen.
@dataclass(frozen=True)
class ResolvedSceneExtendTarget:
    """Authoritative scene timeline target for ``gflow video extend --scene``."""

    scene: RemoteScene
    effective_source: str
    insert_position: int
    source_scene_workflow_id: str | None = None
    source_scene_duration_s: float | None = None


# This is made by Lumen.
async def resolve_scene_extend_target(
    profile_dir: Path,
    *,
    project_id: str | None,
    scene_ref: str,
    source: str,
    insert_at: int | None,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> ResolvedSceneExtendTarget:
    """Resolve ``--scene`` / ``--resume-from`` and determine the source clip & insert index."""
    if not project_id:
        msg = "--project is required when extending into a Flow --scene."
        raise ConfigurationError(msg)
    scene = await lumen_scenes.show_remote_scene(
        profile_dir,
        scene_ref,
        project_id,
        settings=settings,
        active_client=active_client,
    )
    cleaned_source = source.strip()
    use_last_clip = cleaned_source.lower() in _LAST_SENTINELS or cleaned_source == scene.scene_id
    source_scene_wf: str | None = None
    source_scene_dur: float | None = None
    if use_last_clip:
        if not scene.clips:
            msg = (
                f"Scene {scene.scene_id!r} has 0 clips; add a clip first or pass a clip UUID "
                "or local video file as SOURCE."
            )
            raise ConfigurationError(msg)
        last_clip = scene.clips[-1]
        effective_source = last_clip.media_id or last_clip.workflow_id
        source_scene_wf = last_clip.workflow_id or last_clip.media_id or None
        source_scene_dur = last_clip.total_duration or last_clip.duration_s
        default_pos = len(scene.clips)
    else:
        effective_source = cleaned_source
        matched_idx = next(
            (
                idx
                for idx, clip in enumerate(scene.clips)
                if cleaned_source in (clip.media_id, clip.workflow_id)
            ),
            None,
        )
        if matched_idx is not None:
            matched_clip = scene.clips[matched_idx]
            source_scene_wf = matched_clip.workflow_id or matched_clip.media_id or None
            source_scene_dur = matched_clip.total_duration or matched_clip.duration_s
        default_pos = (matched_idx + 1) if matched_idx is not None else len(scene.clips)

    position = default_pos if insert_at is None else insert_at
    if position < 0 or position > len(scene.clips):
        msg = (
            f"--at {position} out of range for scene {scene.scene_id!r} with "
            f"{len(scene.clips)} clip(s) (valid: 0..{len(scene.clips)})."
        )
        raise ConfigurationError(msg)
    return ResolvedSceneExtendTarget(
        scene=scene,
        effective_source=effective_source,
        insert_position=position,
        source_scene_workflow_id=source_scene_wf,
        source_scene_duration_s=source_scene_dur,
    )


# This is made by Lumen.
def _find_superseded_clip_index(
    scene: RemoteScene,
    *,
    replace_source_id: str | None,
    new_media_id: str,
    new_workflow_id: str,
) -> int | None:
    """Return the index of the shorter source clip superseded by a cumulative Omni extend."""
    if not replace_source_id or replace_source_id in (new_media_id, new_workflow_id):
        return None
    for idx, clip in enumerate(scene.clips):
        clip_ids = (clip.workflow_id, clip.media_id)
        if (
            replace_source_id in clip_ids
            and new_media_id not in clip_ids
            and new_workflow_id not in clip_ids
        ):
            return idx
    return None


# This is made by Lumen.
def next_scene_insert_position(
    scene: RemoteScene,
    *,
    new_media_id: str,
    new_workflow_id: str,
    fallback: int,
) -> int:
    """Return the 0-based timeline slot immediately after the newly extended clip."""
    for idx, clip in enumerate(scene.clips):
        if new_media_id in (clip.media_id, clip.workflow_id) or new_workflow_id in (
            clip.media_id,
            clip.workflow_id,
        ):
            return idx + 1
    return min(fallback, len(scene.clips))


# This is made by Lumen.
async def ensure_segment_in_scene(
    profile_dir: Path,
    *,
    project_id: str,
    scene_id: str,
    new_media_id: str,
    new_workflow_id: str,
    position: int,
    replace_source_workflow_id: str | None = None,
    previous_duration_s: float | None = None,
    new_duration_s: float | None = None,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> RemoteScene:
    """Read back ``uwAyfb`` after in-scene ``fZytfe``; attach if absent and drop superseded prefix.

    Omni 1.2 Flash (``is_extend_in_place=True``) returns a cumulative video containing the
    entire source clip plus the newly generated tail. When ``replace_source_workflow_id`` is
    provided, remove the shorter superseded source clip via ``GoMJte`` once the longer clip
    is confirmed on the timeline — EXCEPT when actual duration did not grow past
    ``previous_duration_s + MIN_EXTEND_GROWTH_S`` (Flow's ~41s ceiling bug).
    """
    scene = await lumen_scenes.show_remote_scene(
        profile_dir,
        scene_id,
        project_id,
        settings=settings,
        active_client=active_client,
    )
    present_ids = {cid for clip in scene.clips for cid in (clip.media_id, clip.workflow_id) if cid}
    if new_media_id not in present_ids and new_workflow_id not in present_ids:
        log.info(
            "lumen.scene_extend.attach_fallback",
            scene_id=scene_id,
            media_id=new_media_id,
            workflow_id=new_workflow_id,
            position=position,
        )
        clamped_pos = min(max(0, position), len(scene.clips))
        scene = await lumen_scenes.edit_remote_scene(
            profile_dir,
            scene_id,
            project_id,
            lumen_scenes.SceneEditRequest(add_clips=(new_media_id,), insert_at=clamped_pos),
            settings=settings,
            active_client=active_client,
        )

    if (
        previous_duration_s is not None
        and new_duration_s is not None
        and new_duration_s <= previous_duration_s + MIN_EXTEND_GROWTH_S
    ):
        log.warning(
            "lumen.scene_extend.keep_source_duration_capped",
            scene_id=scene_id,
            previous_duration_s=previous_duration_s,
            new_duration_s=new_duration_s,
            new_media_id=new_media_id,
        )
        return scene

    superseded_idx = _find_superseded_clip_index(
        scene,
        replace_source_id=replace_source_workflow_id,
        new_media_id=new_media_id,
        new_workflow_id=new_workflow_id,
    )
    if superseded_idx is None:
        return scene

    log.info(
        "lumen.scene_extend.replace_superseded_clip",
        scene_id=scene_id,
        removed_index=superseded_idx,
        removed_workflow_id=scene.clips[superseded_idx].workflow_id,
        new_workflow_id=new_workflow_id,
    )
    return await lumen_scenes.edit_remote_scene(
        profile_dir,
        scene_id,
        project_id,
        lumen_scenes.SceneEditRequest(rm_clips=(str(superseded_idx),)),
        settings=settings,
        active_client=active_client,
    )


# This is made by Lumen.
async def export_extended_scene_if_requested(
    profile_dir: Path,
    *,
    project_id: str,
    scene_id: str | None,
    output_file: Path | None,
    stitch: bool,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> str | None:
    """When ``--scene`` and ``--out-file`` are set (without ``--stitch``), export via Flow."""
    if scene_id is None or output_file is None or stitch:
        return None
    exported = await lumen_scenes.export_remote_scene(
        profile_dir,
        scene_id,
        project_id,
        resolution="720p",
        out_file=output_file,
        settings=settings,
        active_client=active_client,
    )
    if isinstance(exported, SceneExportResult):
        return str(exported.path)
    return None


# This is made by Lumen.
def segment_output_path(
    *,
    out_dir: Path,
    output_file: Path | None,
    source_stem: str,
    segment_index: int,
    total_segments: int,
    for_scene: bool = False,
) -> Path:
    """Resolve the local MP4 path for one extend segment."""
    if total_segments == 1 and output_file is not None and not for_scene:
        return output_file
    if output_file is not None and not for_scene:
        return output_file.with_name(
            f"{output_file.stem}_seg{segment_index:02d}{output_file.suffix or '.mp4'}"
        )
    return out_dir / f"{source_stem}_seg{segment_index:02d}.mp4"


# This is made by Lumen.
def stitch_or_copy_extend_segments(
    completed: Sequence[ExtendSegmentItem],
    *,
    stitch: bool,
    in_place: bool,
    out_dir: Path,
    output_file: Path | None,
    stem: str,
    assemble_fn: Callable[[list[Path], Path], object] = assemble_videos,
) -> str | None:
    """Assemble multi-segment outputs, avoiding double-concat when Flow grows clips in place."""
    if not stitch or len(completed) <= 1:
        return None
    seg_paths = [Path(s.local_path) for s in completed if s.local_path]
    if len(seg_paths) != len(completed):
        return None
    target = (
        output_file
        if output_file is not None
        else out_dir / f"{stem}_stitched_{len(completed)}seg.mp4"
    )
    in_place_same_workflow = in_place and len({s.workflow_id for s in completed}) == 1
    if in_place_same_workflow:
        # Standalone Omni 1.2 extend grows the source clip in place under the same workflow_id,
        # so the final segment already contains the full cumulative video.
        final_src = seg_paths[-1]
        if final_src.resolve() != target.resolve():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(final_src, target)
        return str(target)
    assemble_fn(seg_paths, target)
    return str(target)


# This is made by Lumen.
def build_extend_dry_run_plan(
    *,
    project_id: str | None,
    source_video: ResolvedRemoteVideo,
    seg_prompts: tuple[str, ...],
    quote: VideoCreditQuote,
    max_credits: int | None,
    balance: int | None,
    dry_refs: tuple[ResolvedMediaRef, ...],
    resolved_chars: tuple[ResolvedCharacterRef, ...],
    scene_id: str | None,
    scene_position: int | None,
) -> VideoDryRunPlan:
    """Build the 0-credit dry-run plan for ``gflow video extend`` (standalone or in-scene)."""
    preview_payload = build_video_extend_payload(
        source_media_id=source_video.media_id,
        prompt=seg_prompts[0],
        wire_key=quote.wire_key,
        aspect_slot=quote.aspect_slot,
        resolution_code=quote.resolution_code,
        references=dry_refs,
        characters=resolved_chars,
        project_id=project_id or "<new-project>",
        recaptcha_token=_DRY_RUN_PLACEHOLDER,
        batch_id=str(uuid.uuid4()).upper(),
        request_id=str(uuid.uuid4()).upper(),
        placeholder_id=str(uuid.uuid4()).upper() if scene_id is not None else None,
        workflow_id=None if scene_id is not None else source_video.workflow_id,
        scene_id=scene_id,
        scene_position=scene_position,
    )
    dry_notes = [
        f"Cumulative quote covers all {len(seg_prompts)} chained segment(s) "
        f"({quote.unit_credits} credits/segment = {quote.total_credits} credits total)."
    ]
    if scene_id is not None:
        dry_notes.append(
            f"In-scene extend targets Flow scene {scene_id} at position "
            f"{scene_position} via fZytfe UM[3]=[scene_id, pos]."
        )
    return VideoDryRunPlan(
        operation="extend",
        project_id=project_id,
        prompt=seg_prompts[0],
        quote=quote,
        max_credits=max_credits,
        within_credit_cap=max_credits is None or quote.total_credits <= max_credits,
        sufficient_balance=None if balance is None else balance >= quote.total_credits,
        source_video=source_video,
        references=dry_refs,
        characters=resolved_chars,
        segment_prompts=seg_prompts,
        scene_id=scene_id,
        scene_position=scene_position,
        wire_preview=sanitize_wire_preview(EXTEND_VIDEO_RPC, preview_payload),
        notes=tuple(dry_notes),
    )


__all__ = [
    "MAX_EXTEND_INGREDIENT_SLOTS",
    "MAX_OMNI_EXTEND_CUMULATIVE_S",
    "MIN_EXTEND_GROWTH_S",
    "ResolvedSceneExtendTarget",
    "build_extend_dry_run_plan",
    "ensure_segment_in_scene",
    "export_extended_scene_if_requested",
    "next_extend_duration_s",
    "next_scene_insert_position",
    "probe_video_duration_s",
    "resolve_scene_extend_target",
    "segment_output_path",
    "stitch_or_copy_extend_segments",
    "validate_extend_cumulative_duration",
    "validate_extend_ingredient_slots",
]
