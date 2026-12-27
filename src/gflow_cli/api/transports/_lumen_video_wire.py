"""Pure wire builders, HTrJv quote engine, camera presets, and DTOs for Lumen video studio.

# This is made by Lumen.

Zero I/O, zero Playwright/httpx dependencies, zero signed CDN URLs in any public DTO.

Every RPC ID, protobuf array slot, HTrJv pricing slot, and Camera Control enum in this module
was verified directly against Flow's live production frontend bundle
(``boq_labs-ai-sandbox-frontend_20261120.00_p0``, ``lHb`` / ``Exb`` / ``Dxb`` / ``_.Pjb`` /
``_.Qjb``) and live ``HTrJv`` catalog on ``flow.google.com``:

* ``YhhmEf`` (``TEXT`` / ``_.Ny``) — text-to-video
* ``eb1hJf`` (``START_FRAME`` / ``_.My``) — start-frame image-to-video
* ``nprQif`` (``START_END_FRAMES`` / ``_.Ly``) — start+end frame interpolation
* ``MZZa6b`` (``REFERENCES`` / ``_.Ky``) — reference images and/or character entities
* ``jIps6`` (``EDIT_VIDEO`` / ``_.Fy``) — video-to-video editing (clip + 0-5 refs + characters)
* ``fZytfe`` (``EXTEND_VIDEO`` / ``_.Jy``) — video extension (clip + 0-3 refs + characters)
* ``jwpduf`` — async video status poll

Verified protocol constraints on ``flow.google.com`` (Nov 2026):
* **Seed:** None of the six video generation/edit/extend RPCs above accept a ``seed`` field
  in Flow's protobuf schema (only ``p0UkFb`` upsampling writes ``seed`` at slot 4).
* **Camera Controls:** Flow defines 8 verified camera motion presets (``_.Qjb``) and 7 verified
  camera position presets (``_.Pjb``) with integer ``mq`` codes. Dedicated legacy Veo 2 / Veo 3
  reshoot keys (``veo_2_camera_control``, ``veo_3_0_reshoot_*``) appear only in ``HTrJv`` slot 3
  (historical display-name map) and are absent from slot 4 active models; ``_.Mkb.VIDEO_CAMERA``
  has no active frontend caller. On active ``flow.google.com``, camera motion/repositioning on
  an existing clip executes via ``jIps6`` (``macaron_cookie_edit`` / ``abra_edit``) and
  generation-time camera presets compose verified camera direction onto the prompt.
"""

# This is made by Lumen.
from __future__ import annotations

import copy
import json
import math
import re
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, cast

from gflow_cli._errors.flow_api import CONTENT_SAFETY_REASONS
from gflow_cli.api.refusal import unusual_activity_refusal
from gflow_cli.api.transports.batchexecute import (
    UNUSUAL_ACTIVITY_REASON,
    GenerationRecord,
    rpc_errors,
)
from gflow_cli.api.transports.frame_builder import build_rpc_body, centred_crop
from gflow_cli.api.video import VideoModel, VideoResult, VideoStatus
from gflow_cli.errors import ConfigurationError

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

# ---------------------------------------------------------------------------
# Verified RPC IDs, wire enums, and protocol constants
# ---------------------------------------------------------------------------

# This is made by Lumen.
T2V_RPC = "YhhmEf"
START_FRAME_RPC = "eb1hJf"
START_END_FRAMES_RPC = "nprQif"
REFERENCES_RPC = "MZZa6b"
EDIT_VIDEO_RPC = "jIps6"
EXTEND_VIDEO_RPC = "fZytfe"
POLL_VIDEO_RPC = "jwpduf"

VIDEO_WRITE_RPCS: frozenset[str] = frozenset(
    {
        T2V_RPC,
        START_FRAME_RPC,
        START_END_FRAMES_RPC,
        REFERENCES_RPC,
        EDIT_VIDEO_RPC,
        EXTEND_VIDEO_RPC,
    }
)

VIDEO_ASPECT_WIRE: Mapping[str, int] = MappingProxyType({"9:16": 1, "16:9": 2})
VIDEO_RESOLUTION_WIRE: Mapping[str, int] = MappingProxyType({"720p": 1, "360p": 4})

# This is made by Lumen.
#: Flow video requirement capability codes decoded from HTrJv usage[7] / _.oL.
REQ_PROMPT = 1
REQ_START_FRAME = 5
REQ_REF_IMAGE = 6
REQ_END_FRAME = 7
REQ_EXTEND = 14
REQ_AUDIO = 18
REQ_ENTITY = 19
REQ_EDIT_VIDEO = 20

# This is made by Lumen.
#: CLI model alias / VideoModel enum -> HTrJv family_id in root[4].
VIDEO_FAMILY_BY_MODEL: Mapping[VideoModel, str] = MappingProxyType(
    {
        VideoModel.OMNI_1_2_FLASH: "macaron_cookie",
        VideoModel.OMNI_FLASH: "abra",
        VideoModel.VEO_3_1_LITE: "veo_3_1_lite",
        VideoModel.VEO_3_1_FAST: "veo_3_1_fast",
        VideoModel.VEO_3_1_QUALITY: "veo_3_1_quality",
        VideoModel.VEO_3_1_LITE_LOWER_PRIORITY: "veo_3_1_lite_low_priority",
    }
)

VIDEO_SEED_UNSUPPORTED_NOTE = (
    "flow.google.com video generation, edit, and extend RPCs (YhhmEf, eb1hJf, nprQif, "
    "MZZa6b, jIps6, fZytfe) do not expose a seed field in Flow's wire schema (only video "
    "upsampling p0UkFb carries a seed slot)."
)

CAMERA_WIRE_STATUS = (
    "Flow's 8 motion presets (_.Qjb) and 7 position presets (_.Pjb) are verified from "
    "flow.google.com's frontend bundle. Legacy veo_2_camera_control / veo_3_0_reshoot_* "
    "keys are retired from HTrJv active models; clip camera moves execute via Flow's active "
    "V2V edit RPC jIps6 (macaron_cookie_edit / abra_edit)."
)

VideoOperationKind = Literal["t2v", "i2v", "i2v_fl", "r2v", "edit", "extend", "camera"]
CameraPresetKind = Literal["motion", "position"]

_AT_MENTION_RE = re.compile(
    r"(?<![\w@])@("
    r"[A-Z][A-Za-z0-9'-]+(?:\s+[A-Z][A-Za-z0-9'-]+){1,2}"
    r"|[A-Za-z0-9][A-Za-z0-9._-]{0,63}"
    r")"
)
_REF_ALIAS_RE = re.compile(r"^ref\d+$", re.IGNORECASE)


# ---------------------------------------------------------------------------
# Verified Flow Camera Control Presets (bundle_1.js _.Pjb & _.Qjb)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class CameraPreset:
    """One verified Flow camera motion or position preset from ``_.Qjb`` / ``_.Pjb``."""

    cli_name: str
    flow_key: str
    kind: CameraPresetKind
    label: str
    wire_enum: int
    preview_asset: str
    prompt_directive: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize preset to stable JSON-ready primitives."""
        return {
            "cli_name": self.cli_name,
            "flow_key": self.flow_key,
            "kind": self.kind,
            "label": self.label,
            "wire_enum": self.wire_enum,
            "preview_asset": self.preview_asset,
        }


# This is made by Lumen.
CAMERA_MOTION_PRESETS: tuple[CameraPreset, ...] = (
    CameraPreset(
        cli_name="dolly-in",
        flow_key="DOLLY_IN",
        kind="motion",
        label="Dolly in",
        wire_enum=2,
        preview_asset="/website/flow/flow_camera/Dolly_in.mp4",
        prompt_directive="Smoothly dolly the camera forward toward the subject (dolly in).",
    ),
    CameraPreset(
        cli_name="dolly-out",
        flow_key="DOLLY_OUT",
        kind="motion",
        label="Dolly out",
        wire_enum=3,
        preview_asset="/website/flow/flow_camera/Dolly_out.mp4",
        prompt_directive="Smoothly pull the camera backward away from the subject (dolly out).",
    ),
    CameraPreset(
        cli_name="orbit-right",
        flow_key="ORBIT_RIGHT",
        kind="motion",
        label="Orbit right",
        wire_enum=4,
        preview_asset="/website/flow/flow_camera/Orbit_right.mp4",
        prompt_directive="Orbit the camera smoothly around the subject to the right (orbit right).",
    ),
    CameraPreset(
        cli_name="orbit-left",
        flow_key="ORBIT_LEFT",
        kind="motion",
        label="Orbit left",
        wire_enum=5,
        preview_asset="/website/flow/flow_camera/Orbit_left.mp4",
        prompt_directive="Orbit the camera smoothly around the subject to the left (orbit left).",
    ),
    CameraPreset(
        cli_name="orbit-up",
        flow_key="ORBIT_UP",
        kind="motion",
        label="Orbit up",
        wire_enum=6,
        preview_asset="/website/flow/flow_camera/Orbit_up.mp4",
        prompt_directive="Arc the camera smoothly upward over the subject (orbit up).",
    ),
    CameraPreset(
        cli_name="orbit-down",
        flow_key="ORBIT_DOWN",
        kind="motion",
        label="Orbit down",
        wire_enum=7,
        preview_asset="/website/flow/flow_camera/Orbit_down.mp4",
        prompt_directive="Arc the camera smoothly downward around the subject (orbit down).",
    ),
    CameraPreset(
        cli_name="dolly-in-zoom-out",
        flow_key="DOLLY_IN_ZOOM_OUT",
        kind="motion",
        label="Dolly in zoom out",
        wire_enum=22,
        preview_asset="/website/flow/flow_camera/Dolly_in_zoom_out.mp4",
        prompt_directive=(
            "Execute a vertigo dolly-in while zooming out, keeping the subject framed while "
            "expanding background perspective (dolly in zoom out)."
        ),
    ),
    CameraPreset(
        cli_name="dolly-out-zoom-in",
        flow_key="DOLLY_OUT_ZOOM_IN",
        kind="motion",
        label="Dolly out zoom in",
        wire_enum=35,
        preview_asset="/website/flow/flow_camera/Dolly_out_zoom_in.mp4",
        prompt_directive=(
            "Execute a vertigo dolly-out while zooming in, keeping the subject framed while "
            "compressing background perspective (dolly out zoom in)."
        ),
    ),
)

# This is made by Lumen.
CAMERA_POSITION_PRESETS: tuple[CameraPreset, ...] = (
    CameraPreset(
        cli_name="center",
        flow_key="CENTER",
        kind="position",
        label="Centre",
        wire_enum=8,
        preview_asset="/website/flow/flow_camera/Center.mp4",
        prompt_directive="Position the camera centered at eye level on the subject (Centre).",
    ),
    CameraPreset(
        cli_name="left",
        flow_key="LEFT",
        kind="position",
        label="Left",
        wire_enum=31,
        preview_asset="/website/flow/flow_camera/Left.mp4",
        prompt_directive="Reposition the camera to the left side angle of the scene (Left).",
    ),
    CameraPreset(
        cli_name="right",
        flow_key="RIGHT",
        kind="position",
        label="Right",
        wire_enum=32,
        preview_asset="/website/flow/flow_camera/Right.mp4",
        prompt_directive="Reposition the camera to the right side angle of the scene (Right).",
    ),
    CameraPreset(
        cli_name="high",
        flow_key="HIGH",
        kind="position",
        label="High",
        wire_enum=15,
        preview_asset="/website/flow/flow_camera/Up.mp4",
        prompt_directive="Reposition the camera to a high-angle perspective looking down (High).",
    ),
    CameraPreset(
        cli_name="low",
        flow_key="LOW",
        kind="position",
        label="Low",
        wire_enum=16,
        preview_asset="/website/flow/flow_camera/Low.mp4",
        prompt_directive="Reposition the camera to a low-angle perspective looking up (Low).",
    ),
    CameraPreset(
        cli_name="closer",
        flow_key="CLOSER",
        kind="position",
        label="Closer",
        wire_enum=37,
        preview_asset="/website/flow/flow_camera/Move_closer.mp4",
        prompt_directive="Position the camera closer to the subject for tighter framing (Closer).",
    ),
    CameraPreset(
        cli_name="further",
        flow_key="FURTHER",
        kind="position",
        label="More",
        wire_enum=36,
        preview_asset="/website/flow/flow_camera/Back.mp4",
        prompt_directive="Position the camera further back for wider scene framing (Further).",
    ),
)

CAMERA_MOTION_CHOICES: tuple[str, ...] = tuple(p.cli_name for p in CAMERA_MOTION_PRESETS)
CAMERA_POSITION_CHOICES: tuple[str, ...] = tuple(p.cli_name for p in CAMERA_POSITION_PRESETS)

_MOTION_INDEX: Mapping[str, CameraPreset] = MappingProxyType(
    {
        **{p.cli_name.lower(): p for p in CAMERA_MOTION_PRESETS},
        **{p.flow_key.lower(): p for p in CAMERA_MOTION_PRESETS},
        **{p.label.lower(): p for p in CAMERA_MOTION_PRESETS},
    }
)
_POSITION_INDEX: Mapping[str, CameraPreset] = MappingProxyType(
    {
        **{p.cli_name.lower(): p for p in CAMERA_POSITION_PRESETS},
        **{p.flow_key.lower(): p for p in CAMERA_POSITION_PRESETS},
        **{p.label.lower(): p for p in CAMERA_POSITION_PRESETS},
    }
)
_PRESET_BY_WIRE_ENUM: Mapping[int, CameraPreset] = MappingProxyType(
    {p.wire_enum: p for p in (*CAMERA_MOTION_PRESETS, *CAMERA_POSITION_PRESETS)}
)


# This is made by Lumen.
def resolve_camera_motion(value: str | None) -> CameraPreset | None:
    """Resolve a verified Flow camera motion preset (kebab-case or Flow enum), else raise."""
    if value is None:
        return None
    normalized = value.strip().lower().replace("_", "-")
    hit = _MOTION_INDEX.get(normalized) or _MOTION_INDEX.get(value.strip().lower())
    if hit is None:
        valid = ", ".join(CAMERA_MOTION_CHOICES)
        msg = f"Unknown camera motion preset {value!r}. Verified Flow presets: {valid}."
        raise ConfigurationError(msg)
    return hit


# This is made by Lumen.
def resolve_camera_position(value: str | None) -> CameraPreset | None:
    """Resolve a verified Flow camera position preset (kebab-case or Flow enum), else raise."""
    if value is None:
        return None
    normalized = value.strip().lower().replace("_", "-")
    hit = _POSITION_INDEX.get(normalized) or _POSITION_INDEX.get(value.strip().lower())
    if hit is None:
        valid = ", ".join(CAMERA_POSITION_CHOICES)
        msg = f"Unknown camera position preset {value!r}. Verified Flow presets: {valid}."
        raise ConfigurationError(msg)
    return hit


# This is made by Lumen.
def decode_camera_preset_enum(wire_enum: int | None) -> CameraPreset | None:
    """Decode Flow's stored ``mq`` enum (``_.Wr`` slot 7) back to a :class:`CameraPreset`."""
    if wire_enum is None:
        return None
    return _PRESET_BY_WIRE_ENUM.get(wire_enum)


# This is made by Lumen.
def compose_camera_prompt(
    prompt: str | None,
    *,
    motion: CameraPreset | None = None,
    position: CameraPreset | None = None,
    clip_edit: bool = False,
) -> str:
    """Compose verified camera control directive(s) with an optional user prompt."""
    clauses: list[str] = []
    if position is not None:
        clauses.append(position.prompt_directive)
    if motion is not None:
        clauses.append(motion.prompt_directive)
    if clip_edit and clauses:
        clauses.append("Preserve the scene, subjects, lighting, and continuity of the source clip.")
    clean_prompt = (prompt or "").strip()
    if clean_prompt:
        clauses.append(clean_prompt)
    result = " ".join(clauses).strip()
    if not result:
        msg = "Provide --motion, --position, or a non-empty prompt."
        raise ConfigurationError(msg)
    return result


# This is made by Lumen.
def camera_presets_payload() -> dict[str, Any]:
    """Return the structured JSON payload for ``gflow video camera --list-presets``."""
    return {
        "status": "ok",
        "wire_protocol": {
            "clip_rpc": EDIT_VIDEO_RPC,
            "generation_composition": "prompt_directive",
            "status_note": CAMERA_WIRE_STATUS,
        },
        "motions": [p.to_dict() for p in CAMERA_MOTION_PRESETS],
        "positions": [p.to_dict() for p in CAMERA_POSITION_PRESETS],
    }


# ---------------------------------------------------------------------------
# Frozen Studio DTOs (strictly zero signed URLs)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class ResolvedRemoteVideo:
    """Resolved remote video clip on ``flow.google.com`` (zero signed URLs)."""

    media_id: str  # rec[0] — media.name (sent in xM[1], as29s, jwpduf)
    workflow_id: str  # rec[2] — workflow.name (sent in _.Ey[1] destination.workflowId)
    project_id: str
    display_name: str
    width: int | None = None
    height: int | None = None
    duration_s: float | None = None
    fps: float = 24.0
    aspect: str = "16:9"
    camera_preset_enum: int | None = None
    camera_preset_label: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize resolved remote video without any signed URLs."""
        return {
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "project_id": self.project_id,
            "display_name": self.display_name,
            "width": self.width,
            "height": self.height,
            "duration_s": self.duration_s,
            "fps": self.fps,
            "aspect": self.aspect,
            "camera_preset_enum": self.camera_preset_enum,
            "camera_preset_label": self.camera_preset_label,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class ResolvedMediaRef:
    """One resolved image frame/reference ready for Flow wire assembly."""

    media_id: str
    display_name: str
    crop: tuple[float | int | None, ...] | None = None
    source_kind: Literal["remote_uuid", "local_upload", "pending_local"] = "remote_uuid"

    def to_dict(self) -> dict[str, Any]:
        """Serialize resolved reference metadata."""
        return {
            "media_id": self.media_id,
            "display_name": self.display_name,
            "crop": list(self.crop) if self.crop is not None else None,
            "source_kind": self.source_kind,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class ResolvedCharacterRef:
    """One resolved Flow character entity ready for ``izb`` + ``_.XK`` mention chip."""

    entity_id: str
    display_name: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize resolved character entity."""
        return {"entity_id": self.entity_id, "display_name": self.display_name}


# This is made by Lumen.
@dataclass(frozen=True)
class VideoCatalogUsage:
    """One active video model usage decoded from ``HTrJv`` ``root[4]``."""

    family_id: str
    family_name: str
    key: str
    tier_costs: Mapping[int, int | None]  # service_tier -> fixed credits (None = unavailable)
    requirement_sets: tuple[frozenset[int], ...]
    max_refs: int | None
    aspects: tuple[int, ...]  # 1=9:16, 2=16:9
    duration_s: int | None
    resolutions: tuple[int, ...]  # 1=720p, 4=360p
    is_extend_in_place: bool
    is_variable_duration: bool
    duration_pricing: Mapping[tuple[int, int, int], int]  # (tier, duration_s, res_code) -> cost
    max_input_duration_s: int | None = None

    def available_on_tier(self, service_tier: int) -> bool:
        """True when this usage is enabled on ``service_tier``."""
        if service_tier not in self.tier_costs:
            return False
        if self.tier_costs[service_tier] is not None:
            return True
        return any(t == service_tier for t, _, _ in self.duration_pricing)

    def quote_credits(
        self,
        *,
        service_tier: int,
        duration_s: int | None = None,
        resolution_code: int = 1,
    ) -> int | None:
        """Return per-unit credit cost on ``service_tier``, or ``None`` if unavailable."""
        if self.duration_pricing:
            target_dur = duration_s if duration_s is not None else 8
            clamped = max(3, min(15, int(math.floor(target_dur))))
            direct = self.duration_pricing.get((service_tier, clamped, resolution_code))
            if direct is not None:
                return direct
            # Fall back to closest duration for same tier & resolution.
            same_tr = [
                (abs(d - clamped), cost)
                for (t, d, r), cost in self.duration_pricing.items()
                if t == service_tier and r == resolution_code
            ]
            if same_tr:
                same_tr.sort(key=lambda pair: pair[0])
                return same_tr[0][1]
        return self.tier_costs.get(service_tier)


# This is made by Lumen.
@dataclass(frozen=True)
class VideoCreditQuote:
    """Resolved wire key and credit quote computed from live ``HTrJv`` + ``nzlxg``."""

    operation: VideoOperationKind
    rpc_id: str
    family_id: str
    wire_key: str
    aspect: str
    aspect_slot: int
    resolution: str
    resolution_code: int
    duration_s: int | None
    quantity: int
    unit_credits: int
    total_credits: int
    service_tier: int
    account_credits: int | None
    max_refs: int | None

    def to_dict(self) -> dict[str, Any]:
        """Serialize credit quote to stable JSON primitives."""
        return {
            "operation": self.operation,
            "rpc_id": self.rpc_id,
            "family_id": self.family_id,
            "wire_key": self.wire_key,
            "aspect": self.aspect,
            "resolution": self.resolution,
            "duration_s": self.duration_s,
            "quantity": self.quantity,
            "unit_credits": self.unit_credits,
            "total_credits": self.total_credits,
            "service_tier": self.service_tier,
            "account_credits": self.account_credits,
            "max_refs": self.max_refs,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class VideoDryRunPlan:
    """Structured 0-credit dry-run plan with live resolution, quote, and sanitized wire shape."""

    operation: VideoOperationKind
    project_id: str | None
    prompt: str
    quote: VideoCreditQuote
    max_credits: int | None
    within_credit_cap: bool
    sufficient_balance: bool | None
    source_video: ResolvedRemoteVideo | None = None
    start_frame: ResolvedMediaRef | None = None
    end_frame: ResolvedMediaRef | None = None
    references: tuple[ResolvedMediaRef, ...] = ()
    characters: tuple[ResolvedCharacterRef, ...] = ()
    camera_motion: CameraPreset | None = None
    camera_position: CameraPreset | None = None
    segment_prompts: tuple[str, ...] = ()
    # This is made by Lumen.
    scene_id: str | None = None
    scene_position: int | None = None
    wire_preview: dict[str, Any] | None = None
    notes: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize dry-run plan (zero signed URLs, zero cookies, zero tokens)."""
        return {
            "status": "dry_run",
            "dry_run": True,
            "credits_spent": 0,
            "operation": self.operation,
            "project_id": self.project_id,
            "prompt": self.prompt,
            "rpc_id": self.quote.rpc_id,
            "wire_key": self.quote.wire_key,
            "family_id": self.quote.family_id,
            "aspect": self.quote.aspect,
            "resolution": self.quote.resolution,
            "duration_s": self.quote.duration_s,
            "quantity": self.quote.quantity,
            "unit_credits": self.quote.unit_credits,
            "total_credits": self.quote.total_credits,
            "account_credits": self.quote.account_credits,
            "max_credits": self.max_credits,
            "within_credit_cap": self.within_credit_cap,
            "sufficient_balance": self.sufficient_balance,
            "source_video": self.source_video.to_dict() if self.source_video else None,
            "start_frame": self.start_frame.to_dict() if self.start_frame else None,
            "end_frame": self.end_frame.to_dict() if self.end_frame else None,
            "references": [r.to_dict() for r in self.references],
            "characters": [c.to_dict() for c in self.characters],
            "camera_motion": self.camera_motion.to_dict() if self.camera_motion else None,
            "camera_position": self.camera_position.to_dict() if self.camera_position else None,
            "segment_prompts": list(self.segment_prompts),
            # This is made by Lumen.
            "scene_id": self.scene_id,
            "scene_position": self.scene_position,
            "wire_preview": self.wire_preview,
            "notes": list(self.notes),
        }


# This is made by Lumen.
@dataclass(frozen=True)
class ExtendSegmentItem:
    """One completed segment inside a multi-segment ``video extend`` chain."""

    segment_index: int
    prompt: str
    source_media_id: str
    media_id: str
    workflow_id: str
    wire_key: str
    unit_credits: int
    local_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize one segment result without signed URLs."""
        return {
            "segment_index": self.segment_index,
            "prompt": self.prompt,
            "source_media_id": self.source_media_id,
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "wire_key": self.wire_key,
            "unit_credits": self.unit_credits,
            "local_path": self.local_path,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class ExtendChainStudioResult:
    """Result of a 1..N segment direct ``fZytfe`` extend chain on ``flow.google.com``."""

    project_id: str
    source_media_id: str
    source_workflow_id: str
    aspect: str
    resolution: str
    duration_s: int | None
    wire_key: str
    segments_requested: int
    segments: tuple[ExtendSegmentItem, ...]
    total_credits: int
    final_media_id: str
    final_workflow_id: str
    final_path: str | None
    stitched_path: str | None = None
    # This is made by Lumen.
    scene_id: str | None = None
    scene_position: int | None = None
    scene_export_path: str | None = None
    in_place: bool = False
    partial: bool = False
    error_detail: str | None = None
    transport: str = "direct_http"

    def to_dict(self) -> dict[str, Any]:
        """Serialize multi-segment extend chain result."""
        return {
            "status": "partial" if self.partial else "ok",
            "command": "video extend",
            "transport": self.transport,
            "rpc_id": EXTEND_VIDEO_RPC,
            "project_id": self.project_id,
            "source_media_id": self.source_media_id,
            "source_workflow_id": self.source_workflow_id,
            "aspect": self.aspect,
            "resolution": self.resolution,
            "duration_s": self.duration_s,
            "wire_key": self.wire_key,
            "segments_requested": self.segments_requested,
            "segments_completed": len(self.segments),
            "segments": [s.to_dict() for s in self.segments],
            "total_credits": self.total_credits,
            "media_id": self.final_media_id,
            "workflow_id": self.final_workflow_id,
            "local_path": self.scene_export_path or self.stitched_path or self.final_path,
            "final_path": self.final_path,
            "stitched_path": self.stitched_path,
            # This is made by Lumen.
            "scene_id": self.scene_id,
            "scene_position": self.scene_position,
            "scene_export_path": self.scene_export_path,
            "in_place": self.in_place,
            "partial": self.partial,
            "error": self.error_detail,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class VideoCameraResult:
    """Result of ``gflow video camera`` on ``flow.google.com``."""

    project_id: str
    source_media_id: str
    source_workflow_id: str
    media_id: str
    workflow_id: str
    wire_key: str
    rpc_id: str
    aspect: str
    resolution: str
    prompt_sent: str
    credits_quoted: int
    motion: CameraPreset | None = None
    position: CameraPreset | None = None
    local_path: str | None = None
    transport: str = "direct_http"

    def to_dict(self) -> dict[str, Any]:
        """Serialize camera-control clip result (zero signed URLs)."""
        return {
            "status": "ok",
            "command": "video camera",
            "transport": self.transport,
            "rpc_id": self.rpc_id,
            "wire_key": self.wire_key,
            "project_id": self.project_id,
            "source_media_id": self.source_media_id,
            "source_workflow_id": self.source_workflow_id,
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "aspect": self.aspect,
            "resolution": self.resolution,
            "prompt": self.prompt_sent,
            "credits_quoted": self.credits_quoted,
            "motion": self.motion.to_dict() if self.motion else None,
            "position": self.position.to_dict() if self.position else None,
            "local_path": self.local_path,
            "wire_protocol_note": CAMERA_WIRE_STATUS,
        }


# ---------------------------------------------------------------------------
# Pure HTrJv Video Catalog Parser & Model-Key / Quote Selector
# ---------------------------------------------------------------------------


def _as_list(node: object) -> list[Any] | None:
    return cast("list[Any]", node) if isinstance(node, list) else None


def _as_int(node: object) -> int | None:
    return node if type(node) is int else None


def _as_str(node: object) -> str | None:
    return node if isinstance(node, str) and node else None


def _slot(items: list[Any], idx: int) -> Any:
    return items[idx] if idx < len(items) else None


def _parse_tier_costs(raw_costs: object) -> dict[int, int | None]:
    costs: dict[int, int | None] = {}
    rows = _as_list(raw_costs) or []
    for row in rows:
        entry = _as_list(row)
        if not entry or len(entry) < 2:
            continue
        tier = _as_int(entry[0])
        if tier is None:
            continue
        spec = _as_list(entry[1])
        if not spec:
            costs[tier] = None
            continue
        first = _as_list(spec[0])
        if first is not None and len(first) >= 2 and _as_int(first[1]) is not None:
            costs[tier] = _as_int(first[1])
        else:
            costs[tier] = None
    return costs


def _parse_requirement_sets(raw_reqs: object) -> tuple[frozenset[int], ...]:
    outer = _as_list(raw_reqs)
    if not outer:
        return ()
    groups = _as_list(outer[0]) or []
    parsed: list[frozenset[int]] = []
    for grp in groups:
        grp_list = _as_list(grp)
        if not grp_list:
            continue
        codes = _as_list(grp_list[0])
        if codes is None:
            continue
        int_codes = frozenset(c for c in codes if type(c) is int)
        if int_codes:
            parsed.append(int_codes)
    return tuple(parsed)


def _parse_aspects(raw_aspects: object) -> tuple[int, ...]:
    outer = _as_list(raw_aspects)
    if not outer:
        return (2, 1)
    inner = _as_list(outer[0])
    if not inner:
        return (2, 1)
    vals = tuple(v for v in inner if type(v) is int and v in (1, 2))
    return vals or (2, 1)


def _parse_resolutions_and_extend_flag(raw_res: object) -> tuple[tuple[int, ...], bool]:
    outer = _as_list(raw_res)
    if not outer:
        return (1,), False
    res_list = _as_list(outer[0]) or []
    resolutions = tuple(v for v in res_list if type(v) is int) or (1,)
    extend_flag_list = _as_list(_slot(outer, 1)) or []
    is_extend_in_place = bool(extend_flag_list and extend_flag_list[0] is True)
    return resolutions, is_extend_in_place


def _parse_duration_pricing(raw_table: object) -> dict[tuple[int, int, int], int]:
    pricing: dict[tuple[int, int, int], int] = {}
    outer = _as_list(raw_table)
    if not outer:
        return pricing
    rows = _as_list(outer[0]) or []
    for row in rows:
        pair = _as_list(row)
        if not pair or len(pair) < 2:
            continue
        key_parts = _as_list(pair[0])
        val_parts = _as_list(pair[1])
        if not key_parts or len(key_parts) < 3 or not val_parts or len(val_parts) < 2:
            continue
        t, d, r = _as_int(key_parts[0]), _as_int(key_parts[1]), _as_int(key_parts[2])
        cost = _as_int(val_parts[1])
        if t is not None and d is not None and r is not None and cost is not None:
            pricing[(t, d, r)] = cost
    return pricing


# This is made by Lumen.
def parse_htrjv_default_video_family(htrjv_payload: object, *, service_tier: int = 3) -> str:
    """Return the account's default video family_id from ``HTrJv`` ``root[2]``."""
    outer = _as_list(htrjv_payload)
    root = (_as_list(outer[0]) or outer) if outer else None
    if not root:
        return "macaron_cookie"
    defaults = _as_list(_slot(root, 2)) or []
    fallback: str | None = None
    for row in defaults:
        pair = _as_list(row)
        if not pair or len(pair) < 2:
            continue
        tier = _as_int(pair[0])
        cfg = _as_list(pair[1])
        fam = _as_str(_slot(cfg, 3)) if cfg else None
        if fam:
            fallback = fallback or fam
            if tier == service_tier:
                return fam
    return fallback or "macaron_cookie"


# This is made by Lumen.
def parse_htrjv_video_usages(htrjv_payload: object) -> tuple[VideoCatalogUsage, ...]:
    """Decode all active video usages from ``HTrJv`` ``root[4]``."""
    outer = _as_list(htrjv_payload)
    root = (_as_list(outer[0]) or outer) if outer else None
    if not root:
        return ()
    families = _as_list(_slot(root, 4)) or []
    usages: list[VideoCatalogUsage] = []
    for raw_fam in families:
        fam = _as_list(raw_fam)
        if not fam or len(fam) < 4:
            continue
        family_name = _as_str(fam[0]) or ""
        raw_models = _as_list(fam[1]) or []
        family_id = _as_str(fam[3]) or family_name.lower().replace(" ", "_")
        for raw_m in raw_models:
            m = _as_list(raw_m)
            if not m:
                continue
            key = _as_str(m[0])
            if not key:
                continue
            resolutions, is_extend_in_place = _parse_resolutions_and_extend_flag(_slot(m, 23))
            limits = _as_list(_slot(m, 21)) or []
            max_input_dur = _as_int(_slot(limits, 3))
            usages.append(
                VideoCatalogUsage(
                    family_id=family_id,
                    family_name=family_name,
                    key=key,
                    tier_costs=MappingProxyType(_parse_tier_costs(_slot(m, 4))),
                    requirement_sets=_parse_requirement_sets(_slot(m, 7)),
                    max_refs=_as_int(_slot(m, 9)),
                    aspects=_parse_aspects(_slot(m, 12)),
                    duration_s=_as_int(_slot(m, 16)),
                    resolutions=resolutions,
                    is_extend_in_place=is_extend_in_place,
                    is_variable_duration=_slot(m, 22) is True,
                    duration_pricing=MappingProxyType(_parse_duration_pricing(_slot(m, 25))),
                    max_input_duration_s=max_input_dur,
                )
            )
    return tuple(usages)


def _required_capability_set(
    operation: VideoOperationKind,
    *,
    has_entities: bool = False,
) -> frozenset[int]:
    if operation == "t2v":
        return frozenset({REQ_PROMPT})
    if operation == "i2v":
        return frozenset({REQ_PROMPT, REQ_START_FRAME})
    if operation == "i2v_fl":
        return frozenset({REQ_PROMPT, REQ_START_FRAME, REQ_END_FRAME})
    if operation == "r2v":
        if has_entities:
            return frozenset({REQ_PROMPT, REQ_REF_IMAGE, REQ_AUDIO, REQ_ENTITY})
        return frozenset({REQ_PROMPT, REQ_REF_IMAGE})
    if operation in ("edit", "camera"):
        return frozenset({REQ_PROMPT, REQ_REF_IMAGE, REQ_AUDIO, REQ_ENTITY, REQ_EDIT_VIDEO})
    if operation == "extend":
        return frozenset({REQ_PROMPT, REQ_EXTEND, REQ_REF_IMAGE, REQ_AUDIO, REQ_ENTITY})
    msg = f"Unsupported video operation {operation!r}"
    raise ConfigurationError(msg)


def _rpc_for_operation(operation: VideoOperationKind) -> str:
    return {
        "t2v": T2V_RPC,
        "i2v": START_FRAME_RPC,
        "i2v_fl": START_END_FRAMES_RPC,
        "r2v": REFERENCES_RPC,
        "edit": EDIT_VIDEO_RPC,
        "camera": EDIT_VIDEO_RPC,
        "extend": EXTEND_VIDEO_RPC,
    }[operation]


def _default_duration_for_family(family_id: str, operation: VideoOperationKind) -> int:
    if operation == "extend":
        return 6 if family_id == "macaron_cookie" else 8
    if family_id == "macaron_cookie":
        return 8
    return 8


def _resolve_family_id(
    model: VideoModel | str | None,
    *,
    operation: VideoOperationKind,
    default_family: str,
) -> str:
    if model is None:
        if operation in ("edit", "camera", "extend"):
            return "macaron_cookie"
        return default_family
    if isinstance(model, VideoModel):
        return VIDEO_FAMILY_BY_MODEL[model]
    parsed = VideoModel.from_cli(model)
    if parsed is not None:
        return VIDEO_FAMILY_BY_MODEL[parsed]
    return model.strip()


def _matches_usage(
    usage: VideoCatalogUsage,
    *,
    family_id: str,
    required_caps: frozenset[int],
    aspect_slot: int,
    service_tier: int,
    resolution_code: int,
    duration_s: int | None,
) -> bool:
    if usage.family_id != family_id:
        return False
    if aspect_slot not in usage.aspects:
        return False
    if not usage.available_on_tier(service_tier):
        return False
    if resolution_code not in usage.resolutions:
        return False
    if duration_s is not None and not usage.is_variable_duration:
        eff_dur = usage.duration_s if usage.duration_s is not None else 8
        if eff_dur != duration_s:
            return False
    return any(req == required_caps or required_caps <= req for req in usage.requirement_sets)


# This is made by Lumen.
def select_video_usage_and_quote(
    usages: Sequence[VideoCatalogUsage],
    *,
    operation: VideoOperationKind,
    model: VideoModel | str | None,
    aspect: str,
    resolution: str | None,
    duration_s: int | None,
    service_tier: int,
    account_credits: int | None,
    quantity: int = 1,
    has_entities: bool = False,
    source_duration_s: float | None = None,
    default_family: str = "macaron_cookie",
) -> VideoCreditQuote:
    """Select the exact Flow ``wire_key`` and compute live ``HTrJv`` credit cost."""
    aspect_slot = VIDEO_ASPECT_WIRE.get(aspect)
    if aspect_slot is None:
        msg = f"Unsupported video aspect {aspect!r}; use '9:16' or '16:9'."
        raise ConfigurationError(msg)
    norm_res = (resolution or "720p").lower()
    res_code = VIDEO_RESOLUTION_WIRE.get(norm_res)
    if res_code is None:
        msg = f"Unsupported video resolution {resolution!r}; use '360p' or '720p'."
        raise ConfigurationError(msg)

    family_id = _resolve_family_id(model, operation=operation, default_family=default_family)
    required_caps = _required_capability_set(operation, has_entities=has_entities)
    target_duration = (
        None
        if operation in ("edit", "camera")
        else (
            duration_s
            if duration_s is not None
            else _default_duration_for_family(family_id, operation)
        )
    )

    candidates = [
        u
        for u in usages
        if _matches_usage(
            u,
            family_id=family_id,
            required_caps=required_caps,
            aspect_slot=aspect_slot,
            service_tier=service_tier,
            resolution_code=res_code,
            duration_s=target_duration,
        )
    ]
    # If caller omitted duration and default (e.g. 8s) didn't match, pick closest duration.
    if not candidates and duration_s is None and operation not in ("edit", "camera"):
        candidates = [
            u
            for u in usages
            if _matches_usage(
                u,
                family_id=family_id,
                required_caps=required_caps,
                aspect_slot=aspect_slot,
                service_tier=service_tier,
                resolution_code=res_code,
                duration_s=None,
            )
        ]
    if not candidates:
        msg = (
            f"No active Flow {operation} model key found in HTrJv for family={family_id!r}, "
            f"aspect={aspect}, resolution={norm_res}, duration={duration_s}, "
            f"service_tier={service_tier}."
        )
        raise ConfigurationError(msg)

    # Prefer exact capability match over superset match, then standard non-relaxed key.
    candidates.sort(
        key=lambda u: (
            0 if required_caps in u.requirement_sets else 1,
            1 if "relaxed" in u.key else 0,
            0 if u.duration_s == target_duration else 1,
        )
    )
    chosen = candidates[0]
    pricing_dur = (
        int(math.floor(source_duration_s))
        if source_duration_s is not None and source_duration_s > 0
        else (target_duration or chosen.duration_s or 8)
    )
    unit = chosen.quote_credits(
        service_tier=service_tier,
        duration_s=pricing_dur,
        resolution_code=res_code,
    )
    if unit is None:
        msg = f"Flow model {chosen.key!r} is unavailable on service tier {service_tier}."
        raise ConfigurationError(msg)

    qty = max(1, quantity)
    return VideoCreditQuote(
        operation=operation,
        rpc_id=_rpc_for_operation(operation),
        family_id=chosen.family_id,
        wire_key=chosen.key,
        aspect=aspect,
        aspect_slot=aspect_slot,
        resolution=norm_res,
        resolution_code=res_code,
        duration_s=chosen.duration_s if not chosen.is_variable_duration else pricing_dur,
        quantity=qty,
        unit_credits=unit,
        total_credits=unit * qty,
        service_tier=service_tier,
        account_credits=account_credits,
        max_refs=chosen.max_refs,
    )


# ---------------------------------------------------------------------------
# Pure Prompt Mention & Wire Payload Builders (exact lHb / _.XK serialization)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def extract_at_mentions(prompt: str) -> tuple[str, ...]:
    """Return unique ``@Name`` / ``@First Last`` tokens in order of first appearance in *prompt*."""
    seen: set[str] = set()
    ordered: list[str] = []
    for match in _AT_MENTION_RE.finditer(prompt):
        name = match.group(1).rstrip(".,:;!?)]}")
        if not name:
            continue
        key = name.lower()
        if key not in seen:
            seen.add(key)
            ordered.append(name)
    return tuple(ordered)


# This is made by Lumen.
def _inline_mention_patterns(
    media_refs: Sequence[ResolvedMediaRef],
    characters: Sequence[ResolvedCharacterRef],
) -> tuple[re.Pattern[str] | None, dict[str, tuple[str, object, int]]]:
    """Compile case-insensitive inline ``@refN`` / ``@display_name`` token lookup."""
    tokens: dict[str, tuple[str, object, int]] = {}
    for idx, ref in enumerate(media_refs, start=1):
        chip: object = [None, [[ref.media_id, ref.display_name]]]
        tokens[f"@ref{idx}"] = ("ref", chip, idx - 1)
        clean_ref = ref.display_name.strip()
        if len(clean_ref) >= 2:
            tokens[f"@{clean_ref.lower()}"] = ("ref", chip, idx - 1)
            stem = clean_ref.rsplit(".", 1)[0].strip()
            if len(stem) >= 2 and stem.lower() != clean_ref.lower():
                tokens[f"@{stem.lower()}"] = ("ref", chip, idx - 1)
    first_word_counts: dict[str, int] = {}
    for char in characters:
        parts = char.display_name.strip().split()
        if len(parts) >= 2 and len(parts[0]) >= 2:
            fw = parts[0].lower()
            first_word_counts[fw] = first_word_counts.get(fw, 0) + 1
    for idx, char in enumerate(characters):
        chip = [None, [None, None, [char.entity_id, char.display_name]]]
        clean_char = char.display_name.strip()
        if len(clean_char) >= 2:
            tokens[f"@{clean_char.lower()}"] = ("char", chip, idx)
            parts = clean_char.split()
            if (
                len(parts) >= 2
                and len(parts[0]) >= 2
                and first_word_counts.get(parts[0].lower()) == 1
            ):
                tokens.setdefault(f"@{parts[0].lower()}", ("char", chip, idx))
    if not tokens:
        return None, {}
    ordered = sorted(tokens, key=len, reverse=True)
    regex = re.compile(
        r"(?:" + "|".join(re.escape(tok) for tok in ordered) + r")(?![A-Za-z0-9_])",
        re.IGNORECASE,
    )
    return regex, tokens


# This is made by Lumen.
def _splice_inline_mentions(
    text: str,
    regex: re.Pattern[str] | None,
    tokens: dict[str, tuple[str, object, int]],
) -> tuple[list[Any], set[int], set[int]]:
    """Split *text* on inline ``@`` mentions into interleaved text & chip segments."""
    if regex is None or not text:
        return [], set(), set()
    parts: list[Any] = []
    used_refs: set[int] = set()
    used_chars: set[int] = set()
    pos = 0
    for m in regex.finditer(text):
        kind, chip, idx = tokens[m.group(0).lower()]
        if m.start() > pos:
            parts.append([text[pos : m.start()]])
        parts.append(chip)
        (used_refs if kind == "ref" else used_chars).add(idx)
        pos = m.end()
    if pos == 0:
        return [], set(), set()
    if pos < len(text):
        parts.append([text[pos:]])
    return parts, used_refs, used_chars


# This is made by Lumen.
def build_video_prompt_document(
    prompt: str,
    *,
    media_refs: Sequence[ResolvedMediaRef] = (),
    characters: Sequence[ResolvedCharacterRef] = (),
) -> list[Any]:
    """Build Flow's ``hN`` prompt document ``[None, None, [parts]]`` (exact ``_.XK`` schema).

    Interleaves inline ``@ref1`` / ``@ref2`` / ``@<display_name>`` media chips and
    ``@<Character Name>`` entity chips right where mentioned in *prompt*, and prepends any
    unmentioned attached refs/characters so legacy prompts stay 100% backward compatible.
    """
    text = prompt.strip()
    regex, tokens = _inline_mention_patterns(media_refs, characters)
    inline_parts, used_refs, used_chars = _splice_inline_mentions(text, regex, tokens)
    prefix: list[Any] = [
        [None, [[ref.media_id, ref.display_name]]]
        for idx, ref in enumerate(media_refs)
        if idx not in used_refs
    ] + [
        [None, [None, None, [char.entity_id, char.display_name]]]
        for idx, char in enumerate(characters)
        if idx not in used_chars
    ]
    if inline_parts:
        first_part = (
            cast("list[Any]", inline_parts[0]) if isinstance(inline_parts[0], list) else None
        )
        if prefix and first_part is not None and len(first_part) == 1:
            first_txt = str(first_part[0])
            if first_txt and not first_txt.startswith(" "):
                inline_parts[0] = [f" {first_txt}"]
        return [None, None, [prefix + inline_parts]]
    return [None, None, [[*prefix, [f" {text}" if prefix else text]]]]


def _duration_proto(seconds: float) -> list[int]:
    """Encode ``_.CK(seconds)`` protobuf Duration ``[seconds_int, nanos_int]``."""
    if not math.isfinite(seconds) or seconds <= 0:
        return [0, 0]
    whole = int(math.floor(seconds))
    nanos = round((seconds - whole) * 1_000_000_000)
    if nanos >= 1_000_000_000:
        whole += 1
        nanos -= 1_000_000_000
    return [whole, nanos]


def _frame_vm(ref: ResolvedMediaRef) -> list[object]:
    """Encode ``vM``: ``[None, media_id, None, None, None, crop_rect?]``."""
    if ref.crop is not None:
        return [None, ref.media_id, None, None, None, list(ref.crop)]
    return [None, ref.media_id]


def _video_xm(
    media_id: str,
    *,
    start_frame: int | None = None,
    end_frame: int | None = None,
    start_seconds: float | None = None,
    end_seconds: float | None = None,
) -> list[object]:
    """Encode ``xM`` (``ezb``): ``[None, media_id, Lg, Eg, None, fSa_dur, JR_dur]``."""
    arr: list[object] = [None, media_id]
    if start_frame is None and end_frame is None and start_seconds is None and end_seconds is None:
        return arr
    arr.extend(
        [
            start_frame,
            end_frame,
            None,
            _duration_proto(start_seconds) if start_seconds is not None else None,
            _duration_proto(end_seconds) if end_seconds is not None else None,
        ]
    )
    return _trim_trailing_nones(arr)


def _trim_trailing_nones(items: list[object]) -> list[object]:
    out = list(items)
    while out and out[-1] is None:
        out.pop()
    return out


# This is made by Lumen.
def _ey_metadata(
    *,
    request_id: str,
    placeholder_id: str | None = None,
    workflow_id: str | None = None,
    collection_id: str | None = None,
    scene_id: str | None = None,
) -> list[object]:
    """Encode ``_.Dy``/``_.Ey`` metadata: ``[scene, wf, coll, None, req_id, placeholder_id]``."""
    # m38dl invariant: workflow_id and placeholder_id are mutually exclusive.
    effective_wf = None if placeholder_id is not None else workflow_id
    return _trim_trailing_nones(
        [scene_id, effective_wf, collection_id, None, request_id, placeholder_id]
    )


def _gn_resolution(resolution_code: int) -> list[int] | None:
    """Encode ``gN``: ``[resolution_code]`` ONLY when ``resolution_code != 1`` (360p -> ``[4]``)."""
    return [resolution_code] if resolution_code and resolution_code != 1 else None


# This is made by Lumen.
def _video_envelope(
    items: list[list[object]],
    *,
    project_id: str,
    recaptcha_token: str,
    batch_id: str,
    audio_failure_pref: int = 1,
    scene_id: str | None = None,
    scene_position: int | None = None,
) -> list[object]:
    """Outer ``[items, ctx (_.vx), batch_ctx (UM)]`` shared by all 6 video submit RPCs."""
    ctx: list[object] = [
        None,
        22,
        None,
        None,
        None,
        project_id,
        None,
        None,
        None,
        None,
        [recaptcha_token, 1],
    ]
    batch_ctx: list[object] = [batch_id, audio_failure_pref]
    if scene_id is not None:
        # m38dl UM: field 4 (index 3) = mAb([scene_id, position]) via rAb(kAb, lAb).
        batch_ctx.extend([None, [scene_id, scene_position if scene_position is not None else 0]])
    return [items, ctx, batch_ctx]


# This is made by Lumen.
def build_t2v_payload(
    *,
    prompt: str,
    wire_key: str,
    aspect_slot: int,
    resolution_code: int,
    project_id: str,
    recaptcha_token: str,
    batch_id: str,
    item_ids: Sequence[tuple[str, str]],
) -> list[object]:
    """Build exact ``YhhmEf`` (``_.Ny``) inner payload (supports 1..4 items in one POST)."""
    if not item_ids:
        raise ValueError("item_ids must contain at least one (request_id, placeholder_id) pair")
    hn = build_video_prompt_document(prompt)
    gn = _gn_resolution(resolution_code)
    items: list[list[object]] = []
    for req_id, ph_id in item_ids:
        ey = _ey_metadata(request_id=req_id, placeholder_id=ph_id)
        item: list[object] = [hn, wire_key, aspect_slot, None, ey, None, None, gn]
        items.append(_trim_trailing_nones(item))
    return _video_envelope(
        items, project_id=project_id, recaptcha_token=recaptcha_token, batch_id=batch_id
    )


# This is made by Lumen.
def build_start_frame_payload(
    *,
    prompt: str,
    wire_key: str,
    aspect_slot: int,
    resolution_code: int,
    start_frame: ResolvedMediaRef,
    project_id: str,
    recaptcha_token: str,
    batch_id: str,
    item_ids: Sequence[tuple[str, str]],
) -> list[object]:
    """Build exact ``eb1hJf`` (``_.My``) inner payload."""
    if not item_ids:
        raise ValueError("item_ids must contain at least one (request_id, placeholder_id) pair")
    hn = build_video_prompt_document(prompt)
    vm = _frame_vm(start_frame)
    gn = _gn_resolution(resolution_code)
    items: list[list[object]] = []
    for req_id, ph_id in item_ids:
        ey = _ey_metadata(request_id=req_id, placeholder_id=ph_id)
        # _.My: 1=hN, 2=key, 3=aspect, 5=start_vM, 6=Ey, 9=Z, 10=gN
        item: list[object] = [hn, wire_key, aspect_slot, None, vm, ey, None, None, None, gn]
        items.append(_trim_trailing_nones(item))
    return _video_envelope(
        items, project_id=project_id, recaptcha_token=recaptcha_token, batch_id=batch_id
    )


# This is made by Lumen.
def build_interpolation_payload(
    *,
    prompt: str,
    wire_key: str,
    aspect_slot: int,
    start_frame: ResolvedMediaRef,
    end_frame: ResolvedMediaRef,
    project_id: str,
    recaptcha_token: str,
    batch_id: str,
    item_ids: Sequence[tuple[str, str]],
) -> list[object]:
    """Build exact ``nprQif`` (``_.Ly``) inner payload (start + end frame interpolation)."""
    if not item_ids:
        raise ValueError("item_ids must contain at least one (request_id, placeholder_id) pair")
    hn = build_video_prompt_document(prompt)
    start_vm = _frame_vm(start_frame)
    end_vm = _frame_vm(end_frame)
    items: list[list[object]] = []
    for req_id, ph_id in item_ids:
        ey = _ey_metadata(request_id=req_id, placeholder_id=ph_id)
        # _.Ly: 1=hN, 2=key, 3=aspect, 5=start_vM, 6=end_vM, 7=Ey, 9=Z (no gN in lHb)
        item: list[object] = [hn, wire_key, aspect_slot, None, start_vm, end_vm, ey]
        items.append(_trim_trailing_nones(item))
    return _video_envelope(
        items, project_id=project_id, recaptcha_token=recaptcha_token, batch_id=batch_id
    )


# This is made by Lumen.
def build_references_payload(
    *,
    prompt: str,
    wire_key: str,
    aspect_slot: int,
    resolution_code: int,
    references: Sequence[ResolvedMediaRef],
    characters: Sequence[ResolvedCharacterRef],
    project_id: str,
    recaptcha_token: str,
    batch_id: str,
    item_ids: Sequence[tuple[str, str]],
) -> list[object]:
    """Build exact ``MZZa6b`` (``_.Ky``) inner payload (ref images + character entities)."""
    if not item_ids:
        raise ValueError("item_ids must contain at least one (request_id, placeholder_id) pair")
    hn = build_video_prompt_document(prompt, media_refs=references, characters=characters)
    wm = [_frame_vm(r) for r in references] or None
    izb = [[c.entity_id] for c in characters] or None
    gn = _gn_resolution(resolution_code)
    items: list[list[object]] = []
    for req_id, ph_id in item_ids:
        ey = _ey_metadata(request_id=req_id, placeholder_id=ph_id)
        # _.Ky: 1=hN, 2=wM, 3=key, 4=aspect, 6=Ey, 8=zM, 9=Z, 10=izb, 11=gzb, 12=gN
        item: list[object] = [
            hn,
            wm,
            wire_key,
            aspect_slot,
            None,
            ey,
            None,
            None,
            None,
            izb,
            None,
            gn,
        ]
        items.append(_trim_trailing_nones(item))
    return _video_envelope(
        items, project_id=project_id, recaptcha_token=recaptcha_token, batch_id=batch_id
    )


# This is made by Lumen.
def build_video_edit_payload(
    *,
    source_video: ResolvedRemoteVideo,
    prompt: str,
    wire_key: str,
    aspect_slot: int,
    resolution_code: int,
    references: Sequence[ResolvedMediaRef],
    characters: Sequence[ResolvedCharacterRef],
    project_id: str,
    recaptcha_token: str,
    batch_id: str,
    request_id: str,
    placeholder_id: str | None = None,
    workflow_id: str | None = None,
    max_input_duration_s: float = 15.0,
) -> list[object]:
    """Build exact ``jIps6`` (``_.Fy``) inner payload for V2V edit / camera reshoot."""
    fps = source_video.fps if source_video.fps > 0 else 24.0
    max_dur = max(1.0, max_input_duration_s)
    end_sec = (
        min(source_video.duration_s, max_dur)
        if source_video.duration_s is not None and source_video.duration_s > 0
        else min(8.0, max_dur)
    )
    end_frame = round(end_sec * fps)
    xm = _video_xm(
        source_video.media_id,
        start_frame=0,
        end_frame=end_frame,
        start_seconds=0.0,
        end_seconds=end_sec,
    )
    hn = build_video_prompt_document(prompt, media_refs=references, characters=characters)
    ey = _ey_metadata(
        request_id=request_id,
        placeholder_id=placeholder_id,
        workflow_id=workflow_id,
    )
    wm = [_frame_vm(r) for r in references] or None
    izb = [[c.entity_id] for c in characters] or None
    gn = _gn_resolution(resolution_code)
    # _.Fy: 1=xM, 2=hN, 3=key, 4=aspect, 5=Ey, 6=Z, 9=wM, 10=zM, 11=izb, 12=gzb, 13=gN
    item: list[object] = [
        xm,
        hn,
        wire_key,
        aspect_slot,
        ey,
        None,
        None,
        None,
        wm,
        None,
        izb,
        None,
        gn,
    ]
    return _video_envelope(
        [_trim_trailing_nones(item)],
        project_id=project_id,
        recaptcha_token=recaptcha_token,
        batch_id=batch_id,
    )


# This is made by Lumen.
def build_video_extend_payload(
    *,
    source_media_id: str,
    prompt: str,
    wire_key: str,
    aspect_slot: int,
    resolution_code: int,
    references: Sequence[ResolvedMediaRef],
    characters: Sequence[ResolvedCharacterRef],
    project_id: str,
    recaptcha_token: str,
    batch_id: str,
    request_id: str,
    placeholder_id: str | None = None,
    workflow_id: str | None = None,
    scene_id: str | None = None,
    scene_position: int | None = None,
    collection_id: str | None = None,
) -> list[object]:
    """Build ``fZytfe`` (``_.Iy``/``_.eSa``) payload for standalone or in-scene extend."""
    xm = _video_xm(source_media_id)
    hn = build_video_prompt_document(prompt, media_refs=references, characters=characters)
    ey = _ey_metadata(
        request_id=request_id,
        placeholder_id=placeholder_id,
        workflow_id=None if scene_id is not None and placeholder_id is not None else workflow_id,
        collection_id=collection_id,
        scene_id=scene_id,
    )
    wm = [_frame_vm(r) for r in references] or None
    izb = [[c.entity_id] for c in characters] or None
    gn = _gn_resolution(resolution_code)
    # _.Iy: 1=xM, 2=hN, 3=key, 4=aspect, 6=Ey, 8=Z, 9=wM, 10=zM, 11=izb, 12=gzb, 13=gN
    item: list[object] = [
        xm,
        hn,
        wire_key,
        aspect_slot,
        None,
        ey,
        None,
        None,
        wm,
        None,
        izb,
        None,
        gn,
    ]
    return _video_envelope(
        [_trim_trailing_nones(item)],
        project_id=project_id,
        recaptcha_token=recaptcha_token,
        batch_id=batch_id,
        scene_id=scene_id,
        scene_position=scene_position,
    )


# This is made by Lumen.
def encode_video_rpc_body(rpc_id: str, payload: list[object], at_token: str) -> str:
    """Form-encode a verified video batchexecute write payload."""
    if rpc_id not in VIDEO_WRITE_RPCS:
        msg = f"Refusing to encode unverified video RPC {rpc_id!r}."
        raise ValueError(msg)
    return build_rpc_body(rpc_id, payload, at_token)


# This is made by Lumen.
def sanitize_wire_preview(rpc_id: str, payload: list[object]) -> dict[str, Any]:
    """Return a JSON-safe preview of a video RPC payload with any token slot redacted."""
    cloned = copy.deepcopy(payload)
    if len(cloned) >= 2 and isinstance(cloned[1], list):
        ctx = cast("list[Any]", cloned[1])
        tok_box = _as_list(ctx[10]) if len(ctx) >= 11 else None
        if tok_box:
            ctx[10] = ["<recaptcha-token-redacted>", tok_box[1] if len(tok_box) > 1 else 1]
    return {
        "rpc_id": rpc_id,
        "payload": cloned,
        "payload_bytes": len(json.dumps(cloned, separators=(",", ":"))),
    }


# This is made by Lumen.
def frame_crop_for_video(
    width: int | None, height: int | None, *, aspect_slot: int
) -> tuple[float | int | None, ...] | None:
    """Compute Flow's centred crop box ``OK`` when dimensions are known, else ``None``."""
    if width is None or height is None or width <= 0 or height <= 0:
        return None
    return tuple(centred_crop(width, height, aspect_slot=aspect_slot))


# This is made by Lumen.
def parse_video_metadata_from_row(
    row: list[Any], *, project_id: str, fallback_title: str = ""
) -> ResolvedRemoteVideo | None:
    """Decode ``ResolvedRemoteVideo`` from one ``as29s`` or ``Zzl0ze[2]`` media record."""
    media_id = _as_str(_slot(row, 0))
    workflow_id = _as_str(_slot(row, 2))
    if not media_id or not workflow_id:
        return None
    vid_block = _as_list(_slot(row, 7))
    if vid_block is None:
        return None
    gen_info = _as_list(_slot(vid_block, 0))
    upload_info = _as_list(_slot(vid_block, 1))
    width, height, dur_node = _extract_video_dims_and_duration(gen_info, upload_info)
    duration_s = _parse_duration_node(dur_node)
    aspect = _infer_aspect(width, height, gen_info=gen_info)
    cam_enum = _extract_legacy_camera_enum(row, gen_info)
    cam_preset = decode_camera_preset_enum(cam_enum)
    title = fallback_title or _as_str(_slot(_as_list(_slot(row, 5)) or [], 1)) or media_id[:8]
    return ResolvedRemoteVideo(
        media_id=media_id,
        workflow_id=workflow_id,
        project_id=_as_str(_slot(row, 1)) or project_id,
        display_name=title,
        width=width,
        height=height,
        duration_s=duration_s,
        fps=24.0,
        aspect=aspect,
        camera_preset_enum=cam_enum,
        camera_preset_label=cam_preset.label if cam_preset else None,
    )


def _extract_video_dims_and_duration(
    gen_info: list[Any] | None, upload_info: list[Any] | None
) -> tuple[int | None, int | None, object]:
    fallback_dur: object = None
    for block in (upload_info, gen_info):
        if block is None:
            continue
        # Uploaded videos: [w, h, [dur_s, dur_ns?], ...]; generated: block[1] or block[2]
        w, h = _as_int(_slot(block, 0)), _as_int(_slot(block, 1))
        cand_dur = _slot(block, 2)
        if w and h:
            return w, h, cand_dur
        if fallback_dur is None and _parse_duration_node(cand_dur) is not None:
            fallback_dur = cand_dur
        nested = _as_list(_slot(block, 2)) or _as_list(_slot(block, 1))
        if nested:
            nw, nh = _as_int(_slot(nested, 0)), _as_int(_slot(nested, 1))
            if nw and nh:
                return nw, nh, _slot(nested, 2)
    return None, None, fallback_dur


def _parse_duration_node(node: object) -> float | None:
    parts = _as_list(node)
    if not parts:
        return None
    sec = parts[0] if isinstance(parts[0], (int, float)) and not isinstance(parts[0], bool) else 0
    nanos = (
        parts[1]
        if len(parts) > 1 and isinstance(parts[1], (int, float)) and not isinstance(parts[1], bool)
        else 0
    )
    total = float(sec) + float(nanos) / 1_000_000_000.0
    return round(total, 3) if total > 0 else None


def _infer_aspect(
    width: int | None, height: int | None, *, gen_info: list[Any] | None = None
) -> str:
    if width and height:
        return "9:16" if height > width else "16:9"
    # Flow generated videos carry aspect enum at gen_info[16] (1 = 9:16 portrait, 2 = 16:9).
    slot = _as_int(_slot(gen_info or [], 16))
    if slot == 1:
        return "9:16"
    return "16:9"


def _extract_legacy_camera_enum(row: list[Any], gen_info: list[Any] | None) -> int | None:
    # bundle_0.js@13349: _.Sr at details[6] or gen_info[17] -> _.Wr(slot 1) -> field 7 (idx 6)[0]
    for sr in (
        _as_list(_slot(_as_list(_slot(row, 5)) or [], 6)),
        _as_list(_slot(gen_info or [], 17)),
    ):
        if not sr:
            continue
        wr = _as_list(_slot(sr, 1))
        if not wr:
            continue
        mq_list = _as_list(_slot(wr, 6))
        if mq_list and type(mq_list[0]) is int:
            return mq_list[0]
    return None


#: Flow jwpduf status code for an unready/stub generation record (no error_code -> pending).
STUB_POLL_STATUS = 4

#: Terminal jwpduf refusal reasons where Flow rejects input/policy at 0 credits before rendering.
TERMINAL_NO_CREDIT_REASONS: frozenset[str] = CONTENT_SAFETY_REASONS | frozenset(
    {
        "PUBLIC_ERROR_SPEECH_EDIT",
        "PUBLIC_ERROR_AUDIO_GENERATION",
        "PUBLIC_ERROR_INPUT_IMAGE",
        "PUBLIC_ERROR_MINOR_IN_MEDIA",
    }
)


def is_terminal_poll_record(record: GenerationRecord) -> bool:
    """Return True when ``record`` reached a terminal done or true failure state.

    Ignores status-4 unready/stub records when ``error_code is None`` even if ``rec[2]`` is set,
    preventing ``jwpduf`` from aborting active server-side renders on poll #1.
    """
    if record.is_done:
        return True
    return record.is_failed and (record.error_code is not None or record.status != STUB_POLL_STATUS)


def raise_if_refusal_frame(text: str, rpc_id: str, what: str) -> None:
    """Raise ``WafRejectionError`` (charged='maybe', reconcile) on unusual-activity poll frames."""
    if any(
        err.rpcid == rpc_id and UNUSUAL_ACTIVITY_REASON in err.reasons for err in rpc_errors(text)
    ):
        raise unusual_activity_refusal(
            f"Flow refused {what}: {UNUSUAL_ACTIVITY_REASON}",
            route=f"batchexecute:{rpc_id}",
            charged="maybe",
            next_action="reconcile",
        )


def classify_direct_video_failure(status: VideoStatus) -> tuple[str, str]:
    """Return ``(charged, next_action)`` for a failed direct Flow video status."""
    reasons = list(status.failure_reasons)
    if any(
        reason in TERMINAL_NO_CREDIT_REASONS or reason.startswith("PUBLIC_ERROR_UNSAFE_")
        for reason in reasons
    ):
        return "no", "fix_input"
    msg = (status.error_message or "").upper()
    if any(reason in msg for reason in TERMINAL_NO_CREDIT_REASONS) or "PUBLIC_ERROR_UNSAFE_" in msg:
        return "no", "fix_input"
    return "maybe", "reconcile"


def video_result_from_record(
    record: GenerationRecord,
    *,
    local_path: Path | None,
    project_id: str,
    quoted_credits: int | None = None,
) -> VideoResult:
    """Build a :class:`VideoResult` from a ``jwpduf`` :class:`GenerationRecord`."""
    # batchexecute GenerationRecord puts rec[0] (Zzl0ze media_id) in .workflow_id
    # and rec[2] (Zzl0ze workflow_id) in .media_id; align with Zzl0ze / media list.
    reasons = (record.error_message,) if (not record.is_done and record.error_message) else ()
    return VideoResult(
        status=VideoStatus(
            media_id=record.workflow_id,
            status=(
                "MEDIA_GENERATION_STATUS_SUCCESSFUL"
                if record.is_done
                else "MEDIA_GENERATION_STATUS_FAILED"
            ),
            failure_reasons=reasons,
            error_message=None if record.is_done else record.failure_message,
        ),
        local_path=local_path,
        project_id=project_id,
        flow_operation_id=record.workflow_id,
        workflow_id=record.media_id,
        quoted_credits=quoted_credits,
        transport="direct_http",
    )


def direct_video_json_payload(command: str, result: VideoResult, *, prompt: str) -> dict[str, Any]:
    """Serialize direct studio video result for ``--json`` with explicit charge/failure fields."""
    st = result.status
    succeeded = st.succeeded
    payload: dict[str, Any] = {
        "status": "ok" if succeeded else "failed",
        "command": command,
        "transport": result.transport,
        "project_id": result.project_id,
        "media_id": st.media_id,
        "workflow_id": result.workflow_id,
        "generation_status": st.status,
        "succeeded": succeeded,
        "local_path": str(result.local_path) if result.local_path else None,
        "prompt": prompt,
        "failure_reasons": list(st.failure_reasons),
        "error": st.error_message,
        "error_message": st.error_message,
    }
    if result.quoted_credits is not None:
        payload["quoted_credits"] = result.quoted_credits
    if not succeeded:
        charged, next_action = classify_direct_video_failure(st)
        payload["charged"] = charged
        payload["next_action"] = next_action
        if st.media_id:
            payload["operation_id"] = st.media_id
    return payload


__all__ = [
    "CAMERA_MOTION_CHOICES",
    "CAMERA_MOTION_PRESETS",
    "CAMERA_POSITION_CHOICES",
    "CAMERA_POSITION_PRESETS",
    "CAMERA_WIRE_STATUS",
    "EDIT_VIDEO_RPC",
    "EXTEND_VIDEO_RPC",
    "POLL_VIDEO_RPC",
    "REFERENCES_RPC",
    "START_END_FRAMES_RPC",
    "START_FRAME_RPC",
    "STUB_POLL_STATUS",
    "T2V_RPC",
    "TERMINAL_NO_CREDIT_REASONS",
    "VIDEO_ASPECT_WIRE",
    "VIDEO_FAMILY_BY_MODEL",
    "VIDEO_RESOLUTION_WIRE",
    "VIDEO_SEED_UNSUPPORTED_NOTE",
    "VIDEO_WRITE_RPCS",
    "CameraPreset",
    "ExtendChainStudioResult",
    "ExtendSegmentItem",
    "ResolvedCharacterRef",
    "ResolvedMediaRef",
    "ResolvedRemoteVideo",
    "VideoCameraResult",
    "VideoCatalogUsage",
    "VideoCreditQuote",
    "VideoDryRunPlan",
    "build_interpolation_payload",
    "build_references_payload",
    "build_start_frame_payload",
    "build_t2v_payload",
    "build_video_edit_payload",
    "build_video_extend_payload",
    "build_video_prompt_document",
    "camera_presets_payload",
    "classify_direct_video_failure",
    "compose_camera_prompt",
    "decode_camera_preset_enum",
    "direct_video_json_payload",
    "encode_video_rpc_body",
    "extract_at_mentions",
    "frame_crop_for_video",
    "is_terminal_poll_record",
    "parse_htrjv_default_video_family",
    "parse_htrjv_video_usages",
    "parse_video_metadata_from_row",
    "raise_if_refusal_frame",
    "resolve_camera_motion",
    "resolve_camera_position",
    "sanitize_wire_preview",
    "select_video_usage_and_quote",
    "video_result_from_record",
]
