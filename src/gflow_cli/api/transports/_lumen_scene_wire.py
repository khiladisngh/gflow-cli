"""Pure wire protocol builders, parsers, and DTOs for Flow SceneBuilder on flow.google.com.

# This is made by Lumen.

Zero I/O, zero Playwright/httpx dependencies, zero signed CDN URLs in any public DTO.

Every RPC ID, protobuf array slot, Duration encoding (``_.Tw`` = ``[seconds, nanos]``),
field mask, and concatenation status enum in this module was verified directly against
Flow's live production frontend bundle (``boq-labs-ai-sandbox``, ``mod_m38dl.js`` +
``bundle_1.js``) and live 0-credit direct-HTTP probes on ``flow.google.com``:

* ``Zzl0ze`` — full project read (``slot[4]`` scenes ``HM``, ``slot[6]`` scene-workflow
  clips ``_.tx``)
* ``rqZuUc`` — create scene (empty or with initial workflow IDs, title, aspect ratio,
  optional parent collection; 0 credits)
* ``uwAyfb`` — authoritative read of a scene's workflow clips (no ``Zzl0ze`` lag; 0 credits)
* ``BpMsoe`` — patch scene metadata (``display_name``, ``aspect_ratio``,
  ``scene_metadata.is_favorited``, ``scene_metadata.is_archived``; 0 credits)
* ``oWTRd`` — add or insert workflow clips into a scene at an optional position and trim
  bounds (0 credits)
* ``GoMJte`` — update a scene's timeline clips (trim start/end, reorder, remove clip;
  0 credits)
* ``OSd63c`` — copy/duplicate a scene (0 credits)
* ``cz8Z4b`` — permanent batch deletion of scenes via slot 4 (``[None, None, pid, None,
  [scene_ids]]``; 0 credits)
* ``GjQLTd`` + ``IxdSwd`` — server-side video concatenation / scene export returning
  base64 MP4 bytes (0 credits, no reCAPTCHA; native clip resolution, no resolution selector)

Verified protocol constraints on ``flow.google.com`` (Nov 2026):
* **Jump-To transitions:** ``flow.google.com`` SceneBuilder exposes NO labs-era Jump-To
  transition RPC across all 30 frontend bundles. Timeline generation uses ``fZytfe``
  (``EXTEND_VIDEO``) into ``[scene_id, position]``.
* **Multi-clip export resolutions:** ``GjQLTd`` (``_.ZUa``) carries no resolution field
  and concatenates clips at their native resolution (720p) for 0 credits. ``1080p``
  (``veo_3_1_upsampler_1080p``, 0 credits on Ultra) and ``4k`` (``veo_3_1_upsampler_4k``,
  50 credits) operate per-clip via ``p0UkFb`` in single-video mode.
"""

# This is made by Lumen.
from __future__ import annotations

import base64
import math
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, cast

from gflow_cli.api.scene import Scene, SceneWorkflow, SceneWorkflowMetadata
from gflow_cli.errors import ConfigurationError, FlowApiError, SceneConcatError, WireFormatError

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

# ---------------------------------------------------------------------------
# Verified RPC IDs & protocol constants
# ---------------------------------------------------------------------------

# This is made by Lumen.
PROJECT_READ_RPC = "Zzl0ze"
GET_MEDIA_RPC = "as29s"
CREATE_SCENE_RPC = "rqZuUc"
GET_SCENE_WORKFLOWS_RPC = "uwAyfb"
UPDATE_SCENE_RPC = "BpMsoe"
ADD_WORKFLOWS_TO_SCENE_RPC = "oWTRd"
UPDATE_SCENE_WORKFLOWS_RPC = "GoMJte"
UPDATE_SINGLE_SCENE_WORKFLOW_RPC = "dtQlBe"
COPY_SCENE_RPC = "OSd63c"
BATCH_DELETE_RPC = "cz8Z4b"
CONCAT_SUBMIT_RPC = "GjQLTd"
CONCAT_POLL_RPC = "IxdSwd"
UPSAMPLE_VIDEO_RPC = "p0UkFb"

SLOT_COLLECTIONS = 0
SLOT_WORKFLOWS = 1
SLOT_MEDIA = 2
SLOT_SCENES = 4
SLOT_SCENE_WORKFLOWS = 6

SCENE_ASPECT_TO_WIRE: Mapping[str, int] = MappingProxyType({"9:16": 1, "16:9": 2})
SCENE_WIRE_TO_ASPECT: Mapping[int, str] = MappingProxyType({1: "9:16", 2: "16:9"})

CONCAT_STATUS_ACTIVE: frozenset[int] = frozenset({1, 2, 6})
CONCAT_STATUS_SUCCESS = 3
CONCAT_STATUS_FAILED: frozenset[int] = frozenset({0, 4, 5, 7})

MAX_CONCAT_B64_LEN = 350 * 1024 * 1024
DEFAULT_CLIP_DURATION_S = 8.0
_GRPC_NOT_FOUND = 5
_EPSILON_S = 0.01

ExportResolution = Literal["720p", "1080p", "4k"]
ExportMethod = Literal["direct_as29s", "concat_gjqltd", "upsample_p0ukfb"]

# This is made by Lumen.
JUMP_TO_UNSUPPORTED_NOTE = (
    "flow.google.com SceneBuilder does not expose a labs-era Jump-To transition RPC; "
    "use credit-free timeline add/insert/split/trim/reorder/remove operations or "
    "`gflow video extend` for generative clip extensions."
)

SCENE_EXPORT_RESOLUTION_NOTE = (
    "flow.google.com's server-side concatenation RPC (GjQLTd/IxdSwd) has no resolution "
    "selector and renders multi-clip timelines at their clips' native resolution (720p) "
    "for 0 credits. 1080p (veo_3_1_upsampler_1080p) and 4k (veo_3_1_upsampler_4k) operate "
    "per-clip via p0UkFb."
)


# ---------------------------------------------------------------------------
# Low-level JSON array & protobuf Duration / Timestamp helpers
# ---------------------------------------------------------------------------


def _as_list(node: object) -> list[Any] | None:
    return cast("list[Any]", node) if isinstance(node, list) else None


def _as_str(node: object) -> str | None:
    return node if isinstance(node, str) and node else None


def _as_int(node: object) -> int | None:
    return node if isinstance(node, int) and not isinstance(node, bool) else None


def _at(node: object, *path: int) -> Any:
    current: Any = node
    for idx in path:
        items = _as_list(current)
        if items is None or idx >= len(items):
            return None
        current = items[idx]
    return current


def _trim_trailing_nones(items: list[Any]) -> list[Any]:
    out = list(items)
    while out and out[-1] is None:
        out.pop()
    return out


# This is made by Lumen.
def parse_proto_timestamp(node: object) -> str | None:
    """Decode ``[epoch_seconds, nanos?]`` into an ISO-8601 UTC timestamp string."""
    parts = _as_list(node)
    if not parts:
        return None
    secs = parts[0]
    if isinstance(secs, bool) or not isinstance(secs, int | float):
        return None
    return datetime.fromtimestamp(int(secs), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


# This is made by Lumen.
def encode_proto_duration(seconds: float) -> list[int]:
    """Encode seconds into Flow's ``_.Tw`` protobuf Duration ``[whole_seconds, nanos]``."""
    if not math.isfinite(seconds) or seconds < 0:
        msg = f"duration must be finite and non-negative, got {seconds!r}"
        raise ValueError(msg)
    whole = int(math.floor(seconds))
    nanos = round((seconds - whole) * 1_000_000_000)
    if nanos >= 1_000_000_000:
        whole += 1
        nanos -= 1_000_000_000
    return [whole, nanos]


# This is made by Lumen.
def decode_proto_duration(node: object, *, default: float = 0.0) -> float:
    """Decode Flow's ``_.Tw`` protobuf Duration ``[seconds?, nanos?]`` to float seconds.

    Handles Flow's compact omissions: ``None`` -> *default*, ``[]`` -> ``0.0``,
    ``[6]`` -> ``6.0``, ``[None, 500000000]`` -> ``0.5``, ``[2, 500000000]`` -> ``2.5``.
    """
    parts = _as_list(node)
    if parts is None:
        return default
    if not parts:
        return 0.0
    raw_sec = parts[0] if len(parts) > 0 else 0
    raw_ns = parts[1] if len(parts) > 1 else 0
    sec = (
        float(raw_sec)
        if isinstance(raw_sec, int | float) and not isinstance(raw_sec, bool)
        else 0.0
    )
    ns = float(raw_ns) if isinstance(raw_ns, int | float) and not isinstance(raw_ns, bool) else 0.0
    return round(sec + ns / 1_000_000_000.0, 9)


# This is made by Lumen.
def scene_aspect_to_wire(aspect: str | None) -> int | None:
    """Validate and convert ``'16:9'`` / ``'9:16'`` to Flow's integer aspect enum."""
    if aspect is None:
        return None
    cleaned = aspect.strip()
    code = SCENE_ASPECT_TO_WIRE.get(cleaned)
    if code is None:
        msg = f"Unsupported scene aspect ratio {aspect!r}; expected '16:9' or '9:16'."
        raise ConfigurationError(msg)
    return code


# ---------------------------------------------------------------------------
# Frozen DTOs (strictly zero signed URLs)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class RemoteSceneClip:
    """One timeline clip (``_.tx``) inside a Flow scene on ``flow.google.com``."""

    workflow_id: str  # scene-instance workflow UUID (wf[0])
    scene_id: str
    media_id: str | None  # primaryMediaId (wf[3][4])
    title: str
    position: int
    start_time: float
    end_time: float
    total_duration: float
    version_tag: int | None = None  # wf[6] (Si), preserved on GoMJte round-trip
    project_id: str = ""
    created_at: str | None = None
    updated_at: str | None = None

    @property
    def duration_s(self) -> float:
        """Visible trimmed clip length in seconds."""
        return round(max(0.0, self.end_time - self.start_time), 6)

    @property
    def is_trimmed(self) -> bool:
        """True when start or end trim narrows the clip's full duration."""
        return self.start_time > 0.001 or (
            self.total_duration > 0 and self.end_time < self.total_duration - _EPSILON_S
        )

    def to_scene_workflow(self) -> SceneWorkflow:
        """Convert to upstream :class:`SceneWorkflow` for catalog recorder compatibility."""
        return SceneWorkflow(
            workflow_id=self.workflow_id,
            media_id=self.media_id,
            metadata=SceneWorkflowMetadata(
                position=self.position,
                start_time=self.start_time,
                end_time=self.end_time,
                total_duration=self.total_duration,
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize clip metadata for ``--json`` output (zero signed URLs)."""
        return {
            "position": self.position,
            "workflow_id": self.workflow_id,
            "media_id": self.media_id,
            "title": self.title,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "total_duration": self.total_duration,
            "duration_s": self.duration_s,
            "is_trimmed": self.is_trimmed,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class RemoteScene:
    """One Flow SceneBuilder timeline (``HM`` + sorted ``_.tx`` clips)."""

    scene_id: str
    project_id: str
    title: str
    aspect_ratio: str | None = None
    aspect_code: int = 0
    parent_collection_id: str | None = None
    thumbnail_media_key: str | None = None
    is_archived: bool = False
    is_favorited: bool = False
    created_at: str | None = None
    updated_at: str | None = None
    clips: tuple[RemoteSceneClip, ...] = ()

    @property
    def clip_count(self) -> int:
        return len(self.clips)

    @property
    def composed_duration_s(self) -> float:
        return round(sum(c.duration_s for c in self.clips), 6)

    def to_legacy_scene(self) -> Scene:
        """Convert to upstream :class:`Scene` for :class:`OperationRecorder` persistence."""
        return Scene(
            scene_id=self.scene_id,
            project_id=self.project_id,
            workflows=tuple(c.to_scene_workflow() for c in self.clips),
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize scene metadata and clips for ``--json`` output (zero signed URLs)."""
        return {
            "scene_id": self.scene_id,
            "project_id": self.project_id,
            "title": self.title,
            "aspect_ratio": self.aspect_ratio,
            "parent_collection_id": self.parent_collection_id,
            "thumbnail_media_key": self.thumbnail_media_key,
            "is_archived": self.is_archived,
            "is_favorited": self.is_favorited,
            "clip_count": self.clip_count,
            "composed_duration_s": self.composed_duration_s,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "clips": [c.to_dict() for c in self.clips],
        }


# This is made by Lumen.
@dataclass(frozen=True)
class SceneDeleteResult:
    """Result of permanently deleting (``cz8Z4b``) or trashing (``BpMsoe``) a Flow scene."""

    scene_id: str
    project_id: str
    title: str
    deleted: bool = True
    permanent: bool = True
    archived: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize scene delete/trash outcome."""
        return {
            "scene_id": self.scene_id,
            "project_id": self.project_id,
            "title": self.title,
            "deleted": self.deleted,
            "permanent": self.permanent,
            "archived": self.archived,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class SceneExportPlan:
    """Structured 0-credit dry-run plan for ``gflow scene export``."""

    scene_id: str
    project_id: str
    title: str
    resolution: ExportResolution
    method: ExportMethod
    rpc_ids: tuple[str, ...]
    clip_count: int
    composed_duration_s: float
    quoted_credits: int
    max_credits: int | None
    within_credit_cap: bool
    account_credits: int | None
    output_path: str
    clips: tuple[dict[str, Any], ...] = ()
    notes: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize dry-run export plan (strictly zero signed URLs)."""
        return {
            "status": "dry_run",
            "dry_run": True,
            "credits_spent": 0,
            "scene_id": self.scene_id,
            "project_id": self.project_id,
            "title": self.title,
            "resolution": self.resolution,
            "method": self.method,
            "rpc_ids": list(self.rpc_ids),
            "clip_count": self.clip_count,
            "composed_duration_s": self.composed_duration_s,
            "quoted_credits": self.quoted_credits,
            "max_credits": self.max_credits,
            "within_credit_cap": self.within_credit_cap,
            "account_credits": self.account_credits,
            "output_path": self.output_path,
            "clips": list(self.clips),
            "notes": list(self.notes),
        }


# This is made by Lumen.
@dataclass(frozen=True)
class SceneExportResult:
    """Result of exporting a Flow scene to a verified local ``.mp4`` file."""

    scene_id: str
    project_id: str
    title: str
    resolution: ExportResolution
    method: ExportMethod
    rpc_ids: tuple[str, ...]
    path: Path
    size_bytes: int
    clip_count: int
    composed_duration_s: float
    credits_spent: int = 0
    transport: str = "direct_http"

    def to_dict(self) -> dict[str, Any]:
        """Serialize scene export result (zero signed URLs)."""
        return {
            "status": "ok",
            "scene_id": self.scene_id,
            "project_id": self.project_id,
            "title": self.title,
            "resolution": self.resolution,
            "method": self.method,
            "rpc_ids": list(self.rpc_ids),
            "path": str(self.path),
            "size_bytes": self.size_bytes,
            "clip_count": self.clip_count,
            "composed_duration_s": self.composed_duration_s,
            "credits_spent": self.credits_spent,
            "transport": self.transport,
            "charged": "no" if self.credits_spent == 0 else "yes",
        }


# ---------------------------------------------------------------------------
# Pure payload builders (verified against mod_m38dl.js & live 0-credit probes)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def build_create_scene_payload(
    project_id: str,
    *,
    workflow_ids: Sequence[str] = (),
    title: str | None = None,
    aspect_ratio: str | None = None,
    collection_id: str | None = None,
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``rqZuUc`` (``_.KNa``)."""
    wf_slot: list[str] | None = list(workflow_ids) if workflow_ids else None
    aspect_code = scene_aspect_to_wire(aspect_ratio)
    slots: list[Any] = [
        f"projects/{project_id}",
        wf_slot,
        collection_id or None,
        title if title else None,
        aspect_code,
    ]
    return _trim_trailing_nones(slots)


# This is made by Lumen.
def build_get_scene_workflows_payload(scene_id: str, project_id: str) -> list[Any]:
    """Build inner batchexecute JSON payload for ``uwAyfb`` (``_.OOa``)."""
    return [scene_id, project_id]


# This is made by Lumen.
def build_update_scene_title_payload(project_id: str, scene_id: str, new_title: str) -> list[Any]:
    """Build ``BpMsoe`` payload renaming a scene (mask ``['display_name']``)."""
    return [project_id, scene_id, [None, new_title], [["display_name"]]]


# This is made by Lumen.
def build_update_scene_aspect_payload(
    project_id: str, scene_id: str, aspect_ratio: str
) -> list[Any]:
    """Build ``BpMsoe`` payload changing scene aspect ratio (mask ``['aspect_ratio']``)."""
    code = scene_aspect_to_wire(aspect_ratio)
    assert code is not None
    return [
        project_id,
        scene_id,
        [scene_id, None, None, None, None, code],
        [["aspect_ratio"]],
    ]


# This is made by Lumen.
def build_update_scene_favorite_payload(
    project_id: str, scene_id: str, *, favorited: bool
) -> list[Any]:
    """Build ``BpMsoe`` payload toggling ``scene_metadata.is_favorited``."""
    return [
        project_id,
        scene_id,
        [None, None, None, None, None, None, None, [None, bool(favorited)]],
        [["scene_metadata.is_favorited"]],
    ]


# This is made by Lumen.
def build_update_scene_archived_payload(
    project_id: str,
    scene_id: str,
    *,
    archived: bool,
    parent_collection_id: str | None = None,
) -> list[Any]:
    """Build ``BpMsoe`` payload trashing or restoring a scene (``scene_metadata.is_archived``)."""
    masks = ["scene_metadata.is_archived"]
    if parent_collection_id is not None:
        masks.append("parent_collection_id")
    scene_patch: list[Any] = [
        scene_id,
        None,
        None,
        None,
        None,
        None,
        parent_collection_id,
        [bool(archived)],
    ]
    return [project_id, scene_id, scene_patch, [masks]]


# This is made by Lumen.
def build_add_workflows_payload(
    project_id: str,
    scene_id: str,
    workflow_ids: Sequence[str],
    *,
    position: int | None = None,
    start_time: float | None = None,
    end_time: float | None = None,
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``oWTRd`` (``_.uLa``)."""
    if not workflow_ids:
        msg = "oWTRd requires at least one workflow_id"
        raise ValueError(msg)
    slots: list[Any] = [
        project_id,
        scene_id,
        list(workflow_ids),
        position,
        encode_proto_duration(start_time) if start_time is not None else None,
        encode_proto_duration(end_time) if end_time is not None else None,
    ]
    return _trim_trailing_nones(slots)


# This is made by Lumen.
def encode_scene_workflow_jxb(clip: RemoteSceneClip, *, scene_id: str, position: int) -> list[Any]:
    """Serialize one :class:`RemoteSceneClip` to Flow's exact ``jxb`` (``_.tx``) wire array."""
    wf_meta: list[Any] = [None, None, None, None, clip.media_id]
    wf_obj: list[Any] = [clip.workflow_id, None, None, wf_meta]
    if clip.version_tag is not None:
        wf_obj.extend([None, None, clip.version_tag])
    total = clip.total_duration if clip.total_duration > 0 else DEFAULT_CLIP_DURATION_S
    sw_meta: list[Any] = [
        position,
        encode_proto_duration(total),
        encode_proto_duration(clip.start_time),
        encode_proto_duration(clip.end_time),
    ]
    return [wf_obj, scene_id, sw_meta]


# This is made by Lumen.
def build_update_scene_workflows_payload(
    project_id: str, scene_id: str, clips: Sequence[RemoteSceneClip]
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``GoMJte`` (``_.lRa``)."""
    encoded = [
        encode_scene_workflow_jxb(clip, scene_id=scene_id, position=idx)
        for idx, clip in enumerate(clips)
    ]
    return [project_id, scene_id, encoded]


# This is made by Lumen.
def build_copy_scene_payload(
    source_project_id: str,
    scene_id: str,
    *,
    target_project_id: str | None = None,
    target_collection_id: str | None = None,
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``OSd63c`` (``_.xNa``)."""
    dest_project = target_project_id or source_project_id
    return [source_project_id, scene_id, target_collection_id or None, dest_project]


# This is made by Lumen.
def build_delete_scenes_payload(project_id: str, scene_ids: Sequence[str]) -> list[Any]:
    """Build inner batchexecute JSON payload for ``cz8Z4b`` permanent scene deletion (slot 4)."""
    if not scene_ids:
        msg = "cz8Z4b scene deletion requires at least one scene_id"
        raise ValueError(msg)
    return [None, None, project_id, None, list(scene_ids)]


# This is made by Lumen.
def build_concat_submit_payload(clips: Sequence[RemoteSceneClip]) -> list[Any]:
    """Build inner batchexecute JSON payload for ``GjQLTd`` (``_.ZUa`` / ``_.TBb``)."""
    if not clips:
        msg = "Cannot export an empty scene (0 clips)."
        raise ConfigurationError(msg)
    items: list[list[Any]] = []
    for clip in clips:
        if not clip.media_id:
            msg = f"Clip {clip.workflow_id!r} (pos {clip.position}) has no media_id; cannot export."
            raise WireFormatError(detail=msg, route=f"batchexecute:{CONCAT_SUBMIT_RPC}")
        end = clip.end_time if clip.end_time > 0 else clip.total_duration
        items.append(
            [
                clip.media_id,
                None,
                encode_proto_duration(clip.start_time),
                encode_proto_duration(end),
            ]
        )
    return [items]


# This is made by Lumen.
def build_concat_poll_payload(operation_token: Any) -> list[Any]:
    """Build inner batchexecute JSON payload for ``IxdSwd`` (``_.VUa``)."""
    return [operation_token]


# ---------------------------------------------------------------------------
# Pure response parsers (Zzl0ze slot[4]/slot[6] & SceneBuilder RPC responses)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def parse_scene_workflow_row(
    row: object,
    *,
    fallback_scene_id: str = "",
    fallback_project_id: str = "",
    rpcid: str = PROJECT_READ_RPC,
) -> RemoteSceneClip:
    """Decode one ``_.tx`` scene-workflow array into :class:`RemoteSceneClip`."""
    cells = _as_list(row)
    if cells is None or not cells:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} scene_workflow row is not a list",
            route=f"batchexecute:{rpcid}",
        )
    wf = _as_list(_at(cells, 0))
    wf_id = _as_str(_at(wf, 0))
    if wf_id is None:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} scene_workflow missing workflow_id",
            route=f"batchexecute:{rpcid}",
        )
    wf_meta = _as_list(_at(wf, 3))
    sw_meta = _as_list(_at(cells, 2))
    raw_pos = _as_int(_at(sw_meta, 0))
    position = raw_pos if raw_pos is not None else 0
    total = decode_proto_duration(_at(sw_meta, 1), default=DEFAULT_CLIP_DURATION_S)
    if total <= 0:
        total = DEFAULT_CLIP_DURATION_S
    start = decode_proto_duration(_at(sw_meta, 2), default=0.0)
    end = decode_proto_duration(_at(sw_meta, 3), default=total)
    if end <= 0:
        end = total
    return RemoteSceneClip(
        workflow_id=wf_id,
        scene_id=_as_str(_at(cells, 1)) or fallback_scene_id,
        media_id=_as_str(_at(wf_meta, 4)),
        title=_as_str(_at(wf_meta, 0)) or "",
        position=position,
        start_time=start,
        end_time=end,
        total_duration=total,
        version_tag=_as_int(_at(wf, 6)),
        project_id=_as_str(_at(wf, 4)) or fallback_project_id,
        created_at=parse_proto_timestamp(_at(wf_meta, 1)),
        updated_at=parse_proto_timestamp(_at(wf_meta, 6)),
    )


def _parse_clips_list(
    raw_clips: object, *, scene_id: str, project_id: str, rpcid: str
) -> tuple[RemoteSceneClip, ...]:
    items = _as_list(raw_clips) or []
    parsed: list[RemoteSceneClip] = []
    for raw in items:
        if _as_list(_at(raw, 0)) is None:
            continue
        parsed.append(
            parse_scene_workflow_row(
                raw,
                fallback_scene_id=scene_id,
                fallback_project_id=project_id,
                rpcid=rpcid,
            )
        )
    parsed.sort(key=lambda c: c.position)
    return tuple(parsed)


# This is made by Lumen.
def parse_scene_row(
    row: object,
    *,
    fallback_project_id: str,
    rpcid: str,
    clips: Sequence[RemoteSceneClip] = (),
) -> RemoteScene:
    """Decode one ``HM`` scene array into :class:`RemoteScene`."""
    cells = _as_list(row)
    if cells is None or not cells:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} scene row is not a list",
            route=f"batchexecute:{rpcid}",
        )
    sid = _as_str(_at(cells, 0))
    if sid is None:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} scene row missing scene_id",
            route=f"batchexecute:{rpcid}",
        )
    aspect_code = _as_int(_at(cells, 5)) or 0
    meta = _as_list(_at(cells, 7))
    return RemoteScene(
        scene_id=sid,
        project_id=fallback_project_id,
        title=_as_str(_at(cells, 1)) or "Untitled scene",
        aspect_ratio=SCENE_WIRE_TO_ASPECT.get(aspect_code),
        aspect_code=aspect_code,
        parent_collection_id=_as_str(_at(cells, 6)),
        thumbnail_media_key=_as_str(_at(cells, 2)),
        is_archived=_at(meta, 0) in (True, 1),
        is_favorited=_at(meta, 1) in (True, 1),
        created_at=parse_proto_timestamp(_at(cells, 3)),
        updated_at=parse_proto_timestamp(_at(cells, 4)),
        clips=tuple(sorted(clips, key=lambda c: c.position)),
    )


# This is made by Lumen.
def parse_project_scenes(
    project_id: str, zzl0ze_payload: object, *, include_archived: bool = False
) -> list[RemoteScene]:
    """Decode ``Zzl0ze`` ``slot[4]`` scenes joined with ``slot[6]`` clips (newest-first)."""
    top = _as_list(zzl0ze_payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {PROJECT_READ_RPC} payload is not a list",
            route=f"batchexecute:{PROJECT_READ_RPC}",
        )
    clips_by_scene: dict[str, list[RemoteSceneClip]] = {}
    for raw_sw in _as_list(_at(top, SLOT_SCENE_WORKFLOWS)) or []:
        if _as_list(_at(raw_sw, 0)) is None:
            continue
        clip = parse_scene_workflow_row(
            raw_sw, fallback_project_id=project_id, rpcid=PROJECT_READ_RPC
        )
        if clip.scene_id:
            clips_by_scene.setdefault(clip.scene_id, []).append(clip)

    scenes: list[RemoteScene] = []
    for raw_scene in _as_list(_at(top, SLOT_SCENES)) or []:
        sid = _as_str(_at(raw_scene, 0))
        if sid is None:
            continue
        scene = parse_scene_row(
            raw_scene,
            fallback_project_id=project_id,
            rpcid=PROJECT_READ_RPC,
            clips=clips_by_scene.get(sid, ()),
        )
        if not include_archived and scene.is_archived:
            continue
        scenes.append(scene)
    scenes.sort(key=lambda s: (s.updated_at or s.created_at or "", s.scene_id), reverse=True)
    return scenes


# This is made by Lumen.
def parse_create_scene_response(payload: object, *, project_id: str) -> RemoteScene:
    """Decode ``rqZuUc`` response ``[scene_HM, scene_workflows?]``."""
    top = _as_list(payload)
    if top is None or not top:
        raise WireFormatError(
            detail=f"batchexecute {CREATE_SCENE_RPC} reply is not a non-empty list",
            route=f"batchexecute:{CREATE_SCENE_RPC}",
        )
    scene_row = _at(top, 0)
    sid = _as_str(_at(scene_row, 0)) or ""
    clips = _parse_clips_list(
        _at(top, 1), scene_id=sid, project_id=project_id, rpcid=CREATE_SCENE_RPC
    )
    return parse_scene_row(
        scene_row, fallback_project_id=project_id, rpcid=CREATE_SCENE_RPC, clips=clips
    )


# This is made by Lumen.
def parse_get_scene_workflows_response(
    payload: object, *, scene_id: str, project_id: str
) -> tuple[RemoteSceneClip, ...]:
    """Decode ``uwAyfb`` response ``[scene_workflows, media?]`` sorted by position."""
    top = _as_list(payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {GET_SCENE_WORKFLOWS_RPC} reply is not a list",
            route=f"batchexecute:{GET_SCENE_WORKFLOWS_RPC}",
        )
    if not top:
        return ()
    return _parse_clips_list(
        _at(top, 0), scene_id=scene_id, project_id=project_id, rpcid=GET_SCENE_WORKFLOWS_RPC
    )


# This is made by Lumen.
def parse_update_scene_response(
    payload: object, *, expected_scene_id: str, project_id: str
) -> RemoteScene:
    """Decode ``BpMsoe`` response ``[updated_scene_HM]`` and validate scene ID echo."""
    top = _as_list(payload)
    if top is None or not top:
        raise WireFormatError(
            detail=f"batchexecute {UPDATE_SCENE_RPC} reply is not a non-empty list",
            route=f"batchexecute:{UPDATE_SCENE_RPC}",
        )
    scene = parse_scene_row(_at(top, 0), fallback_project_id=project_id, rpcid=UPDATE_SCENE_RPC)
    if scene.scene_id != expected_scene_id:
        raise WireFormatError(
            detail=(
                f"{UPDATE_SCENE_RPC} scene ID mismatch: "
                f"expected {expected_scene_id}, got {scene.scene_id!r}"
            ),
            route=f"batchexecute:{UPDATE_SCENE_RPC}",
        )
    return scene


# This is made by Lumen.
def parse_add_workflows_response(
    payload: object, *, scene_id: str, project_id: str
) -> tuple[RemoteSceneClip, ...]:
    """Decode ``oWTRd`` response ``[added_scene_workflows, media?]``."""
    top = _as_list(payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {ADD_WORKFLOWS_TO_SCENE_RPC} reply is not a list",
            route=f"batchexecute:{ADD_WORKFLOWS_TO_SCENE_RPC}",
        )
    return _parse_clips_list(
        _at(top, 0), scene_id=scene_id, project_id=project_id, rpcid=ADD_WORKFLOWS_TO_SCENE_RPC
    )


# This is made by Lumen.
def parse_update_scene_workflows_response(
    payload: object, *, scene_id: str, project_id: str
) -> tuple[RemoteSceneClip, ...]:
    """Decode ``GoMJte`` response ``[updated_scene_workflows]`` sorted by position."""
    top = _as_list(payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {UPDATE_SCENE_WORKFLOWS_RPC} reply is not a list",
            route=f"batchexecute:{UPDATE_SCENE_WORKFLOWS_RPC}",
        )
    if not top:
        return ()
    return _parse_clips_list(
        _at(top, 0), scene_id=scene_id, project_id=project_id, rpcid=UPDATE_SCENE_WORKFLOWS_RPC
    )


# This is made by Lumen.
def parse_delete_scene_response(payload: object) -> bool:
    """Validate ``cz8Z4b`` delete reply (empty list ``[]`` on success)."""
    if not isinstance(payload, list):
        kind = type(payload).__name__
        raise WireFormatError(
            detail=f"batchexecute {BATCH_DELETE_RPC} reply is not a list: {kind}",
            route=f"batchexecute:{BATCH_DELETE_RPC}",
        )
    return True


# This is made by Lumen.
def parse_concat_submit_response(payload: object) -> Any:
    """Decode ``GjQLTd`` submit response ``[None, operation_token]``."""
    top = _as_list(payload)
    op = _at(top, 1) if top is not None else None
    if op is None:
        raise SceneConcatError(
            detail="batchexecute GjQLTd returned no concatenation operation token",
            route=f"batchexecute:{CONCAT_SUBMIT_RPC}",
        )
    return op


# This is made by Lumen.
def parse_concat_poll_response(payload: object) -> tuple[int, str | None]:
    """Decode ``IxdSwd`` poll response -> ``(status_code, encoded_video_b64_or_none)``."""
    top = _as_list(payload)
    if top is None or not top:
        raise SceneConcatError(
            detail="batchexecute IxdSwd returned malformed status frame",
            route=f"batchexecute:{CONCAT_POLL_RPC}",
        )
    status_code = _as_int(_at(top, 0))
    if status_code is None:
        raise SceneConcatError(
            detail=f"batchexecute IxdSwd missing integer status code: {_at(top, 0)!r}",
            route=f"batchexecute:{CONCAT_POLL_RPC}",
        )
    raw_b64 = _at(top, 4)
    encoded = raw_b64 if isinstance(raw_b64, str) and raw_b64 else None
    return status_code, encoded


# This is made by Lumen.
def decode_concat_mp4(encoded_b64: str | None) -> bytes:
    """Validate size cap, base64-decode, and verify MP4 ``ftyp`` magic bytes."""
    if not encoded_b64:
        raise SceneConcatError(
            detail="concatenation succeeded but returned no encoded video payload",
            route=f"batchexecute:{CONCAT_POLL_RPC}",
        )
    if len(encoded_b64) > MAX_CONCAT_B64_LEN:
        cap_mb = MAX_CONCAT_B64_LEN // (1024 * 1024)
        raise SceneConcatError(
            detail=f"concatenated video exceeds the {cap_mb} MB size cap",
            route=f"batchexecute:{CONCAT_POLL_RPC}",
        )
    try:
        video_bytes = base64.b64decode(encoded_b64, validate=False)
    except ValueError as exc:
        raise SceneConcatError(
            detail="concatenation returned undecodable base64 video data",
            route=f"batchexecute:{CONCAT_POLL_RPC}",
        ) from exc
    if len(video_bytes) < 8 or video_bytes[4:8] != b"ftyp":
        raise SceneConcatError(
            detail="concatenation output is not a valid MP4 (missing ftyp header)",
            route=f"batchexecute:{CONCAT_POLL_RPC}",
        )
    return video_bytes


# ---------------------------------------------------------------------------
# Pure scene lookup & timeline editing helpers (trim / remove / reorder / split)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def resolve_scene_ref(scenes: Sequence[RemoteScene], ref: str, *, project_id: str) -> RemoteScene:
    """Resolve a scene by UUID or unique case-insensitive display title."""
    needle = ref.strip()
    low = needle.lower()
    for sc in scenes:
        if sc.scene_id.lower() == low:
            return sc
    name_matches = [sc for sc in scenes if sc.title.strip().lower() == low]
    if len(name_matches) == 1:
        return name_matches[0]
    if len(name_matches) > 1:
        ids = ", ".join(s.scene_id for s in name_matches)
        raise FlowApiError(
            f"Ambiguous scene title {needle!r} in project {project_id!r} "
            f"(matches {len(name_matches)} scenes: {ids}). Use a scene ID instead.",
            status=400,
            route=f"batchexecute:{PROJECT_READ_RPC}",
            charged="no",
        )
    raise FlowApiError(
        f"Scene {needle!r} not found in project {project_id!r} on flow.google.com",
        status=404,
        code=_GRPC_NOT_FOUND,
        route=f"batchexecute:{PROJECT_READ_RPC}",
        charged="no",
    )


# This is made by Lumen.
def resolve_clip_selector(clips: Sequence[RemoteSceneClip], selector: str) -> int:
    """Resolve a 0-based clip index, workflow UUID, or media UUID to its index in *clips*."""
    token = selector.strip()
    if not token:
        msg = "Clip selector must not be empty."
        raise ConfigurationError(msg)
    if token.isdigit():
        idx = int(token)
        if 0 <= idx < len(clips):
            return idx
        msg = f"Clip index {idx} out of range for scene with {len(clips)} clip(s)."
        raise ConfigurationError(msg)
    low = token.lower()
    wf_hits = [i for i, c in enumerate(clips) if c.workflow_id.lower() == low]
    if wf_hits:
        return wf_hits[0]
    media_hits = [i for i, c in enumerate(clips) if (c.media_id or "").lower() == low]
    if len(media_hits) == 1:
        return media_hits[0]
    if len(media_hits) > 1:
        msg = (
            f"Ambiguous media ID {token!r} appears at multiple clip positions "
            f"({media_hits}); use clip index or instance workflow_id instead."
        )
        raise ConfigurationError(msg)
    msg = f"Clip {token!r} not found in scene ({len(clips)} clip(s))."
    raise ConfigurationError(msg)


# This is made by Lumen.
def parse_trim_spec(spec: str) -> tuple[str, float, float]:
    """Parse ``<clip_id_or_index>:<start_s>:<end_s>`` (also accepts ``<clip>:<start>-<end>``)."""
    cleaned = spec.strip()
    parts = cleaned.split(":")
    if len(parts) == 3:
        selector, raw_start, raw_end = parts
    elif len(parts) == 2 and "-" in parts[1]:
        selector = parts[0]
        raw_start, _, raw_end = parts[1].partition("-")
    else:
        msg = (
            f"Invalid --trim value {spec!r}: expected "
            "<clip_id_or_index>:<start_s>:<end_s> (e.g. 0:1.0:4.5)."
        )
        raise ValueError(msg)
    selector = selector.strip()
    if not selector:
        msg = f"Invalid --trim value {spec!r}: missing clip selector."
        raise ValueError(msg)
    try:
        start, end = float(raw_start), float(raw_end)
    except ValueError as exc:
        msg = f"Invalid --trim bounds in {spec!r}: start and end must be numbers in seconds."
        raise ValueError(msg) from exc
    if not (math.isfinite(start) and math.isfinite(end)) or start < 0 or start >= end:
        msg = f"Invalid --trim range in {spec!r}: require 0 <= start < end."
        raise ValueError(msg)
    return selector, start, end


# This is made by Lumen.
def parse_split_spec(spec: str) -> tuple[str, float]:
    """Parse ``<clip_id_or_index>:<timestamp_s>`` for a 0-credit SceneBuilder clip split."""
    cleaned = spec.strip()
    if ":" not in cleaned:
        msg = f"Invalid --split value {spec!r}: expected <clip_id_or_index>:<timestamp_s>."
        raise ValueError(msg)
    selector, _, raw_ts = cleaned.partition(":")
    selector = selector.strip()
    if not selector:
        msg = f"Invalid --split value {spec!r}: missing clip selector."
        raise ValueError(msg)
    try:
        ts = float(raw_ts)
    except ValueError as exc:
        msg = f"Invalid --split timestamp in {spec!r}: expected seconds."
        raise ValueError(msg) from exc
    if not math.isfinite(ts) or ts <= 0:
        msg = f"Invalid --split timestamp in {spec!r}: timestamp must be > 0."
        raise ValueError(msg)
    return selector, ts


# This is made by Lumen.
def apply_clip_removals(
    clips: Sequence[RemoteSceneClip], selectors: Sequence[str]
) -> list[RemoteSceneClip]:
    """Remove selected clips and renumber remaining positions ``0..N-1``."""
    drop_indices: set[int] = {resolve_clip_selector(clips, sel) for sel in selectors}
    kept = [c for i, c in enumerate(clips) if i not in drop_indices]
    return [replace(c, position=idx) for idx, c in enumerate(kept)]


# This is made by Lumen.
def apply_clip_reorder(
    clips: Sequence[RemoteSceneClip], order_selectors: Sequence[str]
) -> list[RemoteSceneClip]:
    """Reorder all clips according to *order_selectors* and renumber positions ``0..N-1``."""
    if not clips:
        msg = "Cannot reorder an empty scene."
        raise ConfigurationError(msg)
    resolved = [resolve_clip_selector(clips, sel) for sel in order_selectors]
    if len(set(resolved)) != len(resolved):
        msg = f"Duplicate clip in --reorder: {list(order_selectors)!r}."
        raise ConfigurationError(msg)
    if len(resolved) != len(clips):
        msg = f"--reorder must name all {len(clips)} clip(s) in the scene (got {len(resolved)})."
        raise ConfigurationError(msg)
    return [replace(clips[src_idx], position=new_pos) for new_pos, src_idx in enumerate(resolved)]


# This is made by Lumen.
def apply_clip_trims(
    clips: Sequence[RemoteSceneClip], trim_specs: Sequence[tuple[str, float, float]]
) -> list[RemoteSceneClip]:
    """Apply validated ``(selector, start_s, end_s)`` trims onto *clips*."""
    updated = list(clips)
    for selector, start, end in trim_specs:
        idx = resolve_clip_selector(updated, selector)
        clip = updated[idx]
        total = clip.total_duration
        if not (0.0 <= start < end <= total + 1e-6):
            msg = (
                f"Trim out of range for clip [{idx}] {clip.workflow_id}: "
                f"need 0 <= start < end <= total({total:g}s); got {start:g}s..{end:g}s."
            )
            raise ConfigurationError(msg)
        clamped_end = min(end, total)
        updated[idx] = replace(clip, start_time=start, end_time=clamped_end)
    return [replace(c, position=idx) for idx, c in enumerate(updated)]
