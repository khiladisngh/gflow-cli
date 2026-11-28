"""Remote Flow Agent Threads CRUD on flow.google.com.

# This is made by Lumen.

Verified wire RPCs on ``flow.google.com`` (AiSandboxAngularFrontend batchexecute,
``google.internal.labs.aisandbox.proto.flow.agent.v1.FlowCreationAgentService``):

* ``mrlkwd`` — paginated list of Agent threads (sessions) for a project
  Request:  ``[project_id]`` or ``[project_id, page_size]`` or ``[project_id, page_size, token]``
  Response: ``[[[thread_id, [title, [created_s, ns], [updated_s, ns], null, state]], ...], next?]``
* ``GN0Bre`` — full thread detail and turn history
  Request:  ``[thread_id]``
  Response: ``[[thread_id, [title, [created_s, ns], [updated_s, ns], null, state]], [turn, ...]]``
  Nonexistent thread returns gRPC code ``5`` (``NOT_FOUND``).
* ``TunYMc`` — rename an existing Agent thread
  Request:  ``[thread_id, new_title, project_id]``
  Response: ``[[thread_id, [new_title, [created_s, ns], [updated_s, ns], null, state]]]``
  Nonexistent thread returns gRPC code ``5`` (``NOT_FOUND``).
* ``Dcn2Le`` — permanently delete an Agent thread and its chat history
  Request:  ``[thread_id]``
  Response: ``[]`` (idempotent even for nonexistent IDs, so callers verify membership first).

Notes verified from Flow's Angular frontend bundles and live probes (0 credits):
* ``flow.google.com`` exposes no working standalone create-thread RPC (``csbIsb`` is an unused
  stub rejected with gRPC code ``3``) and no project-wide clear-all-threads RPC. New threads are
  created lazily on the first chat turn via ``streamCreationAgentChat/channel``.
* All four thread RPCs work over direct HTTP (cookie-jar + WIZ shell tokens via
  :mod:`gflow_cli.api.flow_wire`) with transparent Playwright ``EVAL_FETCH_JS`` fallback.
"""

# This is made by Lumen.
from __future__ import annotations

import asyncio
import json
import re
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import TYPE_CHECKING, Any, TypeVar, cast
from urllib.parse import urlencode

import httpx
import structlog
from playwright.async_api import Error as PlaywrightError

from gflow_cli.api import flow_wire
from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.flow_wire import WireFallbackReason, WireReadUnavailable
from gflow_cli.api.transports._common import raise_if_known_landing
from gflow_cli.api.transports._media_trash_wire import (
    EVAL_FETCH_JS,
    SCRAPE_WIZ_JS,
    extract_wiz_token,
)
from gflow_cli.api.transports.batchexecute import parse_frames, rpc_errors
from gflow_cli.auth.cookies import CookieStoreUnreadable, read_cookies_for, require_in_home
from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import (
    AuthExpiredError,
    FlowApiError,
    NetworkError,
    RateLimitError,
    WireFormatError,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from pathlib import Path

    from playwright.async_api import Page

    _RpcCaller = Callable[[str, list[Any], str, str | None], Awaitable[Any]]

log = structlog.get_logger(__name__)

_ORIGIN = "https://flow.google.com"
_BATCHEXECUTE = f"{_ORIGIN}/_/AiSandboxAngularFrontend/data/batchexecute"
_CONNECT_TIMEOUT_S = 5.0
_RPC_TIMEOUT_S = 30.0
_COOKIE_READ_TIMEOUT_S = 5.0
_GRPC_NOT_FOUND = 5
_DEFAULT_PAGE_SIZE = 50
_MAX_PAGE_SIZE = 100
_MAX_PAGES = 100

LIST_THREADS_RPC = "mrlkwd"
GET_THREAD_RPC = "GN0Bre"
RENAME_THREAD_RPC = "TunYMc"
DELETE_THREAD_RPC = "Dcn2Le"

_THREAD_STATE_NAMES: dict[int, str] = {
    1: "active",
}

_TURN_STATE_NAMES: dict[int, str] = {
    1: "in_progress",
    2: "completed",
    3: "error",
    4: "awaiting_input",
    5: "cancelled",
}

_OUTPUT_STATUS_NAMES: dict[int, str] = {
    1: "pending",
    2: "pending",
    3: "success",
    4: "failed",
    5: "canceled",
    6: "scheduled",
    7: "failed",
}

_OUTPUT_MEDIA_TYPES: dict[int, str] = {
    1: "image",
    2: "video",
}

_COLLECTION_ACTION_OPS: dict[int, str] = {
    1: "collection_add",
    2: "collection_remove",
    3: "collection_delete",
    4: "collection_rename",
}

_SIGNED_MEDIA_URL_RE = re.compile(
    r"https?://(?:flow-content\.google|lh3\.google(?:usercontent)?\.com"
    r"|storage\.googleapis\.com|[A-Za-z0-9.-]+\.googlevideo\.com)/[^\s\"'<>]+"
)


# ---------------------------------------------------------------------------
# DTOs (zero signed URLs exposed in public JSON output)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class AgentThreadSummary:
    """One Flow Agent thread metadata row decoded from ``mrlkwd`` / ``GN0Bre`` / ``TunYMc``."""

    thread_id: str
    project_id: str
    title: str
    state: str = "active"
    created_at: str | None = None
    updated_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "thread_id": self.thread_id,
            "project_id": self.project_id,
            "title": self.title,
            "state": self.state,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class AgentReference:
    """An asset, character, audio, likeness, or file referenced by a user turn."""

    kind: str
    id: str
    label: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "kind": self.kind,
            "id": self.id,
            "label": self.label,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class AgentPermissionRequest:
    """A credit/generation permission gate emitted during an Agent turn."""

    permission_id: str
    summary: str
    credits: int | None = None
    categories: tuple[str, ...] = ()
    image_count: int = 0
    video_count: int = 0
    approved: bool | None = None
    approval_scope: str | None = None
    expired: bool = False
    expires_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "permission_id": self.permission_id,
            "summary": self.summary,
            "credits": self.credits,
            "categories": list(self.categories),
            "image_count": self.image_count,
            "video_count": self.video_count,
            "approved": self.approved,
            "approval_scope": self.approval_scope,
            "expired": self.expired,
            "expires_at": self.expires_at,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class AgentGeneratedOutput:
    """One generated image or video artifact produced during an Agent turn."""

    media_id: str
    workflow_id: str | None = None
    media_type: str = "unknown"
    status: str = "pending"
    aspect_ratio: str | None = None
    model: str | None = None
    model_key: str | None = None
    prompt: str | None = None
    reference_media_ids: tuple[str, ...] = ()
    reference_character_ids: tuple[str, ...] = ()
    error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output (no signed URLs)."""
        return {
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "media_type": self.media_type,
            "status": self.status,
            "aspect_ratio": self.aspect_ratio,
            "model": self.model,
            "model_key": self.model_key,
            "prompt": self.prompt,
            "reference_media_ids": list(self.reference_media_ids),
            "reference_character_ids": list(self.reference_character_ids),
            "error_message": self.error_message,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class AgentAction:
    """A workspace side-effect action observed in an Agent turn (rename, collection edit, etc.)."""

    kind: str
    target_id: str | None = None
    label: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "kind": self.kind,
            "target_id": self.target_id,
            "label": self.label,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class AgentTurn:
    """One user -> assistant turn decoded from ``GN0Bre``."""

    turn_index: int
    turn_id: str | None = None
    state: str = "unknown"
    user_text: str = ""
    assistant_text: str = ""
    references: tuple[AgentReference, ...] = ()
    outputs: tuple[AgentGeneratedOutput, ...] = ()
    permissions: tuple[AgentPermissionRequest, ...] = ()
    actions: tuple[AgentAction, ...] = ()
    error_code: int | None = None
    started_at: str | None = None
    completed_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "turn_index": self.turn_index,
            "turn_id": self.turn_id,
            "state": self.state,
            "user_text": self.user_text,
            "assistant_text": self.assistant_text,
            "references": [ref.to_dict() for ref in self.references],
            "outputs": [out.to_dict() for out in self.outputs],
            "permissions": [perm.to_dict() for perm in self.permissions],
            "actions": [act.to_dict() for act in self.actions],
            "error_code": self.error_code,
            "started_at": self.started_at,
            "completed_at": self.completed_at,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class AgentThreadDetail:
    """Full Flow Agent thread metadata and turn history from ``GN0Bre``."""

    thread: AgentThreadSummary
    turns: tuple[AgentTurn, ...]
    output_media_ids: tuple[str, ...] = ()
    output_workflow_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output (zero signed URL leaks)."""
        return {
            **self.thread.to_dict(),
            "turn_count": len(self.turns),
            "output_media_ids": list(self.output_media_ids),
            "output_workflow_ids": list(self.output_workflow_ids),
            "turns": [turn.to_dict() for turn in self.turns],
        }


# This is made by Lumen.
@dataclass(frozen=True)
class AgentThreadDeleteResult:
    """Result of permanently deleting an Agent thread via ``Dcn2Le``."""

    thread_id: str
    project_id: str
    title: str
    deleted: bool = True

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "thread_id": self.thread_id,
            "project_id": self.project_id,
            "title": self.title,
            "deleted": self.deleted,
        }


# ---------------------------------------------------------------------------
# Pure payload builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def build_list_threads_payload(
    project_id: str,
    *,
    page_size: int | None = None,
    page_token: str | None = None,
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``mrlkwd`` thread listing."""
    if page_token:
        return [project_id, page_size, page_token]
    if page_size is not None:
        return [project_id, page_size]
    return [project_id]


# This is made by Lumen.
def build_get_thread_payload(thread_id: str) -> list[Any]:
    """Build inner batchexecute JSON payload for ``GN0Bre`` thread read."""
    return [thread_id]


# This is made by Lumen.
def build_rename_thread_payload(
    thread_id: str,
    new_title: str,
    project_id: str,
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``TunYMc`` thread rename."""
    return [thread_id, new_title, project_id]


# This is made by Lumen.
def build_delete_thread_payload(thread_id: str) -> list[Any]:
    """Build inner batchexecute JSON payload for ``Dcn2Le`` thread deletion."""
    return [thread_id]


# ---------------------------------------------------------------------------
# Low-level decode helpers
# ---------------------------------------------------------------------------


def _as_list(node: object) -> list[Any] | None:
    return cast("list[Any]", node) if isinstance(node, list) else None


def _as_dict(node: object) -> dict[str, Any] | None:
    return cast("dict[str, Any]", node) if isinstance(node, dict) else None


def _as_str(node: object) -> str | None:
    return node if isinstance(node, str) and node else None


def _as_int(node: object) -> int | None:
    if isinstance(node, bool) or not isinstance(node, int):
        return None
    return node


def _at(node: object, *path: int) -> Any:
    current: Any = node
    for idx in path:
        items = _as_list(current)
        if items is None or idx >= len(items):
            return None
        current = items[idx]
    return current


def _strip_signed_urls(text: str) -> str:
    """Defensively redact any signed Flow/Google media CDN URLs from parsed text."""
    return _SIGNED_MEDIA_URL_RE.sub("[redacted-media-url]", text)


def _clean_opt_str(node: object) -> str | None:
    raw = _as_str(node)
    return _strip_signed_urls(raw) if raw is not None else None


def _parse_proto_timestamp(node: object) -> str | None:
    parts = _as_list(node)
    if not parts:
        return None
    secs = parts[0]
    if isinstance(secs, bool) or not isinstance(secs, int | float):
        return None
    return datetime.fromtimestamp(int(secs), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_thread_meta(
    row: object,
    *,
    project_id: str,
    rpcid: str,
) -> AgentThreadSummary:
    cells = _as_list(row)
    if cells is None or not cells:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} thread row is not a list",
            route=f"batchexecute:{rpcid}",
        )
    tid = _as_str(_at(cells, 0))
    if tid is None:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} thread row missing thread_id",
            route=f"batchexecute:{rpcid}",
        )
    meta = _as_list(_at(cells, 1))
    state_code = _as_int(_at(meta, 4))
    state = _THREAD_STATE_NAMES.get(state_code, f"state_{state_code}") if state_code else "unknown"
    raw_title = _as_str(_at(meta, 0))
    return AgentThreadSummary(
        thread_id=tid,
        project_id=project_id,
        title=_strip_signed_urls(raw_title) if raw_title is not None else "",
        state=state,
        created_at=_parse_proto_timestamp(_at(meta, 1)),
        updated_at=_parse_proto_timestamp(_at(meta, 2)),
    )


def _decode_pb_value(node: object) -> Any:
    """Decode a ``google.protobuf.Value`` JSON-array wire value into native Python types."""
    arr = _as_list(node)
    if arr is None:
        return node
    if len(arr) > 5 and isinstance(arr[5], list):
        items = _as_list(_at(arr, 5, 0)) or []
        return [_decode_pb_value(item) for item in items]
    if len(arr) > 4 and isinstance(arr[4], list):
        return _decode_pb_struct(cast("object", arr[4]))
    if len(arr) > 3 and arr[3] is not None:
        return bool(arr[3])
    if len(arr) > 2 and arr[2] is not None:
        return arr[2]
    if len(arr) > 1 and arr[1] is not None:
        return arr[1]
    return None


def _decode_pb_struct(node: object) -> dict[str, Any]:
    """Decode a ``google.protobuf.Struct`` JSON-array wire object into a plain dict."""
    entries = _as_list(_at(node, 0)) or []
    result: dict[str, Any] = {}
    for pair in entries:
        cells = _as_list(pair)
        if cells is not None and len(cells) >= 2 and isinstance(cells[0], str):
            result[cells[0]] = _decode_pb_value(cells[1])
    return result


# ---------------------------------------------------------------------------
# User message & stream-event decoders
# ---------------------------------------------------------------------------


def _decode_mention_segment(mention: list[Any]) -> tuple[str, AgentReference | None]:
    media = _as_list(_at(mention, 0))
    if media is not None and (mid := _as_str(_at(media, 0))):
        label = _clean_opt_str(_at(media, 1)) or mid
        return f"@{label}", AgentReference(kind="media", id=mid, label=label)
    character = _as_list(_at(mention, 2))
    if character is not None and (cid := _as_str(_at(character, 0))):
        label = _clean_opt_str(_at(character, 1)) or cid
        return f"@{label}", AgentReference(kind="character", id=cid, label=label)
    likeness = _as_list(_at(mention, 3))
    if likeness is not None and (lid := _as_str(_at(likeness, 0))):
        label = _clean_opt_str(_at(likeness, 1)) or lid
        return f"@{label}", AgentReference(kind="likeness", id=lid, label=label)
    return "", None


def _collect_attachment_refs(
    user_slot: list[Any],
    refs_by_key: dict[tuple[str, str], AgentReference],
) -> None:
    specs: tuple[tuple[int, str], ...] = (
        (1, "media"),
        (2, "audio"),
        (3, "character"),
        (4, "likeness"),
        (5, "file"),
    )
    for slot_idx, kind in specs:
        for entry in _as_list(_at(user_slot, slot_idx)) or []:
            rid = _as_str(_at(entry, 0))
            if rid is None:
                continue
            label = _clean_opt_str(_at(entry, 1)) or ""
            key = (kind, rid)
            if key not in refs_by_key or (label and not refs_by_key[key].label):
                refs_by_key[key] = AgentReference(kind=kind, id=rid, label=label)


def _parse_user_message(user_slot: object) -> tuple[str, tuple[AgentReference, ...]]:
    cells = _as_list(user_slot)
    if cells is None:
        return "", ()
    pieces: list[str] = []
    refs_by_key: dict[tuple[str, str], AgentReference] = {}
    for seg in _as_list(_at(cells, 0, 0)) or []:
        seg_list = _as_list(seg)
        if seg_list is None:
            continue
        literal = _at(seg_list, 0)
        if isinstance(literal, str):
            pieces.append(_strip_signed_urls(literal))
            continue
        mention = _as_list(_at(seg_list, 1))
        if mention is not None:
            rendered, ref = _decode_mention_segment(mention)
            if rendered:
                pieces.append(rendered)
            if ref is not None:
                refs_by_key[(ref.kind, ref.id)] = ref
    _collect_attachment_refs(cells, refs_by_key)
    text = "".join(pieces).strip()
    return text, tuple(refs_by_key.values())


def _extract_a2ui_texts_and_options(
    structs: list[dict[str, Any]],
    text_blocks: list[str],
    outputs_by_media: dict[str, AgentGeneratedOutput],
) -> None:
    for item in structs:
        update = _as_dict(item.get("surfaceUpdate"))
        if update is None:
            continue
        components = _as_list(update.get("components"))
        if components is None:
            continue
        for comp_wrap in components:
            wrap_dict = _as_dict(comp_wrap)
            comp = _as_dict(wrap_dict.get("component")) if wrap_dict is not None else None
            if comp is None:
                continue
            _consume_a2ui_component(comp, text_blocks, outputs_by_media)


def _consume_a2ui_component(
    comp: dict[str, Any],
    text_blocks: list[str],
    outputs_by_media: dict[str, AgentGeneratedOutput],
) -> None:
    text_obj = _as_dict(comp.get("Text"))
    if text_obj is not None:
        inner = _as_dict(text_obj.get("text"))
        lit = inner.get("literalString") if inner is not None else None
        if isinstance(lit, str) and lit.strip():
            cleaned = _strip_signed_urls(lit.strip())
            if cleaned not in text_blocks:
                text_blocks.append(cleaned)
    mc = _as_dict(comp.get("MultipleChoice"))
    if mc is None:
        return
    options = _as_list(mc.get("options"))
    if options is None:
        return
    for opt in options:
        opt_dict = _as_dict(opt)
        if opt_dict is None:
            continue
        _record_a2ui_media_option(opt_dict, outputs_by_media)


def _literal_field(mapping: dict[str, Any], key: str) -> str | None:
    val = mapping.get(key)
    val_dict = _as_dict(val)
    if val_dict is not None:
        lit = val_dict.get("literalString")
        return lit if isinstance(lit, str) and lit else None
    return val if isinstance(val, str) and val else None


def _record_a2ui_media_option(
    opt: dict[str, Any],
    outputs_by_media: dict[str, AgentGeneratedOutput],
) -> None:
    for field_name, kind in (("image", "image"), ("video", "video")):
        mid = _literal_field(opt, field_name)
        if mid is None or mid in outputs_by_media:
            continue
        prompt = _literal_field(opt, "description") or _literal_field(opt, "label")
        outputs_by_media[mid] = AgentGeneratedOutput(
            media_id=mid,
            media_type=kind,
            status="success",
            aspect_ratio=_literal_field(opt, "aspectRatio"),
            prompt=_strip_signed_urls(prompt) if prompt else None,
        )


def _str_tuple(node: object) -> tuple[str, ...]:
    items = _as_list(node) or []
    return tuple(s for s in (_as_str(v) for v in items) if s is not None)


def _merge_generation_event(
    payload: list[Any],
    outputs_by_media: dict[str, AgentGeneratedOutput],
) -> None:
    mid = _as_str(_at(payload, 0))
    if mid is None:
        return
    prev = outputs_by_media.get(mid)
    status_code = _as_int(_at(payload, 1))
    status = (
        _OUTPUT_STATUS_NAMES.get(status_code, "pending")
        if status_code is not None
        else (prev.status if prev else "pending")
    )
    mtype_code = _as_int(_at(payload, 2))
    media_type = (
        _OUTPUT_MEDIA_TYPES.get(mtype_code, prev.media_type if prev else "unknown")
        if mtype_code is not None
        else (prev.media_type if prev else "unknown")
    )
    ref_media = _str_tuple(_at(payload, 10))
    ref_chars = _str_tuple(_at(payload, 11))
    outputs_by_media[mid] = AgentGeneratedOutput(
        media_id=mid,
        workflow_id=_as_str(_at(payload, 8)) or (prev.workflow_id if prev else None),
        media_type=media_type,
        status=status,
        aspect_ratio=_as_str(_at(payload, 3)) or (prev.aspect_ratio if prev else None),
        model=_clean_opt_str(_at(payload, 4)) or (prev.model if prev else None),
        model_key=_as_str(_at(payload, 14)) or (prev.model_key if prev else None),
        prompt=_clean_opt_str(_at(payload, 13)) or (prev.prompt if prev else None),
        reference_media_ids=ref_media or (prev.reference_media_ids if prev else ()),
        reference_character_ids=ref_chars or (prev.reference_character_ids if prev else ()),
        error_message=_clean_opt_str(_at(payload, 6)) or (prev.error_message if prev else None),
    )


def _parse_permission_event(payload: list[Any]) -> AgentPermissionRequest | None:
    pid = _as_str(_at(payload, 0))
    if pid is None:
        return None
    cats = _str_tuple(_at(payload, 3))
    img_count = _as_int(_at(payload, 4))
    vid_count = _as_int(_at(payload, 5))
    if img_count is None:
        img_count = 1 if "IMAGE_GENERATION" in cats else 0
    if vid_count is None:
        vid_count = 1 if "VIDEO_GENERATION" in cats else 0
    return AgentPermissionRequest(
        permission_id=pid,
        summary=_clean_opt_str(_at(payload, 1)) or "",
        credits=_as_int(_at(payload, 2)),
        categories=cats,
        image_count=img_count,
        video_count=vid_count,
        expires_at=_parse_proto_timestamp(_at(payload, 6)),
    )


def _parse_action_from_event(ev: list[Any]) -> AgentAction | None:
    rename_wf = _as_list(_at(ev, 15))
    if rename_wf is not None:
        return AgentAction(
            kind="rename_workflow",
            target_id=_as_str(_at(rename_wf, 0)),
            label=_clean_opt_str(_at(rename_wf, 1)),
        )
    col_mut = _as_list(_at(ev, 16))
    if col_mut is not None:
        op_code = _as_int(_at(col_mut, 2))
        op_kind = _COLLECTION_ACTION_OPS.get(op_code or 0, "collection_update")
        return AgentAction(
            kind=op_kind,
            target_id=_as_str(_at(col_mut, 0)),
            label=_clean_opt_str(_at(col_mut, 1)),
        )
    if _at(ev, 22) is not None:
        return AgentAction(kind="update_instructions")
    return None


@dataclass
class _TurnAccumulator:
    text_blocks: list[str]
    outputs_by_media: dict[str, AgentGeneratedOutput]
    perms_by_id: dict[str, AgentPermissionRequest]
    actions: list[AgentAction]
    timestamps: list[str]
    error_code: int | None = None


def _apply_text_event(payload: list[Any], acc: _TurnAccumulator) -> None:
    kind = _as_int(_at(payload, 2))
    if kind != 1:
        return
    is_partial = bool(_at(payload, 1))
    text = _clean_opt_str(_at(payload, 0))
    if text is None or not text.strip():
        return
    cleaned = text.strip()
    if is_partial and acc.text_blocks:
        acc.text_blocks[-1] = cleaned
    elif cleaned not in acc.text_blocks:
        acc.text_blocks.append(cleaned)


def _mark_permission_expired(exp_ev: list[Any], acc: _TurnAccumulator) -> None:
    pid = _as_str(_at(exp_ev, 0))
    if pid is None or pid not in acc.perms_by_id:
        return
    prev = acc.perms_by_id[pid]
    acc.perms_by_id[pid] = AgentPermissionRequest(
        permission_id=prev.permission_id,
        summary=prev.summary,
        credits=prev.credits,
        categories=prev.categories,
        image_count=prev.image_count,
        video_count=prev.video_count,
        approved=prev.approved,
        approval_scope=prev.approval_scope,
        expired=True,
        expires_at=prev.expires_at,
    )


def _apply_media_and_permission_events(cells: list[Any], acc: _TurnAccumulator) -> None:
    if (perm_ev := _as_list(_at(cells, 14))) is not None:
        perm = _parse_permission_event(perm_ev)
        if perm is not None:
            acc.perms_by_id[perm.permission_id] = perm
    if (a2ui_wrap := _as_list(_at(cells, 18, 0))) is not None:
        structs = [_decode_pb_struct(item) for item in a2ui_wrap]
        _extract_a2ui_texts_and_options(structs, acc.text_blocks, acc.outputs_by_media)
    if (gen_ev := _as_list(_at(cells, 19))) is not None:
        _merge_generation_event(gen_ev, acc.outputs_by_media)
    if (exp_ev := _as_list(_at(cells, 20))) is not None:
        _mark_permission_expired(exp_ev, acc)


def _apply_stream_event(ev: object, acc: _TurnAccumulator) -> None:
    cells = _as_list(ev)
    if cells is None:
        return
    ts = _parse_proto_timestamp(_at(cells, 1))
    if ts is not None:
        acc.timestamps.append(ts)
    if (text_ev := _as_list(_at(cells, 9))) is not None:
        _apply_text_event(text_ev, acc)
    if (err_ev := _as_list(_at(cells, 12))) is not None and acc.error_code is None:
        acc.error_code = _as_int(_at(err_ev, 0))
    _apply_media_and_permission_events(cells, acc)
    action = _parse_action_from_event(cells)
    if action is not None:
        acc.actions.append(action)


def _apply_legacy_responses(legacy_slot: object, acc: _TurnAccumulator) -> None:
    """Fallback decoder for ``turn[1]`` (``_.E_``) when structured events ``turn[2]`` are absent."""
    for resp in _as_list(legacy_slot) or []:
        decoded = _decode_pb_struct(_at(resp, 0))
        a2ui_items = _as_list(decoded.get("a2ui"))
        if a2ui_items is not None:
            dicts = [d for item in a2ui_items if (d := _as_dict(item)) is not None]
            _extract_a2ui_texts_and_options(dicts, acc.text_blocks, acc.outputs_by_media)


def _apply_permission_responses(perm_slot: object, acc: _TurnAccumulator) -> None:
    for entry in _as_list(perm_slot) or []:
        pid = _as_str(_at(entry, 0))
        if pid is None or pid not in acc.perms_by_id:
            continue
        approved = bool(_at(entry, 1))
        scope_code = _as_int(_at(entry, 2))
        scope = "rejected" if not approved else ("always" if scope_code == 2 else "once")
        prev = acc.perms_by_id[pid]
        acc.perms_by_id[pid] = AgentPermissionRequest(
            permission_id=prev.permission_id,
            summary=prev.summary,
            credits=prev.credits,
            categories=prev.categories,
            image_count=prev.image_count,
            video_count=prev.video_count,
            approved=approved,
            approval_scope=scope,
            expired=prev.expired,
            expires_at=prev.expires_at,
        )


def _parse_turn(turn_index: int, raw_turn: object) -> AgentTurn:
    cells = _as_list(raw_turn)
    if cells is None:
        raise WireFormatError(
            detail=f"batchexecute {GET_THREAD_RPC} turn[{turn_index}] is not a list",
            route=f"batchexecute:{GET_THREAD_RPC}",
        )
    user_text, refs = _parse_user_message(_at(cells, 0))
    acc = _TurnAccumulator(
        text_blocks=[], outputs_by_media={}, perms_by_id={}, actions=[], timestamps=[]
    )
    events = _as_list(_at(cells, 2)) or []
    if events:
        for ev in events:
            _apply_stream_event(ev, acc)
    else:
        _apply_legacy_responses(_at(cells, 1), acc)
    _apply_permission_responses(_at(cells, 3), acc)
    state_code = _as_int(_at(cells, 4))
    state = _TURN_STATE_NAMES.get(state_code, f"state_{state_code}") if state_code else "unknown"
    return AgentTurn(
        turn_index=turn_index,
        turn_id=_as_str(_at(cells, 5)),
        state=state,
        user_text=user_text,
        assistant_text="\n\n".join(acc.text_blocks),
        references=refs,
        outputs=tuple(acc.outputs_by_media.values()),
        permissions=tuple(acc.perms_by_id.values()),
        actions=tuple(acc.actions),
        error_code=acc.error_code,
        started_at=acc.timestamps[0] if acc.timestamps else None,
        completed_at=acc.timestamps[-1] if acc.timestamps else None,
    )


# ---------------------------------------------------------------------------
# Pure response parsers
# ---------------------------------------------------------------------------


# This is made by Lumen.
def parse_list_threads_page(
    project_id: str,
    payload: object,
) -> tuple[list[AgentThreadSummary], str | None]:
    """Decode one page of ``mrlkwd`` into ``(threads, next_page_token)``."""
    top = _as_list(payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {LIST_THREADS_RPC} payload is not a list",
            route=f"batchexecute:{LIST_THREADS_RPC}",
        )
    rows: list[AgentThreadSummary] = []
    for raw_row in _as_list(_at(top, 0)) or []:
        rows.append(_parse_thread_meta(raw_row, project_id=project_id, rpcid=LIST_THREADS_RPC))
    next_token = _as_str(_at(top, 1))
    return rows, next_token


# This is made by Lumen.
def parse_thread_detail(project_id: str, payload: object) -> AgentThreadDetail:
    """Decode ``GN0Bre`` payload into :class:`AgentThreadDetail`."""
    top = _as_list(payload)
    if top is None or not top:
        raise WireFormatError(
            detail=f"batchexecute {GET_THREAD_RPC} payload is not a non-empty list",
            route=f"batchexecute:{GET_THREAD_RPC}",
        )
    summary = _parse_thread_meta(_at(top, 0), project_id=project_id, rpcid=GET_THREAD_RPC)
    turns: list[AgentTurn] = []
    for idx, raw_turn in enumerate(_as_list(_at(top, 1)) or [], start=1):
        turns.append(_parse_turn(idx, raw_turn))
    media_ids: list[str] = []
    workflow_ids: list[str] = []
    seen_media: set[str] = set()
    seen_wfs: set[str] = set()
    for turn in turns:
        for out in turn.outputs:
            if out.media_id not in seen_media:
                seen_media.add(out.media_id)
                media_ids.append(out.media_id)
            if out.workflow_id and out.workflow_id not in seen_wfs:
                seen_wfs.add(out.workflow_id)
                workflow_ids.append(out.workflow_id)
    return AgentThreadDetail(
        thread=summary,
        turns=tuple(turns),
        output_media_ids=tuple(media_ids),
        output_workflow_ids=tuple(workflow_ids),
    )


# This is made by Lumen.
def parse_rename_thread_response(
    payload: object,
    *,
    expected_thread_id: str,
    project_id: str,
) -> AgentThreadSummary:
    """Decode and validate ``TunYMc`` rename response."""
    top = _as_list(payload)
    if top is None or not top:
        raise WireFormatError(
            detail=f"batchexecute {RENAME_THREAD_RPC} reply is not a non-empty list",
            route=f"batchexecute:{RENAME_THREAD_RPC}",
        )
    row = _at(top, 0)
    summary = _parse_thread_meta(row, project_id=project_id, rpcid=RENAME_THREAD_RPC)
    if summary.thread_id.lower() != expected_thread_id.lower():
        raise WireFormatError(
            detail=(
                f"{RENAME_THREAD_RPC} thread ID mismatch: "
                f"expected {expected_thread_id}, got {summary.thread_id!r}"
            ),
            route=f"batchexecute:{RENAME_THREAD_RPC}",
        )
    return summary


# This is made by Lumen.
def parse_delete_thread_response(payload: object) -> bool:
    """Validate ``Dcn2Le`` delete reply (empty list ``[]`` on success)."""
    if not isinstance(payload, list):
        kind = type(payload).__name__
        raise WireFormatError(
            detail=f"batchexecute {DELETE_THREAD_RPC} reply is not a list: {kind}",
            route=f"batchexecute:{DELETE_THREAD_RPC}",
        )
    return True


# ---------------------------------------------------------------------------
# Batchexecute wire helpers (direct HTTP + Playwright page fallback)
# ---------------------------------------------------------------------------


def _build_batchexecute_post(
    rpcid: str,
    payload_obj: list[Any],
    *,
    at: str,
    fsid: str | None,
    bl: str | None,
    source_path: str,
) -> tuple[str, str]:
    params: dict[str, str] = {
        "rpcids": rpcid,
        "source-path": source_path,
        "hl": "en",
        "_reqid": str(100_000 + secrets.randbelow(899_999)),
        "rt": "c",
    }
    if bl:
        params["bl"] = bl
    if fsid:
        params["f.sid"] = fsid
    url = f"{_BATCHEXECUTE}?{urlencode(params)}"
    inner = json.dumps(payload_obj, separators=(",", ":"))
    envelope = json.dumps([[[rpcid, inner, None, "generic"]]], separators=(",", ":"))
    body = urlencode({"f.req": envelope, "at": at})
    return url, body


def _rpc_rejection_error(
    rpcid: str,
    code: int | None,
    *,
    http_status: int,
    target_label: str | None = None,
) -> FlowApiError:
    if code == _GRPC_NOT_FOUND:
        label = target_label or "Agent thread"
        return FlowApiError(
            f"{label} not found on flow.google.com (rpc={rpcid}, code={code})",
            status=404,
            code=code,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    return FlowApiError(
        f"{rpcid} rejected by Flow (code={code})",
        status=http_status,
        code=code,
        route=f"batchexecute:{rpcid}",
        charged="no",
    )


def _decode_rpc_body(
    rpcid: str,
    text: str,
    *,
    http_status: int,
    target_label: str | None = None,
    direct: bool = False,
) -> Any:
    frames = [p for r, p in parse_frames(text) if r == rpcid]
    if frames:
        return frames[0]
    errors = rpc_errors(text)
    codes = [e.code for e in errors if e.code is not None]
    if codes:
        raise _rpc_rejection_error(
            rpcid, codes[0], http_status=http_status, target_label=target_label
        )
    if direct:
        raise WireReadUnavailable(WireFallbackReason.UNPARSEABLE)
    raise _rpc_rejection_error(rpcid, None, http_status=http_status, target_label=target_label)


async def _direct_headers(
    profile_dir: Path,
    *,
    settings: Settings | None = None,
) -> dict[str, str]:
    resolved = settings or get_settings()
    if not resolved.wire_reads:
        raise WireReadUnavailable(WireFallbackReason.DISABLED)
    require_in_home(profile_dir)
    if flow_wire.proxy_configured():
        raise WireReadUnavailable(WireFallbackReason.PROXY_CONFIGURED)
    ua = flow_wire.user_agent(profile_dir)
    if ua is None:
        raise WireReadUnavailable(WireFallbackReason.NO_CHROME_VERSION)
    try:
        cookies = await asyncio.wait_for(
            asyncio.to_thread(read_cookies_for, profile_dir), _COOKIE_READ_TIMEOUT_S
        )
    except (CookieStoreUnreadable, TimeoutError):
        raise WireReadUnavailable(WireFallbackReason.STORE_UNREADABLE) from None
    if not cookies:
        raise WireReadUnavailable(WireFallbackReason.STORE_UNREADABLE)
    return {
        "user-agent": ua,
        "accept-language": "en-US,en;q=0.9",
        "cookie": "; ".join(f"{name}={value}" for name, value in cookies),
    }


def _check_direct_status(status: int, profile_dir: Path, rpcid: str) -> None:
    if status == 200:
        return
    flow_wire.forget_tokens(profile_dir)
    if status == 429:
        raise RateLimitError(
            "HTTP 429 from Flow batchexecute",
            status=429,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    if status == 503:
        raise NetworkError(
            "HTTP 503 from Flow batchexecute",
            status=503,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    if 300 <= status < 400:
        raise WireReadUnavailable(WireFallbackReason.REDIRECT)
    if status == 401:
        raise WireReadUnavailable(WireFallbackReason.HTTP_401)
    if status == 400:
        raise WireReadUnavailable(WireFallbackReason.HTTP_400)
    raise WireReadUnavailable(WireFallbackReason.HTTP_ERROR)


async def _direct_rpc(
    client: httpx.AsyncClient,
    profile_dir: Path,
    headers: dict[str, str],
    rpcid: str,
    payload_obj: list[Any],
    *,
    source_path: str,
    target_label: str | None = None,
) -> Any:
    try:
        tokens = await flow_wire.shell_tokens(client, profile_dir, headers)
        url, body = _build_batchexecute_post(
            rpcid,
            payload_obj,
            at=tokens.at,
            fsid=tokens.fsid,
            bl=tokens.bl,
            source_path=source_path,
        )
        post_headers = {
            **headers,
            "content-type": "application/x-www-form-urlencoded;charset=UTF-8",
            "x-same-domain": "1",
            "origin": _ORIGIN,
            "referer": f"{_ORIGIN}{source_path}",
            "sec-fetch-site": "same-origin",
            "sec-fetch-mode": "cors",
            "sec-fetch-dest": "empty",
        }
        resp = await client.post(url, content=body, headers=post_headers)
    except (TimeoutError, httpx.TransportError):
        raise WireReadUnavailable(WireFallbackReason.NETWORK) from None
    _check_direct_status(resp.status_code, profile_dir, rpcid)
    try:
        return _decode_rpc_body(
            rpcid, resp.text, http_status=resp.status_code, target_label=target_label, direct=True
        )
    except WireReadUnavailable:
        flow_wire.forget_tokens(profile_dir)
        raise


async def _page_tokens(page: Page, source_path: str) -> tuple[str, str | None, str | None]:
    target = f"{_ORIGIN}{source_path}"
    cur = getattr(page, "url", "") or ""
    if not cur.startswith(_ORIGIN):
        await page.goto(target, wait_until="domcontentloaded", timeout=45_000)
        await raise_if_known_landing(page, requested=target, at="lumen.agent_threads")
    raw_eval = await page.evaluate(SCRAPE_WIZ_JS)
    tokens_res: dict[str, str] = (
        cast("dict[str, str]", raw_eval) if isinstance(raw_eval, dict) else {}
    )
    at = str(tokens_res.get("at", "")).strip()
    fsid = str(tokens_res.get("fsid", "")).strip() or None
    bl = str(tokens_res.get("bl", "")).strip() or None
    if not at:
        try:
            content = await page.content()
        except PlaywrightError:
            content = ""
        at = extract_wiz_token(content, "SNlM0e") or ""
        fsid = fsid or extract_wiz_token(content, "FdrFJe")
        bl = bl or extract_wiz_token(content, "cfb2h")
    if not at:
        raise AuthExpiredError("Signed out of Flow: missing 'at' token in page", charged="no")
    return at, fsid, bl


async def _page_rpc(
    page: Page,
    rpcid: str,
    payload_obj: list[Any],
    *,
    source_path: str,
    target_label: str | None = None,
) -> Any:
    at, fsid, bl = await _page_tokens(page, source_path)
    url, body = _build_batchexecute_post(
        rpcid, payload_obj, at=at, fsid=fsid, bl=bl, source_path=source_path
    )
    res = cast(
        "dict[str, Any]",
        await page.evaluate(EVAL_FETCH_JS, {"url": url, "body": body}),
    )
    status = cast("int", res.get("status", 0))
    text = cast("str", res.get("text", ""))
    if status != 200:
        raise FlowApiError(
            f"HTTP {status} from Flow batchexecute {rpcid}",
            status=status,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    return _decode_rpc_body(
        rpcid, text, http_status=status, target_label=target_label, direct=False
    )


_T = TypeVar("_T")


async def _run_with_fallback(
    profile_dir: Path,
    *,
    settings: Settings | None,
    direct_fn: Callable[[httpx.AsyncClient, dict[str, str]], Awaitable[_T]],
    page_fn: Callable[[Page], Awaitable[_T]],
    op_name: str,
) -> _T:
    try:
        headers = await _direct_headers(profile_dir, settings=settings)
        async with httpx.AsyncClient(
            follow_redirects=False,
            trust_env=False,
            timeout=httpx.Timeout(_RPC_TIMEOUT_S, connect=_CONNECT_TIMEOUT_S),
            cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])),
        ) as http_client:
            return await direct_fn(http_client, headers)
    except WireReadUnavailable as exc:
        log.info("lumen.agent_threads.wire_fallback", op=op_name, reason=exc.reason.value)

    async with FlowApiClient(profile_dir=profile_dir, settings=settings) as client:
        page = await client._checkout_page()  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
        try:
            return await page_fn(page)
        finally:
            client._checkin_page(page)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]


def _make_direct_caller(
    client: httpx.AsyncClient, profile_dir: Path, headers: dict[str, str]
) -> _RpcCaller:
    async def _call(rpcid: str, payload: list[Any], source_path: str, label: str | None) -> Any:
        return await _direct_rpc(
            client,
            profile_dir,
            headers,
            rpcid,
            payload,
            source_path=source_path,
            target_label=label,
        )

    return _call


def _make_page_caller(page: Page) -> _RpcCaller:
    async def _call(rpcid: str, payload: list[Any], source_path: str, label: str | None) -> Any:
        return await _page_rpc(page, rpcid, payload, source_path=source_path, target_label=label)

    return _call


# ---------------------------------------------------------------------------
# Paginated project-thread traversal & ownership resolution
# ---------------------------------------------------------------------------


async def _fetch_all_threads(
    caller: _RpcCaller,
    project_id: str,
    *,
    limit: int | None = None,
) -> list[AgentThreadSummary]:
    source_path = f"/project/{project_id}"
    collected: list[AgentThreadSummary] = []
    seen_ids: set[str] = set()
    seen_tokens: set[str] = set()
    page_token: str | None = None
    for _ in range(_MAX_PAGES):
        remaining = None if limit is None else max(1, limit - len(collected))
        page_size = min(remaining, _MAX_PAGE_SIZE) if remaining is not None else _DEFAULT_PAGE_SIZE
        raw = await caller(
            LIST_THREADS_RPC,
            build_list_threads_payload(project_id, page_size=page_size, page_token=page_token),
            source_path,
            f"Project {project_id!r}",
        )
        rows, next_token = parse_list_threads_page(project_id, raw)
        for row in rows:
            if row.thread_id not in seen_ids:
                seen_ids.add(row.thread_id)
                collected.append(row)
        if limit is not None and len(collected) >= limit:
            return collected[:limit]
        if not next_token or next_token in seen_tokens:
            break
        seen_tokens.add(next_token)
        page_token = next_token
    return collected


async def _require_thread_in_project(
    caller: _RpcCaller,
    project_id: str,
    thread_id: str,
) -> AgentThreadSummary:
    """Confirm ``thread_id`` exists in ``project_id`` via paginated ``mrlkwd``."""
    needle = thread_id.strip().lower()
    source_path = f"/project/{project_id}"
    seen_tokens: set[str] = set()
    page_token: str | None = None
    for _ in range(_MAX_PAGES):
        raw = await caller(
            LIST_THREADS_RPC,
            build_list_threads_payload(project_id, page_size=_MAX_PAGE_SIZE, page_token=page_token),
            source_path,
            f"Project {project_id!r}",
        )
        rows, next_token = parse_list_threads_page(project_id, raw)
        for row in rows:
            if row.thread_id.lower() == needle:
                return row
        if not next_token or next_token in seen_tokens:
            break
        seen_tokens.add(next_token)
        page_token = next_token
    raise FlowApiError(
        f"Agent thread {thread_id!r} not found in project {project_id!r} on flow.google.com",
        status=404,
        code=_GRPC_NOT_FOUND,
        route=f"batchexecute:{LIST_THREADS_RPC}",
        charged="no",
    )


# ---------------------------------------------------------------------------
# Public module-level operations (0 credits)
# ---------------------------------------------------------------------------


# This is made by Lumen.
async def list_agent_threads(
    profile_dir: Path,
    project_id: str,
    *,
    limit: int | None = None,
    settings: Settings | None = None,
) -> list[AgentThreadSummary]:
    """List Agent threads in ``project_id`` via paginated ``mrlkwd`` (0 credits)."""

    async def _exec(caller: _RpcCaller) -> list[AgentThreadSummary]:
        return await _fetch_all_threads(caller, project_id, limit=limit)

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="list",
    )


# This is made by Lumen.
async def get_agent_thread(
    profile_dir: Path,
    project_id: str,
    thread_id: str,
    *,
    settings: Settings | None = None,
) -> AgentThreadDetail:
    """Read full turn history and generated outputs for ``thread_id`` via ``GN0Bre`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> AgentThreadDetail:
        owned = await _require_thread_in_project(caller, project_id, thread_id)
        raw = await caller(
            GET_THREAD_RPC,
            build_get_thread_payload(owned.thread_id),
            source_path,
            f"Agent thread {owned.thread_id!r}",
        )
        return parse_thread_detail(project_id, raw)

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="show",
    )


# This is made by Lumen.
async def rename_agent_thread(
    profile_dir: Path,
    project_id: str,
    thread_id: str,
    new_title: str,
    *,
    settings: Settings | None = None,
) -> AgentThreadSummary:
    """Rename ``thread_id`` in ``project_id`` via ``TunYMc`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> AgentThreadSummary:
        owned = await _require_thread_in_project(caller, project_id, thread_id)
        raw = await caller(
            RENAME_THREAD_RPC,
            build_rename_thread_payload(owned.thread_id, new_title, project_id),
            source_path,
            f"Agent thread {owned.thread_id!r}",
        )
        return parse_rename_thread_response(
            raw, expected_thread_id=owned.thread_id, project_id=project_id
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="rename",
    )


# This is made by Lumen.
async def delete_agent_thread(
    profile_dir: Path,
    project_id: str,
    thread_id: str,
    *,
    settings: Settings | None = None,
) -> AgentThreadDeleteResult:
    """Permanently delete ``thread_id`` in ``project_id`` via ``Dcn2Le`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> AgentThreadDeleteResult:
        owned = await _require_thread_in_project(caller, project_id, thread_id)
        raw = await caller(
            DELETE_THREAD_RPC,
            build_delete_thread_payload(owned.thread_id),
            source_path,
            f"Agent thread {owned.thread_id!r}",
        )
        parse_delete_thread_response(raw)
        return AgentThreadDeleteResult(
            thread_id=owned.thread_id,
            project_id=project_id,
            title=owned.title,
            deleted=True,
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="rm",
    )
