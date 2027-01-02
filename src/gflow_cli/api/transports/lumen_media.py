"""Remote Media Library CRUD on flow.google.com (Zzl0ze, as29s, mYWVGd, cz8Z4b).

# This is made by Lumen.

Verified wire RPCs on ``flow.google.com`` (AiSandboxAngularFrontend batchexecute):

* ``Zzl0ze`` — full project contents (collections, workflows, media)
  Request:  ``["projects/<project_id>", null, null, null, [1]]``
  Response: ``[collections, workflows, media, voices, scenes, characters, scene_clips, agent_info]``
* ``as29s`` — single-media lookup returning freshly signed ``flow-content.google`` CDN URLs
  Request:  ``["<media_id>"]``
  Response: ``[media_id, project_id, workflow_id, null, null, details, image_block?, video_block?]``
* ``mYWVGd`` — single-workflow metadata patch (rename, favorite/unfavorite)
  Rename:   ``[[workflow_id, null, null, [new_title], project_id], [["metadata.display_name"]]]``
  Favorite: ``[[workflow_id, null, null, [null, null, null, 1|0], project_id],
              [["metadata.favorited"]]]``
  Response: ``[workflow_id, collection_id?, null, [title, created_ts, archived?, favorited?,
              primary_media_id?, ...], project_id]``
* ``cz8Z4b`` — batch permanent deletion of workflows (active or trashed)
  Request:  ``[null, [workflow_id, ...], project_id]``
  Response: ``[]``

Direct HTTP (cookie-jar + WIZ shell tokens via :mod:`gflow_cli.api.flow_wire`) is attempted
first when ``settings.wire_reads`` is enabled, falling back transparently to a checked-out
Playwright ``Page`` executing ``fetch`` / ``page.request.get`` in browser context.
"""

# This is made by Lumen.
from __future__ import annotations

from dataclasses import dataclass
from http.cookiejar import CookieJar, DefaultCookiePolicy
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import httpx
import structlog

from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.flow_wire import WireReadUnavailable
from gflow_cli.api.transports import _lumen_wire
from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import (
    FlowApiError,
    MediaDownloadError,
    NetworkError,
    RateLimitError,
    WireFormatError,
)
from gflow_cli.paths import extension_from_magic, validate_job_id

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from playwright.async_api import Page

    _RpcCaller = Callable[[str, list[Any], str, str | None], Awaitable[Any]]

log = structlog.get_logger(__name__)

_ORIGIN = _lumen_wire.ORIGIN
_BATCHEXECUTE = _lumen_wire.BATCHEXECUTE_URL
_CONNECT_TIMEOUT_S = _lumen_wire.CONNECT_TIMEOUT_S
_RPC_TIMEOUT_S = _lumen_wire.RPC_TIMEOUT_S
_DOWNLOAD_TIMEOUT_S = 120.0
_GRPC_NOT_FOUND = _lumen_wire.GRPC_NOT_FOUND
_PROMPT_EXCERPT_CHARS = 240
_DELETE_BATCH_SIZE = 100

PROJECT_READ_RPC = "Zzl0ze"
GET_MEDIA_RPC = "as29s"
UPDATE_WORKFLOW_RPC = "mYWVGd"
BATCH_DELETE_RPC = "cz8Z4b"

_SLOT_COLLECTIONS = 0
_SLOT_WORKFLOWS = 1
_SLOT_MEDIA = 2

_MIME_TO_EXT: dict[str, str] = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "image/gif": ".gif",
    "video/mp4": ".mp4",
    "video/webm": ".webm",
    "video/quicktime": ".mov",
}
_EXT_TO_MIME: dict[str, str] = {
    ".jpg": "image/jpeg",
    ".png": "image/png",
    ".webp": "image/webp",
    ".gif": "image/gif",
    ".mp4": "video/mp4",
    ".webm": "video/webm",
    ".mov": "video/quicktime",
}


# ---------------------------------------------------------------------------
# DTOs (no signed download URLs exposed in public JSON output)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class RemoteMediaItem:
    """One remote media item decoded from ``Zzl0ze`` (workflows + media + collections)."""

    media_id: str
    workflow_id: str
    project_id: str
    media_type: str
    title: str
    prompt_excerpt: str | None = None
    is_favorite: bool = False
    is_trashed: bool = False
    is_primary: bool = True
    collection_ids: tuple[str, ...] = ()
    collection_names: tuple[str, ...] = ()
    width: int | None = None
    height: int | None = None
    size_bytes: int | None = None
    mime_type: str | None = None
    created_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output (never includes signed download URLs)."""
        return {
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "project_id": self.project_id,
            "media_type": self.media_type,
            "title": self.title,
            "prompt_excerpt": self.prompt_excerpt,
            "is_favorite": self.is_favorite,
            "is_trashed": self.is_trashed,
            "is_primary": self.is_primary,
            "collection_ids": list(self.collection_ids),
            "collection_names": list(self.collection_names),
            "width": self.width,
            "height": self.height,
            "size_bytes": self.size_bytes,
            "mime_type": self.mime_type,
            "created_at": self.created_at,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class MediaFilter:
    """Client-side filter criteria for :func:`filter_remote_media`."""

    media_type: str = "all"
    trashed: bool = False
    include_trashed: bool = False
    favorites: bool = False
    collection: str | None = None
    search: str | None = None
    limit: int = 50


# This is made by Lumen.
@dataclass(frozen=True)
class _WorkflowMeta:
    workflow_id: str
    title: str
    created_at: str | None
    is_trashed: bool
    is_favorite: bool
    primary_media_id: str | None
    collection_id: str | None


# This is made by Lumen.
@dataclass(frozen=True)
class MediaDownloadTarget:
    """Internal signed-download metadata resolved from ``as29s`` (never logged/serialized)."""

    media_id: str
    workflow_id: str
    project_id: str
    media_type: str
    download_url: str
    expected_size: int | None = None
    mime_type: str | None = None
    width: int | None = None
    height: int | None = None


# This is made by Lumen.
@dataclass(frozen=True)
class DownloadedMedia:
    """Result of downloading an image or video from ``flow.google.com``."""

    media_id: str
    workflow_id: str
    project_id: str
    media_type: str
    path: Path
    size_bytes: int
    mime_type: str
    width: int | None = None
    height: int | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output (never includes signed download URLs)."""
        return {
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "project_id": self.project_id,
            "media_type": self.media_type,
            "path": str(self.path),
            "size_bytes": self.size_bytes,
            "mime_type": self.mime_type,
            "width": self.width,
            "height": self.height,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class MediaUpdateResult:
    """Result of ``mYWVGd`` rename / favorite / unfavorite mutation."""

    media_id: str
    workflow_id: str
    project_id: str
    title: str
    is_favorite: bool
    is_trashed: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "project_id": self.project_id,
            "title": self.title,
            "is_favorite": self.is_favorite,
            "is_trashed": self.is_trashed,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class MediaDeleteResult:
    """Result of permanent deletion (``cz8Z4b``) for ``rm`` or ``empty-trash``."""

    project_id: str
    deleted_workflow_ids: tuple[str, ...]
    deleted_media_ids: tuple[str, ...]

    @property
    def deleted_count(self) -> int:
        return len(self.deleted_workflow_ids)

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "project_id": self.project_id,
            "deleted_count": self.deleted_count,
            "deleted_workflow_ids": list(self.deleted_workflow_ids),
            "deleted_media_ids": list(self.deleted_media_ids),
        }


# ---------------------------------------------------------------------------
# Pure payload builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def build_project_read_payload(project_id: str) -> list[Any]:
    """Build inner batchexecute JSON payload for ``Zzl0ze`` project contents read."""
    return [f"projects/{project_id}", None, None, None, [1]]


# This is made by Lumen.
def build_get_media_payload(media_id: str) -> list[Any]:
    """Build inner batchexecute JSON payload for ``as29s`` direct-signed-URL lookup."""
    return [media_id]


# This is made by Lumen.
def build_rename_workflow_payload(workflow_id: str, project_id: str, new_title: str) -> list[Any]:
    """Build inner batchexecute JSON payload for ``mYWVGd`` media rename."""
    return [
        [workflow_id, None, None, [new_title], project_id],
        [["metadata.display_name"]],
    ]


# This is made by Lumen.
def build_favorite_workflow_payload(
    workflow_id: str, project_id: str, *, favorited: bool
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``mYWVGd`` favorite/unfavorite."""
    flag = 1 if favorited else 0
    return [
        [workflow_id, None, None, [None, None, None, flag], project_id],
        [["metadata.favorited"]],
    ]


# This is made by Lumen.
def build_delete_workflows_payload(project_id: str, workflow_ids: list[str]) -> list[Any]:
    """Build inner batchexecute JSON payload for ``cz8Z4b`` permanent workflow deletion."""
    return [None, list(workflow_ids), project_id]


# ---------------------------------------------------------------------------
# Pure response parsers & filtering
# ---------------------------------------------------------------------------


_as_list = _lumen_wire.as_list
_as_str = _lumen_wire.as_str
_as_int = _lumen_wire.as_int
_at = _lumen_wire.at
_parse_proto_timestamp = _lumen_wire.parse_proto_timestamp


def _excerpt(raw: str | None) -> str | None:
    if not raw:
        return None
    collapsed = " ".join(raw.split())
    if not collapsed:
        return None
    if len(collapsed) <= _PROMPT_EXCERPT_CHARS:
        return collapsed
    return collapsed[: _PROMPT_EXCERPT_CHARS - 1].rstrip() + "…"


def _parse_collections_map(slot: object) -> dict[str, str]:
    result: dict[str, str] = {}
    for row in _as_list(slot) or []:
        cid = _as_str(_at(row, 0))
        name = _as_str(_at(row, 2, 0))
        if cid is not None:
            result[cid] = name or ""
    return result


def _parse_workflows_map(slot: object) -> dict[str, _WorkflowMeta]:
    result: dict[str, _WorkflowMeta] = {}
    for row in _as_list(slot) or []:
        wf_id = _as_str(_at(row, 0))
        if wf_id is None:
            continue
        meta = _as_list(_at(row, 3))
        result[wf_id] = _WorkflowMeta(
            workflow_id=wf_id,
            title=_as_str(_at(meta, 0)) or "",
            created_at=_parse_proto_timestamp(_at(meta, 1)),
            is_trashed=_at(meta, 2) in (True, 1),
            is_favorite=_at(meta, 3) in (True, 1),
            primary_media_id=_as_str(_at(meta, 4)),
            collection_id=_as_str(_at(row, 1)),
        )
    return result


def _extract_prompt_and_mime(
    media_row: list[Any], media_type: str
) -> tuple[str | None, str | None, tuple[int | None, int | None]]:
    if media_type == "video":
        prompt = (
            _as_str(_at(media_row, 7, 0, 7))
            or _as_str(_at(media_row, 5, 6, 2, 0, 0))
            or _as_str(_at(media_row, 5, 1))
        )
        # This is made by Lumen.
        up_dims = _as_list(_at(media_row, 7, 1))
        width = _as_int(up_dims[0]) if up_dims and len(up_dims) > 0 else None
        height = _as_int(up_dims[1]) if up_dims and len(up_dims) > 1 else None
        return _excerpt(prompt), "video/mp4", (width, height)
    if media_type == "image":
        prompt = _as_str(_at(media_row, 6, 0, 7)) or _as_str(_at(media_row, 5, 6, 2, 0, 0))
        mime = _as_str(_at(media_row, 6, 0, 18)) or _as_str(_at(media_row, 6, 1, 6))
        dims = _as_list(_at(media_row, 6, 2))
        width = _as_int(dims[0]) if dims and len(dims) > 0 else None
        height = _as_int(dims[1]) if dims and len(dims) > 1 else None
        return _excerpt(prompt), mime, (width, height)
    return _excerpt(_as_str(_at(media_row, 5, 1))), None, (None, None)


def _media_kind(media_row: list[Any]) -> str:
    if len(media_row) > 7 and media_row[7] is not None:
        return "video"
    if len(media_row) > 6 and media_row[6] is not None:
        return "image"
    return "unknown"


def _build_media_item(
    media_row: list[Any],
    project_id: str,
    workflows: dict[str, _WorkflowMeta],
    collections: dict[str, str],
) -> RemoteMediaItem | None:
    media_id = _as_str(_at(media_row, 0))
    workflow_id = _as_str(_at(media_row, 2))
    if media_id is None or workflow_id is None:
        return None
    wf = workflows.get(workflow_id)
    media_type = _media_kind(media_row)
    prompt_excerpt, mime_type, (width, height) = _extract_prompt_and_mime(media_row, media_type)
    cid = wf.collection_id if wf is not None else None
    collection_ids = (cid,) if cid else ()
    collection_names = (collections[cid],) if cid and cid in collections else ()
    created_at = _parse_proto_timestamp(_at(media_row, 5, 0)) or (wf.created_at if wf else None)
    title = (wf.title if wf and wf.title else None) or _as_str(_at(media_row, 5, 1)) or ""
    is_primary = (
        True if (wf is None or wf.primary_media_id is None) else (wf.primary_media_id == media_id)
    )
    return RemoteMediaItem(
        media_id=media_id,
        workflow_id=workflow_id,
        project_id=_as_str(_at(media_row, 1)) or project_id,
        media_type=media_type,
        title=title,
        prompt_excerpt=prompt_excerpt,
        is_favorite=wf.is_favorite if wf else False,
        is_trashed=wf.is_trashed if wf else False,
        is_primary=is_primary,
        collection_ids=collection_ids,
        collection_names=collection_names,
        width=width,
        height=height,
        size_bytes=_as_int(_at(media_row, 5, 13)),
        mime_type=mime_type,
        created_at=created_at,
    )


# This is made by Lumen.
def parse_project_media(project_id: str, zzl0ze_payload: object) -> list[RemoteMediaItem]:
    """Decode ``Zzl0ze`` slots 0/1/2 into newest-first :class:`RemoteMediaItem` rows."""
    top = _as_list(zzl0ze_payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {PROJECT_READ_RPC} payload is not a list",
            route=f"batchexecute:{PROJECT_READ_RPC}",
        )
    collections = _parse_collections_map(_at(top, _SLOT_COLLECTIONS))
    workflows = _parse_workflows_map(_at(top, _SLOT_WORKFLOWS))
    media_rows = _as_list(_at(top, _SLOT_MEDIA)) or []
    items: list[RemoteMediaItem] = []
    for raw in media_rows:
        row = _as_list(raw)
        if row is None:
            continue
        item = _build_media_item(row, project_id, workflows, collections)
        if item is not None:
            items.append(item)
    items.sort(key=lambda item: (item.created_at or "", item.media_id), reverse=True)
    return items


# This is made by Lumen.
def parse_trashed_workflows(zzl0ze_payload: object) -> tuple[list[str], list[str]]:
    """Return ``(workflow_ids, media_ids)`` for all archived workflows in ``Zzl0ze``."""
    top = _as_list(zzl0ze_payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {PROJECT_READ_RPC} payload is not a list",
            route=f"batchexecute:{PROJECT_READ_RPC}",
        )
    workflows = _parse_workflows_map(_at(top, _SLOT_WORKFLOWS))
    trashed_wfs = [wf.workflow_id for wf in workflows.values() if wf.is_trashed]
    trashed_wf_set = set(trashed_wfs)
    media_ids: list[str] = []
    for raw in _as_list(_at(top, _SLOT_MEDIA)) or []:
        mid = _as_str(_at(raw, 0))
        wf_id = _as_str(_at(raw, 2))
        if mid is not None and wf_id in trashed_wf_set:
            media_ids.append(mid)
    return trashed_wfs, media_ids


def _matches_collection(item: RemoteMediaItem, needle: str) -> bool:
    low = needle.strip().lower()
    if not low:
        return True
    if any(cid.lower() == low for cid in item.collection_ids):
        return True
    return any(name.lower() == low for name in item.collection_names)


def _matches_search(item: RemoteMediaItem, needle: str) -> bool:
    low = needle.strip().lower()
    if not low:
        return True
    haystack = " ".join(
        part
        for part in (
            item.title,
            item.prompt_excerpt or "",
            item.media_id,
            item.workflow_id,
            *item.collection_names,
        )
        if part
    ).lower()
    return low in haystack


def _item_matches_filter(item: RemoteMediaItem, criteria: MediaFilter) -> bool:
    if criteria.trashed and not item.is_trashed:
        return False
    if not criteria.trashed and not criteria.include_trashed and item.is_trashed:
        return False
    if criteria.media_type != "all" and item.media_type != criteria.media_type:
        return False
    if criteria.favorites and not item.is_favorite:
        return False
    if criteria.collection and not _matches_collection(item, criteria.collection):
        return False
    if criteria.search and not _matches_search(item, criteria.search):
        return False
    return True


# This is made by Lumen.
def filter_remote_media(
    items: list[RemoteMediaItem], criteria: MediaFilter
) -> list[RemoteMediaItem]:
    """Apply CLI filters and limit to decoded :class:`RemoteMediaItem` rows."""
    matched = [item for item in items if _item_matches_filter(item, criteria)]
    return matched[: max(1, criteria.limit)]


def _direct_download_url(node: list[Any], media_type: str) -> str | None:
    if media_type == "video":
        # Prefer upscaled video URL (7,4,2) when present over base 720p (7,0,8).
        candidates = (_at(node, 7, 4, 2), _at(node, 7, 0, 8), _at(node, 7, 5, 1, 0))
        for candidate in candidates:
            url = _as_str(candidate)
            if url and url.startswith("https://") and not urlsplit(url).path.startswith("/asb/"):
                return url
        return None
    candidates = (_at(node, 6, 0, 13), _at(node, 6, 1, 3), _at(node, 5, 10))
    for candidate in candidates:
        url = _as_str(candidate)
        if url and url.startswith("https://"):
            return _lumen_wire.upgrade_fife_image_url(url)
    return None


# This is made by Lumen.
def parse_get_media_response(payload: object) -> MediaDownloadTarget:
    """Decode ``as29s([media_id])`` frame into :class:`MediaDownloadTarget`."""
    node = _as_list(payload)
    if node is None:
        raise WireFormatError(
            detail=f"batchexecute {GET_MEDIA_RPC} payload is not a list",
            route=f"batchexecute:{GET_MEDIA_RPC}",
        )
    media_id = _as_str(_at(node, 0))
    project_id = _as_str(_at(node, 1))
    workflow_id = _as_str(_at(node, 2))
    if not (media_id and project_id and workflow_id):
        raise WireFormatError(
            detail=f"batchexecute {GET_MEDIA_RPC} reply missing media/project/workflow UUIDs",
            route=f"batchexecute:{GET_MEDIA_RPC}",
        )
    media_type = _media_kind(node)
    if media_type not in ("image", "video"):
        raise WireFormatError(
            detail=f"batchexecute {GET_MEDIA_RPC} returned unsupported media type for {media_id}",
            route=f"batchexecute:{GET_MEDIA_RPC}",
        )
    url = _direct_download_url(node, media_type)
    if url is None:
        raise WireFormatError(
            detail=f"batchexecute {GET_MEDIA_RPC} carried no signed download URL for {media_id}",
            route=f"batchexecute:{GET_MEDIA_RPC}",
        )
    _, mime_type, (width, height) = _extract_prompt_and_mime(node, media_type)
    return MediaDownloadTarget(
        media_id=media_id,
        workflow_id=workflow_id,
        project_id=project_id,
        media_type=media_type,
        download_url=url,
        expected_size=_as_int(_at(node, 5, 13)),
        mime_type=mime_type,
        width=width,
        height=height,
    )


# This is made by Lumen.
def parse_workflow_update_response(
    payload: object,
    *,
    expected_workflow_id: str,
    fallback_media_id: str,
    project_id: str,
) -> MediaUpdateResult:
    """Decode ``mYWVGd`` workflow echo into :class:`MediaUpdateResult`."""
    row = _as_list(payload)
    if row is None or not row:
        raise WireFormatError(
            detail=f"batchexecute {UPDATE_WORKFLOW_RPC} reply is not a workflow list",
            route=f"batchexecute:{UPDATE_WORKFLOW_RPC}",
        )
    wf_id = _as_str(_at(row, 0))
    if wf_id is None or wf_id != expected_workflow_id:
        raise WireFormatError(
            detail=(
                f"{UPDATE_WORKFLOW_RPC} workflow ID mismatch: "
                f"expected {expected_workflow_id}, got {wf_id!r}"
            ),
            route=f"batchexecute:{UPDATE_WORKFLOW_RPC}",
        )
    meta = _as_list(_at(row, 3))
    return MediaUpdateResult(
        media_id=_as_str(_at(meta, 4)) or fallback_media_id,
        workflow_id=wf_id,
        project_id=_as_str(_at(row, 4)) or project_id,
        title=_as_str(_at(meta, 0)) or "",
        is_favorite=_at(meta, 3) in (True, 1),
        is_trashed=_at(meta, 2) in (True, 1),
    )


# This is made by Lumen.
def parse_delete_workflows_response(payload: object) -> bool:
    """Validate ``cz8Z4b`` batch delete reply (empty list ``[]`` on success)."""
    if not isinstance(payload, list):
        kind = type(payload).__name__
        raise WireFormatError(
            detail=f"batchexecute {BATCH_DELETE_RPC} reply is not a list: {kind}",
            route=f"batchexecute:{BATCH_DELETE_RPC}",
        )
    return True


# ---------------------------------------------------------------------------
# Download byte verification & output path resolution
# ---------------------------------------------------------------------------


def _detect_video_ext_and_mime(
    body: bytes, *, content_type: str | None, fallback_mime: str | None
) -> tuple[str, str]:
    from gflow_cli.api.transports.lumen_video_upload import is_supported_video_header  # noqa: PLC0415

    header = body[:16]
    if is_supported_video_header(header):
        if header[:4] == b"RIFF" and header[8:12] == b"AVI ":
            return ".avi", "video/x-msvideo"
        if header[:4] == b"\x1a\x45\xdf\xa3":
            ct_base = (content_type or fallback_mime or "").split(";", 1)[0].strip().lower()
            if ct_base == "video/x-matroska":
                return ".mkv", "video/x-matroska"
            return ".webm", "video/webm"
        ct_base = (content_type or fallback_mime or "").split(";", 1)[0].strip().lower()
        if ct_base == "video/quicktime":
            return ".mov", "video/quicktime"
        if ct_base == "video/x-m4v":
            return ".m4v", "video/x-m4v"
        return ".mp4", "video/mp4"
    raise WireFormatError(
        detail=(
            f"Downloaded video bytes lack MP4 ftyp or supported container signature "
            f"(got {body[:8].hex()}, {len(body)} B)"
        ),
        route="flow-content.google",
    )


def _detect_media_extension(
    body: bytes, *, media_type: str, content_type: str | None, fallback_mime: str | None
) -> tuple[str, str]:
    if media_type == "video":
        return _detect_video_ext_and_mime(
            body, content_type=content_type, fallback_mime=fallback_mime
        )
    magic_ext = extension_from_magic(body[:12])
    if magic_ext is not None:
        return magic_ext, _EXT_TO_MIME.get(magic_ext, "application/octet-stream")
    ct_base = (content_type or fallback_mime or "").split(";", 1)[0].strip().lower()
    if ct_base.startswith("image/") and ct_base in _MIME_TO_EXT:
        return _MIME_TO_EXT[ct_base], ct_base
    raise WireFormatError(
        detail=(
            f"Downloaded image bytes lack recognized image magic ({body[:8].hex()}, {len(body)} B)"
        ),
        route="flow-content.google",
    )


def _verify_download_bytes(
    body: bytes,
    *,
    target: MediaDownloadTarget,
    content_type: str | None,
) -> tuple[str, str]:
    if not body:
        raise MediaDownloadError(
            media_id=target.media_id,
            detail=f"Empty download body for media {target.media_id}",
            route="flow-content.google",
            charged="no",
        )
    ext, mime = _detect_media_extension(
        body,
        media_type=target.media_type,
        content_type=content_type,
        fallback_mime=target.mime_type,
    )
    if target.expected_size is not None and len(body) != target.expected_size:
        raise WireFormatError(
            detail=(
                f"Downloaded {len(body)} B for {target.media_id}, expected {target.expected_size} B"
            ),
            route="flow-content.google",
        )
    return ext, mime


# This is made by Lumen.
def resolve_download_path(out: Path | None, *, media_id: str, ext: str, output_dir: Path) -> Path:
    """Resolve output file path for ``gflow media download`` with safe extension handling."""
    safe_id = validate_job_id(media_id)
    if out is None:
        return output_dir.expanduser() / "media" / f"{safe_id}{ext}"
    expanded = out.expanduser()
    raw_str = str(out)
    if expanded.is_dir() or raw_str.endswith(("/", "\\")):
        return expanded / f"{safe_id}{ext}"
    if expanded.suffix:
        return expanded
    return expanded.with_suffix(ext)


# ---------------------------------------------------------------------------
# Batchexecute wire helpers (direct HTTP + Playwright page fallback)
# ---------------------------------------------------------------------------


_build_batchexecute_post = _lumen_wire.build_batchexecute_post
_direct_headers = _lumen_wire.direct_headers
_decode_rpc_body = _lumen_wire.decode_rpc_body
_direct_rpc = _lumen_wire.direct_rpc


async def _page_tokens(  # pyright: ignore[reportUnusedFunction]
    page: Page, source_path: str
) -> tuple[str, str | None, str | None]:
    return await _lumen_wire.page_tokens(page, source_path, at_label="lumen.media")


async def _page_rpc(
    page: Page,
    rpcid: str,
    payload_obj: list[Any],
    *,
    source_path: str,
    target_label: str | None = None,
) -> Any:
    return await _lumen_wire.page_rpc(
        page,
        rpcid,
        payload_obj,
        source_path=source_path,
        target_label=target_label,
        at_label="lumen.media",
    )


async def _run_with_fallback(
    profile_dir: Path,
    *,
    settings: Settings | None,
    direct_fn: Callable[[httpx.AsyncClient, dict[str, str]], Awaitable[Any]],
    page_fn: Callable[[Page], Awaitable[Any]],
    op_name: str,
    timeout_s: float = _RPC_TIMEOUT_S,
) -> Any:
    return await _lumen_wire.run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=direct_fn,
        page_fn=page_fn,
        op_name=op_name,
        headers_fn=lambda p: _direct_headers(p, settings=settings),
        client_cls=FlowApiClient,
        log_event="lumen.media.wire_fallback",
        timeout_s=timeout_s,
    )


# ---------------------------------------------------------------------------
# Target resolution (accepts either media_id or workflow_id)
# ---------------------------------------------------------------------------


async def _resolve_ids_via_rpc(
    call_rpc: _RpcCaller,
    target_id: str,
    project_id: str,
) -> tuple[str, str]:
    """Resolve ``target_id`` (media_id or workflow_id) into ``(media_id, workflow_id)``."""
    source_path = f"/project/{project_id}"
    raw_media: Any = None
    try:
        raw_media = await call_rpc(
            GET_MEDIA_RPC,
            build_get_media_payload(target_id),
            source_path,
            f"Media {target_id!r}",
        )
    except FlowApiError as exc:
        if exc.code != _GRPC_NOT_FOUND:
            raise
    if raw_media is not None:
        parsed = parse_get_media_response(raw_media)
        if parsed.project_id != project_id:
            raise FlowApiError(
                f"Media {target_id!r} does not belong to project {project_id!r}",
                status=404,
                code=_GRPC_NOT_FOUND,
                route=f"batchexecute:{GET_MEDIA_RPC}",
                charged="no",
            )
        return parsed.media_id, parsed.workflow_id

    zzl = await call_rpc(
        PROJECT_READ_RPC,
        build_project_read_payload(project_id),
        source_path,
        f"Project {project_id!r}",
    )
    items = parse_project_media(project_id, zzl)
    for item in items:
        if item.media_id == target_id:
            return item.media_id, item.workflow_id
    wf_matches = [item for item in items if item.workflow_id == target_id]
    if wf_matches:
        primary = next((i for i in wf_matches if i.is_primary), wf_matches[0])
        return primary.media_id, primary.workflow_id
    raise FlowApiError(
        f"Media {target_id!r} not found in project {project_id!r} on flow.google.com",
        status=404,
        code=_GRPC_NOT_FOUND,
        route=f"batchexecute:{PROJECT_READ_RPC}",
        charged="no",
    )


async def _resolve_download_target_via_rpc(
    call_rpc: _RpcCaller,
    target_id: str,
    project_id: str,
) -> MediaDownloadTarget:
    source_path = f"/project/{project_id}"
    raw: Any = None
    try:
        raw = await call_rpc(
            GET_MEDIA_RPC,
            build_get_media_payload(target_id),
            source_path,
            f"Media {target_id!r}",
        )
    except FlowApiError as exc:
        if exc.code != _GRPC_NOT_FOUND:
            raise
    if raw is not None:
        target = parse_get_media_response(raw)
        if target.project_id != project_id:
            raise FlowApiError(
                f"Media {target_id!r} does not belong to project {project_id!r}",
                status=404,
                code=_GRPC_NOT_FOUND,
                route=f"batchexecute:{GET_MEDIA_RPC}",
                charged="no",
            )
        return target
    resolved_media_id, _ = await _resolve_ids_via_rpc(call_rpc, target_id, project_id)
    raw = await call_rpc(
        GET_MEDIA_RPC,
        build_get_media_payload(resolved_media_id),
        source_path,
        f"Media {resolved_media_id!r}",
    )
    return parse_get_media_response(raw)


def _write_verified_media(
    body: bytes,
    *,
    target: MediaDownloadTarget,
    content_type: str | None,
    out: Path | None,
    output_dir: Path,
) -> DownloadedMedia:
    ext, mime = _verify_download_bytes(body, target=target, content_type=content_type)
    dest = resolve_download_path(out, media_id=target.media_id, ext=ext, output_dir=output_dir)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(body)
    return DownloadedMedia(
        media_id=target.media_id,
        workflow_id=target.workflow_id,
        project_id=target.project_id,
        media_type=target.media_type,
        path=dest,
        size_bytes=len(body),
        mime_type=mime,
        width=target.width,
        height=target.height,
    )


async def _fetch_signed_direct(
    client: httpx.AsyncClient, headers: dict[str, str], target: MediaDownloadTarget
) -> tuple[bytes, str | None]:
    return await _lumen_wire.fetch_signed_direct(
        client,
        target.download_url,
        user_agent=headers["user-agent"],
        media_id=target.media_id,
        route="flow-content.google",
        item=target.media_type,
        charged="no",
    )


async def _fetch_signed_page(page: Page, target: MediaDownloadTarget) -> tuple[bytes, str | None]:
    return await _lumen_wire.fetch_signed_page(
        page,
        target.download_url,
        media_id=target.media_id,
        route="flow-content.google",
        item=target.media_type,
        charged="no",
    )


# ---------------------------------------------------------------------------
# Public module-level operations
# ---------------------------------------------------------------------------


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


# This is made by Lumen.
async def list_remote_media(
    profile_dir: Path,
    project_id: str,
    *,
    criteria: MediaFilter | None = None,
    settings: Settings | None = None,
) -> list[RemoteMediaItem]:
    """List remote media items for ``project_id`` from ``Zzl0ze`` (0 credits)."""
    source_path = f"/project/{project_id}"
    active_filter = criteria or MediaFilter()

    async def _direct(client: httpx.AsyncClient, headers: dict[str, str]) -> list[RemoteMediaItem]:
        raw = await _direct_rpc(
            client,
            profile_dir,
            headers,
            PROJECT_READ_RPC,
            build_project_read_payload(project_id),
            source_path=source_path,
            target_label=f"Project {project_id!r}",
        )
        return filter_remote_media(parse_project_media(project_id, raw), active_filter)

    async def _page(page: Page) -> list[RemoteMediaItem]:
        raw = await _page_rpc(
            page,
            PROJECT_READ_RPC,
            build_project_read_payload(project_id),
            source_path=source_path,
            target_label=f"Project {project_id!r}",
        )
        return filter_remote_media(parse_project_media(project_id, raw), active_filter)

    return await _run_with_fallback(
        profile_dir, settings=settings, direct_fn=_direct, page_fn=_page, op_name="list"
    )


# This is made by Lumen.
async def download_remote_media(
    profile_dir: Path,
    media_id: str,
    project_id: str,
    *,
    out: Path | None = None,
    settings: Settings | None = None,
    active_page: Page | None = None,
) -> DownloadedMedia:
    """Download an image or video from ``flow.google.com`` via ``as29s`` (0 credits)."""
    resolved = settings or get_settings()

    async def _direct(client: httpx.AsyncClient, headers: dict[str, str]) -> DownloadedMedia:
        caller = _make_direct_caller(client, profile_dir, headers)
        target = await _resolve_download_target_via_rpc(caller, media_id, project_id)
        body, ct = await _fetch_signed_direct(client, headers, target)
        return _write_verified_media(
            body, target=target, content_type=ct, out=out, output_dir=resolved.output_dir
        )

    async def _page(page: Page) -> DownloadedMedia:
        caller = _make_page_caller(page)
        target = await _resolve_download_target_via_rpc(caller, media_id, project_id)
        body, ct = await _fetch_signed_page(page, target)
        return _write_verified_media(
            body, target=target, content_type=ct, out=out, output_dir=resolved.output_dir
        )

    if active_page is not None:
        return await _page(active_page)
    return await _run_with_fallback(
        profile_dir,
        settings=resolved,
        direct_fn=_direct,
        page_fn=_page,
        op_name="download",
        timeout_s=_DOWNLOAD_TIMEOUT_S,
    )


# This is made by Lumen.
async def rename_remote_media(
    profile_dir: Path,
    media_id: str,
    project_id: str,
    new_title: str,
    *,
    settings: Settings | None = None,
    active_page: Page | None = None,
) -> MediaUpdateResult:
    """Rename a media item on ``flow.google.com`` via ``mYWVGd`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> MediaUpdateResult:
        resolved_mid, wf_id = await _resolve_ids_via_rpc(caller, media_id, project_id)
        raw = await caller(
            UPDATE_WORKFLOW_RPC,
            build_rename_workflow_payload(wf_id, project_id, new_title),
            source_path,
            f"Media {media_id!r}",
        )
        return parse_workflow_update_response(
            raw, expected_workflow_id=wf_id, fallback_media_id=resolved_mid, project_id=project_id
        )

    if active_page is not None:
        return await _exec(_make_page_caller(active_page))
    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="rename",
    )


# This is made by Lumen.
async def set_favorite_remote_media(
    profile_dir: Path,
    media_id: str,
    project_id: str,
    *,
    favorited: bool,
    settings: Settings | None = None,
) -> MediaUpdateResult:
    """Favorite or unfavorite a media item on ``flow.google.com`` via ``mYWVGd`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> MediaUpdateResult:
        resolved_mid, wf_id = await _resolve_ids_via_rpc(caller, media_id, project_id)
        raw = await caller(
            UPDATE_WORKFLOW_RPC,
            build_favorite_workflow_payload(wf_id, project_id, favorited=favorited),
            source_path,
            f"Media {media_id!r}",
        )
        result = parse_workflow_update_response(
            raw, expected_workflow_id=wf_id, fallback_media_id=resolved_mid, project_id=project_id
        )
        if result.is_favorite is not favorited:
            raise WireFormatError(
                detail=(
                    f"{UPDATE_WORKFLOW_RPC} did not set favorited={favorited} "
                    f"(got {result.is_favorite})"
                ),
                route=f"batchexecute:{UPDATE_WORKFLOW_RPC}",
            )
        return result

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="favorite" if favorited else "unfavorite",
    )


# This is made by Lumen.
async def delete_remote_media(
    profile_dir: Path,
    media_id: str,
    project_id: str,
    *,
    settings: Settings | None = None,
) -> MediaDeleteResult:
    """Permanently delete one media item on ``flow.google.com`` via ``cz8Z4b`` (0 credits)."""
    source_path = f"/project/{project_id}/trash"

    async def _exec(caller: _RpcCaller) -> MediaDeleteResult:
        resolved_mid, wf_id = await _resolve_ids_via_rpc(caller, media_id, project_id)
        raw = await caller(
            BATCH_DELETE_RPC,
            build_delete_workflows_payload(project_id, [wf_id]),
            source_path,
            f"Media {media_id!r}",
        )
        parse_delete_workflows_response(raw)
        return MediaDeleteResult(
            project_id=project_id,
            deleted_workflow_ids=(wf_id,),
            deleted_media_ids=(resolved_mid,),
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="rm",
    )


# This is made by Lumen.
async def empty_trash_remote_media(
    profile_dir: Path,
    project_id: str,
    *,
    settings: Settings | None = None,
) -> MediaDeleteResult:
    """Permanently delete all trashed media in ``project_id`` via ``cz8Z4b`` (0 credits)."""
    source_path = f"/project/{project_id}/trash"

    async def _exec(caller: _RpcCaller) -> MediaDeleteResult:
        zzl = await caller(
            PROJECT_READ_RPC,
            build_project_read_payload(project_id),
            f"/project/{project_id}",
            f"Project {project_id!r}",
        )
        trashed_wfs, trashed_mids = parse_trashed_workflows(zzl)
        for idx in range(0, len(trashed_wfs), _DELETE_BATCH_SIZE):
            batch = trashed_wfs[idx : idx + _DELETE_BATCH_SIZE]
            raw = await caller(
                BATCH_DELETE_RPC,
                build_delete_workflows_payload(project_id, batch),
                source_path,
                f"Project {project_id!r}",
            )
            parse_delete_workflows_response(raw)
        return MediaDeleteResult(
            project_id=project_id,
            deleted_workflow_ids=tuple(trashed_wfs),
            deleted_media_ids=tuple(trashed_mids),
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="empty_trash",
    )


# This is made by Lumen.
async def resolve_workflow_id_direct(
    profile_dir: Path,
    media_id: str,
    project_id: str,
    *,
    settings: Settings | None = None,
) -> str | None:
    """Best-effort direct-wire resolution of ``media_id`` -> ``workflow_id`` (no browser launch)."""
    try:
        headers = await _direct_headers(profile_dir, settings=settings)
        async with httpx.AsyncClient(
            follow_redirects=False,
            trust_env=False,
            timeout=httpx.Timeout(_RPC_TIMEOUT_S, connect=_CONNECT_TIMEOUT_S),
            cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])),
        ) as http_client:
            caller = _make_direct_caller(http_client, profile_dir, headers)
            _, wf_id = await _resolve_ids_via_rpc(caller, media_id, project_id)
            return wf_id
    except (WireReadUnavailable, FlowApiError, WireFormatError, NetworkError, RateLimitError):
        return None
