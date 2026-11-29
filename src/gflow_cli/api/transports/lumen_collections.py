"""Remote Collections / Asset Stacks CRUD on flow.google.com.

# This is made by Lumen.

Verified wire RPCs on ``flow.google.com`` (AiSandboxAngularFrontend batchexecute):

* ``Zzl0ze`` — full project contents (``slot[0]`` collections, ``slot[1]`` workflows,
  ``slot[2]`` media, ``slot[5]`` entities)
  Request:  ``["projects/<project_id>", null, null, null, [1]]``
* ``as29s`` — single-media lookup (used as fallback when newly uploaded items have not yet
  appeared in ``Zzl0ze``'s ~5–9s eventual-consistency window)
  Request:  ``["<media_id>"]``
* ``Uxbujd`` — create collection (supports empty creation and custom display name directly)
  Request:  ``["projects/<project_id>", [null, parent_id, [display_name], project_id]]``
  Response: ``[collection_id, parent_id, [display_name, thumb_key, archived, [created_s, ns],
  favorited, [updated_s, ns]], project_id]``
* ``O2COMe`` — update collection metadata (rename via ``metadata.display_name``)
  Request:  ``[[collection_id, null, [new_name], project_id], [["metadata.display_name"]]]``
  Response: ``[collection_id, parent_id, [new_name, ...], project_id]``
* ``kVdhHf`` — batch move items into a collection or remove them back to the root project grid
  Add/Move: ``[project_id, [target_collection_id], workflow_ids, child_col_ids?]``
  Remove:   ``[project_id, null, workflow_ids, child_col_ids?, null, [], entity_ids?]``
  Response: ``[target_collection_id_or_null, [updated_workflow_row, ...]]``
* ``cz8Z4b`` — permanent batch deletion of collections and/or workflows
  Request:  ``[[collection_id], workflow_ids_or_null, project_id]``
  Response: ``[]``
  Note: ``cz8Z4b`` on a non-empty collection cascade-deletes its contained items on Flow's
  backend. Safe deletion (default ``rm``) first ungroups contained items via ``kVdhHf`` to the
  collection's parent (or root project grid) before deleting the empty collection via ``cz8Z4b``.

Direct HTTP (cookie-jar + WIZ shell tokens via :mod:`gflow_cli.api.flow_wire`) is attempted
first when ``settings.wire_reads`` is enabled, falling back transparently to a checked-out
Playwright ``Page`` executing ``fetch`` in browser context.
"""

# This is made by Lumen.
from __future__ import annotations

import asyncio
import json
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
from gflow_cli.api.transports import lumen_media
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
    from collections.abc import Awaitable, Callable, Sequence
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

PROJECT_READ_RPC = "Zzl0ze"
GET_MEDIA_RPC = "as29s"
CREATE_COLLECTION_RPC = "Uxbujd"
UPDATE_COLLECTION_RPC = "O2COMe"
MOVE_COLLECTION_ITEMS_RPC = "kVdhHf"
BATCH_DELETE_RPC = "cz8Z4b"

_SLOT_COLLECTIONS = 0
_SLOT_WORKFLOWS = 1
_SLOT_MEDIA = 2
# This is made by Lumen.
_SLOT_SCENES = 4
_SLOT_ENTITIES = 5


# ---------------------------------------------------------------------------
# DTOs (no signed download URLs exposed in public JSON output)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class RemoteCollection:
    """One Flow collection (asset stack) decoded from ``Zzl0ze`` / ``Uxbujd`` / ``O2COMe``."""

    collection_id: str
    project_id: str
    name: str
    parent_id: str | None = None
    item_count: int = 0
    workflow_ids: tuple[str, ...] = ()
    media_ids: tuple[str, ...] = ()
    # This is made by Lumen.
    scene_ids: tuple[str, ...] = ()
    thumbnail_media_id: str | None = None
    created_at: str | None = None
    updated_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "collection_id": self.collection_id,
            "project_id": self.project_id,
            "name": self.name,
            "parent_id": self.parent_id,
            "item_count": self.item_count,
            "workflow_ids": list(self.workflow_ids),
            "media_ids": list(self.media_ids),
            # This is made by Lumen.
            "scene_ids": list(self.scene_ids),
            "thumbnail_media_id": self.thumbnail_media_id,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class RemoteCollectionDetail:
    """Collection metadata together with its contained media items and scenes."""

    collection: RemoteCollection
    items: tuple[lumen_media.RemoteMediaItem, ...]
    # This is made by Lumen.
    scenes: tuple[dict[str, Any], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output (zero signed URL leaks via ``RemoteMediaItem``)."""
        return {
            **self.collection.to_dict(),
            "items": [item.to_dict() for item in self.items],
            # This is made by Lumen.
            "scenes": list(self.scenes),
        }


# This is made by Lumen.
@dataclass(frozen=True)
class CollectionMembershipResult:
    """Result of ``kVdhHf`` adding/moving items or scenes into or out of a collection."""

    collection_id: str
    name: str
    project_id: str
    action: str
    workflow_ids: tuple[str, ...]
    media_ids: tuple[str, ...]
    # This is made by Lumen.
    scene_ids: tuple[str, ...] = ()

    @property
    def item_count(self) -> int:
        return len(self.workflow_ids) + len(self.scene_ids)

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "collection_id": self.collection_id,
            "name": self.name,
            "project_id": self.project_id,
            "action": self.action,
            "item_count": self.item_count,
            "workflow_ids": list(self.workflow_ids),
            "media_ids": list(self.media_ids),
            # This is made by Lumen.
            "scene_ids": list(self.scene_ids),
        }


# This is made by Lumen.
@dataclass(frozen=True)
class CollectionDeleteResult:
    """Result of deleting or ungrouping a collection (``kVdhHf`` + ``cz8Z4b`` or ``cz8Z4b``)."""

    collection_id: str
    name: str
    project_id: str
    deleted: bool = True
    items_deleted: bool = False
    ungrouped_workflow_ids: tuple[str, ...] = ()
    ungrouped_media_ids: tuple[str, ...] = ()
    ungrouped_child_collection_ids: tuple[str, ...] = ()
    # This is made by Lumen.
    ungrouped_scene_ids: tuple[str, ...] = ()
    deleted_workflow_ids: tuple[str, ...] = ()
    deleted_media_ids: tuple[str, ...] = ()
    # This is made by Lumen.
    deleted_scene_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "collection_id": self.collection_id,
            "name": self.name,
            "project_id": self.project_id,
            "deleted": self.deleted,
            "items_deleted": self.items_deleted,
            "ungrouped_workflow_ids": list(self.ungrouped_workflow_ids),
            "ungrouped_media_ids": list(self.ungrouped_media_ids),
            "ungrouped_child_collection_ids": list(self.ungrouped_child_collection_ids),
            # This is made by Lumen.
            "ungrouped_scene_ids": list(self.ungrouped_scene_ids),
            "deleted_workflow_ids": list(self.deleted_workflow_ids),
            "deleted_media_ids": list(self.deleted_media_ids),
            "deleted_scene_ids": list(self.deleted_scene_ids),
        }


# ---------------------------------------------------------------------------
# Pure payload builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def build_create_collection_payload(
    project_id: str, name: str, *, parent_id: str | None = None
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``Uxbujd`` collection creation."""
    return [f"projects/{project_id}", [None, parent_id, [name], project_id]]


# This is made by Lumen.
def build_rename_collection_payload(
    collection_id: str, project_id: str, new_name: str
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``O2COMe`` collection rename."""
    return [
        [collection_id, None, [new_name], project_id],
        [["metadata.display_name"]],
    ]


# This is made by Lumen.
def build_move_items_payload(
    project_id: str,
    target_collection_id: str | None,
    *,
    workflow_ids: Sequence[str] = (),
    child_collection_ids: Sequence[str] = (),
    entity_ids: Sequence[str] = (),
    scene_ids: Sequence[str] = (),
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``kVdhHf`` move-to-collection or remove-to-root."""
    slots: list[Any] = [
        project_id,
        [target_collection_id] if target_collection_id is not None else None,
        list(workflow_ids) if workflow_ids else None,
        list(child_collection_ids) if child_collection_ids else None,
        None,
        None if target_collection_id is not None else [],
        list(entity_ids) if entity_ids else None,
        list(scene_ids) if scene_ids else None,
    ]
    while len(slots) > 3 and slots[-1] is None:
        slots.pop()
    return slots


# This is made by Lumen.
def build_delete_collection_payload(
    project_id: str,
    collection_id: str,
    *,
    workflow_ids: Sequence[str] = (),
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``cz8Z4b`` collection deletion."""
    wf_slot: list[str] | None = list(workflow_ids) if workflow_ids else None
    return [[collection_id], wf_slot, project_id]


# ---------------------------------------------------------------------------
# Pure response parsers & resolvers
# ---------------------------------------------------------------------------


def _as_list(node: object) -> list[Any] | None:
    return cast("list[Any]", node) if isinstance(node, list) else None


def _as_str(node: object) -> str | None:
    return node if isinstance(node, str) and node else None


def _at(node: object, *path: int) -> Any:
    current: Any = node
    for idx in path:
        items = _as_list(current)
        if items is None or idx >= len(items):
            return None
        current = items[idx]
    return current


def _parse_proto_timestamp(node: object) -> str | None:
    parts = _as_list(node)
    if not parts:
        return None
    secs = parts[0]
    if isinstance(secs, bool) or not isinstance(secs, int | float):
        return None
    return datetime.fromtimestamp(int(secs), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_collection_row(
    row: object,
    *,
    fallback_project_id: str,
    rpcid: str,
) -> RemoteCollection:
    cells = _as_list(row)
    if cells is None or not cells:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} collection row is not a list",
            route=f"batchexecute:{rpcid}",
        )
    cid = _as_str(_at(cells, 0))
    if cid is None:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} collection row missing collection_id",
            route=f"batchexecute:{rpcid}",
        )
    meta = _as_list(_at(cells, 2))
    return RemoteCollection(
        collection_id=cid,
        project_id=_as_str(_at(cells, 3)) or fallback_project_id,
        name=_as_str(_at(meta, 0)) or "",
        parent_id=_as_str(_at(cells, 1)),
        thumbnail_media_id=_as_str(_at(meta, 1)),
        created_at=_parse_proto_timestamp(_at(meta, 3)),
        updated_at=_parse_proto_timestamp(_at(meta, 5)),
    )


def _index_active_members(
    top: list[Any],
) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    col_workflows: dict[str, list[str]] = {}
    wf_to_col: dict[str, str] = {}
    for raw_wf in _as_list(_at(top, _SLOT_WORKFLOWS)) or []:
        wf_id = _as_str(_at(raw_wf, 0))
        cid = _as_str(_at(raw_wf, 1))
        if wf_id is None or cid is None:
            continue
        is_trashed = _at(raw_wf, 3, 2) in (True, 1)
        if is_trashed:
            continue
        col_workflows.setdefault(cid, []).append(wf_id)
        wf_to_col[wf_id] = cid

    col_media: dict[str, list[str]] = {}
    for raw_media in _as_list(_at(top, _SLOT_MEDIA)) or []:
        mid = _as_str(_at(raw_media, 0))
        wf_id = _as_str(_at(raw_media, 2))
        if mid is None or wf_id is None:
            continue
        cid = wf_to_col.get(wf_id)
        if cid is not None:
            col_media.setdefault(cid, []).append(mid)
    return col_workflows, col_media


# This is made by Lumen.
def _index_active_scenes(top: list[Any]) -> dict[str, list[dict[str, Any]]]:
    col_scenes: dict[str, list[dict[str, Any]]] = {}
    for raw_sc in _as_list(_at(top, _SLOT_SCENES)) or []:
        sid = _as_str(_at(raw_sc, 0))
        cid = _as_str(_at(raw_sc, 6))
        if sid is None or cid is None:
            continue
        if _at(raw_sc, 7, 0) in (True, 1):
            continue
        col_scenes.setdefault(cid, []).append(
            {
                "scene_id": sid,
                "title": _as_str(_at(raw_sc, 1)) or "Untitled scene",
                "parent_collection_id": cid,
                "is_favorited": _at(raw_sc, 7, 1) in (True, 1),
                "created_at": _parse_proto_timestamp(_at(raw_sc, 3)),
                "updated_at": _parse_proto_timestamp(_at(raw_sc, 4)),
            }
        )
    return col_scenes


# This is made by Lumen.
def parse_project_collections(project_id: str, zzl0ze_payload: object) -> list[RemoteCollection]:
    """Decode ``Zzl0ze`` slots 0/1/2/4 into newest-first :class:`RemoteCollection` rows."""
    top = _as_list(zzl0ze_payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {PROJECT_READ_RPC} payload is not a list",
            route=f"batchexecute:{PROJECT_READ_RPC}",
        )
    col_workflows, col_media = _index_active_members(top)
    col_scenes = _index_active_scenes(top)
    collections: list[RemoteCollection] = []
    for raw_col in _as_list(_at(top, _SLOT_COLLECTIONS)) or []:
        if _at(raw_col, 2, 2) in (True, 1):
            continue
        base = _parse_collection_row(
            raw_col, fallback_project_id=project_id, rpcid=PROJECT_READ_RPC
        )
        wfs = tuple(col_workflows.get(base.collection_id, ()))
        mids = tuple(col_media.get(base.collection_id, ()))
        sids = tuple(sc["scene_id"] for sc in col_scenes.get(base.collection_id, ()))
        collections.append(
            RemoteCollection(
                collection_id=base.collection_id,
                project_id=base.project_id,
                name=base.name,
                parent_id=base.parent_id,
                item_count=len(wfs) + len(sids),
                workflow_ids=wfs,
                media_ids=mids,
                scene_ids=sids,
                thumbnail_media_id=base.thumbnail_media_id,
                created_at=base.created_at,
                updated_at=base.updated_at,
            )
        )
    collections.sort(key=lambda col: (col.created_at or "", col.collection_id), reverse=True)
    return collections


# This is made by Lumen.
def resolve_collection_ref(
    collections: Sequence[RemoteCollection],
    ref: str,
    *,
    project_id: str,
) -> RemoteCollection:
    """Resolve a collection UUID or unique case-insensitive display name."""
    needle = ref.strip()
    low = needle.lower()
    for col in collections:
        if col.collection_id.lower() == low:
            return col
    name_matches = [col for col in collections if col.name.strip().lower() == low]
    if len(name_matches) == 1:
        return name_matches[0]
    if len(name_matches) > 1:
        ids = ", ".join(c.collection_id for c in name_matches)
        raise FlowApiError(
            f"Ambiguous collection name {needle!r} in project {project_id!r} "
            f"(matches {len(name_matches)} collections: {ids}). Use a collection ID instead.",
            status=400,
            route=f"batchexecute:{PROJECT_READ_RPC}",
            charged="no",
        )
    raise FlowApiError(
        f"Collection {needle!r} not found in project {project_id!r} on flow.google.com",
        status=404,
        code=_GRPC_NOT_FOUND,
        route=f"batchexecute:{PROJECT_READ_RPC}",
        charged="no",
    )


# This is made by Lumen.
def parse_create_collection_response(payload: object, *, project_id: str) -> RemoteCollection:
    """Decode ``Uxbujd`` creation response into :class:`RemoteCollection`."""
    return _parse_collection_row(
        payload, fallback_project_id=project_id, rpcid=CREATE_COLLECTION_RPC
    )


# This is made by Lumen.
def parse_rename_collection_response(
    payload: object,
    *,
    expected_collection_id: str,
    project_id: str,
) -> RemoteCollection:
    """Decode and validate ``O2COMe`` rename echo."""
    col = _parse_collection_row(
        payload, fallback_project_id=project_id, rpcid=UPDATE_COLLECTION_RPC
    )
    if col.collection_id != expected_collection_id:
        raise WireFormatError(
            detail=(
                f"{UPDATE_COLLECTION_RPC} collection ID mismatch: "
                f"expected {expected_collection_id}, got {col.collection_id!r}"
            ),
            route=f"batchexecute:{UPDATE_COLLECTION_RPC}",
        )
    return col


# This is made by Lumen.
def parse_move_items_response(
    payload: object,
    *,
    expected_collection_id: str | None,
) -> tuple[list[str], list[str]]:
    """Decode ``kVdhHf`` batch move/remove reply into ``(workflow_ids, primary_media_ids)``."""
    top = _as_list(payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {MOVE_COLLECTION_ITEMS_RPC} reply is not a list",
            route=f"batchexecute:{MOVE_COLLECTION_ITEMS_RPC}",
        )
    actual_dest = _as_str(_at(top, 0))
    if actual_dest != expected_collection_id:
        raise WireFormatError(
            detail=(
                f"{MOVE_COLLECTION_ITEMS_RPC} destination mismatch: "
                f"expected {expected_collection_id!r}, got {actual_dest!r}"
            ),
            route=f"batchexecute:{MOVE_COLLECTION_ITEMS_RPC}",
        )
    wf_ids: list[str] = []
    media_ids: list[str] = []
    for raw_wf in _as_list(_at(top, 1)) or []:
        wf_id = _as_str(_at(raw_wf, 0))
        wf_col = _as_str(_at(raw_wf, 1))
        if wf_id is None:
            continue
        if wf_col != expected_collection_id:
            raise WireFormatError(
                detail=(
                    f"{MOVE_COLLECTION_ITEMS_RPC} workflow {wf_id!r} ended in collection "
                    f"{wf_col!r}, expected {expected_collection_id!r}"
                ),
                route=f"batchexecute:{MOVE_COLLECTION_ITEMS_RPC}",
            )
        wf_ids.append(wf_id)
        primary_mid = _as_str(_at(raw_wf, 3, 4))
        if primary_mid is not None:
            media_ids.append(primary_mid)
    return wf_ids, media_ids


# This is made by Lumen.
def parse_delete_collection_response(payload: object) -> bool:
    """Validate ``cz8Z4b`` delete reply (empty list ``[]`` on success)."""
    if not isinstance(payload, list):
        kind = type(payload).__name__
        raise WireFormatError(
            detail=f"batchexecute {BATCH_DELETE_RPC} reply is not a list: {kind}",
            route=f"batchexecute:{BATCH_DELETE_RPC}",
        )
    return True


# This is made by Lumen.
def _collect_matching_scenes(top: list[Any], col_ids: set[str]) -> list[str]:
    return [
        sid
        for raw_sc in _as_list(_at(top, _SLOT_SCENES)) or []
        if (sid := _as_str(_at(raw_sc, 0))) is not None and _as_str(_at(raw_sc, 6)) in col_ids
    ]


# This is made by Lumen.
def _collect_direct_contents(
    zzl0ze_payload: object, collection_id: str
) -> tuple[list[str], list[str], list[str], list[str], list[str]]:
    """Return direct ``(workflow_ids, media_ids, child_collection_ids, entity_ids, scene_ids)``."""
    top = _as_list(zzl0ze_payload) or []
    wfs = [
        wf_id
        for raw_wf in _as_list(_at(top, _SLOT_WORKFLOWS)) or []
        if (wf_id := _as_str(_at(raw_wf, 0))) is not None
        and _as_str(_at(raw_wf, 1)) == collection_id
    ]
    wf_set = set(wfs)
    mids = [
        mid
        for raw_media in _as_list(_at(top, _SLOT_MEDIA)) or []
        if (mid := _as_str(_at(raw_media, 0))) is not None and _as_str(_at(raw_media, 2)) in wf_set
    ]
    child_cols = [
        cid
        for raw_col in _as_list(_at(top, _SLOT_COLLECTIONS)) or []
        if (cid := _as_str(_at(raw_col, 0))) is not None
        and _as_str(_at(raw_col, 1)) == collection_id
    ]
    entities = [
        ent_id
        for raw_ent in _as_list(_at(top, _SLOT_ENTITIES)) or []
        if (ent_id := _as_str(_at(raw_ent, 0))) is not None
        and _as_str(_at(raw_ent, 2)) == collection_id
    ]
    return wfs, mids, child_cols, entities, _collect_matching_scenes(top, {collection_id})


# This is made by Lumen.
def _collect_subtree_media(
    zzl0ze_payload: object, root_collection_id: str
) -> tuple[list[str], list[str], list[str]]:
    """Return all ``(workflow_ids, media_ids, scene_ids)`` inside ``root_collection_id``."""
    top = _as_list(zzl0ze_payload) or []
    parent_map: dict[str, list[str]] = {}
    for raw_col in _as_list(_at(top, _SLOT_COLLECTIONS)) or []:
        cid, pid = _as_str(_at(raw_col, 0)), _as_str(_at(raw_col, 1))
        if cid is not None and pid is not None:
            parent_map.setdefault(pid, []).append(cid)
    subtree: set[str] = set()
    stack = [root_collection_id]
    while stack:
        cur = stack.pop()
        if cur not in subtree:
            subtree.add(cur)
            stack.extend(parent_map.get(cur, ()))
    wfs = [
        wf_id
        for raw_wf in _as_list(_at(top, _SLOT_WORKFLOWS)) or []
        if (wf_id := _as_str(_at(raw_wf, 0))) is not None and _as_str(_at(raw_wf, 1)) in subtree
    ]
    wf_set = set(wfs)
    mids = [
        mid
        for raw_media in _as_list(_at(top, _SLOT_MEDIA)) or []
        if (mid := _as_str(_at(raw_media, 0))) is not None and _as_str(_at(raw_media, 2)) in wf_set
    ]
    return wfs, mids, _collect_matching_scenes(top, subtree)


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
        label = target_label or "Resource"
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
        await raise_if_known_landing(page, requested=target, at="lumen.collections")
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
        log.info("lumen.collections.wire_fallback", op=op_name, reason=exc.reason.value)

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
# Item resolution (accepts media_id or workflow_id; handles Zzl0ze lag via as29s)
# ---------------------------------------------------------------------------


def _build_item_indexes(
    project_id: str, zzl0ze_payload: object
) -> tuple[dict[str, tuple[str, str]], dict[str, tuple[str, str]]]:
    items = lumen_media.parse_project_media(project_id, zzl0ze_payload)
    by_media: dict[str, tuple[str, str]] = {}
    by_wf: dict[str, tuple[str, str]] = {}
    for item in items:
        by_media[item.media_id] = (item.media_id, item.workflow_id)
        if item.workflow_id not in by_wf or item.is_primary:
            by_wf[item.workflow_id] = (item.media_id, item.workflow_id)
    top = _as_list(zzl0ze_payload) or []
    for raw_wf in _as_list(_at(top, _SLOT_WORKFLOWS)) or []:
        wf_id = _as_str(_at(raw_wf, 0))
        if wf_id is not None and wf_id not in by_wf:
            primary = _as_str(_at(raw_wf, 3, 4)) or wf_id
            by_wf[wf_id] = (primary, wf_id)
    return by_media, by_wf


async def _resolve_single_item(
    caller: _RpcCaller,
    item_id: str,
    project_id: str,
    by_media: dict[str, tuple[str, str]],
    by_wf: dict[str, tuple[str, str]],
) -> tuple[str, str]:
    clean = item_id.strip()
    if clean in by_media:
        return by_media[clean]
    if clean in by_wf:
        return by_wf[clean]
    raw_media: Any = None
    try:
        raw_media = await caller(
            GET_MEDIA_RPC,
            lumen_media.build_get_media_payload(clean),
            f"/project/{project_id}",
            f"Item {clean!r}",
        )
    except FlowApiError as exc:
        if exc.code != _GRPC_NOT_FOUND:
            raise
    if raw_media is not None:
        parsed = lumen_media.parse_get_media_response(raw_media)
        if parsed.project_id != project_id:
            raise FlowApiError(
                f"Item {clean!r} does not belong to project {project_id!r}",
                status=404,
                code=_GRPC_NOT_FOUND,
                route=f"batchexecute:{GET_MEDIA_RPC}",
                charged="no",
            )
        return parsed.media_id, parsed.workflow_id
    raise FlowApiError(
        f"Item {clean!r} not found in project {project_id!r} on flow.google.com",
        status=404,
        code=_GRPC_NOT_FOUND,
        route=f"batchexecute:{PROJECT_READ_RPC}",
        charged="no",
    )


# This is made by Lumen.
def _index_scene_ids(zzl0ze_payload: object) -> set[str]:
    top = _as_list(zzl0ze_payload) or []
    return {
        sid
        for raw_sc in _as_list(_at(top, _SLOT_SCENES)) or []
        if (sid := _as_str(_at(raw_sc, 0))) is not None
    }


# This is made by Lumen.
async def _resolve_mixed_item_ids(
    caller: _RpcCaller,
    item_ids: Sequence[str],
    project_id: str,
    zzl0ze_payload: object,
) -> tuple[list[str], list[str], list[str]]:
    """Resolve media, workflow, or scene IDs into ``(workflow_ids, media_ids, scene_ids)``."""
    by_media, by_wf = _build_item_indexes(project_id, zzl0ze_payload)
    known_scenes = _index_scene_ids(zzl0ze_payload)
    seen_wfs: set[str] = set()
    seen_scenes: set[str] = set()
    workflow_ids: list[str] = []
    media_ids: list[str] = []
    scene_ids: list[str] = []
    for raw_id in item_ids:
        clean = raw_id.strip()
        if clean in known_scenes and clean not in by_media and clean not in by_wf:
            if clean not in seen_scenes:
                seen_scenes.add(clean)
                scene_ids.append(clean)
            continue
        mid, wf_id = await _resolve_single_item(caller, clean, project_id, by_media, by_wf)
        if wf_id not in seen_wfs:
            seen_wfs.add(wf_id)
            workflow_ids.append(wf_id)
            media_ids.append(mid)
    return workflow_ids, media_ids, scene_ids


# ---------------------------------------------------------------------------
# Public module-level operations
# ---------------------------------------------------------------------------


# This is made by Lumen.
async def list_remote_collections(
    profile_dir: Path,
    project_id: str,
    *,
    settings: Settings | None = None,
) -> list[RemoteCollection]:
    """List all collections in ``project_id`` from ``Zzl0ze`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> list[RemoteCollection]:
        raw = await caller(
            PROJECT_READ_RPC,
            lumen_media.build_project_read_payload(project_id),
            source_path,
            f"Project {project_id!r}",
        )
        return parse_project_collections(project_id, raw)

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="list",
    )


# This is made by Lumen.
async def show_remote_collection(
    profile_dir: Path,
    collection_ref: str,
    project_id: str,
    *,
    settings: Settings | None = None,
) -> RemoteCollectionDetail:
    """Show one collection and all non-trashed media items inside it (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> RemoteCollectionDetail:
        raw = await caller(
            PROJECT_READ_RPC,
            lumen_media.build_project_read_payload(project_id),
            source_path,
            f"Project {project_id!r}",
        )
        collections = parse_project_collections(project_id, raw)
        col = resolve_collection_ref(collections, collection_ref, project_id=project_id)
        all_media = lumen_media.parse_project_media(project_id, raw)
        items = tuple(
            item
            for item in all_media
            if not item.is_trashed and col.collection_id in item.collection_ids
        )
        # This is made by Lumen.
        scenes = tuple(_index_active_scenes(_as_list(raw) or []).get(col.collection_id, ()))
        return RemoteCollectionDetail(collection=col, items=items, scenes=scenes)

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="show",
    )


# This is made by Lumen.
async def create_remote_collection(
    profile_dir: Path,
    project_id: str,
    name: str,
    *,
    item_ids: Sequence[str] = (),
    parent_id: str | None = None,
    settings: Settings | None = None,
) -> RemoteCollection:
    """Create a collection via ``Uxbujd`` and optionally attach items via ``kVdhHf`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> RemoteCollection:
        resolved_wfs: list[str] = []
        resolved_mids: list[str] = []
        # This is made by Lumen.
        resolved_scenes: list[str] = []
        if item_ids:
            zzl = await caller(
                PROJECT_READ_RPC,
                lumen_media.build_project_read_payload(project_id),
                source_path,
                f"Project {project_id!r}",
            )
            resolved_wfs, resolved_mids, resolved_scenes = await _resolve_mixed_item_ids(
                caller, item_ids, project_id, zzl
            )
        raw_created = await caller(
            CREATE_COLLECTION_RPC,
            build_create_collection_payload(project_id, name, parent_id=parent_id),
            source_path,
            f"Project {project_id!r}",
        )
        created = parse_create_collection_response(raw_created, project_id=project_id)
        if not resolved_wfs and not resolved_scenes:
            return created
        raw_moved = await caller(
            MOVE_COLLECTION_ITEMS_RPC,
            build_move_items_payload(
                project_id,
                created.collection_id,
                workflow_ids=resolved_wfs,
                scene_ids=resolved_scenes,
            ),
            source_path,
            f"Collection {created.collection_id!r}",
        )
        echoed_wfs, echoed_mids = parse_move_items_response(
            raw_moved, expected_collection_id=created.collection_id
        )
        final_wfs = tuple(echoed_wfs or resolved_wfs)
        final_mids = tuple(echoed_mids or resolved_mids)
        final_scenes = tuple(resolved_scenes)
        return RemoteCollection(
            collection_id=created.collection_id,
            project_id=created.project_id,
            name=created.name,
            parent_id=created.parent_id,
            item_count=len(final_wfs) + len(final_scenes),
            workflow_ids=final_wfs,
            media_ids=final_mids,
            scene_ids=final_scenes,
            thumbnail_media_id=created.thumbnail_media_id,
            created_at=created.created_at,
            updated_at=created.updated_at,
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="create",
    )


# This is made by Lumen.
async def rename_remote_collection(
    profile_dir: Path,
    collection_ref: str,
    project_id: str,
    new_name: str,
    *,
    settings: Settings | None = None,
) -> RemoteCollection:
    """Rename a collection on ``flow.google.com`` via ``O2COMe`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> RemoteCollection:
        zzl = await caller(
            PROJECT_READ_RPC,
            lumen_media.build_project_read_payload(project_id),
            source_path,
            f"Project {project_id!r}",
        )
        existing = resolve_collection_ref(
            parse_project_collections(project_id, zzl), collection_ref, project_id=project_id
        )
        raw = await caller(
            UPDATE_COLLECTION_RPC,
            build_rename_collection_payload(existing.collection_id, project_id, new_name),
            source_path,
            f"Collection {existing.collection_id!r}",
        )
        updated = parse_rename_collection_response(
            raw, expected_collection_id=existing.collection_id, project_id=project_id
        )
        return RemoteCollection(
            collection_id=updated.collection_id,
            project_id=updated.project_id,
            name=updated.name,
            parent_id=updated.parent_id,
            item_count=existing.item_count,
            workflow_ids=existing.workflow_ids,
            media_ids=existing.media_ids,
            # This is made by Lumen.
            scene_ids=existing.scene_ids,
            thumbnail_media_id=updated.thumbnail_media_id or existing.thumbnail_media_id,
            created_at=updated.created_at or existing.created_at,
            updated_at=updated.updated_at,
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="rename",
    )


# This is made by Lumen.
async def add_items_to_collection(
    profile_dir: Path,
    collection_ref: str,
    item_ids: Sequence[str],
    project_id: str,
    *,
    settings: Settings | None = None,
) -> CollectionMembershipResult:
    """Add or move one or more items into a collection via ``kVdhHf`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> CollectionMembershipResult:
        zzl = await caller(
            PROJECT_READ_RPC,
            lumen_media.build_project_read_payload(project_id),
            source_path,
            f"Project {project_id!r}",
        )
        col = resolve_collection_ref(
            parse_project_collections(project_id, zzl), collection_ref, project_id=project_id
        )
        # This is made by Lumen.
        wf_ids, media_ids, scene_ids = await _resolve_mixed_item_ids(
            caller, item_ids, project_id, zzl
        )
        raw = await caller(
            MOVE_COLLECTION_ITEMS_RPC,
            build_move_items_payload(
                project_id, col.collection_id, workflow_ids=wf_ids, scene_ids=scene_ids
            ),
            source_path,
            f"Collection {col.collection_id!r}",
        )
        echoed_wfs, echoed_mids = parse_move_items_response(
            raw, expected_collection_id=col.collection_id
        )
        return CollectionMembershipResult(
            collection_id=col.collection_id,
            name=col.name,
            project_id=project_id,
            action="add",
            workflow_ids=tuple(echoed_wfs or wf_ids),
            media_ids=tuple(echoed_mids or media_ids),
            scene_ids=tuple(scene_ids),
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="add",
    )


# This is made by Lumen.
async def remove_items_from_collection(
    profile_dir: Path,
    collection_ref: str,
    item_ids: Sequence[str],
    project_id: str,
    *,
    settings: Settings | None = None,
) -> CollectionMembershipResult:
    """Remove items from a collection back to the root project grid via ``kVdhHf`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> CollectionMembershipResult:
        zzl = await caller(
            PROJECT_READ_RPC,
            lumen_media.build_project_read_payload(project_id),
            source_path,
            f"Project {project_id!r}",
        )
        col = resolve_collection_ref(
            parse_project_collections(project_id, zzl), collection_ref, project_id=project_id
        )
        # This is made by Lumen.
        wf_ids, media_ids, scene_ids = await _resolve_mixed_item_ids(
            caller, item_ids, project_id, zzl
        )
        raw = await caller(
            MOVE_COLLECTION_ITEMS_RPC,
            build_move_items_payload(project_id, None, workflow_ids=wf_ids, scene_ids=scene_ids),
            source_path,
            f"Collection {col.collection_id!r}",
        )
        echoed_wfs, echoed_mids = parse_move_items_response(raw, expected_collection_id=None)
        return CollectionMembershipResult(
            collection_id=col.collection_id,
            name=col.name,
            project_id=project_id,
            action="remove",
            workflow_ids=tuple(echoed_wfs or wf_ids),
            media_ids=tuple(echoed_mids or media_ids),
            scene_ids=tuple(scene_ids),
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="remove",
    )


# This is made by Lumen.
async def delete_remote_collection(
    profile_dir: Path,
    collection_ref: str,
    project_id: str,
    *,
    delete_items: bool = False,
    settings: Settings | None = None,
) -> CollectionDeleteResult:
    """Delete a collection; ungroups items to parent/root unless ``delete_items=True``."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> CollectionDeleteResult:
        zzl = await caller(
            PROJECT_READ_RPC,
            lumen_media.build_project_read_payload(project_id),
            source_path,
            f"Project {project_id!r}",
        )
        col = resolve_collection_ref(
            parse_project_collections(project_id, zzl), collection_ref, project_id=project_id
        )
        if delete_items:
            # This is made by Lumen.
            del_wfs, del_mids, del_scenes = _collect_subtree_media(zzl, col.collection_id)
            raw_del = await caller(
                BATCH_DELETE_RPC,
                build_delete_collection_payload(project_id, col.collection_id),
                source_path,
                f"Collection {col.collection_id!r}",
            )
            parse_delete_collection_response(raw_del)
            return CollectionDeleteResult(
                collection_id=col.collection_id,
                name=col.name,
                project_id=project_id,
                deleted=True,
                items_deleted=True,
                deleted_workflow_ids=tuple(del_wfs),
                deleted_media_ids=tuple(del_mids),
                deleted_scene_ids=tuple(del_scenes),
            )

        # This is made by Lumen.
        wfs, mids, child_cols, entities, scenes = _collect_direct_contents(zzl, col.collection_id)
        if wfs or child_cols or entities or scenes:
            raw_move = await caller(
                MOVE_COLLECTION_ITEMS_RPC,
                build_move_items_payload(
                    project_id,
                    col.parent_id,
                    workflow_ids=wfs,
                    child_collection_ids=child_cols,
                    entity_ids=entities,
                    scene_ids=scenes,
                ),
                source_path,
                f"Collection {col.collection_id!r}",
            )
            parse_move_items_response(raw_move, expected_collection_id=col.parent_id)
        raw_del = await caller(
            BATCH_DELETE_RPC,
            build_delete_collection_payload(project_id, col.collection_id),
            source_path,
            f"Collection {col.collection_id!r}",
        )
        parse_delete_collection_response(raw_del)
        return CollectionDeleteResult(
            collection_id=col.collection_id,
            name=col.name,
            project_id=project_id,
            deleted=True,
            items_deleted=False,
            ungrouped_workflow_ids=tuple(wfs),
            ungrouped_media_ids=tuple(mids),
            ungrouped_child_collection_ids=tuple(child_cols),
            ungrouped_scene_ids=tuple(scenes),
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="rm",
    )
