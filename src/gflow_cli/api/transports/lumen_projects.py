"""Remote Projects CRUD on flow.google.com (UpteDb, ngNC2, Zzl0ze, QI2zvc).

# This is made by Lumen.

Verified wire RPCs on ``flow.google.com`` (AiSandboxAngularFrontend batchexecute):

* ``UpteDb`` — paginated account project listing
  Request:  ``["projects/*", <page_size>, <page_token|null>, 3, null, null, [1]]``
  Response: ``[[[project_id, [title, desc, [epoch_s, nanos], thumb_url?, thumb_media_id?]], ...],
  next_page_token?, ...]``
* ``ngNC2`` — single-project metadata (title, thumbnail media id, agentInfo)
  Request:  ``["tools/PINHOLE/projects/<project_id>"]``
  Response: ``[project_id, [title, thumb_media_id?], ...]``
* ``Zzl0ze`` — full project contents
  Request:  ``["projects/<project_id>", null, null, null, [1]]``
  Response: ``[collections, workflows, media, voices, scenes, characters, scene_clips, agent_info]``
* ``QI2zvc`` — permanent project deletion
  Request:  ``["projects/<project_id>"]``
  Response: ``[]``

Direct HTTP (cookie-jar + WIZ shell tokens via :mod:`gflow_cli.api.flow_wire`) is attempted
first when ``settings.wire_reads`` is enabled, falling back transparently to a checked-out
Playwright ``Page`` executing ``fetch`` in page context.
"""

# This is made by Lumen.
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import httpx
import structlog

from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.transports import _lumen_wire, migrated_instructions
from gflow_cli.config import Settings
from gflow_cli.errors import FlowApiError, WireFormatError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from pathlib import Path

    from playwright.async_api import Page

log = structlog.get_logger(__name__)

_ORIGIN = _lumen_wire.ORIGIN
_BATCHEXECUTE = _lumen_wire.BATCHEXECUTE_URL
_CONNECT_TIMEOUT_S = _lumen_wire.CONNECT_TIMEOUT_S
_RPC_TIMEOUT_S = _lumen_wire.RPC_TIMEOUT_S
_MAX_PAGES = 50
_DEFAULT_PAGE_SIZE = 50
_GRPC_NOT_FOUND = _lumen_wire.GRPC_NOT_FOUND

LIST_PROJECTS_RPC = "UpteDb"
GET_PROJECT_RPC = "ngNC2"
PROJECT_READ_RPC = "Zzl0ze"
DELETE_PROJECT_RPC = "QI2zvc"

_SLOT_COLLECTIONS = 0
_SLOT_WORKFLOWS = 1
_SLOT_MEDIA = 2
_SLOT_SCENES = 4
_SLOT_CHARACTERS = 5


@dataclass(frozen=True)
class RemoteProjectSummary:
    """One project row returned by Flow's ``UpteDb`` dashboard listing."""

    project_id: str
    title: str
    created_at: str | None = None
    thumbnail_media_id: str | None = None
    has_thumbnail: bool = False
    url: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "project_id": self.project_id,
            "title": self.title,
            "created_at": self.created_at,
            "thumbnail_media_id": self.thumbnail_media_id,
            "has_thumbnail": self.has_thumbnail,
            "url": self.url or f"{_ORIGIN}/project/{self.project_id}",
        }


@dataclass(frozen=True)
class RemoteProjectsPage:
    """One paginated page decoded from ``UpteDb``."""

    projects: tuple[RemoteProjectSummary, ...]
    next_page_token: str | None = None


@dataclass(frozen=True)
class RemoteProjectDetail:
    """Live metadata and item counts for one Flow project (``Zzl0ze`` + ``ngNC2``)."""

    project_id: str
    title: str | None
    thumbnail_media_id: str | None
    workflow_count: int
    active_workflow_count: int
    archived_workflow_count: int
    media_count: int
    active_character_count: int
    archived_character_count: int
    collection_count: int
    scene_count: int
    brief_enabled: bool
    instruction_card_count: int
    enabled_instruction_card_count: int
    url: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output."""
        return {
            "project_id": self.project_id,
            "title": self.title,
            "thumbnail_media_id": self.thumbnail_media_id,
            "workflow_count": self.workflow_count,
            "active_workflow_count": self.active_workflow_count,
            "archived_workflow_count": self.archived_workflow_count,
            "media_count": self.media_count,
            "active_character_count": self.active_character_count,
            "archived_character_count": self.archived_character_count,
            "collection_count": self.collection_count,
            "scene_count": self.scene_count,
            "brief_enabled": self.brief_enabled,
            "instruction_card_count": self.instruction_card_count,
            "enabled_instruction_card_count": self.enabled_instruction_card_count,
            "url": self.url or f"{_ORIGIN}/project/{self.project_id}",
        }


# ---------------------------------------------------------------------------
# Pure payload builders
# ---------------------------------------------------------------------------


def build_list_projects_payload(
    *, page_size: int = _DEFAULT_PAGE_SIZE, page_token: str | None = None
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``UpteDb`` project listing."""
    bounded = max(1, min(page_size, 100))
    return ["projects/*", bounded, page_token, 3, None, None, [1]]


def build_get_project_payload(project_id: str) -> list[Any]:
    """Build inner batchexecute JSON payload for ``ngNC2`` project metadata read."""
    return [f"tools/PINHOLE/projects/{project_id}"]


def build_project_read_payload(project_id: str) -> list[Any]:
    """Build inner batchexecute JSON payload for ``Zzl0ze`` project contents read."""
    return [f"projects/{project_id}", None, None, None, [1]]


def build_delete_project_payload(project_id: str) -> list[Any]:
    """Build inner batchexecute JSON payload for ``QI2zvc`` permanent project delete."""
    return [f"projects/{project_id}"]


# ---------------------------------------------------------------------------
# Pure response parsers
# ---------------------------------------------------------------------------


_as_list = _lumen_wire.as_list
_as_str = _lumen_wire.as_str
_parse_proto_timestamp = _lumen_wire.parse_proto_timestamp


def parse_list_projects_response(payload: object) -> RemoteProjectsPage:
    """Decode one ``UpteDb`` frame into :class:`RemoteProjectsPage`."""
    top = _as_list(payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {LIST_PROJECTS_RPC} payload is not a list",
            route=f"batchexecute:{LIST_PROJECTS_RPC}",
        )
    if not top or top[0] is None:
        return RemoteProjectsPage(projects=(), next_page_token=None)
    raw_rows = _as_list(top[0])
    if raw_rows is None:
        raise WireFormatError(
            detail=f"batchexecute {LIST_PROJECTS_RPC} rows slot is not a list",
            route=f"batchexecute:{LIST_PROJECTS_RPC}",
        )
    projects: list[RemoteProjectSummary] = []
    for raw_row in raw_rows:
        row = _as_list(raw_row)
        if not row:
            continue
        pid = _as_str(row[0])
        if pid is None:
            continue
        meta = _as_list(row[1]) if len(row) > 1 else None
        title = _as_str(meta[0]) if meta and len(meta) > 0 else None
        created_at = _parse_proto_timestamp(meta[2]) if meta and len(meta) > 2 else None
        thumb_url = _as_str(meta[3]) if meta and len(meta) > 3 else None
        thumb_id = _as_str(meta[4]) if meta and len(meta) > 4 else None
        projects.append(
            RemoteProjectSummary(
                project_id=pid,
                title=title or "",
                created_at=created_at,
                thumbnail_media_id=thumb_id,
                has_thumbnail=bool(thumb_id or thumb_url),
                url=f"{_ORIGIN}/project/{pid}",
            )
        )
    next_token = _as_str(top[1]) if len(top) > 1 else None
    return RemoteProjectsPage(projects=tuple(projects), next_page_token=next_token)


def parse_get_project_response(payload: object) -> tuple[str | None, str | None]:
    """Decode ``ngNC2`` frame into ``(title, thumbnail_media_id)``."""
    top = _as_list(payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {GET_PROJECT_RPC} payload is not a list",
            route=f"batchexecute:{GET_PROJECT_RPC}",
        )
    meta = _as_list(top[1]) if len(top) > 1 else None
    if meta is None:
        return None, None
    title = _as_str(meta[0]) if len(meta) > 0 else None
    thumb_id = _as_str(meta[1]) if len(meta) > 1 else None
    return title, thumb_id


def _count_workflows(slot: object) -> tuple[int, int, int]:
    rows = _as_list(slot) or []
    archived = 0
    for row in rows:
        cells = _as_list(row)
        meta = _as_list(cells[3]) if cells and len(cells) > 3 else None
        if meta and len(meta) > 2 and meta[2] in (True, 1):
            archived += 1
    total = len(rows)
    return total, total - archived, archived


def _count_characters(slot: object) -> tuple[int, int]:
    rows = _as_list(slot) or []
    active = 0
    archived = 0
    for row in rows:
        cells = _as_list(row)
        info = _as_list(cells[3]) if cells and len(cells) > 3 else None
        if not info or info[0] != 1:
            continue
        if len(info) > 4 and info[4] in (True, 1):
            archived += 1
        else:
            active += 1
    return active, archived


def parse_project_detail(
    project_id: str,
    zzl0ze_payload: object,
    *,
    ngnc2_payload: object | None = None,
) -> RemoteProjectDetail:
    """Decode ``Zzl0ze`` (and optional ``ngNC2``) into :class:`RemoteProjectDetail`."""
    top = _as_list(zzl0ze_payload)
    if top is None:
        raise WireFormatError(
            detail=f"batchexecute {PROJECT_READ_RPC} payload is not a list",
            route=f"batchexecute:{PROJECT_READ_RPC}",
        )
    collections = _as_list(top[_SLOT_COLLECTIONS]) if len(top) > _SLOT_COLLECTIONS else None
    wf_slot: object = top[_SLOT_WORKFLOWS] if len(top) > _SLOT_WORKFLOWS else None
    media = _as_list(top[_SLOT_MEDIA]) if len(top) > _SLOT_MEDIA else None
    scenes = _as_list(top[_SLOT_SCENES]) if len(top) > _SLOT_SCENES else None
    char_slot: object = top[_SLOT_CHARACTERS] if len(top) > _SLOT_CHARACTERS else None

    wf_total, wf_active, wf_archived = _count_workflows(wf_slot)
    char_active, char_archived = _count_characters(char_slot)
    brief = migrated_instructions.parse_project_brief_from_zzl0ze(top)
    enabled_cards = sum(1 for card in brief.cards if card.enabled)

    title: str | None = None
    thumb_id: str | None = None
    if ngnc2_payload is not None:
        title, thumb_id = parse_get_project_response(ngnc2_payload)

    return RemoteProjectDetail(
        project_id=project_id,
        title=title,
        thumbnail_media_id=thumb_id,
        workflow_count=wf_total,
        active_workflow_count=wf_active,
        archived_workflow_count=wf_archived,
        media_count=len(media) if media is not None else 0,
        active_character_count=char_active,
        archived_character_count=char_archived,
        collection_count=len(collections) if collections is not None else 0,
        scene_count=len(scenes) if scenes is not None else 0,
        brief_enabled=brief.enabled,
        instruction_card_count=len(brief.cards),
        enabled_instruction_card_count=enabled_cards,
        url=f"{_ORIGIN}/project/{project_id}",
    )


def parse_delete_project_response(payload: object) -> bool:
    """Validate ``QI2zvc`` delete response frame (empty list ``[]`` on success)."""
    if not isinstance(payload, list):
        kind = type(payload).__name__
        raise WireFormatError(
            detail=f"batchexecute {DELETE_PROJECT_RPC} reply is not a list: {kind}",
            route=f"batchexecute:{DELETE_PROJECT_RPC}",
        )
    return True


# ---------------------------------------------------------------------------
# Batchexecute wire helpers (direct HTTP + Playwright page fallback)
# ---------------------------------------------------------------------------


_build_batchexecute_post = _lumen_wire.build_batchexecute_post
_direct_headers_and_client = _lumen_wire.direct_headers


async def _direct_session_rpc(
    client: httpx.AsyncClient,
    profile_dir: Path,
    headers: dict[str, str],
    rpcid: str,
    payload_obj: list[Any],
    *,
    source_path: str = "/",
    project_id: str | None = None,
) -> Any:
    target = f"Project {project_id!r}" if project_id else "Project"
    return await _lumen_wire.direct_rpc(
        client,
        profile_dir,
        headers,
        rpcid,
        payload_obj,
        source_path=source_path,
        target_label=target,
    )


async def _page_rpc(
    page: Page,
    rpcid: str,
    payload_obj: list[Any],
    *,
    source_path: str = "/",
    project_id: str | None = None,
) -> Any:
    target = f"Project {project_id!r}" if project_id else "Project"
    return await _lumen_wire.page_rpc(
        page,
        rpcid,
        payload_obj,
        source_path=source_path,
        target_label=target,
        at_label="lumen.projects",
    )


async def _run_with_fallback(
    profile_dir: Path,
    *,
    settings: Settings | None,
    direct_fn: Callable[[httpx.AsyncClient, dict[str, str]], Awaitable[Any]],
    page_fn: Callable[[Page], Awaitable[Any]],
    op_name: str,
) -> Any:
    return await _lumen_wire.run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=direct_fn,
        page_fn=page_fn,
        op_name=op_name,
        headers_fn=lambda p: _direct_headers_and_client(p, settings=settings),
        client_cls=FlowApiClient,
        log_event="lumen.projects.wire_fallback",
    )


# ---------------------------------------------------------------------------
# Public module-level operations
# ---------------------------------------------------------------------------


async def _paginate_projects(
    fetch_page: Callable[[int, str | None], Awaitable[Any]],
    *,
    limit: int,
) -> list[RemoteProjectSummary]:
    collected: list[RemoteProjectSummary] = []
    seen_ids: set[str] = set()
    seen_tokens: set[str] = set()
    page_token: str | None = None
    target = max(1, limit)

    for _ in range(_MAX_PAGES):
        remaining = target - len(collected)
        if remaining <= 0:
            break
        raw = await fetch_page(min(_DEFAULT_PAGE_SIZE, remaining), page_token)
        parsed = parse_list_projects_response(raw)
        for item in parsed.projects:
            if item.project_id not in seen_ids:
                seen_ids.add(item.project_id)
                collected.append(item)
                if len(collected) >= target:
                    return collected
        if not parsed.next_page_token or parsed.next_page_token in seen_tokens:
            break
        seen_tokens.add(parsed.next_page_token)
        page_token = parsed.next_page_token
    return collected


async def page_list_projects(page: Page, *, limit: int = 50) -> list[RemoteProjectSummary]:
    """List remote Flow projects inside a Playwright page context."""

    async def _fetch(page_size: int, token: str | None) -> Any:
        return await _page_rpc(
            page,
            LIST_PROJECTS_RPC,
            build_list_projects_payload(page_size=page_size, page_token=token),
            source_path="/",
        )

    return await _paginate_projects(_fetch, limit=limit)


async def list_remote_projects(
    profile_dir: Path,
    *,
    limit: int = 50,
    settings: Settings | None = None,
) -> list[RemoteProjectSummary]:
    """List live projects on ``flow.google.com`` for ``profile_dir`` (0 credits)."""

    async def _direct(
        client: httpx.AsyncClient, headers: dict[str, str]
    ) -> list[RemoteProjectSummary]:
        async def _fetch(page_size: int, token: str | None) -> Any:
            return await _direct_session_rpc(
                client,
                profile_dir,
                headers,
                LIST_PROJECTS_RPC,
                build_list_projects_payload(page_size=page_size, page_token=token),
                source_path="/",
            )

        return await _paginate_projects(_fetch, limit=limit)

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=_direct,
        page_fn=lambda page: page_list_projects(page, limit=limit),
        op_name="list",
    )


async def page_show_project(page: Page, project_id: str) -> RemoteProjectDetail:
    """Read live Flow project detail (``Zzl0ze`` + ``ngNC2``) inside a Playwright page."""
    source_path = f"/project/{project_id}"
    zzl_payload = await _page_rpc(
        page,
        PROJECT_READ_RPC,
        build_project_read_payload(project_id),
        source_path=source_path,
        project_id=project_id,
    )
    ng_payload: object | None = None
    try:
        ng_payload = await _page_rpc(
            page,
            GET_PROJECT_RPC,
            build_get_project_payload(project_id),
            source_path=source_path,
            project_id=project_id,
        )
    except FlowApiError as exc:
        log.info("lumen.projects.ngnc2_unavailable", project_id=project_id, code=exc.code)
    return parse_project_detail(project_id, zzl_payload, ngnc2_payload=ng_payload)


async def show_remote_project(
    profile_dir: Path,
    project_id: str,
    *,
    settings: Settings | None = None,
) -> RemoteProjectDetail:
    """Read live metadata and counts for ``project_id`` from ``flow.google.com`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _direct(client: httpx.AsyncClient, headers: dict[str, str]) -> RemoteProjectDetail:
        zzl_payload = await _direct_session_rpc(
            client,
            profile_dir,
            headers,
            PROJECT_READ_RPC,
            build_project_read_payload(project_id),
            source_path=source_path,
            project_id=project_id,
        )
        ng_payload: object | None = None
        try:
            ng_payload = await _direct_session_rpc(
                client,
                profile_dir,
                headers,
                GET_PROJECT_RPC,
                build_get_project_payload(project_id),
                source_path=source_path,
                project_id=project_id,
            )
        except (FlowApiError, _lumen_wire.WireReadUnavailable) as exc:
            log.info(
                "lumen.projects.ngnc2_unavailable",
                project_id=project_id,
                error=_lumen_wire.redact_error_text(str(exc)),
            )
        return parse_project_detail(project_id, zzl_payload, ngnc2_payload=ng_payload)

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=_direct,
        page_fn=lambda page: page_show_project(page, project_id),
        op_name="show",
    )


async def page_delete_project(page: Page, project_id: str) -> bool:
    """Permanently delete a project on ``flow.google.com`` via ``QI2zvc`` in page context."""
    raw = await _page_rpc(
        page,
        DELETE_PROJECT_RPC,
        build_delete_project_payload(project_id),
        source_path="/",
        project_id=project_id,
    )
    return parse_delete_project_response(raw)


async def delete_remote_project(
    profile_dir: Path,
    project_id: str,
    *,
    settings: Settings | None = None,
) -> bool:
    """Permanently delete ``project_id`` on ``flow.google.com`` via ``QI2zvc`` (0 credits)."""

    async def _direct(client: httpx.AsyncClient, headers: dict[str, str]) -> bool:
        raw = await _direct_session_rpc(
            client,
            profile_dir,
            headers,
            DELETE_PROJECT_RPC,
            build_delete_project_payload(project_id),
            source_path="/",
            project_id=project_id,
        )
        return parse_delete_project_response(raw)

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=_direct,
        page_fn=lambda page: page_delete_project(page, project_id),
        op_name="delete",
    )


__all__ = [
    "DELETE_PROJECT_RPC",
    "GET_PROJECT_RPC",
    "LIST_PROJECTS_RPC",
    "PROJECT_READ_RPC",
    "RemoteProjectDetail",
    "RemoteProjectSummary",
    "RemoteProjectsPage",
    "build_delete_project_payload",
    "build_get_project_payload",
    "build_list_projects_payload",
    "build_project_read_payload",
    "delete_remote_project",
    "list_remote_projects",
    "page_delete_project",
    "page_list_projects",
    "page_show_project",
    "parse_delete_project_response",
    "parse_get_project_response",
    "parse_list_projects_response",
    "parse_project_detail",
    "show_remote_project",
]
