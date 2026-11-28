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
from gflow_cli.api.transports import migrated_instructions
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

log = structlog.get_logger(__name__)

_ORIGIN = "https://flow.google.com"
_BATCHEXECUTE = f"{_ORIGIN}/_/AiSandboxAngularFrontend/data/batchexecute"
_CONNECT_TIMEOUT_S = 5.0
_RPC_TIMEOUT_S = 30.0
_COOKIE_READ_TIMEOUT_S = 5.0
_MAX_PAGES = 50
_DEFAULT_PAGE_SIZE = 50
_GRPC_NOT_FOUND = 5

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


def _as_list(node: object) -> list[Any] | None:
    return cast("list[Any]", node) if isinstance(node, list) else None


def _as_str(node: object) -> str | None:
    return node if isinstance(node, str) and node else None


def _parse_proto_timestamp(node: object) -> str | None:
    parts = _as_list(node)
    if not parts:
        return None
    secs = parts[0]
    if isinstance(secs, bool) or not isinstance(secs, int | float):
        return None
    return datetime.fromtimestamp(int(secs), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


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
    project_id: str | None = None,
) -> FlowApiError:
    if code == _GRPC_NOT_FOUND:
        target = f" {project_id!r}" if project_id else ""
        return FlowApiError(
            f"Project{target} not found on flow.google.com (rpc={rpcid}, code={code})",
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
    project_id: str | None = None,
    direct: bool = False,
) -> Any:
    frames = [p for r, p in parse_frames(text) if r == rpcid]
    if frames:
        return frames[0]
    errors = rpc_errors(text)
    codes = [e.code for e in errors if e.code is not None]
    if codes:
        raise _rpc_rejection_error(rpcid, codes[0], http_status=http_status, project_id=project_id)
    if direct:
        raise WireReadUnavailable(WireFallbackReason.UNPARSEABLE)
    raise _rpc_rejection_error(rpcid, None, http_status=http_status, project_id=project_id)


async def _direct_headers_and_client(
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
            rpcid, resp.text, http_status=resp.status_code, project_id=project_id, direct=True
        )
    except WireReadUnavailable:
        flow_wire.forget_tokens(profile_dir)
        raise


async def _page_tokens(page: Page, source_path: str) -> tuple[str, str | None, str | None]:
    target = f"{_ORIGIN}{source_path}"
    cur = getattr(page, "url", "") or ""
    if not cur.startswith(_ORIGIN):
        await page.goto(target, wait_until="domcontentloaded", timeout=45_000)
        await raise_if_known_landing(page, requested=target, at="lumen.projects")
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
    source_path: str = "/",
    project_id: str | None = None,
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
    return _decode_rpc_body(rpcid, text, http_status=status, project_id=project_id, direct=False)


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
        headers = await _direct_headers_and_client(profile_dir, settings=settings)
        async with httpx.AsyncClient(
            follow_redirects=False,
            trust_env=False,
            timeout=httpx.Timeout(_RPC_TIMEOUT_S, connect=_CONNECT_TIMEOUT_S),
            cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])),
        ) as http_client:
            return await direct_fn(http_client, headers)
    except WireReadUnavailable as exc:
        log.info("lumen.projects.wire_fallback", op=op_name, reason=exc.reason.value)

    async with FlowApiClient(profile_dir=profile_dir, settings=settings) as client:
        page = await client._checkout_page()  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
        try:
            return await page_fn(page)
        finally:
            client._checkin_page(page)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]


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
        except (FlowApiError, WireReadUnavailable) as exc:
            log.info("lumen.projects.ngnc2_unavailable", project_id=project_id, error=str(exc))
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
