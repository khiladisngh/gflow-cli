# pyright: reportPrivateUsage=false
"""Remote SceneBuilder / Timeline CRUD & Export on flow.google.com (Slice 3.3).

# This is made by Lumen.

Direct HTTP first (via cookie-jar + WIZ shell tokens from :mod:`gflow_cli.api.flow_wire`)
with transparent Playwright ``EVAL_FETCH_JS`` fallback and active ``FlowApiClient`` reuse.

All SceneBuilder timeline operations (list, show, create, rename, aspect, favorite,
add/insert clips, split clip, trim, reorder, remove clip, trash/archive, permanent delete,
and 720p/native server-side concatenation export via ``GjQLTd`` + ``IxdSwd``) spend
**0 credits** and require no reCAPTCHA.
"""

# This is made by Lumen.
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, replace
from http.cookiejar import CookieJar, DefaultCookiePolicy
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast

import httpx
import structlog

from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.credit_cap import enforce_credit_cap
from gflow_cli.api.flow_wire import WireReadUnavailable
from gflow_cli.api.transports import (
    lumen_collections,
    lumen_image_edit,
    lumen_media,
    lumen_quotas,
)
from gflow_cli.api.transports._lumen_scene_wire import (
    ADD_WORKFLOWS_TO_SCENE_RPC,
    BATCH_DELETE_RPC,
    CONCAT_POLL_RPC,
    CONCAT_STATUS_ACTIVE,
    CONCAT_STATUS_FAILED,
    CONCAT_STATUS_SUCCESS,
    CONCAT_SUBMIT_RPC,
    COPY_SCENE_RPC,
    CREATE_SCENE_RPC,
    GET_MEDIA_RPC,
    GET_SCENE_WORKFLOWS_RPC,
    JUMP_TO_UNSUPPORTED_NOTE,
    PROJECT_READ_RPC,
    SCENE_EXPORT_RESOLUTION_NOTE,
    SLOT_MEDIA,
    SLOT_SCENE_WORKFLOWS,
    SLOT_WORKFLOWS,
    UPDATE_SCENE_RPC,
    UPDATE_SCENE_WORKFLOWS_RPC,
    UPSAMPLE_VIDEO_RPC,
    ExportMethod,
    ExportResolution,
    RemoteScene,
    RemoteSceneClip,
    SceneDeleteResult,
    SceneExportPlan,
    SceneExportResult,
    apply_clip_removals,
    apply_clip_reorder,
    apply_clip_trims,
    build_add_workflows_payload,
    build_concat_poll_payload,
    build_concat_submit_payload,
    build_copy_scene_payload,
    build_create_scene_payload,
    build_delete_scenes_payload,
    build_get_scene_workflows_payload,
    build_update_scene_archived_payload,
    build_update_scene_aspect_payload,
    build_update_scene_favorite_payload,
    build_update_scene_title_payload,
    build_update_scene_workflows_payload,
    decode_concat_mp4,
    parse_add_workflows_response,
    parse_concat_poll_response,
    parse_concat_submit_response,
    parse_create_scene_response,
    parse_delete_scene_response,
    parse_get_scene_workflows_response,
    parse_project_scenes,
    parse_scene_workflow_row,
    parse_update_scene_response,
    parse_update_scene_workflows_response,
    resolve_clip_selector,
    resolve_scene_ref,
)
from gflow_cli.api.transports._ui_common import _is_allowed_download_host
from gflow_cli.api.video import is_media_uuid
from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import (
    ConfigurationError,
    FlowApiError,
    MediaDownloadError,
    SceneConcatError,
    TransportTimeoutError,
    WireFormatError,
)
from gflow_cli.paths import validate_job_id
from gflow_cli.storage import write_asset_async

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from playwright.async_api import Page

    _RpcCaller = Callable[[str, list[Any], str, str | None], Awaitable[Any]]

log = structlog.get_logger(__name__)

_CONNECT_TIMEOUT_S = 5.0
_RPC_TIMEOUT_S = 60.0
_DOWNLOAD_TIMEOUT_S = 180.0
_GRPC_NOT_FOUND = 5
_T = TypeVar("_T")


# ---------------------------------------------------------------------------
# Transport plumbing (direct HTTP -> Playwright fallback + active-client reuse)
# ---------------------------------------------------------------------------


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
    return await lumen_collections._direct_rpc(
        client,
        profile_dir,
        headers,
        rpcid,
        payload_obj,
        source_path=source_path,
        target_label=target_label,
    )


async def _page_rpc(
    page: Page,
    rpcid: str,
    payload_obj: list[Any],
    *,
    source_path: str,
    target_label: str | None = None,
) -> Any:
    return await lumen_collections._page_rpc(
        page,
        rpcid,
        payload_obj,
        source_path=source_path,
        target_label=target_label,
    )


async def _run_with_fallback(
    profile_dir: Path,
    *,
    settings: Settings | None,
    active_client: FlowApiClient | None,
    direct_fn: Callable[[httpx.AsyncClient, dict[str, str]], Awaitable[_T]],
    page_fn: Callable[[Page], Awaitable[_T]],
    op_name: str,
    timeout_s: float = _RPC_TIMEOUT_S,
) -> _T:
    if active_client is not None:
        return await lumen_image_edit._run_with_client_or_fallback(
            profile_dir,
            active_client=active_client,
            settings=settings,
            direct_fn=direct_fn,
            page_fn=page_fn,
            op_name=f"scene.{op_name}",
            timeout_s=timeout_s,
        )
    try:
        headers = await lumen_collections._direct_headers(profile_dir, settings=settings)
        async with httpx.AsyncClient(
            follow_redirects=False,
            trust_env=False,
            timeout=httpx.Timeout(timeout_s, connect=_CONNECT_TIMEOUT_S),
            cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])),
        ) as http_client:
            return await direct_fn(http_client, headers)
    except WireReadUnavailable as exc:
        log.info("lumen.scenes.wire_fallback", op=op_name, reason=exc.reason.value)

    async with FlowApiClient(profile_dir=profile_dir, settings=settings) as client:
        page = await client._checkout_page()  # noqa: SLF001
        try:
            return await page_fn(page)
        finally:
            client._checkin_page(page)  # noqa: SLF001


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
# Video clip resolution (accepts media UUID or workflow UUID; Zzl0ze + as29s)
# ---------------------------------------------------------------------------


def _index_project_videos(
    project_id: str, zzl0ze_payload: object
) -> tuple[dict[str, tuple[str, str]], dict[str, tuple[str, str]]]:
    """Return ``(by_media, by_workflow)`` maps of ``id -> (workflow_id, media_type)``."""
    items = lumen_media.parse_project_media(project_id, zzl0ze_payload)
    by_media: dict[str, tuple[str, str]] = {}
    by_wf: dict[str, tuple[str, str]] = {}
    for item in items:
        by_media[item.media_id] = (item.workflow_id, item.media_type)
        if item.workflow_id not in by_wf or item.is_primary:
            by_wf[item.workflow_id] = (item.workflow_id, item.media_type)
    if isinstance(zzl0ze_payload, list):
        _index_scene_and_raw_workflows(
            cast("list[Any]", zzl0ze_payload), project_id, by_media, by_wf
        )
    return by_media, by_wf


def _index_scene_workflows_slot(
    top: list[Any],
    project_id: str,
    by_media: dict[str, tuple[str, str]],
    by_wf: dict[str, tuple[str, str]],
) -> None:
    if len(top) <= SLOT_SCENE_WORKFLOWS or not isinstance(top[SLOT_SCENE_WORKFLOWS], list):
        return
    for raw_sw in cast("list[Any]", top[SLOT_SCENE_WORKFLOWS]):
        if not isinstance(raw_sw, list) or not raw_sw or not isinstance(raw_sw[0], list):
            continue
        clip = parse_scene_workflow_row(cast("list[Any]", raw_sw), fallback_project_id=project_id)
        by_wf.setdefault(clip.workflow_id, (clip.workflow_id, "video"))
        if clip.media_id:
            by_media.setdefault(clip.media_id, (clip.workflow_id, "video"))


def _index_raw_workflows_slot(
    top: list[Any],
    by_wf: dict[str, tuple[str, str]],
) -> None:
    if len(top) <= SLOT_WORKFLOWS or not isinstance(top[SLOT_WORKFLOWS], list):
        return
    raw_media_node: object = top[SLOT_MEDIA] if len(top) > SLOT_MEDIA else []
    media_rows: list[Any] = (
        cast("list[Any]", raw_media_node) if isinstance(raw_media_node, list) else []
    )
    known_media_types: dict[str, str] = {}
    for item in media_rows:
        if isinstance(item, list):
            row = cast("list[Any]", item)
            if len(row) >= 3 and isinstance(row[2], str):
                known_media_types[row[2]] = lumen_media._media_kind(row)
    for raw_wf in cast("list[Any]", top[SLOT_WORKFLOWS]):
        if isinstance(raw_wf, list) and raw_wf and isinstance(raw_wf[0], str):
            wf_id = raw_wf[0]
            by_wf.setdefault(wf_id, (wf_id, known_media_types.get(wf_id, "video")))


def _index_scene_and_raw_workflows(
    top: list[Any],
    project_id: str,
    by_media: dict[str, tuple[str, str]],
    by_wf: dict[str, tuple[str, str]],
) -> None:
    _index_scene_workflows_slot(top, project_id, by_media, by_wf)
    _index_raw_workflows_slot(top, by_wf)


async def _resolve_video_workflow_id(
    caller: _RpcCaller,
    clip_id: str,
    project_id: str,
    by_media: dict[str, tuple[str, str]],
    by_wf: dict[str, tuple[str, str]],
) -> str:
    """Resolve one media or workflow UUID in *project_id* to its video workflow UUID."""
    clean = clip_id.strip()
    hit = by_media.get(clean) or by_wf.get(clean)
    if hit is not None:
        wf_id, media_type = hit
        if media_type != "video":
            msg = f"Clip {clean!r} is a {media_type}, expected a video."
            raise ConfigurationError(msg)
        return wf_id
    raw_media = await _try_get_media(caller, clean, project_id)
    if raw_media is not None:
        parsed = lumen_media.parse_get_media_response(raw_media)
        if parsed.project_id != project_id:
            raise FlowApiError(
                f"Clip {clean!r} does not belong to project {project_id!r}",
                status=404,
                code=_GRPC_NOT_FOUND,
                route=f"batchexecute:{GET_MEDIA_RPC}",
                charged="no",
            )
        if parsed.media_type != "video":
            msg = f"Clip {clean!r} is a {parsed.media_type}, expected a video."
            raise ConfigurationError(msg)
        return parsed.workflow_id
    raise FlowApiError(
        f"Video clip {clean!r} not found in project {project_id!r} on flow.google.com",
        status=404,
        code=_GRPC_NOT_FOUND,
        route=f"batchexecute:{PROJECT_READ_RPC}",
        charged="no",
    )


async def _try_get_media(caller: _RpcCaller, media_id: str, project_id: str) -> Any:
    try:
        return await caller(
            GET_MEDIA_RPC,
            lumen_media.build_get_media_payload(media_id),
            f"/project/{project_id}",
            f"Clip {media_id!r}",
        )
    except FlowApiError as exc:
        if exc.code != _GRPC_NOT_FOUND:
            raise
        return None


async def _resolve_clip_workflow_ids(
    caller: _RpcCaller, clip_ids: Sequence[str], project_id: str, zzl0ze_payload: object
) -> list[str]:
    by_media, by_wf = _index_project_videos(project_id, zzl0ze_payload)
    resolved: list[str] = []
    for raw_id in clip_ids:
        resolved.append(
            await _resolve_video_workflow_id(caller, raw_id, project_id, by_media, by_wf)
        )
    return resolved


# ---------------------------------------------------------------------------
# Authoritative scene read helper (Zzl0ze metadata + uwAyfb clips)
# ---------------------------------------------------------------------------


async def _load_scene_authoritative(
    caller: _RpcCaller,
    scene_ref: str,
    project_id: str,
    *,
    include_archived: bool = True,
) -> tuple[RemoteScene, Any]:
    """Read scene metadata from ``Zzl0ze`` and authoritative clips from ``uwAyfb``."""
    source_path = f"/project/{project_id}"
    zzl = await caller(
        PROJECT_READ_RPC,
        lumen_media.build_project_read_payload(project_id),
        source_path,
        f"Project {project_id!r}",
    )
    scenes = parse_project_scenes(project_id, zzl, include_archived=include_archived)
    try:
        scene = resolve_scene_ref(scenes, scene_ref, project_id=project_id)
    except FlowApiError as exc:
        if exc.code != _GRPC_NOT_FOUND or not is_media_uuid(scene_ref.strip()):
            raise
        # Handle Zzl0ze 5-9s eventual-consistency lag right after scene creation.
        sid = scene_ref.strip()
        raw_uw = await caller(
            GET_SCENE_WORKFLOWS_RPC,
            build_get_scene_workflows_payload(sid, project_id),
            f"{source_path}/scene/{sid}",
            f"Scene {sid!r}",
        )
        uw_clips = parse_get_scene_workflows_response(raw_uw, scene_id=sid, project_id=project_id)
        if not uw_clips:
            raise
        return RemoteScene(
            scene_id=sid, project_id=project_id, title="Untitled scene", clips=uw_clips
        ), zzl

    raw_uw = await caller(
        GET_SCENE_WORKFLOWS_RPC,
        build_get_scene_workflows_payload(scene.scene_id, project_id),
        f"{source_path}/scene/{scene.scene_id}",
        f"Scene {scene.scene_id!r}",
    )
    uw_clips = parse_get_scene_workflows_response(
        raw_uw, scene_id=scene.scene_id, project_id=project_id
    )
    return replace(scene, clips=uw_clips), zzl


# ---------------------------------------------------------------------------
# Public SceneBuilder CRUD operations (0 credits)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _resolve_collection_id_from_zzl(
    project_id: str, collection_ref: str, zzl0ze_payload: object
) -> str:
    cols = lumen_collections.parse_project_collections(project_id, zzl0ze_payload)
    return lumen_collections.resolve_collection_ref(
        cols, collection_ref, project_id=project_id
    ).collection_id


# This is made by Lumen.
async def list_remote_scenes(
    profile_dir: Path,
    project_id: str,
    *,
    include_archived: bool = False,
    collection_ref: str | None = None,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> list[RemoteScene]:
    """List all scenes in ``project_id`` from ``Zzl0ze`` ``slot[4]`` + ``slot[6]`` (0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> list[RemoteScene]:
        raw = await caller(
            PROJECT_READ_RPC,
            lumen_media.build_project_read_payload(project_id),
            source_path,
            f"Project {project_id!r}",
        )
        scenes = parse_project_scenes(project_id, raw, include_archived=include_archived)
        if collection_ref is not None:
            target_cid = _resolve_collection_id_from_zzl(project_id, collection_ref, raw)
            scenes = [sc for sc in scenes if sc.parent_collection_id == target_cid]
        return scenes

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        active_client=active_client,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="list",
    )


# This is made by Lumen.
async def show_remote_scene(
    profile_dir: Path,
    scene_ref: str,
    project_id: str,
    *,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> RemoteScene:
    """Show one scene's metadata and authoritative timeline clips (``Zzl0ze`` + ``uwAyfb``)."""

    async def _exec(caller: _RpcCaller) -> RemoteScene:
        scene, _ = await _load_scene_authoritative(
            caller, scene_ref, project_id, include_archived=True
        )
        return scene

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        active_client=active_client,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="show",
    )


# This is made by Lumen.
async def create_remote_scene(
    profile_dir: Path,
    project_id: str,
    *,
    clip_ids: Sequence[str] = (),
    initial_trims: Sequence[tuple[float | None, float | None]] = (),
    title: str | None = None,
    aspect_ratio: str | None = None,
    collection_id: str | None = None,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> RemoteScene:
    """Create a scene via ``rqZuUc`` (empty or with clips + optional trims; 0 credits)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> RemoteScene:
        wf_ids: list[str] = []
        resolved_col_id: str | None = None
        zzl: Any = None
        # This is made by Lumen.
        if clip_ids or collection_id is not None:
            zzl = await caller(
                PROJECT_READ_RPC,
                lumen_media.build_project_read_payload(project_id),
                source_path,
                f"Project {project_id!r}",
            )
        if clip_ids:
            wf_ids = await _resolve_clip_workflow_ids(caller, clip_ids, project_id, zzl)
        if collection_id is not None:
            resolved_col_id = _resolve_collection_id_from_zzl(project_id, collection_id, zzl)
        payload = build_create_scene_payload(
            project_id,
            workflow_ids=wf_ids,
            title=title,
            aspect_ratio=aspect_ratio,
            collection_id=resolved_col_id,
        )
        raw_created = await caller(
            CREATE_SCENE_RPC, payload, source_path, f"Project {project_id!r}"
        )
        created = parse_create_scene_response(raw_created, project_id=project_id)
        if not wf_ids:
            return created
        return await _finalize_created_clips(
            caller, created, project_id=project_id, initial_trims=initial_trims
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        active_client=active_client,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="create",
    )


async def _finalize_created_clips(
    caller: _RpcCaller,
    created: RemoteScene,
    *,
    project_id: str,
    initial_trims: Sequence[tuple[float | None, float | None]],
) -> RemoteScene:
    scene_path = f"/project/{project_id}/scene/{created.scene_id}"
    raw_uw = await caller(
        GET_SCENE_WORKFLOWS_RPC,
        build_get_scene_workflows_payload(created.scene_id, project_id),
        scene_path,
        f"Scene {created.scene_id!r}",
    )
    clips = parse_get_scene_workflows_response(
        raw_uw, scene_id=created.scene_id, project_id=project_id
    )
    trim_specs = [
        (
            str(idx),
            st if st is not None else 0.0,
            en if en is not None else clips[idx].total_duration,
        )
        for idx, (st, en) in enumerate(initial_trims)
        if idx < len(clips) and (st is not None or en is not None)
    ]
    if trim_specs:
        trimmed = apply_clip_trims(clips, trim_specs)
        raw_gm = await caller(
            UPDATE_SCENE_WORKFLOWS_RPC,
            build_update_scene_workflows_payload(project_id, created.scene_id, trimmed),
            scene_path,
            f"Scene {created.scene_id!r}",
        )
        clips = parse_update_scene_workflows_response(
            raw_gm, scene_id=created.scene_id, project_id=project_id
        )
    return replace(created, clips=clips)


# This is made by Lumen.
@dataclass(frozen=True)
class SceneEditRequest:
    """Bundled 0-credit timeline & metadata edit instructions for :func:`edit_remote_scene`."""

    title: str | None = None
    aspect_ratio: str | None = None
    favorite: bool | None = None
    add_clips: tuple[str, ...] = ()
    insert_at: int | None = None
    rm_clips: tuple[str, ...] = ()
    reorder: tuple[str, ...] | None = None
    trims: tuple[tuple[str, float, float], ...] = ()
    split_spec: tuple[str, float] | None = None
    # This is made by Lumen.
    collection_ref: str | None = None
    remove_from_collection: bool = False

    def has_changes(self) -> bool:
        """True when at least one mutation field is set."""
        return bool(
            self.title is not None
            or self.aspect_ratio is not None
            or self.favorite is not None
            or self.add_clips
            or self.rm_clips
            or self.reorder is not None
            or self.trims
            or self.split_spec is not None
            or self.collection_ref is not None
            or self.remove_from_collection
        )


# This is made by Lumen.
async def edit_remote_scene(
    profile_dir: Path,
    scene_ref: str,
    project_id: str,
    edit: SceneEditRequest,
    *,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> RemoteScene:
    """Apply metadata and timeline clip mutations on ``flow.google.com`` (0 credits)."""
    if not edit.has_changes():
        msg = "No scene edit options provided."
        raise ConfigurationError(msg)
    if edit.collection_ref is not None and edit.remove_from_collection:
        msg = "Pass either --collection or --remove-from-collection, not both."
        raise ConfigurationError(msg)

    async def _exec(caller: _RpcCaller) -> RemoteScene:
        scene, zzl = await _load_scene_for_edit(caller, scene_ref, project_id)
        scene = await _apply_metadata_edits(caller, scene, project_id, edit)
        scene = await _apply_collection_edit(caller, scene, project_id, edit, zzl)
        scene = await _apply_add_clips(caller, scene, project_id, edit, zzl)
        scene = await _apply_split_clip(caller, scene, project_id, edit.split_spec)
        return await _apply_timeline_clip_edits(caller, scene, project_id, edit)

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        active_client=active_client,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="edit",
    )


async def _load_scene_for_edit(
    caller: _RpcCaller, scene_ref: str, project_id: str
) -> tuple[RemoteScene, Any]:
    try:
        return await _load_scene_authoritative(caller, scene_ref, project_id, include_archived=True)
    except FlowApiError as exc:
        # Allow editing a brand-new empty scene within Zzl0ze's 5-9s lag window by UUID.
        if exc.code != _GRPC_NOT_FOUND or not is_media_uuid(scene_ref.strip()):
            raise
        sid = scene_ref.strip()
        zzl = await caller(
            PROJECT_READ_RPC,
            lumen_media.build_project_read_payload(project_id),
            f"/project/{project_id}",
            f"Project {project_id!r}",
        )
        return RemoteScene(scene_id=sid, project_id=project_id, title="Untitled scene"), zzl


async def _apply_metadata_edits(
    caller: _RpcCaller, scene: RemoteScene, project_id: str, edit: SceneEditRequest
) -> RemoteScene:
    src = f"/project/{project_id}"
    current = scene
    if edit.title is not None:
        raw = await caller(
            UPDATE_SCENE_RPC,
            build_update_scene_title_payload(project_id, current.scene_id, edit.title),
            src,
            f"Scene {current.scene_id!r}",
        )
        patched = parse_update_scene_response(
            raw, expected_scene_id=current.scene_id, project_id=project_id
        )
        current = replace(patched, clips=current.clips)
    if edit.aspect_ratio is not None:
        raw = await caller(
            UPDATE_SCENE_RPC,
            build_update_scene_aspect_payload(project_id, current.scene_id, edit.aspect_ratio),
            src,
            f"Scene {current.scene_id!r}",
        )
        patched = parse_update_scene_response(
            raw, expected_scene_id=current.scene_id, project_id=project_id
        )
        current = replace(patched, clips=current.clips)
    if edit.favorite is not None:
        raw = await caller(
            UPDATE_SCENE_RPC,
            build_update_scene_favorite_payload(
                project_id, current.scene_id, favorited=edit.favorite
            ),
            src,
            f"Scene {current.scene_id!r}",
        )
        patched = parse_update_scene_response(
            raw, expected_scene_id=current.scene_id, project_id=project_id
        )
        current = replace(patched, clips=current.clips)
    return current


# This is made by Lumen.
async def _apply_collection_edit(
    caller: _RpcCaller,
    scene: RemoteScene,
    project_id: str,
    edit: SceneEditRequest,
    zzl: Any,
) -> RemoteScene:
    if edit.collection_ref is None and not edit.remove_from_collection:
        return scene
    target_cid: str | None = (
        None
        if edit.remove_from_collection
        else _resolve_collection_id_from_zzl(project_id, edit.collection_ref or "", zzl)
    )
    raw = await caller(
        lumen_collections.MOVE_COLLECTION_ITEMS_RPC,
        lumen_collections.build_move_items_payload(
            project_id, target_cid, scene_ids=[scene.scene_id]
        ),
        f"/project/{project_id}",
        f"Scene {scene.scene_id!r}",
    )
    lumen_collections.parse_move_items_response(raw, expected_collection_id=target_cid)
    return replace(scene, parent_collection_id=target_cid)


async def _apply_add_clips(
    caller: _RpcCaller,
    scene: RemoteScene,
    project_id: str,
    edit: SceneEditRequest,
    zzl: Any,
) -> RemoteScene:
    if not edit.add_clips:
        return scene
    if edit.insert_at is not None and (edit.insert_at < 0 or edit.insert_at > len(scene.clips)):
        msg = (
            f"--at {edit.insert_at} out of range for scene with {len(scene.clips)} clip(s) "
            f"(valid: 0..{len(scene.clips)})."
        )
        raise ConfigurationError(msg)
    wf_ids = await _resolve_clip_workflow_ids(caller, edit.add_clips, project_id, zzl)
    scene_path = f"/project/{project_id}/scene/{scene.scene_id}"
    payload = build_add_workflows_payload(
        project_id, scene.scene_id, wf_ids, position=edit.insert_at
    )
    raw_add = await caller(
        ADD_WORKFLOWS_TO_SCENE_RPC, payload, scene_path, f"Scene {scene.scene_id!r}"
    )
    parse_add_workflows_response(raw_add, scene_id=scene.scene_id, project_id=project_id)
    raw_uw = await caller(
        GET_SCENE_WORKFLOWS_RPC,
        build_get_scene_workflows_payload(scene.scene_id, project_id),
        scene_path,
        f"Scene {scene.scene_id!r}",
    )
    clips = parse_get_scene_workflows_response(
        raw_uw, scene_id=scene.scene_id, project_id=project_id
    )
    return replace(scene, clips=clips)


async def _apply_split_clip(
    caller: _RpcCaller,
    scene: RemoteScene,
    project_id: str,
    split_spec: tuple[str, float] | None,
) -> RemoteScene:
    if split_spec is None:
        return scene
    selector, split_ts = split_spec
    idx = resolve_clip_selector(scene.clips, selector)
    target = scene.clips[idx]
    if not (target.start_time + 0.05 < split_ts < target.end_time - 0.05):
        msg = (
            f"Split timestamp {split_ts:g}s must lie strictly inside clip [{idx}] "
            f"({target.start_time:g}s..{target.end_time:g}s)."
        )
        raise ConfigurationError(msg)
    scene_path = f"/project/{project_id}/scene/{scene.scene_id}"
    raw_add = await caller(
        ADD_WORKFLOWS_TO_SCENE_RPC,
        build_add_workflows_payload(
            project_id,
            scene.scene_id,
            [target.workflow_id],
            position=idx + 1,
            start_time=split_ts,
            end_time=target.end_time,
        ),
        scene_path,
        f"Scene {scene.scene_id!r}",
    )
    parse_add_workflows_response(raw_add, scene_id=scene.scene_id, project_id=project_id)
    raw_uw = await caller(
        GET_SCENE_WORKFLOWS_RPC,
        build_get_scene_workflows_payload(scene.scene_id, project_id),
        scene_path,
        f"Scene {scene.scene_id!r}",
    )
    clips = list(
        parse_get_scene_workflows_response(raw_uw, scene_id=scene.scene_id, project_id=project_id)
    )
    clips[idx] = replace(clips[idx], end_time=split_ts)
    raw_gm = await caller(
        UPDATE_SCENE_WORKFLOWS_RPC,
        build_update_scene_workflows_payload(project_id, scene.scene_id, clips),
        scene_path,
        f"Scene {scene.scene_id!r}",
    )
    updated = parse_update_scene_workflows_response(
        raw_gm, scene_id=scene.scene_id, project_id=project_id
    )
    return replace(scene, clips=updated)


async def _apply_timeline_clip_edits(
    caller: _RpcCaller, scene: RemoteScene, project_id: str, edit: SceneEditRequest
) -> RemoteScene:
    if not (edit.rm_clips or edit.reorder is not None or edit.trims):
        return scene
    clips = list(scene.clips)
    if edit.rm_clips:
        clips = apply_clip_removals(clips, edit.rm_clips)
    if edit.reorder is not None:
        clips = apply_clip_reorder(clips, edit.reorder)
    if edit.trims:
        clips = apply_clip_trims(clips, edit.trims)
    scene_path = f"/project/{project_id}/scene/{scene.scene_id}"
    raw_gm = await caller(
        UPDATE_SCENE_WORKFLOWS_RPC,
        build_update_scene_workflows_payload(project_id, scene.scene_id, clips),
        scene_path,
        f"Scene {scene.scene_id!r}",
    )
    updated = parse_update_scene_workflows_response(
        raw_gm, scene_id=scene.scene_id, project_id=project_id
    )
    return replace(scene, clips=updated)


# This is made by Lumen.
async def copy_remote_scene(
    profile_dir: Path,
    scene_ref: str,
    project_id: str,
    *,
    target_project_id: str | None = None,
    target_collection_ref: str | None = None,
    new_title: str | None = None,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> RemoteScene:
    """Duplicate a scene via ``OSd63c`` (0 credits), optionally into a collection / new title."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> RemoteScene:
        existing, zzl = await _load_scene_authoritative(
            caller, scene_ref, project_id, include_archived=True
        )
        dest_pid = target_project_id or project_id
        target_cid: str | None = None
        if target_collection_ref is not None:
            dest_zzl = zzl
            if dest_pid != project_id:
                dest_zzl = await caller(
                    PROJECT_READ_RPC,
                    lumen_media.build_project_read_payload(dest_pid),
                    f"/project/{dest_pid}",
                    f"Project {dest_pid!r}",
                )
            target_cid = _resolve_collection_id_from_zzl(dest_pid, target_collection_ref, dest_zzl)
        raw = await caller(
            COPY_SCENE_RPC,
            build_copy_scene_payload(
                project_id,
                existing.scene_id,
                target_project_id=dest_pid,
                target_collection_id=target_cid,
            ),
            source_path,
            f"Scene {existing.scene_id!r}",
        )
        copied = parse_create_scene_response(raw, project_id=dest_pid)
        if new_title is not None:
            raw_rename = await caller(
                UPDATE_SCENE_RPC,
                build_update_scene_title_payload(dest_pid, copied.scene_id, new_title),
                f"/project/{dest_pid}",
                f"Scene {copied.scene_id!r}",
            )
            renamed = parse_update_scene_response(
                raw_rename, expected_scene_id=copied.scene_id, project_id=dest_pid
            )
            copied = replace(copied, title=renamed.title, updated_at=renamed.updated_at)
        raw_uw = await caller(
            GET_SCENE_WORKFLOWS_RPC,
            build_get_scene_workflows_payload(copied.scene_id, dest_pid),
            f"/project/{dest_pid}/scene/{copied.scene_id}",
            f"Scene {copied.scene_id!r}",
        )
        clips = parse_get_scene_workflows_response(
            raw_uw, scene_id=copied.scene_id, project_id=dest_pid
        )
        return replace(
            copied, clips=clips, parent_collection_id=copied.parent_collection_id or target_cid
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        active_client=active_client,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="copy",
    )


# This is made by Lumen.
async def delete_remote_scene(
    profile_dir: Path,
    scene_ref: str,
    project_id: str,
    *,
    archive: bool = False,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> SceneDeleteResult:
    """Delete a scene permanently via ``cz8Z4b`` (or soft-trash via ``BpMsoe`` with *archive*)."""
    source_path = f"/project/{project_id}"

    async def _exec(caller: _RpcCaller) -> SceneDeleteResult:
        scene = await _resolve_scene_for_delete(caller, scene_ref, project_id)
        if archive:
            raw = await caller(
                UPDATE_SCENE_RPC,
                build_update_scene_archived_payload(project_id, scene.scene_id, archived=True),
                source_path,
                f"Scene {scene.scene_id!r}",
            )
            updated = parse_update_scene_response(
                raw, expected_scene_id=scene.scene_id, project_id=project_id
            )
            return SceneDeleteResult(
                scene_id=updated.scene_id,
                project_id=project_id,
                title=updated.title,
                deleted=False,
                permanent=False,
                archived=True,
            )
        raw_del = await caller(
            BATCH_DELETE_RPC,
            build_delete_scenes_payload(project_id, [scene.scene_id]),
            source_path,
            f"Scene {scene.scene_id!r}",
        )
        parse_delete_scene_response(raw_del)
        return SceneDeleteResult(
            scene_id=scene.scene_id,
            project_id=project_id,
            title=scene.title,
            deleted=True,
            permanent=True,
            archived=False,
        )

    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        active_client=active_client,
        direct_fn=lambda c, h: _exec(_make_direct_caller(c, profile_dir, h)),
        page_fn=lambda p: _exec(_make_page_caller(p)),
        op_name="rm",
    )


async def _resolve_scene_for_delete(
    caller: _RpcCaller, scene_ref: str, project_id: str
) -> RemoteScene:
    source_path = f"/project/{project_id}"
    zzl = await caller(
        PROJECT_READ_RPC,
        lumen_media.build_project_read_payload(project_id),
        source_path,
        f"Project {project_id!r}",
    )
    scenes = parse_project_scenes(project_id, zzl, include_archived=True)
    try:
        return resolve_scene_ref(scenes, scene_ref, project_id=project_id)
    except FlowApiError as exc:
        if exc.code != _GRPC_NOT_FOUND or not is_media_uuid(scene_ref.strip()):
            raise
        # Verify via BpMsoe archive-status check if freshly created during Zzl0ze lag window.
        sid = scene_ref.strip()
        raw_uw = await caller(
            GET_SCENE_WORKFLOWS_RPC,
            build_get_scene_workflows_payload(sid, project_id),
            f"{source_path}/scene/{sid}",
            f"Scene {sid!r}",
        )
        clips = parse_get_scene_workflows_response(raw_uw, scene_id=sid, project_id=project_id)
        if clips:
            return RemoteScene(scene_id=sid, project_id=project_id, title="Untitled scene")
        raise


# ---------------------------------------------------------------------------
# Scene Export / Server-Side Concatenation (GjQLTd + IxdSwd; 0 credits for 720p)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def resolve_scene_export_path(
    *,
    scene_id: str,
    out_file: Path | None,
    out_dir: Path | None,
    output_dir: Path,
) -> Path:
    """Resolve destination ``.mp4`` path for ``gflow scene export``."""
    safe_id = validate_job_id(scene_id)
    if out_file is not None:
        target = out_file.expanduser()
        return target if target.suffix.lower() == ".mp4" else target.with_suffix(".mp4")
    if out_dir is not None:
        return out_dir.expanduser() / f"{safe_id}.mp4"
    return output_dir.expanduser() / "scenes" / f"{safe_id}.mp4"


def _extract_tier_cost(model: list[Any], service_tier: int) -> tuple[bool, int | None]:
    costs_node = model[4] if len(model) > 4 else None
    if not isinstance(costs_node, list):
        return False, None
    for row_node in cast("list[Any]", costs_node):
        if not isinstance(row_node, list):
            continue
        row = cast("list[Any]", row_node)
        if len(row) < 2 or row[0] != service_tier:
            continue
        spec: list[Any] = cast("list[Any]", row[1]) if isinstance(row[1], list) else []
        first: list[Any] | None = (
            cast("list[Any]", spec[0]) if spec and isinstance(spec[0], list) else None
        )
        if first is not None and len(first) >= 2 and isinstance(first[1], int):
            return True, first[1]
        if len(spec) >= 2 and spec[1] is not None:
            return True, None
        return True, 0
    return False, None


def _quote_upsample_credits(
    catalog_raw: object, *, resolution: ExportResolution, service_tier: int
) -> tuple[str, int | None]:
    target_key = "veo_3_1_upsampler_1080p" if resolution == "1080p" else "veo_3_1_upsampler_4k"
    outer: list[Any] = cast("list[Any]", catalog_raw) if isinstance(catalog_raw, list) else []
    root: list[Any] = cast("list[Any]", outer[0]) if outer and isinstance(outer[0], list) else outer
    families: list[Any] = (
        cast("list[Any]", root[4]) if len(root) > 4 and isinstance(root[4], list) else []
    )
    for fam_node in families:
        if not isinstance(fam_node, list):
            continue
        fam = cast("list[Any]", fam_node)
        if len(fam) < 2 or not isinstance(fam[1], list):
            continue
        for model_node in cast("list[Any]", fam[1]):
            if isinstance(model_node, list) and model_node and model_node[0] == target_key:
                found, cost = _extract_tier_cost(cast("list[Any]", model_node), service_tier)
                if found:
                    return target_key, cost
    return target_key, (0 if resolution == "1080p" else 50)


def _plan_export_strategy(
    scene: RemoteScene,
    *,
    resolution: ExportResolution,
    output_path: Path,
    max_credits: int | None,
    quoted_credits: int,
    account_credits: int | None,
) -> SceneExportPlan:
    clips = list(scene.clips)
    if not clips:
        msg = f"Scene {scene.scene_id!r} has 0 clips; add clips before exporting."
        raise ConfigurationError(msg)
    notes: list[str] = []
    if resolution == "720p":
        single_untrimmed = len(clips) == 1 and not clips[0].is_trimmed
        method: ExportMethod = "direct_as29s" if single_untrimmed else "concat_gjqltd"
        rpc_ids: tuple[str, ...] = (
            (GET_MEDIA_RPC,) if single_untrimmed else (CONCAT_SUBMIT_RPC, CONCAT_POLL_RPC)
        )
        quoted = 0
        notes.append(SCENE_EXPORT_RESOLUTION_NOTE)
    else:
        if len(clips) > 1:
            msg = (
                f"flow.google.com SceneBuilder does not support --resolution {resolution} "
                f"on multi-clip scenes ({len(clips)} clips): GjQLTd server-side "
                "concatenation has no resolution selector and outputs native 720p at 0 credits. "
                "Export at --resolution 720p or upscale individual clips with "
                "`gflow video upscale`."
            )
            raise ConfigurationError(msg)
        method = "upsample_p0ukfb"
        rpc_ids = (UPSAMPLE_VIDEO_RPC, "jwpduf")
        quoted = quoted_credits
        notes.append(SCENE_EXPORT_RESOLUTION_NOTE)
        if clips[0].is_trimmed:
            notes.append(
                "Clip has trim bounds; single-clip upscaling applies to the full source clip."
            )

    within_cap = max_credits is None or quoted <= max_credits
    return SceneExportPlan(
        scene_id=scene.scene_id,
        project_id=scene.project_id,
        title=scene.title,
        resolution=resolution,
        method=method,
        rpc_ids=rpc_ids,
        clip_count=scene.clip_count,
        composed_duration_s=scene.composed_duration_s,
        quoted_credits=quoted,
        max_credits=max_credits,
        within_credit_cap=within_cap,
        account_credits=account_credits,
        output_path=str(output_path),
        clips=tuple(c.to_dict() for c in scene.clips),
        notes=tuple(notes),
    )


async def _fetch_upsample_quote(
    caller: _RpcCaller, resolution: ExportResolution
) -> tuple[int, int | None]:
    raw_credits = await caller(
        lumen_quotas.CREDITS_RPC,
        lumen_quotas.build_credits_payload(),
        "/",
        "credits",
    )
    raw_catalog = await caller(
        lumen_quotas.MODEL_CATALOG_RPC,
        lumen_quotas.build_model_catalog_payload(),
        "/",
        "model catalog",
    )
    entitlements = lumen_quotas.parse_nzlxg_entitlements(raw_credits)
    tier = entitlements.service_tier_code or 3
    key, cost = _quote_upsample_credits(raw_catalog, resolution=resolution, service_tier=tier)
    if cost is None:
        msg = f"Flow upsampler {key!r} ({resolution}) is unavailable on tier {tier}."
        raise ConfigurationError(msg)
    return cost, entitlements.credits


async def _poll_concat_bytes(
    caller: _RpcCaller,
    clips: Sequence[RemoteSceneClip],
    *,
    source_path: str,
    poll_interval: float,
    timeout_s: float,
) -> bytes:
    raw_sub = await caller(
        CONCAT_SUBMIT_RPC,
        build_concat_submit_payload(clips),
        source_path,
        "Scene concatenation",
    )
    op_token = parse_concat_submit_response(raw_sub)
    deadline = time.monotonic() + timeout_s
    while True:
        if poll_interval > 0:
            await asyncio.sleep(poll_interval)
        raw_poll = await caller(
            CONCAT_POLL_RPC,
            build_concat_poll_payload(op_token),
            source_path,
            "Scene concatenation status",
        )
        status_code, encoded = parse_concat_poll_response(raw_poll)
        if status_code == CONCAT_STATUS_SUCCESS:
            return decode_concat_mp4(encoded)
        if status_code in CONCAT_STATUS_FAILED:
            raise SceneConcatError(
                detail=f"Flow scene concatenation failed (status={status_code})",
                route=f"batchexecute:{CONCAT_POLL_RPC}",
            )
        if status_code not in CONCAT_STATUS_ACTIVE:
            raise SceneConcatError(
                detail=f"Unexpected Flow concatenation status code: {status_code}",
                route=f"batchexecute:{CONCAT_POLL_RPC}",
            )
        if time.monotonic() >= deadline:
            raise TransportTimeoutError(
                f"Scene concatenation did not finish within {timeout_s:.0f}s",
                charged="no",
            )


async def _download_single_clip_direct(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    caller: _RpcCaller,
    clip: RemoteSceneClip,
    project_id: str,
) -> bytes:
    assert clip.media_id is not None
    raw_media = await caller(
        GET_MEDIA_RPC,
        lumen_media.build_get_media_payload(clip.media_id),
        f"/project/{project_id}",
        f"Clip {clip.media_id!r}",
    )
    target = lumen_media.parse_get_media_response(raw_media)
    if not _is_allowed_download_host(target.download_url):
        raise WireFormatError(
            detail="Refused unexpected video download host",
            route=f"batchexecute:{GET_MEDIA_RPC}",
        )
    resp = await client.get(target.download_url, headers={"user-agent": headers["user-agent"]})
    if resp.status_code != 200:
        raise MediaDownloadError(
            media_id=clip.media_id,
            detail=f"HTTP {resp.status_code} downloading scene clip {clip.media_id}",
            route="flow-content.google",
            charged="no",
        )
    lumen_media._verify_download_bytes(
        resp.content, target=target, content_type=resp.headers.get("content-type")
    )
    return resp.content


async def _download_single_clip_page(
    page: Page,
    caller: _RpcCaller,
    clip: RemoteSceneClip,
    project_id: str,
) -> bytes:
    assert clip.media_id is not None
    raw_media = await caller(
        GET_MEDIA_RPC,
        lumen_media.build_get_media_payload(clip.media_id),
        f"/project/{project_id}",
        f"Clip {clip.media_id!r}",
    )
    target = lumen_media.parse_get_media_response(raw_media)
    if not _is_allowed_download_host(target.download_url):
        raise WireFormatError(
            detail="Refused unexpected video download host",
            route=f"batchexecute:{GET_MEDIA_RPC}",
        )
    resp = await page.request.get(target.download_url)
    if resp.status != 200:
        raise MediaDownloadError(
            media_id=clip.media_id,
            detail=f"HTTP {resp.status} downloading scene clip {clip.media_id}",
            route="flow-content.google",
            charged="no",
        )
    body = await resp.body()
    lumen_media._verify_download_bytes(
        body, target=target, content_type=resp.headers.get("content-type")
    )
    return body


# This is made by Lumen.
async def export_remote_scene(
    profile_dir: Path,
    scene_ref: str,
    project_id: str,
    *,
    resolution: ExportResolution = "720p",
    out_file: Path | None = None,
    out_dir: Path | None = None,
    max_credits: int | None = None,
    dry_run: bool = False,
    poll_interval: float = 2.5,
    timeout_s: float = 180.0,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> SceneExportPlan | SceneExportResult:
    """Export a Flow scene to a magic-byte-verified ``.mp4`` (0 credits at 720p)."""
    cfg = settings or get_settings()

    async def _plan_or_run(
        caller: _RpcCaller,
        *,
        transport_label: str,
        download_single: Callable[[RemoteSceneClip], Awaitable[bytes]],
    ) -> SceneExportPlan | SceneExportResult:
        scene, _ = await _load_scene_authoritative(
            caller, scene_ref, project_id, include_archived=True
        )
        out_path = resolve_scene_export_path(
            scene_id=scene.scene_id,
            out_file=out_file,
            out_dir=out_dir,
            output_dir=cfg.output_dir,
        )
        quoted = 0
        balance: int | None = None
        if resolution != "720p":
            quoted, balance = await _fetch_upsample_quote(caller, resolution)
        plan = _plan_export_strategy(
            scene,
            resolution=resolution,
            output_path=out_path,
            max_credits=max_credits,
            quoted_credits=quoted,
            account_credits=balance,
        )
        if dry_run:
            return plan
        if plan.method == "upsample_p0ukfb":
            return await _run_single_clip_upsample(
                profile_dir,
                scene=scene,
                plan=plan,
                out_path=out_path,
                max_credits=max_credits,
                settings=cfg,
            )
        source_path = f"/project/{project_id}/scene/{scene.scene_id}"
        if plan.method == "direct_as29s":
            mp4_bytes = await download_single(scene.clips[0])
        else:
            mp4_bytes = await _poll_concat_bytes(
                caller,
                scene.clips,
                source_path=source_path,
                poll_interval=poll_interval,
                timeout_s=timeout_s,
            )
        out_path.parent.mkdir(parents=True, exist_ok=True)
        await write_asset_async(out_path, mp4_bytes, charged="no", next_action="fix_input")
        return SceneExportResult(
            scene_id=scene.scene_id,
            project_id=project_id,
            title=scene.title,
            resolution=resolution,
            method=plan.method,
            rpc_ids=plan.rpc_ids,
            path=out_path,
            size_bytes=len(mp4_bytes),
            clip_count=scene.clip_count,
            composed_duration_s=scene.composed_duration_s,
            credits_spent=0,
            transport=transport_label,
        )

    async def _direct(
        client: httpx.AsyncClient, headers: dict[str, str]
    ) -> SceneExportPlan | SceneExportResult:
        caller = _make_direct_caller(client, profile_dir, headers)
        return await _plan_or_run(
            caller,
            transport_label="direct_http",
            download_single=lambda clip: _download_single_clip_direct(
                client, headers, caller, clip, project_id
            ),
        )

    async def _page(page: Page) -> SceneExportPlan | SceneExportResult:
        caller = _make_page_caller(page)
        return await _plan_or_run(
            caller,
            transport_label="playwright_page",
            download_single=lambda clip: _download_single_clip_page(page, caller, clip, project_id),
        )

    return await _run_with_fallback(
        profile_dir,
        settings=cfg,
        active_client=active_client,
        direct_fn=_direct,
        page_fn=_page,
        op_name="export",
        timeout_s=_DOWNLOAD_TIMEOUT_S,
    )


async def _run_single_clip_upsample(
    profile_dir: Path,
    *,
    scene: RemoteScene,
    plan: SceneExportPlan,
    out_path: Path,
    max_credits: int | None,
    settings: Settings,
) -> SceneExportResult:
    """Fail-closed single-clip 1080p/4K export via Flow's ``p0UkFb`` upscaler."""
    if plan.quoted_credits > 0:
        enforce_credit_cap(
            quoted=plan.quoted_credits,
            max_credits=max_credits,
            route=f"batchexecute:{UPSAMPLE_VIDEO_RPC}",
        )
        if plan.account_credits is not None and plan.account_credits < plan.quoted_credits:
            msg = (
                f"Insufficient credits: scene export --resolution {plan.resolution} "
                f"requires {plan.quoted_credits} credits, balance is {plan.account_credits}. "
                "Nothing was submitted."
            )
            raise ConfigurationError(msg)
    clip = scene.clips[0]
    if not clip.media_id:
        raise WireFormatError(
            detail=f"Clip {clip.workflow_id!r} has no media_id for upscaling",
            route=f"batchexecute:{UPSAMPLE_VIDEO_RPC}",
        )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    async with FlowApiClient(profile_dir=profile_dir, settings=settings) as client:
        saved = await client.upsample_video(
            media_id=clip.media_id,
            project_id=scene.project_id,
            scale=plan.resolution,
            out_path=out_path,
        )
    final_path = Path(str(saved))
    size_bytes = final_path.stat().st_size if final_path.exists() else 0
    return SceneExportResult(
        scene_id=scene.scene_id,
        project_id=scene.project_id,
        title=scene.title,
        resolution=plan.resolution,
        method=plan.method,
        rpc_ids=plan.rpc_ids,
        path=final_path,
        size_bytes=size_bytes,
        clip_count=scene.clip_count,
        composed_duration_s=scene.composed_duration_s,
        credits_spent=plan.quoted_credits,
        transport="direct_http",
    )


__all__ = [
    "ADD_WORKFLOWS_TO_SCENE_RPC",
    "BATCH_DELETE_RPC",
    "CONCAT_POLL_RPC",
    "CONCAT_SUBMIT_RPC",
    "COPY_SCENE_RPC",
    "CREATE_SCENE_RPC",
    "GET_SCENE_WORKFLOWS_RPC",
    "JUMP_TO_UNSUPPORTED_NOTE",
    "PROJECT_READ_RPC",
    "SCENE_EXPORT_RESOLUTION_NOTE",
    "UPDATE_SCENE_RPC",
    "UPDATE_SCENE_WORKFLOWS_RPC",
    "RemoteScene",
    "RemoteSceneClip",
    "SceneDeleteResult",
    "SceneEditRequest",
    "SceneExportPlan",
    "SceneExportResult",
    "copy_remote_scene",
    "create_remote_scene",
    "delete_remote_scene",
    "edit_remote_scene",
    "export_remote_scene",
    "list_remote_scenes",
    "resolve_scene_export_path",
    "show_remote_scene",
]
