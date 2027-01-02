# pyright: reportPrivateUsage=false
"""Lumen image studio gaps & in-editor editing transport on flow.google.com.

# This is made by Lumen.

Live-verified wire protocol on ``flow.google.com`` (AiSandboxAngularFrontend batchexecute):

* ``sAVZzc`` — server-side non-destructive image crop (``TRANSFORM_IMAGE``; 0 credits, no reCAPTCHA)
* ``maseQ`` — image upload (``UPLOAD_IMAGE`` reCAPTCHA), supporting hidden base-image composites
  (``isHidden=True`` at index 7, ``Pi=True`` at index 3, optional ``workflow_id`` at ``ctx[7]``)
* ``ogiZ0b`` — direct image generation & in-editor editing (``IMAGE_GENERATION`` reCAPTCHA),
  supporting base edit images (``type=2``), N image refs (``type=1``), N characters
  (``entry[10]``), workflow history (``ctx[7]``), aspect preserve (``0``), and thinking level.
"""

# This is made by Lumen.
from __future__ import annotations

import asyncio
import hashlib
import random
import secrets
import uuid
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlencode

import httpx
import structlog

from gflow_cli.api._flow_workspace import validate_image_file
from gflow_cli.api.dto import BatchSubmissionResult, GeneratedImage, ProjectInfo
from gflow_cli.api.flow_wire import WireReadUnavailable
from gflow_cli.api.generation_route import IMAGE_WIRE_MODELS, direct_can_serve
from gflow_cli.api.image import (
    Aspect,
    GenerateImageRequest,
    ImageRef,
    Model,
    ThinkingLevel,
)
from gflow_cli.api.submit_policy import DirectAttemptEnded, Indeterminate
from gflow_cli.api.transports import _lumen_wire, lumen_characters, lumen_media
from gflow_cli.api.transports._lumen_image_wire import (
    GENERATE_IMAGE_RPC,
    TRANSFORM_IMAGE_RPC,
    UPLOAD_IMAGE_RPC,
    CropBox,
    CropMediaResult,
    EditedImageItem,
    ImageEditRequest,
    ImageEditResult,
    ResolvedRemoteImage,
    build_crop_payload,
    build_edit_prompt,
    build_hidden_maseq_body,
    build_ogiz0b_studio_body,
    build_studio_prompt_document,
    compose_prompt_with_instructions,
    composite_annotation_overlay,
    composite_mask_overlay,
    crop_box_for_aspect,
    parse_crop_rect,
    parse_crop_response,
)
from gflow_cli.api.transports._mc_common import _first_uuid
from gflow_cli.api.transports._mc_submit_observe import ogiz0b_reply_images
from gflow_cli.api.transports._ui_common import _is_allowed_download_host
from gflow_cli.api.transports.batchexecute import rpc_errors
from gflow_cli.api.transports.direct_http._gateway import (
    SubmitAttempt,
    _client,
    _post_request,
)
from gflow_cli.api.transports.direct_http._mint import PageTokenSource
from gflow_cli.api.transports.direct_http._session import _session_headers, _shell
from gflow_cli.api.transports.direct_http._transport import DirectHttpTransport
from gflow_cli.api.video import is_media_uuid
from gflow_cli.config import Settings, UiMode, get_settings
from gflow_cli.errors import (
    BatchPartialError,
    ConfigurationError,
    FlowApiError,
    GFlowError,
    NetworkError,
    WireFormatError,
)
from gflow_cli.paths import extension_from_magic, validate_job_id

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from typing import TypeVar

    from gflow_cli.api.client import FlowApiClient
    from gflow_cli.data.recorder import OperationRecorder
    from gflow_cli.image_batch import BatchOutcome, BatchPromptItem

    _T = TypeVar("_T")

__all__ = [
    "GENERATE_IMAGE_RPC",
    "TRANSFORM_IMAGE_RPC",
    "UPLOAD_IMAGE_RPC",
    "CropBox",
    "CropMediaResult",
    "EditedImageItem",
    "ImageEditRequest",
    "ImageEditResult",
    "ResolvedRemoteImage",
    "build_crop_payload",
    "build_edit_prompt",
    "build_hidden_maseq_body",
    "build_ogiz0b_studio_body",
    "build_studio_prompt_document",
    "compose_prompt_with_instructions",
    "composite_annotation_overlay",
    "composite_mask_overlay",
    "crop_box_for_aspect",
    "crop_remote_image_rpc",
    "edit_image",
    "parse_crop_rect",
    "parse_crop_response",
    "resolve_remote_character",
    "resolve_remote_image_target",
    "resolve_studio_inputs",
    "run_lumen_studio_images",
    "run_migrated_manifest_batch",
    "should_use_lumen_manifest_batch",
    "should_use_lumen_studio_direct",
]

log = structlog.get_logger(__name__)

# This is made by Lumen.
_GRPC_NOT_FOUND = 5
_DOWNLOAD_TIMEOUT_S = 120.0
_UPLOAD_MIME: dict[str, str] = {
    ".jpg": "image/jpeg",
    ".png": "image/png",
    ".gif": "image/gif",
    ".webp": "image/webp",
}
_SUBMIT_SPEC = (
    GENERATE_IMAGE_RPC,
    "IMAGE_GENERATION",
    "image edit/generation",
    "Flow may have accepted this image request before the error, so gflow did not resend it.",
)
_UPLOAD_SPEC = (
    UPLOAD_IMAGE_RPC,
    "UPLOAD_IMAGE",
    "image upload",
    "Flow may have stored this upload before the error, so gflow did not resend it.",
)


# ---------------------------------------------------------------------------
# Live remote resolution on flow.google.com (uncatalogued UUIDs & characters)
# ---------------------------------------------------------------------------


# This is made by Lumen.
async def _run_with_client_or_fallback(
    profile_dir: Path,
    *,
    active_client: FlowApiClient | None,
    settings: Settings | None,
    direct_fn: Callable[[httpx.AsyncClient, dict[str, str]], Awaitable[_T]],
    page_fn: Callable[[Any], Awaitable[_T]],
    op_name: str,
    timeout_s: float = 30.0,
) -> _T:
    """Reuse an already-open ``FlowApiClient`` session when present (avoids ProfileLockedError)."""
    if active_client is None:
        return await lumen_media._run_with_fallback(  # noqa: SLF001
            profile_dir,
            settings=settings,
            direct_fn=direct_fn,
            page_fn=page_fn,
            op_name=op_name,
            timeout_s=timeout_s,
        )

    transport_page = getattr(active_client.transport, "_page", None)
    checked_out = transport_page is None
    page = transport_page if not checked_out else await active_client._checkout_page()  # noqa: SLF001
    try:
        effective_settings = settings or getattr(active_client, "settings", None)
        if _lumen_wire._direct_wire_disabled(effective_settings):
            log.info("lumen.image.active_page_ui_automation", op=op_name)
            return await page_fn(page)
        try:
            headers = await _session_headers(page, profile_dir)
            if "user-agent" not in headers:
                headers["user-agent"] = "Mozilla/5.0"
            async with _client(None) as hc:
                hc.timeout = httpx.Timeout(timeout_s, connect=5.0)
                return await direct_fn(hc, headers)
        except (WireReadUnavailable, DirectAttemptEnded) as exc:
            log.info("lumen.image.active_page_fallback", op=op_name, cause=type(exc).__name__)
            return await page_fn(page)
    finally:
        if checked_out:
            active_client._checkin_page(page)  # noqa: SLF001


# This is made by Lumen.
async def resolve_remote_image_target(
    profile_dir: Path,
    project_id: str,
    target_id: str,
    *,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> ResolvedRemoteImage:
    """Resolve an image media UUID or workflow UUID live via ``as29s`` / ``Zzl0ze``."""
    target = target_id.strip()

    async def _direct(client: httpx.AsyncClient, headers: dict[str, str]) -> ResolvedRemoteImage:
        async def _call(rpcid: str, payload: list[Any], src: str, label: str | None) -> Any:
            return await lumen_media._direct_rpc(  # noqa: SLF001
                client, profile_dir, headers, rpcid, payload, source_path=src, target_label=label
            )

        return await _resolve_image_via_rpc(_call, project_id, target)

    async def _page(page: Any) -> ResolvedRemoteImage:
        async def _call(rpcid: str, payload: list[Any], src: str, label: str | None) -> Any:
            return await lumen_media._page_rpc(  # noqa: SLF001
                page, rpcid, payload, source_path=src, target_label=label
            )

        return await _resolve_image_via_rpc(_call, project_id, target)

    return await _run_with_client_or_fallback(
        profile_dir,
        active_client=active_client,
        settings=settings,
        direct_fn=_direct,
        page_fn=_page,
        op_name="resolve_remote_image",
    )


async def _resolve_image_via_rpc(
    call_rpc: Any,
    project_id: str,
    target_id: str,
) -> ResolvedRemoteImage:
    source_path = f"/project/{project_id}"
    raw_media = await _try_get_media_rpc(call_rpc, target_id, source_path)
    raw_project = await call_rpc(
        lumen_media.PROJECT_READ_RPC,
        lumen_media.build_project_read_payload(project_id),
        source_path,
        f"Project {project_id!r}",
    )
    items = lumen_media.parse_project_media(project_id, raw_project)
    if raw_media is not None:
        return _resolved_from_as29s(
            raw_media, items=items, project_id=project_id, target_id=target_id
        )
    return _resolved_from_project_items(items, project_id=project_id, target_id=target_id)


async def _try_get_media_rpc(call_rpc: Any, target_id: str, source_path: str) -> Any:
    try:
        return await call_rpc(
            lumen_media.GET_MEDIA_RPC,
            lumen_media.build_get_media_payload(target_id),
            source_path,
            f"Media {target_id!r}",
        )
    except FlowApiError as exc:
        if exc.code != _GRPC_NOT_FOUND:
            raise
        return None


def _resolved_from_as29s(
    raw_media: Any,
    *,
    items: list[lumen_media.RemoteMediaItem],
    project_id: str,
    target_id: str,
) -> ResolvedRemoteImage:
    parsed = lumen_media.parse_get_media_response(raw_media)
    if parsed.project_id != project_id:
        raise FlowApiError(
            f"Media {target_id!r} does not belong to project {project_id!r}",
            status=404,
            code=_GRPC_NOT_FOUND,
            route=f"batchexecute:{lumen_media.GET_MEDIA_RPC}",
            charged="no",
        )
    if parsed.media_type != "image":
        msg = f"Media {target_id!r} is a {parsed.media_type}, expected an image."
        raise ConfigurationError(msg)
    title = next((it.title for it in items if it.media_id == parsed.media_id and it.title), "")
    return ResolvedRemoteImage(
        media_id=parsed.media_id,
        workflow_id=parsed.workflow_id,
        project_id=project_id,
        display_name=title or parsed.media_id[:8],
        width=parsed.width,
        height=parsed.height,
    )


def _resolved_from_project_items(
    items: list[lumen_media.RemoteMediaItem], *, project_id: str, target_id: str
) -> ResolvedRemoteImage:
    matched = [it for it in items if it.media_id == target_id or it.workflow_id == target_id]
    if not matched:
        raise FlowApiError(
            f"Image {target_id!r} not found in project {project_id!r}",
            status=404,
            code=_GRPC_NOT_FOUND,
            route=f"batchexecute:{lumen_media.PROJECT_READ_RPC}",
            charged="no",
        )
    chosen = next((it for it in matched if it.is_primary), matched[0])
    if chosen.media_type != "image":
        msg = f"Target {target_id!r} is a {chosen.media_type}, expected an image."
        raise ConfigurationError(msg)
    return ResolvedRemoteImage(
        media_id=chosen.media_id,
        workflow_id=chosen.workflow_id,
        project_id=project_id,
        display_name=chosen.title or chosen.media_id[:8],
        width=chosen.width,
        height=chosen.height,
    )


# This is made by Lumen.
async def resolve_remote_character(
    profile_dir: Path,
    project_id: str,
    query: str,
    *,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> tuple[str, str]:
    """Resolve a character entity UUID or display name (optional ``@``) in ``project_id``."""
    cleaned = query.strip()
    if cleaned.startswith("@"):
        cleaned = cleaned[1:].strip()
    if not cleaned:
        msg = "Character selector must not be blank."
        raise ConfigurationError(msg)

    async def _direct(client: httpx.AsyncClient, headers: dict[str, str]) -> tuple[str, str]:
        async def _call(rpcid: str, payload: list[Any], src: str, label: str | None) -> Any:
            return await lumen_media._direct_rpc(  # noqa: SLF001
                client, profile_dir, headers, rpcid, payload, source_path=src, target_label=label
            )

        return await _resolve_character_via_rpc(_call, project_id, cleaned)

    async def _page(page: Any) -> tuple[str, str]:
        async def _call(rpcid: str, payload: list[Any], src: str, label: str | None) -> Any:
            return await lumen_media._page_rpc(  # noqa: SLF001
                page, rpcid, payload, source_path=src, target_label=label
            )

        return await _resolve_character_via_rpc(_call, project_id, cleaned)

    return await _run_with_client_or_fallback(
        profile_dir,
        active_client=active_client,
        settings=settings,
        direct_fn=_direct,
        page_fn=_page,
        op_name="resolve_remote_character",
    )


async def _resolve_character_via_rpc(
    call_rpc: Any,
    project_id: str,
    query: str,
) -> tuple[str, str]:
    source_path = f"/project/{project_id}"
    if is_media_uuid(query):
        try:
            raw_ent = await call_rpc(
                lumen_characters.GET_ENTITY_RPC,
                lumen_characters.build_get_entity_payload(query),
                source_path,
                f"Character {query!r}",
            )
            char = _parse_get_entity_character(raw_ent, project_id=project_id, entity_id=query)
            if char is not None:
                return char.entity_id, char.display_name
        except FlowApiError as exc:
            if exc.code != _GRPC_NOT_FOUND:
                raise

    raw_project = await call_rpc(
        lumen_characters.PROJECT_READ_RPC,
        lumen_characters.build_project_read_payload(project_id),
        source_path,
        f"Project {project_id!r}",
    )
    chars = [c for c, _ in lumen_characters.parse_project_characters(project_id, raw_project)]
    by_id = [c for c in chars if c.entity_id == query]
    if by_id:
        return by_id[0].entity_id, by_id[0].display_name
    folded = query.casefold()
    by_name = [c for c in chars if c.display_name.strip().casefold() == folded]
    if len(by_name) == 1:
        return by_name[0].entity_id, by_name[0].display_name
    if len(by_name) > 1:
        ids = ", ".join(c.entity_id for c in by_name)
        msg = f"Ambiguous character {query!r} in project {project_id}: matches {ids}"
        raise ConfigurationError(msg)
    raise FlowApiError(
        f"Character {query!r} not found in project {project_id!r}",
        status=404,
        code=_GRPC_NOT_FOUND,
        route=f"batchexecute:{lumen_characters.PROJECT_READ_RPC}",
        charged="no",
    )


def _parse_get_entity_character(payload: object, *, project_id: str, entity_id: str) -> Any | None:
    if not isinstance(payload, list) or not payload:
        return None
    top = cast("list[Any]", payload)
    if not isinstance(top[0], list):
        return None
    outer = cast("list[Any]", top[0])
    for item in outer:
        if not isinstance(item, list) or not item:
            continue
        wrapper = cast("list[Any]", item)
        parsed = lumen_characters._parse_character_row(  # noqa: SLF001
            wrapper[0], rpcid=lumen_characters.GET_ENTITY_RPC
        )
        if parsed is None:
            continue
        char = parsed[0]
        if char.entity_id == entity_id:
            if char.project_id != project_id:
                raise FlowApiError(
                    f"Character {entity_id!r} does not belong to project {project_id!r}",
                    status=404,
                    code=_GRPC_NOT_FOUND,
                    route=f"batchexecute:{lumen_characters.GET_ENTITY_RPC}",
                    charged="no",
                )
            return char
    return None


# ---------------------------------------------------------------------------
# Direct HTTP execution helpers (crop, hidden upload, studio ogiZ0b, download)
# ---------------------------------------------------------------------------


# This is made by Lumen.
async def crop_remote_image_rpc(
    profile_dir: Path,
    *,
    project_id: str,
    media_id: str,
    workflow_id: str,
    crop_box: CropBox,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> CropMediaResult:
    """Execute Flow's server-side ``sAVZzc`` crop RPC (0 credits, no reCAPTCHA)."""
    source_path = f"/project/{project_id}/edit/{workflow_id}"
    payload = build_crop_payload(media_id, crop_box)

    async def _direct(client: httpx.AsyncClient, headers: dict[str, str]) -> CropMediaResult:
        raw = await lumen_media._direct_rpc(  # noqa: SLF001
            client,
            profile_dir,
            headers,
            TRANSFORM_IMAGE_RPC,
            payload,
            source_path=source_path,
            target_label=f"Media {media_id!r}",
        )
        return parse_crop_response(raw, fallback_project_id=project_id)

    async def _page(page: Any) -> CropMediaResult:
        raw = await lumen_media._page_rpc(  # noqa: SLF001
            page,
            TRANSFORM_IMAGE_RPC,
            payload,
            source_path=source_path,
            target_label=f"Media {media_id!r}",
        )
        return parse_crop_response(raw, fallback_project_id=project_id)

    return await _run_with_client_or_fallback(
        profile_dir,
        active_client=active_client,
        settings=settings,
        direct_fn=_direct,
        page_fn=_page,
        op_name="crop_image",
    )


async def _fetch_remote_image_bytes(
    profile_dir: Path,
    project_id: str,
    media_id: str,
    *,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> bytes:
    """Download raw bytes of an existing remote image via ``as29s`` with magic-byte check."""

    async def _direct(client: httpx.AsyncClient, headers: dict[str, str]) -> bytes:
        raw = await lumen_media._direct_rpc(  # noqa: SLF001
            client,
            profile_dir,
            headers,
            lumen_media.GET_MEDIA_RPC,
            lumen_media.build_get_media_payload(media_id),
            source_path=f"/project/{project_id}",
            target_label=f"Media {media_id!r}",
        )
        target = lumen_media.parse_get_media_response(raw)
        data, content_type = await _lumen_wire.fetch_signed_direct(
            client,
            target.download_url,
            user_agent=headers["user-agent"],
            media_id=media_id,
            route="flow-content.google",
            item="source image",
            charged="no",
        )
        lumen_media._verify_download_bytes(  # noqa: SLF001
            data, target=target, content_type=content_type
        )
        return data

    async def _page(page: Any) -> bytes:
        raw = await lumen_media._page_rpc(  # noqa: SLF001
            page,
            lumen_media.GET_MEDIA_RPC,
            lumen_media.build_get_media_payload(media_id),
            source_path=f"/project/{project_id}",
            target_label=f"Media {media_id!r}",
        )
        target = lumen_media.parse_get_media_response(raw)
        body, content_type = await _lumen_wire.fetch_signed_page(
            page,
            target.download_url,
            media_id=media_id,
            route="flow-content.google",
            item="source image",
            charged="no",
        )
        lumen_media._verify_download_bytes(  # noqa: SLF001
            body, target=target, content_type=content_type
        )
        return body

    return await _run_with_client_or_fallback(
        profile_dir,
        active_client=active_client,
        settings=settings,
        direct_fn=_direct,
        page_fn=_page,
        op_name="fetch_source_image_bytes",
        timeout_s=_DOWNLOAD_TIMEOUT_S,
    )


async def _post_hidden_upload(
    client: FlowApiClient,
    *,
    profile_dir: Path,
    project_id: str,
    image_bytes: bytes,
    display_name: str,
    workflow_id: str | None = None,
    is_hidden: bool = True,
) -> ImageRef:
    """Upload image bytes via direct ``maseQ`` using the open ``FlowApiClient`` session."""
    ext = extension_from_magic(image_bytes[:12]) or ".png"
    mime = _UPLOAD_MIME.get(ext, "image/png")
    page, tokens = _client_mint_handles(client, project_id)
    attempt = SubmitAttempt(_UPLOAD_SPEC, profile_dir, tokens)
    src = (
        f"/project/{project_id}/edit/{workflow_id}"
        if workflow_id
        else f"/project/{project_id}"
    )
    try:
        if _lumen_wire._direct_wire_disabled(getattr(client, "settings", None)):
            async with attempt:
                at_tok, fsid, bl = await _lumen_wire.page_tokens(
                    page, src, at_label="lumen.image.upload"
                )
                tok = await attempt.mint()
                body = build_hidden_maseq_body(
                    project_id=project_id,
                    recaptcha_token=tok,
                    at_token=at_tok,
                    image_bytes=image_bytes,
                    mime=mime,
                    display_name=display_name,
                    request_ids=(str(uuid.uuid4()).upper(), str(uuid.uuid4()).upper()),
                    workflow_id=workflow_id,
                    is_hidden=is_hidden,
                )
                url = _page_batchexecute_url(UPLOAD_IMAGE_RPC, src, fsid=fsid, bl=bl)
                attempt.sent = True
                res = cast(
                    "dict[str, Any]",
                    await page.evaluate(_lumen_wire.EVAL_FETCH_JS, {"url": url, "body": body}),
                )
                status = cast("int", res.get("status", 0))
                text = cast("str", res.get("text", ""))
                _lumen_wire.check_http_status(
                    status, UPLOAD_IMAGE_RPC, text=text, is_write=True, direct=False
                )
                media_id = _first_uuid(text)
                if media_id is None:
                    raise WireFormatError(
                        detail="page maseQ upload returned no media id",
                        route=f"batchexecute:{UPLOAD_IMAGE_RPC}",
                    )
        else:
            async with _client(None) as hc, attempt:
                shell = await _shell(hc, page, profile_dir)
                tok = await attempt.mint()
                body = build_hidden_maseq_body(
                    project_id=project_id,
                    recaptcha_token=tok,
                    at_token=shell.at,
                    image_bytes=image_bytes,
                    mime=mime,
                    display_name=display_name,
                    request_ids=(str(uuid.uuid4()).upper(), str(uuid.uuid4()).upper()),
                    workflow_id=workflow_id,
                    is_hidden=is_hidden,
                )
                headers = await _session_headers(page, profile_dir)
                resp = await attempt.send(
                    hc, _post_request(UPLOAD_IMAGE_RPC, src, shell, headers, body)
                )
                media_id = _first_uuid(resp.text)
                if media_id is None:
                    raise WireFormatError(
                        detail="direct maseQ upload returned no media id",
                        route=f"batchexecute:{UPLOAD_IMAGE_RPC}",
                    )
    except DirectAttemptEnded as ended:
        if ended.error is not None:
            raise ended.error from ended
        cause = (
            ended.outcome.cause
            if isinstance(ended.outcome, Indeterminate)
            else ended.outcome.reason
        )
        raise NetworkError(
            detail=f"{cause} on image upload (maseQ)",
            route=f"batchexecute:{UPLOAD_IMAGE_RPC}",
        ) from ended
    return ImageRef(name=media_id, display_name=display_name, in_project=True)


def _page_batchexecute_url(
    rpcid: str, source_path: str, *, fsid: str | None, bl: str | None
) -> str:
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
    return f"{_lumen_wire.BATCHEXECUTE_URL}?{urlencode(params)}"


def _client_mint_handles(client: FlowApiClient, project_id: str) -> tuple[Any, Any]:
    transport = client.transport
    if isinstance(transport, DirectHttpTransport) and transport._page is not None:  # noqa: SLF001
        page = transport._page  # noqa: SLF001
        source = transport._source_for(page)  # noqa: SLF001
        return page, source.for_project(project_id)
    page = getattr(transport, "_page", None)
    if page is None:
        msg = "Active FlowApiClient transport has no browser page for reCAPTCHA minting"
        raise RuntimeError(msg)
    source = PageTokenSource(page, lock=asyncio.Lock())
    return page, source.for_project(project_id)


async def _send_studio_ogiz0b(
    client: FlowApiClient,
    *,
    profile_dir: Path,
    project_id: str,
    prompt: str,
    model: Model,
    aspect: Aspect | None,
    count: int,
    base_media_id: str | None = None,
    workflow_id: str | None = None,
    references: tuple[tuple[str, str], ...] = (),
    characters: tuple[tuple[str, str], ...] = (),
    thinking_level: ThinkingLevel | None = None,
) -> list[GeneratedImage]:
    wire_model = IMAGE_WIRE_MODELS.get(model)
    if wire_model is None:
        msg = f"Model {model.value} is not supported on flow.google.com direct image RPC."
        raise ConfigurationError(msg)

    page, tokens = _client_mint_handles(client, project_id)
    attempt = SubmitAttempt(_SUBMIT_SPEC, profile_dir, tokens)
    seeds = tuple(1 + secrets.randbelow(2**31 - 1) for _ in range(count))
    req_ids = tuple(str(uuid.uuid4()) for _ in range(count)) if workflow_id else None
    source_path = (
        f"/project/{project_id}/edit/{workflow_id}" if workflow_id else f"/project/{project_id}"
    )

    try:
        if _lumen_wire._direct_wire_disabled(getattr(client, "settings", None)):
            async with attempt:
                at_tok, fsid, bl = await _lumen_wire.page_tokens(
                    page, source_path, at_label="lumen.image.generate"
                )
                tok = await attempt.mint()
                body = build_ogiz0b_studio_body(
                    prompt=prompt,
                    model=wire_model,
                    project_id=project_id,
                    recaptcha_token=tok,
                    at_token=at_tok,
                    batch_id=str(uuid.uuid4()).upper(),
                    entry_seeds=seeds,
                    aspect=aspect,
                    base_media_id=base_media_id,
                    workflow_id=workflow_id,
                    references=references,
                    characters=characters,
                    thinking_level=thinking_level,
                    entry_request_ids=req_ids,
                )
                url = _page_batchexecute_url(GENERATE_IMAGE_RPC, source_path, fsid=fsid, bl=bl)
                attempt.sent = True
                res = cast(
                    "dict[str, Any]",
                    await page.evaluate(_lumen_wire.EVAL_FETCH_JS, {"url": url, "body": body}),
                )
                status = cast("int", res.get("status", 0))
                text = cast("str", res.get("text", ""))
                _lumen_wire.check_http_status(
                    status, GENERATE_IMAGE_RPC, text=text, is_write=True, direct=False
                )
                errs = rpc_errors(text)
                if errs:
                    raise WireFormatError(
                        detail=f"ogiZ0b returned error codes: {[e.code for e in errs]}",
                        route=f"batchexecute:{GENERATE_IMAGE_RPC}",
                    )
                dummy_req = GenerateImageRequest(
                    prompt=prompt,
                    model=model,
                    aspect=aspect or Aspect.SQUARE,
                    count=count,
                )
                images = ogiz0b_reply_images(text, dummy_req)
        else:
            async with _client(None) as hc, attempt:
                shell = await _shell(hc, page, profile_dir)
                tok = await attempt.mint()
                body = build_ogiz0b_studio_body(
                    prompt=prompt,
                    model=wire_model,
                    project_id=project_id,
                    recaptcha_token=tok,
                    at_token=shell.at,
                    batch_id=str(uuid.uuid4()).upper(),
                    entry_seeds=seeds,
                    aspect=aspect,
                    base_media_id=base_media_id,
                    workflow_id=workflow_id,
                    references=references,
                    characters=characters,
                    thinking_level=thinking_level,
                    entry_request_ids=req_ids,
                )
                headers = await _session_headers(page, profile_dir)
                resp = await attempt.send(
                    hc, _post_request(GENERATE_IMAGE_RPC, source_path, shell, headers, body)
                )
                errs = rpc_errors(resp.text)
                if errs:
                    raise WireFormatError(
                        detail=f"ogiZ0b returned error codes: {[e.code for e in errs]}",
                        route=f"batchexecute:{GENERATE_IMAGE_RPC}",
                    )
                dummy_req = GenerateImageRequest(
                    prompt=prompt,
                    model=model,
                    aspect=aspect or Aspect.SQUARE,
                    count=count,
                )
                images = ogiz0b_reply_images(resp.text, dummy_req)
    except DirectAttemptEnded as ended:
        if ended.error is not None:
            raise ended.error from ended
        if isinstance(ended.outcome, Indeterminate):
            raise WireFormatError(
                detail=ended.outcome.cause,
                route=f"batchexecute:{GENERATE_IMAGE_RPC}",
            ) from ended
        raise FlowApiError(
            f"Flow rejected image generation ({ended.outcome})",
            status=400,
            route=f"batchexecute:{GENERATE_IMAGE_RPC}",
            charged="no",
        ) from ended

    if isinstance(client.transport, DirectHttpTransport):
        client.transport.last_image_route = "migrated"
    return [replace(img, transport="direct_http") for img in images]


# ---------------------------------------------------------------------------
# Slice 3.1 Gap Fixes: i2i / t2i mixed refs, uncatalogued UUIDs, chars, -i
# ---------------------------------------------------------------------------


# This is made by Lumen.
def should_use_lumen_studio_direct(
    client: FlowApiClient,
    req: GenerateImageRequest,
    *,
    extra_characters: Sequence[str] = (),
) -> bool:
    """Return True when a migrated ``DirectHttpTransport`` needs Lumen's studio ``ogiZ0b``."""
    if not isinstance(getattr(client, "transport", None), DirectHttpTransport):
        return False
    if get_settings().flow_host == "labs.google":
        return False
    if req.model not in IMAGE_WIRE_MODELS:
        return False
    if req.ui_mode is UiMode.AGENTIC:
        return False
    if extra_characters:
        return True
    if direct_can_serve(req):
        return False
    return bool(
        req.refs
        or req.ref_paths
        or req.reference_entities
        or req.reference_entity_names
        or req.instructions
        or req.thinking_level is not None
        or req.model in (Model.GEM_PIX_2, Model.HARBOR_SEAL, Model.BELUGA_THINKING_MED)
    )


async def _resolve_ref_inputs(
    client: FlowApiClient,
    *,
    profile_dir: Path,
    project_id: str,
    refs: Sequence[ImageRef],
    ref_paths: Sequence[Path],
    settings: Settings | None,
) -> list[ImageRef]:
    resolved_refs: list[ImageRef] = []
    seen_media: set[str] = set()
    for ref in refs:
        resolved_ref = ref
        if not (ref.in_project and ref.display_name and not ref.local_path):
            remote = await resolve_remote_image_target(
                profile_dir,
                project_id,
                ref.name,
                settings=settings,
                active_client=client,
            )
            resolved_ref = ImageRef(
                name=remote.media_id, display_name=remote.display_name, in_project=True
            )
        if resolved_ref.name not in seen_media:
            seen_media.add(resolved_ref.name)
            resolved_refs.append(resolved_ref)

    for path in ref_paths:
        await validate_image_file(path)
        uploaded = await client.upload_reference_in_place(project_id=project_id, path=path)
        if uploaded is None:
            raw_bytes = await asyncio.to_thread(path.read_bytes)
            uploaded = await _post_hidden_upload(
                client,
                profile_dir=profile_dir,
                project_id=project_id,
                image_bytes=raw_bytes,
                display_name=f"{path.stem}-{secrets.token_hex(4)}{path.suffix}",
                is_hidden=False,
            )
        if uploaded.name not in seen_media:
            seen_media.add(uploaded.name)
            resolved_refs.append(uploaded)
    return resolved_refs


async def _resolve_character_inputs(
    client: FlowApiClient,
    *,
    profile_dir: Path,
    project_id: str,
    reference_entities: Sequence[str],
    reference_entity_names: Sequence[str],
    extra_characters: Sequence[str],
    settings: Settings | None,
) -> list[tuple[str, str]]:
    resolved_chars: list[tuple[str, str]] = []
    seen_entities: set[str] = set()
    char_queries: list[str] = [*reference_entities, *extra_characters]
    if not reference_entities:
        char_queries.extend(reference_entity_names)
    for query in char_queries:
        entity_id, display_name = await resolve_remote_character(
            profile_dir,
            project_id,
            query,
            settings=settings,
            active_client=client,
        )
        if entity_id not in seen_entities:
            seen_entities.add(entity_id)
            resolved_chars.append((entity_id, display_name))
    return resolved_chars


# This is made by Lumen.
async def resolve_studio_inputs(
    client: FlowApiClient,
    *,
    profile_dir: Path,
    project_id: str,
    refs: Sequence[ImageRef] = (),
    ref_paths: Sequence[Path] = (),
    reference_entities: Sequence[str] = (),
    reference_entity_names: Sequence[str] = (),
    extra_characters: Sequence[str] = (),
    settings: Settings | None = None,
) -> tuple[list[ImageRef], list[tuple[str, str]]]:
    """Resolve mixed local paths, remote UUIDs, and characters on ``flow.google.com``."""
    resolved_refs = await _resolve_ref_inputs(
        client,
        profile_dir=profile_dir,
        project_id=project_id,
        refs=refs,
        ref_paths=ref_paths,
        settings=settings,
    )
    resolved_chars = await _resolve_character_inputs(
        client,
        profile_dir=profile_dir,
        project_id=project_id,
        reference_entities=reference_entities,
        reference_entity_names=reference_entity_names,
        extra_characters=extra_characters,
        settings=settings,
    )
    return resolved_refs, resolved_chars


# This is made by Lumen.
async def run_lumen_studio_images(
    client: FlowApiClient,
    *,
    profile_dir: Path,
    project_id: str,
    req: GenerateImageRequest,
    count: int,
    extra_characters: Sequence[str] = (),
    settings: Settings | None = None,
) -> tuple[list[GeneratedImage], GenerateImageRequest]:
    """Execute ``t2i``/``i2i`` on ``flow.google.com`` with multi-ref, character & ``-i``."""
    resolved_refs, resolved_chars = await resolve_studio_inputs(
        client,
        profile_dir=profile_dir,
        project_id=project_id,
        refs=req.refs,
        ref_paths=req.ref_paths,
        reference_entities=req.reference_entities,
        reference_entity_names=req.reference_entity_names,
        extra_characters=extra_characters,
        settings=settings,
    )
    instruction_texts = tuple(inst.text for inst in (req.instructions or ()))
    effective_prompt = compose_prompt_with_instructions(req.prompt, instruction_texts)

    images = await _send_studio_ogiz0b(
        client,
        profile_dir=profile_dir,
        project_id=project_id,
        prompt=effective_prompt,
        model=req.model,
        aspect=req.aspect,
        count=count,
        references=tuple((r.name, r.display_name) for r in resolved_refs),
        characters=tuple(resolved_chars),
        thinking_level=req.thinking_level,
    )
    updated_req = replace(
        req,
        refs=tuple(resolved_refs),
        ref_paths=(),
        reference_entities=tuple(eid for eid, _ in resolved_chars),
        reference_entity_names=tuple(name for _, name in resolved_chars),
        original_prompt=req.original_prompt or (req.prompt if instruction_texts else None),
    )
    return images, updated_req


# ---------------------------------------------------------------------------
# Slice 3.1 Gap Fix: `gflow image batch` on migrated flow.google.com
# ---------------------------------------------------------------------------


# This is made by Lumen.
def should_use_lumen_manifest_batch(client: FlowApiClient) -> bool:
    """Return True when ``run_manifest_image_batch`` should run direct ``ogiZ0b``."""
    return isinstance(client.transport, DirectHttpTransport) and (
        get_settings().flow_host != "labs.google"
    )


# This is made by Lumen.
async def run_migrated_manifest_batch(
    *,
    client: FlowApiClient,
    profile_dir: Path,
    prompts: tuple[BatchPromptItem, ...],
    output_dir: Path,
    continue_on_error: bool,
    jitter_range: tuple[float, float],
    project_id: str | None = None,
    instructions: Sequence[str] = (),
    shared_refs: Sequence[str] = (),
    shared_characters: Sequence[str] = (),
    profile_name: str | None = None,
    recorder: OperationRecorder | None = None,
) -> list[BatchOutcome]:
    """Execute ``gflow image batch`` on migrated ``flow.google.com`` using one shared project."""
    from gflow_cli.image_batch import _download_results  # noqa: PLC0415

    if project_id is not None:
        project = ProjectInfo(project_id=project_id, title="gflow-cli image batch")
    else:
        project = await client.create_project(title="gflow-cli image batch")

    ref_uuids: list[ImageRef] = []
    ref_paths: list[Path] = []
    for raw_ref in shared_refs:
        if is_media_uuid(raw_ref):
            ref_uuids.append(ImageRef(name=raw_ref))
        else:
            ref_paths.append(Path(raw_ref).resolve(strict=True))

    resolved_refs, resolved_chars = await resolve_studio_inputs(
        client,
        profile_dir=profile_dir,
        project_id=project.project_id,
        refs=ref_uuids,
        ref_paths=ref_paths,
        extra_characters=shared_characters,
    )

    results: list[BatchSubmissionResult] = []
    j_min, j_max = jitter_range
    for idx, item in enumerate(prompts):
        if idx > 0 and j_max > 0:
            await asyncio.sleep(random.uniform(j_min, j_max))  # noqa: S311
        prompt_hash = hashlib.sha256(item.text.encode("utf-8")).hexdigest()[:12]
        effective_prompt = compose_prompt_with_instructions(item.text, instructions)
        try:
            images = await _send_studio_ogiz0b(
                client,
                profile_dir=profile_dir,
                project_id=project.project_id,
                prompt=effective_prompt,
                model=Model.from_cli(item.model),
                aspect=Aspect.from_cli(item.aspect_ratio),
                count=item.count,
                references=tuple((r.name, r.display_name) for r in resolved_refs),
                characters=tuple(resolved_chars),
            )
            results.append(
                BatchSubmissionResult(
                    status="ok",
                    project_id=project.project_id,
                    prompt_idx=item.index,
                    prompt_hash=prompt_hash,
                    images=tuple(images),
                    error=None,
                )
            )
        except GFlowError as exc:
            if not continue_on_error:
                partial_outcomes = await _download_results(
                    client=client,
                    prompts=prompts,
                    results=results,
                    output_dir=output_dir,
                    profile_name=profile_name,
                    profile_dir=profile_dir,
                    recorder=recorder,
                    continue_on_error=continue_on_error,
                )
                raise BatchPartialError(
                    detail=f"prompt {item.index} failed: {exc}",
                    route="run_migrated_manifest_batch",
                    partial_results=tuple(partial_outcomes),
                    cause=exc,
                ) from exc
            results.append(
                BatchSubmissionResult(
                    status="fail",
                    project_id=project.project_id,
                    prompt_idx=item.index,
                    prompt_hash=prompt_hash,
                    images=(),
                    error=exc,
                )
            )

    return await _download_results(
        client=client,
        prompts=prompts,
        results=results,
        output_dir=output_dir,
        profile_name=profile_name,
        profile_dir=profile_dir,
        recorder=recorder,
        continue_on_error=continue_on_error,
    )


# ---------------------------------------------------------------------------
# Slice 3.1 Main Feature: `gflow image edit` (crop / mask / annotate / erase / prompt)
# ---------------------------------------------------------------------------


def _is_generative_edit(req: ImageEditRequest) -> bool:
    return bool(
        req.prompt
        or req.erase
        or req.mask_path is not None
        or req.annotate_path is not None
        or req.refs
        or req.characters
        or req.instructions
    )


def _resolve_edit_output_path(
    *,
    out_dir: Path | None,
    out_file: Path | None,
    media_id: str,
    index: int,
    total: int,
    ext: str,
) -> Path | None:
    if out_file is not None:
        if total == 1:
            return out_file
        return out_file.with_name(f"{out_file.stem}_{index}{out_file.suffix or ext}")
    if out_dir is not None:
        safe_id = validate_job_id(media_id)
        out_dir.mkdir(parents=True, exist_ok=True)
        suffix = f"_{index}" if total > 1 else ""
        return out_dir / f"{safe_id}{suffix}{ext}"
    return None


async def _save_verified_image_bytes(
    raw: bytes,
    *,
    out_dir: Path | None,
    out_file: Path | None,
    media_id: str,
    index: int,
    total: int,
) -> Path | None:
    ext = extension_from_magic(raw[:12])
    if ext is None:
        return None
    dest = _resolve_edit_output_path(
        out_dir=out_dir,
        out_file=out_file,
        media_id=media_id,
        index=index,
        total=total,
        ext=ext,
    )
    if dest is None:
        return None
    dest.parent.mkdir(parents=True, exist_ok=True)
    await asyncio.to_thread(dest.write_bytes, raw)
    return dest


async def _download_verified_output(
    *,
    profile_dir: Path,
    project_id: str,
    media_id: str,
    signed_url: str | None,
    out_dir: Path | None,
    out_file: Path | None,
    index: int,
    total: int,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> Path | None:
    if out_dir is None and out_file is None:
        return None
    if signed_url and _is_allowed_download_host(signed_url) and not _lumen_wire._direct_wire_disabled(settings):
        async with httpx.AsyncClient(
            follow_redirects=False,
            trust_env=False,
            timeout=httpx.Timeout(_DOWNLOAD_TIMEOUT_S, connect=10.0),
        ) as hc:
            resp = await hc.get(signed_url)
            if resp.status_code == 200 and resp.content:
                saved = await _save_verified_image_bytes(
                    resp.content,
                    out_dir=out_dir,
                    out_file=out_file,
                    media_id=media_id,
                    index=index,
                    total=total,
                )
                if saved is not None:
                    return saved
    if active_client is not None:
        raw = await _fetch_remote_image_bytes(
            profile_dir,
            project_id,
            media_id,
            settings=settings,
            active_client=active_client,
        )
        return await _save_verified_image_bytes(
            raw,
            out_dir=out_dir,
            out_file=out_file,
            media_id=media_id,
            index=index,
            total=total,
        )
    if out_file is None and total == 1 and out_dir is not None:
        out_dir.mkdir(parents=True, exist_ok=True)
        dest_hint: Path | None = out_dir
    else:
        dest_hint = _resolve_edit_output_path(
            out_dir=out_dir,
            out_file=out_file,
            media_id=media_id,
            index=index,
            total=total,
            ext=".png",
        )
    downloaded = await lumen_media.download_remote_media(
        profile_dir,
        media_id=media_id,
        project_id=project_id,
        out=dest_hint,
        settings=settings,
    )
    return downloaded.path


async def _prepare_masked_or_annotated_base(
    client: FlowApiClient,
    *,
    profile_dir: Path,
    project_id: str,
    working_media_id: str,
    working_wf_id: str,
    local_bytes: bytes | None,
    request: ImageEditRequest,
    settings: Settings,
) -> str:
    if request.mask_path is None and request.annotate_path is None:
        return working_media_id
    base_bytes = local_bytes or await _fetch_remote_image_bytes(
        profile_dir,
        project_id,
        working_media_id,
        settings=settings,
        active_client=client,
    )
    if request.mask_path is not None:
        mask_bytes = await asyncio.to_thread(request.mask_path.read_bytes)
        comp_bytes, _, _ = await asyncio.to_thread(composite_mask_overlay, base_bytes, mask_bytes)
        label = f"masked-{secrets.token_hex(4)}.png"
    else:
        assert request.annotate_path is not None
        ov_bytes = await asyncio.to_thread(request.annotate_path.read_bytes)
        comp_bytes, _, _ = await asyncio.to_thread(
            composite_annotation_overlay, base_bytes, ov_bytes
        )
        label = f"annotated-{secrets.token_hex(4)}.png"
    hidden_ref = await _post_hidden_upload(
        client,
        profile_dir=profile_dir,
        project_id=project_id,
        image_bytes=comp_bytes,
        display_name=label,
        workflow_id=working_wf_id,
        is_hidden=True,
    )
    return hidden_ref.name


async def _collect_edit_outputs(
    *,
    profile_dir: Path,
    project_id: str,
    working_wf_id: str,
    generated: Sequence[GeneratedImage],
    request: ImageEditRequest,
    settings: Settings,
    active_client: FlowApiClient | None = None,
) -> tuple[EditedImageItem, ...]:
    items: list[EditedImageItem] = []
    total = len(generated)
    for idx, img in enumerate(generated, start=1):
        saved = await _download_verified_output(
            profile_dir=profile_dir,
            project_id=project_id,
            media_id=img.media_name,
            signed_url=img.fife_url,
            out_dir=request.out_dir,
            out_file=request.out_file,
            index=idx,
            total=total,
            settings=settings,
            active_client=active_client,
        )
        w, h = img.dimensions
        items.append(
            EditedImageItem(
                media_id=img.media_name,
                workflow_id=img.workflow_id or working_wf_id,
                seed=img.seed,
                width=w or None,
                height=h or None,
                path=saved,
            )
        )
    return tuple(items)


async def _finish_crop_only_result(
    *,
    profile_dir: Path,
    project_id: str,
    source: ResolvedRemoteImage,
    cropped: CropMediaResult,
    request: ImageEditRequest,
    settings: Settings,
    active_client: FlowApiClient | None = None,
) -> ImageEditResult:
    saved = await _download_verified_output(
        profile_dir=profile_dir,
        project_id=project_id,
        media_id=cropped.media_id,
        signed_url=cropped._download_url,  # noqa: SLF001
        out_dir=request.out_dir,
        out_file=request.out_file,
        index=1,
        total=1,
        settings=settings,
        active_client=active_client,
    )
    return ImageEditResult(
        mode="crop",
        project_id=project_id,
        source_media_id=source.media_id,
        source_workflow_id=source.workflow_id,
        cropped_media_id=cropped.media_id,
        model=None,
        aspect=None,
        images=(
            EditedImageItem(
                media_id=cropped.media_id,
                workflow_id=cropped.workflow_id,
                width=cropped.width,
                height=cropped.height,
                path=saved,
            ),
        ),
        charged="no",
    )


# This is made by Lumen.
async def edit_image(
    profile_dir: Path,
    request: ImageEditRequest,
    *,
    settings: Settings | None = None,
) -> ImageEditResult:
    """Execute ``gflow image edit`` (crop, prompt edit, erase, mask, annotate, refs, chars)."""
    from gflow_cli.api.client import FlowApiClient  # noqa: PLC0415

    resolved_settings = settings or get_settings()
    generative = _is_generative_edit(request)
    is_local_target = not is_media_uuid(request.target)
    if not generative and not is_local_target:
        if not request.project_id:
            msg = "--project is required when editing a remote Flow media/workflow UUID."
            raise ConfigurationError(msg)
        return await _run_remote_crop_only(profile_dir, request=request, settings=resolved_settings)

    async with FlowApiClient(profile_dir=profile_dir, settings=resolved_settings) as client:
        project_id = (
            request.project_id
            or (await client.create_project(title="gflow-cli image edit")).project_id
        )
        source, local_bytes = await _resolve_edit_source(
            client,
            profile_dir=profile_dir,
            project_id=project_id,
            target=request.target,
            is_local=is_local_target,
            settings=resolved_settings,
        )
        working_media_id, working_wf_id = source.media_id, source.workflow_id
        cropped_result: CropMediaResult | None = None
        if request.crop_rect is not None or request.crop_aspect is not None:
            box = _compute_crop_box(
                crop_rect=request.crop_rect,
                crop_aspect=request.crop_aspect,
                width=source.width,
                height=source.height,
            )
            cropped_result = await crop_remote_image_rpc(
                profile_dir,
                project_id=project_id,
                media_id=working_media_id,
                workflow_id=working_wf_id,
                crop_box=box,
                settings=resolved_settings,
                active_client=client,
            )
            working_media_id, working_wf_id = cropped_result.media_id, cropped_result.workflow_id
            local_bytes = None
        if not generative:
            assert cropped_result is not None
            return await _finish_crop_only_result(
                profile_dir=profile_dir,
                project_id=project_id,
                source=source,
                cropped=cropped_result,
                request=request,
                settings=resolved_settings,
                active_client=client,
            )

        base_media_id = await _prepare_masked_or_annotated_base(
            client,
            profile_dir=profile_dir,
            project_id=project_id,
            working_media_id=working_media_id,
            working_wf_id=working_wf_id,
            local_bytes=local_bytes,
            request=request,
            settings=resolved_settings,
        )
        extra_uuids = [ImageRef(name=r) for r in request.refs if is_media_uuid(r)]
        extra_paths = [Path(r).resolve(strict=True) for r in request.refs if not is_media_uuid(r)]
        resolved_refs, resolved_chars = await resolve_studio_inputs(
            client,
            profile_dir=profile_dir,
            project_id=project_id,
            refs=extra_uuids,
            ref_paths=extra_paths,
            extra_characters=request.characters,
            settings=resolved_settings,
        )
        final_prompt = build_edit_prompt(
            request.prompt,
            erase=request.erase,
            has_mask=request.mask_path is not None,
            has_annotate=request.annotate_path is not None,
            instructions=request.instructions,
        )
        generated = await _send_studio_ogiz0b(
            client,
            profile_dir=profile_dir,
            project_id=project_id,
            prompt=final_prompt,
            model=request.model,
            aspect=request.aspect,
            count=request.count,
            base_media_id=base_media_id,
            workflow_id=working_wf_id,
            references=tuple((r.name, r.display_name) for r in resolved_refs),
            characters=tuple(resolved_chars),
            thinking_level=request.thinking_level,
        )
        items = await _collect_edit_outputs(
            profile_dir=profile_dir,
            project_id=project_id,
            working_wf_id=working_wf_id,
            generated=generated,
            request=request,
            settings=resolved_settings,
            active_client=client,
        )
        return ImageEditResult(
            mode=_describe_edit_mode(request),
            project_id=project_id,
            source_media_id=source.media_id,
            source_workflow_id=source.workflow_id,
            cropped_media_id=cropped_result.media_id if cropped_result else None,
            model=request.model.value,
            aspect=request.aspect.value if request.aspect is not None else "original",
            images=items,
            charged=(
                "no"
                if request.model in (Model.NARWHAL, Model.HARBOR_SEAL, Model.BELUGA_THINKING_MED)
                else "yes"
            ),
        )


def _describe_edit_mode(req: ImageEditRequest) -> str:
    parts: list[str] = []
    if req.crop_rect or req.crop_aspect:
        parts.append("crop")
    if req.erase:
        parts.append("erase")
    elif req.mask_path is not None:
        parts.append("mask")
    elif req.annotate_path is not None:
        parts.append("annotate")
    elif req.prompt:
        parts.append("edit")
    return "+".join(parts) or "edit"


def _compute_crop_box(
    *,
    crop_rect: str | None,
    crop_aspect: str | None,
    width: int | None,
    height: int | None,
) -> CropBox:
    if crop_rect is not None:
        return parse_crop_rect(crop_rect, width=width, height=height)
    assert crop_aspect is not None
    if not width or not height:
        msg = "Cannot compute --crop-aspect: source image dimensions are unavailable."
        raise ConfigurationError(msg)
    return crop_box_for_aspect(width, height, crop_aspect)


async def _run_remote_crop_only(
    profile_dir: Path,
    *,
    request: ImageEditRequest,
    settings: Settings,
) -> ImageEditResult:
    assert request.project_id is not None
    source = await resolve_remote_image_target(
        profile_dir, request.project_id, request.target, settings=settings
    )
    box = _compute_crop_box(
        crop_rect=request.crop_rect,
        crop_aspect=request.crop_aspect,
        width=source.width,
        height=source.height,
    )
    cropped = await crop_remote_image_rpc(
        profile_dir,
        project_id=request.project_id,
        media_id=source.media_id,
        workflow_id=source.workflow_id,
        crop_box=box,
        settings=settings,
    )
    return await _finish_crop_only_result(
        profile_dir=profile_dir,
        project_id=request.project_id,
        source=source,
        cropped=cropped,
        request=request,
        settings=settings,
    )


async def _resolve_edit_source(
    client: FlowApiClient,
    *,
    profile_dir: Path,
    project_id: str,
    target: str,
    is_local: bool,
    settings: Settings,
) -> tuple[ResolvedRemoteImage, bytes | None]:
    if not is_local:
        resolved = await resolve_remote_image_target(
            profile_dir, project_id, target, settings=settings, active_client=client
        )
        return resolved, None
    path = Path(target).resolve(strict=True)
    await validate_image_file(path)
    raw_bytes = await asyncio.to_thread(path.read_bytes)
    uploaded = await client.upload_reference_in_place(project_id=project_id, path=path)
    if uploaded is None:
        uploaded = await _post_hidden_upload(
            client,
            profile_dir=profile_dir,
            project_id=project_id,
            image_bytes=raw_bytes,
            display_name=f"{path.stem}-{secrets.token_hex(4)}{path.suffix}",
            is_hidden=False,
        )
    resolved = await resolve_remote_image_target(
        profile_dir, project_id, uploaded.name, settings=settings, active_client=client
    )
    return resolved, raw_bytes


# This is made by Lumen. (end)
