# pyright: reportPrivateUsage=false
"""Lumen video studio direct transport on flow.google.com (Slice 3.2).

# This is made by Lumen.

Implements:
* Remote UUID / ``@Name`` / ``--character`` resolution for ``video t2v`` / ``i2v`` / ``r2v``
  (including uncatalogued remote media/workflow UUIDs via ``as29s`` / ``Zzl0ze`` and characters
  via ``wDg3C`` / ``Zzl0ze``).
* Direct ``jIps6`` ``video edit`` supporting remote video UUIDs + 0..5 local/UUID ``--ref``
  images + ``--character`` + 360p/720p resolution.
* Direct multi-segment ``fZytfe`` ``video extend`` chaining (``1..30`` segments, chaining
  segment ``k``'s output ``media_id`` into segment ``k+1``), with cumulative pre-submit
  ``HTrJv`` credit-cap enforcement BEFORE submitting segment 1.
* Native Flow Camera Controls (``gflow video camera`` + generation-time presets) validated
  strictly against Flow's bundle-verified ``_.Qjb`` (8 motions) and ``_.Pjb`` (7 positions).
* Fail-closed ``--max-credits`` pre-submit enforcement via live ``nzlxg`` + ``HTrJv`` and
  0-credit ``--dry-run`` planning with sanitized wire payload previews.
"""

# This is made by Lumen.
from __future__ import annotations

import asyncio
import random
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

import httpx
import structlog

from gflow_cli.api import flow_wire
from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.credit_cap import enforce_credit_cap
from gflow_cli.api.submit_policy import (
    Accepted,
    DirectAttemptEnded,
    Indeterminate,
    NotSent,
    RefusedNotBilled,
    classify_reply,
    not_sent,
)
from gflow_cli.api.transports import (
    lumen_image_edit,
    lumen_media,
    lumen_quotas,
    lumen_scene_extend,
)
from gflow_cli.api.transports._common import recoverable_clip_hint
from gflow_cli.api.transports._lumen_video_wire import (
    CAMERA_WIRE_STATUS,
    EDIT_VIDEO_RPC,
    EXTEND_VIDEO_RPC,
    POLL_VIDEO_RPC,
    VIDEO_SEED_UNSUPPORTED_NOTE,
    VIDEO_WRITE_RPCS,
    CameraPreset,
    ExtendChainStudioResult,
    ExtendSegmentItem,
    ResolvedCharacterRef,
    ResolvedMediaRef,
    ResolvedRemoteVideo,
    VideoCameraResult,
    VideoCatalogUsage,
    VideoCreditQuote,
    VideoDryRunPlan,
    VideoOperationKind,
    build_interpolation_payload,
    build_references_payload,
    build_start_frame_payload,
    build_t2v_payload,
    build_video_edit_payload,
    build_video_extend_payload,
    compose_camera_prompt,
    encode_video_rpc_body,
    extract_at_mentions,
    frame_crop_for_video,
    parse_htrjv_default_video_family,
    parse_htrjv_video_usages,
    parse_video_metadata_from_row,
    resolve_camera_motion,
    resolve_camera_position,
    sanitize_wire_preview,
    select_video_usage_and_quote,
)
from gflow_cli.api.transports._mc_common import _submit_refusal
from gflow_cli.api.transports._mc_upload_video import upload_video_for_mention
from gflow_cli.api.transports._ui_common import _is_allowed_download_host
from gflow_cli.api.transports.batchexecute import (
    GenerationRecord,
    generation_record,
    parse_frames,
)
from gflow_cli.api.transports.direct_http._gateway import (
    _CONNECT_ERRORS,
    _client,
    _first_line,
    _post_request,
)
from gflow_cli.api.transports.direct_http._mint import PageTokenSource
from gflow_cli.api.transports.direct_http._parse import (
    existing_record,
    failed_record,
    original_video_url,
)
from gflow_cli.api.transports.direct_http._session import _session_headers, _shell
from gflow_cli.api.transports.direct_http._transport import DirectHttpTransport
from gflow_cli.api.transports.frame_builder import build_rpc_body
from gflow_cli.api.transports.migrated_recover import _verify
from gflow_cli.api.transports.ui_automation import UiAutomationTransport
from gflow_cli.api.video import (
    MAX_EDIT_REFERENCE_IMAGES,
    VideoModel,
    VideoResult,
    VideoStarted,
    VideoStatus,
    is_media_uuid,
)
from gflow_cli.api.video_extend import MAX_EXTEND_REFERENCE_IMAGES
from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import (
    ConfigurationError,
    ContentPolicyError,
    FlowApiError,
    GFlowError,
    MediaDownloadError,
    NetworkError,
    TransportTimeoutError,
    WireFormatError,
)
from gflow_cli.services.video_assembly import assemble_videos

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from types import TracebackType

    from playwright.async_api import Page

    from gflow_cli.api.submit_policy import RecaptchaTokenSource
    from gflow_cli.api.video import VideoStartedCallback

log = structlog.get_logger(__name__)

# This is made by Lumen.
_GRPC_NOT_FOUND = 5
_POLL_TIMEOUT_S = 600.0
_POLL_INTERVAL_S = 5.0
_DOWNLOAD_TIMEOUT_S = 180.0
_DRY_RUN_PLACEHOLDER = "<pending-recaptcha>"
_RECONCILE_HINT = (
    "Flow may have accepted this video request before the error, so gflow did not resend "
    "it. Check the project in Flow for the new clip before running the command again."
)


def _as_list(node: object) -> list[Any] | None:
    return cast("list[Any]", node) if isinstance(node, list) else None


def _mint_source_for(
    client: FlowApiClient,
    page: Page,
    project_id: str,
    override: RecaptchaTokenSource | None,
) -> RecaptchaTokenSource:
    if override is not None:
        return override
    transport = client.transport
    if isinstance(transport, DirectHttpTransport) and transport._page is not None:
        return transport._source_for(transport._page).for_project(project_id)
    return PageTokenSource(page, lock=asyncio.Lock()).for_project(project_id)


@dataclass(frozen=True)
class _RuntimeCtx:
    """Bundled runtime handles shared across resolvers, uploads, and direct submits."""

    profile_dir: Path
    project_id: str | None
    settings: Settings
    active_client: FlowApiClient | None = None
    page: Page | None = None
    tokens: RecaptchaTokenSource | None = None
    http_transport: httpx.AsyncBaseTransport | None = None


# ---------------------------------------------------------------------------
# Phase-tracked batchexecute attempt for Lumen's 6 verified video write RPCs
# (keeps upstream direct_http._gateway.WRITE_RPCIDS completely untouched!)
# ---------------------------------------------------------------------------


# This is made by Lumen.
class _LumenVideoSubmitAttempt:
    """Phase-tracked billed write attempt for ``VIDEO_WRITE_RPCS`` (never resends post-send)."""

    def __init__(
        self, rpc_id: str, noun: str, profile_dir: Path, token_source: RecaptchaTokenSource
    ) -> None:
        if rpc_id not in VIDEO_WRITE_RPCS:
            raise ValueError(f"Refusing to build submit attempt for unverified RPC {rpc_id!r}.")
        self.rpc_id = rpc_id
        self.noun = noun
        self.sent = False
        self._profile_dir = profile_dir
        self._token_source = token_source

    async def __aenter__(self) -> _LumenVideoSubmitAttempt:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if not self.sent or not isinstance(exc, Exception):
            return
        if isinstance(exc, ContentPolicyError):
            return
        if isinstance(exc, DirectAttemptEnded) and not isinstance(exc.outcome, NotSent):
            return
        outcome = Indeterminate(
            rpcid=self.rpc_id, cause=f"{type(exc).__name__} ({_first_line(exc)})"
        )
        if isinstance(exc, GFlowError):
            exc.retryable = False
            log.warning("lumen.video.indeterminate", rpcid=outcome.rpcid, cause=outcome.cause)
            raise DirectAttemptEnded(outcome, error=exc) from exc
        cause = outcome.reason if isinstance(outcome, NotSent) else outcome.cause
        raise DirectAttemptEnded(
            outcome,
            error=NetworkError(
                detail=f"{cause} on a {self.noun}; not resent",
                status=outcome.status,
                route=f"batchexecute:{self.rpc_id}",
                next_action="reconcile",
                remediation_hint=_RECONCILE_HINT,
            ),
        ) from exc

    async def mint(self) -> str:
        """Mint a ``VIDEO_GENERATION`` reCAPTCHA token before sending."""
        try:
            return await self._token_source.mint("VIDEO_GENERATION")
        except DirectAttemptEnded:
            raise
        except Exception as exc:
            raise not_sent(f"mint_failure:{type(exc).__name__}") from exc

    async def send(self, client: httpx.AsyncClient, request: httpx.Request) -> httpx.Response:
        """Send the billed write once, classifying Accepted vs RefusedNotBilled vs Indeterminate."""
        rpcid = request.url.params.get("rpcids", "")
        if rpcid not in VIDEO_WRITE_RPCS:
            raise ValueError(f"refusing to send {rpcid!r}: not a verified Lumen video write RPC")
        try:
            response = await self._open(client, request)
        except _CONNECT_ERRORS:
            try:
                response = await self._open(client, request)
            except _CONNECT_ERRORS as exc:
                raise not_sent(f"connect:{type(exc).__name__}") from exc
        outcome = classify_reply(rpcid, response.status_code, response.text)
        if isinstance(outcome, Accepted):
            return response
        flow_wire.forget_tokens(self._profile_dir)
        if isinstance(outcome, RefusedNotBilled):
            raise DirectAttemptEnded(outcome, error=_submit_refusal(response.text, (rpcid,)))
        cause = outcome.reason if isinstance(outcome, NotSent) else outcome.cause
        raise DirectAttemptEnded(
            outcome,
            error=NetworkError(
                detail=f"{cause} on a {self.noun}; not resent",
                status=outcome.status if isinstance(outcome, Indeterminate) else None,
                route=f"batchexecute:{rpcid}",
                next_action="reconcile",
                remediation_hint=_RECONCILE_HINT,
            ),
        )

    async def _open(self, client: httpx.AsyncClient, request: httpx.Request) -> httpx.Response:
        self.sent = True
        try:
            return await client.send(request)
        except _CONNECT_ERRORS:
            self.sent = False
            raise


# ---------------------------------------------------------------------------
# Live remote resolvers (0 credits, active-client reuse)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def supports_lumen_video_direct(client: FlowApiClient) -> bool:
    """True when ``client`` holds a real migrated browser transport (not a unit-test mock)."""
    return isinstance(
        getattr(client, "transport", None), (DirectHttpTransport, UiAutomationTransport)
    )


# This is made by Lumen.
async def fetch_live_catalog_and_entitlements(
    profile_dir: Path,
    *,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> tuple[int, int | None, str, tuple[VideoCatalogUsage, ...]]:
    """Read live ``nzlxg`` + ``HTrJv`` (0 credits): ``(tier, credits, default_fam, usages)``."""
    cfg = settings or get_settings()

    async def _direct(client: httpx.AsyncClient, headers: dict[str, str]) -> tuple[Any, Any]:
        c_raw = await lumen_media._direct_rpc(
            client,
            profile_dir,
            headers,
            lumen_quotas.CREDITS_RPC,
            lumen_quotas.build_credits_payload(),
            source_path="/",
            target_label="credits",
        )
        m_raw = await lumen_media._direct_rpc(
            client,
            profile_dir,
            headers,
            lumen_quotas.MODEL_CATALOG_RPC,
            lumen_quotas.build_model_catalog_payload(),
            source_path="/",
            target_label="model catalog",
        )
        return c_raw, m_raw

    async def _page(page: Any) -> tuple[Any, Any]:
        c_raw = await lumen_media._page_rpc(
            page,
            lumen_quotas.CREDITS_RPC,
            lumen_quotas.build_credits_payload(),
            source_path="/",
            target_label="credits",
        )
        m_raw = await lumen_media._page_rpc(
            page,
            lumen_quotas.MODEL_CATALOG_RPC,
            lumen_quotas.build_model_catalog_payload(),
            source_path="/",
            target_label="model catalog",
        )
        return c_raw, m_raw

    credits_raw, catalog_raw = await lumen_image_edit._run_with_client_or_fallback(
        profile_dir,
        active_client=active_client,
        settings=cfg,
        direct_fn=_direct,
        page_fn=_page,
        op_name="video_catalog_quote",
    )
    entitlements = lumen_quotas.parse_nzlxg_entitlements(credits_raw)
    tier = entitlements.service_tier_code or 3
    return (
        tier,
        entitlements.credits,
        parse_htrjv_default_video_family(catalog_raw, service_tier=tier),
        parse_htrjv_video_usages(catalog_raw),
    )


# This is made by Lumen.
async def resolve_remote_video_target(
    profile_dir: Path,
    project_id: str,
    target_id: str,
    *,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
) -> ResolvedRemoteVideo:
    """Resolve a remote Flow video by media UUID (``rec[0]``) or workflow UUID (``rec[2]``)."""
    target = target_id.strip()

    async def _direct(client: httpx.AsyncClient, headers: dict[str, str]) -> ResolvedRemoteVideo:
        async def _call(rpcid: str, payload: list[Any], src: str, label: str | None) -> Any:
            return await lumen_media._direct_rpc(
                client, profile_dir, headers, rpcid, payload, source_path=src, target_label=label
            )

        return await _resolve_video_via_rpc(_call, project_id, target)

    async def _page(page: Any) -> ResolvedRemoteVideo:
        async def _call(rpcid: str, payload: list[Any], src: str, label: str | None) -> Any:
            return await lumen_media._page_rpc(
                page, rpcid, payload, source_path=src, target_label=label
            )

        return await _resolve_video_via_rpc(_call, project_id, target)

    return await lumen_image_edit._run_with_client_or_fallback(
        profile_dir,
        active_client=active_client,
        settings=settings,
        direct_fn=_direct,
        page_fn=_page,
        op_name="resolve_remote_video",
    )


async def _resolve_video_via_rpc(
    call_rpc: Any, project_id: str, target_id: str
) -> ResolvedRemoteVideo:
    source_path = f"/project/{project_id}"
    raw_media = await lumen_image_edit._try_get_media_rpc(call_rpc, target_id, source_path)
    raw_project = await call_rpc(
        lumen_media.PROJECT_READ_RPC,
        lumen_media.build_project_read_payload(project_id),
        source_path,
        f"Project {project_id!r}",
    )
    items = lumen_media.parse_project_media(project_id, raw_project)
    workflows = _workflow_primary_map(raw_project)
    raw_media_list = _as_list(raw_media)
    if raw_media_list is not None:
        return _video_from_as29s(
            raw_media_list, items=items, project_id=project_id, target_id=target_id
        )
    return _video_from_project_payload(
        raw_project, items=items, workflows=workflows, project_id=project_id, target_id=target_id
    )


def _workflow_primary_map(raw_project: object) -> dict[str, str]:
    result: dict[str, str] = {}
    proj_list = _as_list(raw_project)
    if not proj_list or len(proj_list) < 2:
        return result
    wf_list = _as_list(proj_list[1])
    if wf_list is None:
        return result
    for raw_wf in wf_list:
        wf = _as_list(raw_wf)
        if not wf or len(wf) < 4:
            continue
        wf_id = wf[0] if isinstance(wf[0], str) else None
        meta = _as_list(wf[3])
        primary = meta[4] if meta and len(meta) > 4 and isinstance(meta[4], str) else None
        if wf_id and primary:
            result[wf_id] = primary
    return result


def _video_from_as29s(
    raw_media: list[Any],
    *,
    items: list[lumen_media.RemoteMediaItem],
    project_id: str,
    target_id: str,
) -> ResolvedRemoteVideo:
    parsed_kind = lumen_media._media_kind(raw_media)
    row_project = raw_media[1] if len(raw_media) > 1 and isinstance(raw_media[1], str) else ""
    if row_project and row_project != project_id:
        raise FlowApiError(
            f"Video {target_id!r} does not belong to project {project_id!r}",
            status=404,
            code=_GRPC_NOT_FOUND,
            route=f"batchexecute:{lumen_media.GET_MEDIA_RPC}",
            charged="no",
        )
    if parsed_kind != "video":
        raise ConfigurationError(f"Media {target_id!r} is a {parsed_kind}, expected a video.")
    media_id = raw_media[0] if isinstance(raw_media[0], str) else target_id
    title = next((it.title for it in items if it.media_id == media_id and it.title), "")
    resolved = parse_video_metadata_from_row(raw_media, project_id=project_id, fallback_title=title)
    if resolved is None:
        raise WireFormatError(
            detail=f"batchexecute as29s returned unreadable video record for {target_id!r}",
            route="batchexecute:as29s",
        )
    return resolved


def _video_from_project_payload(
    raw_project: object,
    *,
    items: list[lumen_media.RemoteMediaItem],
    workflows: dict[str, str],
    project_id: str,
    target_id: str,
) -> ResolvedRemoteVideo:
    proj_list = _as_list(raw_project)
    raw_rows = _as_list(proj_list[2]) if proj_list and len(proj_list) > 2 else []
    preferred_media = workflows.get(target_id)
    matched_rows: list[list[Any]] = []
    for raw_r in raw_rows or []:
        row = _as_list(raw_r)
        if row is not None and len(row) >= 3 and (row[0] == target_id or row[2] == target_id):
            matched_rows.append(row)
    if not matched_rows:
        raise FlowApiError(
            f"Video {target_id!r} not found in project {project_id!r}",
            status=404,
            code=_GRPC_NOT_FOUND,
            route=f"batchexecute:{lumen_media.PROJECT_READ_RPC}",
            charged="no",
        )
    chosen_row = next(
        (r for r in matched_rows if preferred_media and r[0] == preferred_media), matched_rows[0]
    )
    kind = lumen_media._media_kind(chosen_row)
    if kind != "video":
        raise ConfigurationError(f"Target {target_id!r} is a {kind}, expected a video.")
    mid = str(chosen_row[0])
    title = next((it.title for it in items if it.media_id == mid and it.title), "")
    resolved = parse_video_metadata_from_row(
        chosen_row, project_id=project_id, fallback_title=title
    )
    if resolved is None:
        raise WireFormatError(
            detail=f"batchexecute Zzl0ze returned unreadable video record for {target_id!r}",
            route="batchexecute:Zzl0ze",
        )
    return resolved


async def _resolve_image_ref(
    value: str, ctx: _RuntimeCtx, *, aspect_slot: int, dry_run: bool
) -> ResolvedMediaRef:
    cleaned = value.strip()
    if is_media_uuid(cleaned):
        if ctx.project_id is None:
            raise ConfigurationError(
                f"--project is required when referencing remote Flow UUID {cleaned!r}."
            )
        remote = await lumen_image_edit.resolve_remote_image_target(
            ctx.profile_dir,
            ctx.project_id,
            cleaned,
            settings=ctx.settings,
            active_client=ctx.active_client,
        )
        return ResolvedMediaRef(
            media_id=remote.media_id,
            display_name=remote.display_name,
            crop=frame_crop_for_video(remote.width, remote.height, aspect_slot=aspect_slot),
            source_kind="remote_uuid",
        )
    path = Path(cleaned).expanduser().resolve(strict=True)
    if dry_run:
        return ResolvedMediaRef(
            media_id=f"<pending-upload:{path.name}>",
            display_name=path.stem,
            crop=None,
            source_kind="pending_local",
        )
    if ctx.project_id is None or ctx.page is None or ctx.tokens is None:
        raise ConfigurationError("Active Flow session and project_id required to upload images.")
    uploaded_id, display_name, dims = await _upload_local_image(path, ctx)
    return ResolvedMediaRef(
        media_id=uploaded_id,
        display_name=display_name,
        crop=frame_crop_for_video(dims[0], dims[1], aspect_slot=aspect_slot),
        source_kind="local_upload",
    )


async def _upload_local_image(
    path: Path, ctx: _RuntimeCtx
) -> tuple[str, str, tuple[int | None, int | None]]:
    from PIL import Image

    assert ctx.project_id is not None and ctx.active_client is not None
    with Image.open(path) as img:
        width, height = img.size
    raw_bytes = await asyncio.to_thread(path.read_bytes)
    uploaded = await lumen_image_edit._post_hidden_upload(
        ctx.active_client,
        profile_dir=ctx.profile_dir,
        project_id=ctx.project_id,
        image_bytes=raw_bytes,
        display_name=path.name,
        is_hidden=False,
    )
    return uploaded.name, path.stem, (width, height)


def _split_explicit_entities(
    character_selectors: Sequence[str],
    entity_ids: Sequence[str],
    entity_names: Sequence[str],
) -> tuple[list[ResolvedCharacterRef], list[str], set[str]]:
    resolved: list[ResolvedCharacterRef] = []
    selectors: list[str] = [s.strip() for s in character_selectors if s.strip()]
    seen_ids: set[str] = set()
    for idx, eid in enumerate(entity_ids):
        clean_id = eid.strip()
        if not clean_id:
            continue
        name = entity_names[idx].strip() if idx < len(entity_names) else ""
        if name:
            resolved.append(ResolvedCharacterRef(entity_id=clean_id, display_name=name))
            seen_ids.add(clean_id)
        else:
            selectors.append(clean_id)
    return resolved, selectors, seen_ids


async def _resolve_selector_batch(
    ctx: _RuntimeCtx,
    selectors: Sequence[str],
    seen_ids: set[str],
    *,
    strict: bool,
) -> list[ResolvedCharacterRef]:
    if not selectors or ctx.project_id is None:
        return []
    out: list[ResolvedCharacterRef] = []
    for selector in selectors:
        try:
            eid, name = await lumen_image_edit.resolve_remote_character(
                ctx.profile_dir,
                ctx.project_id,
                selector,
                settings=ctx.settings,
                active_client=ctx.active_client,
            )
        except (ConfigurationError, FlowApiError):
            if strict:
                raise
            continue
        if eid not in seen_ids:
            seen_ids.add(eid)
            out.append(ResolvedCharacterRef(entity_id=eid, display_name=name))
    return out


async def _resolve_characters_and_mentions(
    ctx: _RuntimeCtx,
    prompt: str,
    character_selectors: Sequence[str],
    entity_ids: Sequence[str] = (),
    entity_names: Sequence[str] = (),
) -> tuple[ResolvedCharacterRef, ...]:
    resolved, selectors, seen_ids = _split_explicit_entities(
        character_selectors, entity_ids, entity_names
    )
    if selectors and ctx.project_id is None:
        raise ConfigurationError("--project is required when referencing Flow characters.")
    resolved.extend(await _resolve_selector_batch(ctx, selectors, seen_ids, strict=True))
    mentions = extract_at_mentions(prompt)
    resolved.extend(await _resolve_selector_batch(ctx, mentions, seen_ids, strict=False))
    return tuple(resolved)


# ---------------------------------------------------------------------------
# Pre-submit budget enforcement (fail-closed at 0 credits)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def enforce_video_credit_budget(quote: VideoCreditQuote, *, max_credits: int | None) -> None:
    """Enforce ``--max-credits`` AND live balance BEFORE minting or sending any write."""
    enforce_credit_cap(
        quoted=quote.total_credits,
        max_credits=max_credits,
        route=f"batchexecute:{quote.rpc_id}",
    )
    if quote.account_credits is not None and quote.account_credits < quote.total_credits:
        raise ConfigurationError(
            f"Insufficient credits: {quote.operation} ({quote.wire_key}, qty={quote.quantity}) "
            f"requires {quote.total_credits} credits, account balance is {quote.account_credits}. "
            "Nothing was submitted."
        )


# ---------------------------------------------------------------------------
# Low-level direct HTTP submit + jwpduf poll + as29s magic-verified download
# ---------------------------------------------------------------------------


async def _submit_poll_download_video(
    ctx: _RuntimeCtx,
    *,
    rpc_id: str,
    noun: str,
    payload: list[object],
    out_dir: Path,
    output_file: Path | None,
    download: bool = True,
    on_started: VideoStartedCallback | None = None,
    poll_timeout_s: float = _POLL_TIMEOUT_S,
    poll_interval_s: float = _POLL_INTERVAL_S,
    source_path: str | None = None,
) -> tuple[GenerationRecord, Path | None]:
    """Mint, send ONE billed video RPC, poll ``jwpduf``, and download verified MP4 via ``as29s``."""
    assert ctx.project_id is not None and ctx.page is not None and ctx.tokens is not None
    attempt = _LumenVideoSubmitAttempt(rpc_id, noun, ctx.profile_dir, ctx.tokens)
    try:
        async with _client(ctx.http_transport) as client, attempt:
            shell = await _shell(client, ctx.page, ctx.profile_dir)
            token = await attempt.mint()
            body = encode_video_rpc_body(rpc_id, _inject_recaptcha_token(payload, token), shell.at)
            source = source_path or f"/project/{ctx.project_id}"
            headers = await _session_headers(ctx.page, ctx.profile_dir)
            response = await attempt.send(
                client, _post_request(rpc_id, source, shell, headers, body)
            )
            submitted = _parse_submit_record(rpc_id, response.text)
            log.info(
                "lumen.video.submitted",
                rpc_id=rpc_id,
                status=response.status_code,
                media_id=submitted.workflow_id,
                workflow_id=submitted.media_id,
            )
            if on_started is not None:
                maybe = on_started(
                    VideoStarted(
                        media_id=submitted.workflow_id,
                        project_id=ctx.project_id,
                        flow_operation_id=submitted.workflow_id,
                        workflow_id=submitted.media_id,
                    )
                )
                if asyncio.iscoroutine(maybe):
                    await maybe

            async def _read(read_rpc: str, read_payload: object) -> str:
                read_headers = await _session_headers(ctx.page, ctx.profile_dir)  # type: ignore[arg-type]
                req_body = build_rpc_body(read_rpc, read_payload, shell.at)
                read_req = _post_request(read_rpc, source, shell, read_headers, req_body)
                reply = await client.send(read_req)
                if reply.status_code != 200:
                    raise NetworkError(
                        detail=f"batchexecute {read_rpc} answered HTTP {reply.status_code}",
                        status=reply.status_code,
                        route=f"batchexecute:{read_rpc}",
                        next_action="reconcile",
                        remediation_hint=_RECONCILE_HINT,
                    )
                return reply.text

            record = await _poll_jwpduf(
                _read, submitted.workflow_id, timeout_s=poll_timeout_s, interval_s=poll_interval_s
            )
            local_path: Path | None = None
            if download and record.is_done:
                mp4_bytes = await _fetch_verified_mp4(client, _read, record)
                local_path = await _write_video_file(
                    mp4_bytes, out_dir, output_file, record.workflow_id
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
            detail=f"{cause} on a {noun}",
            route=f"batchexecute:{rpc_id}",
            next_action="none" if isinstance(ended.outcome, NotSent) else "reconcile",
            remediation_hint=None if isinstance(ended.outcome, NotSent) else _RECONCILE_HINT,
        ) from ended
    return record, local_path


def _inject_recaptcha_token(payload: list[object], token: str) -> list[object]:
    updated = list(payload)
    if len(updated) >= 2 and isinstance(updated[1], list):
        ctx = list(cast("list[Any]", updated[1]))
        if len(ctx) >= 11:
            ctx[10] = [token, 1]
        updated[1] = ctx
    return updated


def _parse_submit_record(rpc_id: str, text: str) -> GenerationRecord:
    payloads = [payload for frame, payload in parse_frames(text) if frame == rpc_id]
    return generation_record(rpc_id, payloads[0] if payloads else None)


async def _poll_jwpduf(
    read: Callable[[str, object], Awaitable[str]],
    record_id: str,
    *,
    timeout_s: float,
    interval_s: float,
) -> GenerationRecord:
    deadline = time.monotonic() + timeout_s
    while True:
        text = await read(POLL_VIDEO_RPC, [None, None, [[record_id]]])
        record = existing_record(text, POLL_VIDEO_RPC, record_id) or failed_record(
            text, POLL_VIDEO_RPC, record_id
        )
        if record is not None and (record.is_done or record.is_failed):
            return record
        if time.monotonic() >= deadline:
            raise TransportTimeoutError(
                detail=f"video {record_id} did not finish after {timeout_s:.0f}s of jwpduf",
                route=f"batchexecute:{POLL_VIDEO_RPC}",
                next_action="reconcile",
                remediation_hint=_RECONCILE_HINT,
            )
        await asyncio.sleep(interval_s)


async def _fetch_verified_mp4(
    client: httpx.AsyncClient,
    read: Callable[[str, object], Awaitable[str]],
    record: GenerationRecord,
) -> bytes:
    text = await read("as29s", [record.workflow_id])
    url = original_video_url(text, record.workflow_id)
    if url is None:
        raise WireFormatError(
            detail=f"as29s named no original mp4 for {record.workflow_id}",
            route="batchexecute:as29s",
            remediation_hint=recoverable_clip_hint(record.workflow_id),
        )
    if not _is_allowed_download_host(url):
        raise MediaDownloadError(
            detail="as29s video URL host is outside Google's media allowlist",
            route="batchexecute:as29s",
            remediation_hint=recoverable_clip_hint(record.workflow_id),
        )
    reply = await client.get(url, timeout=_DOWNLOAD_TIMEOUT_S)
    if reply.status_code != 200:
        raise MediaDownloadError(
            detail=f"video CDN download returned HTTP {reply.status_code}",
            status=reply.status_code,
            route="batchexecute:as29s",
            remediation_hint=recoverable_clip_hint(record.workflow_id),
        )
    data = reply.content
    _verify(data, expected=record.size_bytes, media_id=record.workflow_id)
    return data


async def _write_video_file(
    data: bytes, out_dir: Path, output_file: Path | None, media_id: str
) -> Path:
    target = output_file if output_file is not None else out_dir / f"{media_id}.mp4"
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_suffix(target.suffix + ".part")
    await asyncio.to_thread(tmp_path.write_bytes, data)
    await asyncio.to_thread(tmp_path.replace, target)
    return target


async def _page_for_client(client: FlowApiClient) -> tuple[Page, bool]:
    transport_page = getattr(client.transport, "_page", None)
    if transport_page is not None:
        return cast("Page", transport_page), False
    return await client._checkout_page(), True


async def _ensure_project(
    client: FlowApiClient, *, project_id: str | None, project_name: str | None, fallback_title: str
) -> str:
    if project_id is not None:
        return project_id
    created = await client.create_project(title=project_name or fallback_title)
    return created.project_id


def _video_result_from_record(
    record: GenerationRecord, *, local_path: Path | None, project_id: str
) -> VideoResult:
    # batchexecute GenerationRecord puts rec[0] (Zzl0ze media_id) in .workflow_id
    # and rec[2] (Zzl0ze workflow_id) in .media_id; align with Zzl0ze / media list.
    return VideoResult(
        status=VideoStatus(
            media_id=record.workflow_id,
            status=(
                "MEDIA_GENERATION_STATUS_SUCCESSFUL"
                if record.is_done
                else "MEDIA_GENERATION_STATUS_FAILED"
            ),
            error_message=None if record.is_done else record.failure_message,
        ),
        local_path=local_path,
        project_id=project_id,
        flow_operation_id=record.workflow_id,
        workflow_id=record.media_id,
        transport="direct_http",
    )


# ---------------------------------------------------------------------------
# High-level Runner 1: Video Generate (t2v / i2v / i2v_fl / r2v)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class LumenVideoGenerateRequest:
    """Unified Slice 3.2 video generation input (t2v / i2v / r2v with UUIDs, characters, camera)."""

    mode: Literal["t2v", "i2v", "r2v"]
    prompt: str
    aspect: str = "9:16"
    model: VideoModel | str | None = None
    duration: int | None = None
    resolution: str | None = None
    count: int = 1
    start_frame: str | None = None
    end_frame: str | None = None
    refs: tuple[str, ...] = ()
    characters: tuple[str, ...] = ()
    reference_entities: tuple[str, ...] = ()
    reference_entity_names: tuple[str, ...] = ()
    seed: int | None = None
    camera_motion: str | None = None
    camera_position: str | None = None
    max_credits: int | None = None
    dry_run: bool = False


# This is made by Lumen.
def validate_seed_on_flow(seed: int | None) -> None:
    """Refuse ``--seed`` pre-submit on ``flow.google.com`` (no wire seed slot exists)."""
    if seed is not None:
        raise ConfigurationError(
            f"--seed ({seed}) is not supported on flow.google.com: {VIDEO_SEED_UNSUPPORTED_NOTE}"
        )


def _select_generation_operation(
    req: LumenVideoGenerateRequest, *, has_characters: bool
) -> VideoOperationKind:
    if req.mode == "t2v":
        return "r2v" if has_characters else "t2v"
    if req.mode == "i2v":
        if req.end_frame is not None and has_characters:
            raise ConfigurationError(
                "Combining --end-frame with --character is not supported on flow.google.com: "
                "Flow's start+end interpolation RPC (nprQif) has no character entity slot."
            )
        if has_characters:
            return "r2v"
        return "i2v_fl" if req.end_frame is not None else "i2v"
    return "r2v"


# This is made by Lumen.
async def run_lumen_video_generate(
    req: LumenVideoGenerateRequest,
    *,
    profile_dir: Path,
    project_id: str | None,
    project_name: str | None = None,
    out_dir: Path | None = None,
    output_file: Path | None = None,
    active_client: FlowApiClient | None = None,
    settings: Settings | None = None,
    on_started: VideoStartedCallback | None = None,
    http_transport: httpx.AsyncBaseTransport | None = None,
    token_source: RecaptchaTokenSource | None = None,
) -> VideoResult | VideoDryRunPlan:
    """Execute or dry-run ``video t2v`` / ``i2v`` / ``r2v`` on ``flow.google.com``."""
    cfg = settings or get_settings()
    validate_seed_on_flow(req.seed)
    motion = resolve_camera_motion(req.camera_motion)
    position = resolve_camera_position(req.camera_position)
    final_prompt = (
        compose_camera_prompt(req.prompt, motion=motion, position=position, clip_edit=False)
        if (motion is not None or position is not None)
        else req.prompt.strip()
    )
    if not final_prompt:
        raise ConfigurationError("PROMPT must not be empty.")

    read_ctx = _RuntimeCtx(
        profile_dir=profile_dir,
        project_id=project_id,
        settings=cfg,
        active_client=active_client,
        http_transport=http_transport,
    )
    tier, balance, default_family, usages = await fetch_live_catalog_and_entitlements(
        profile_dir, settings=cfg, active_client=active_client
    )
    resolved_chars = await _resolve_characters_and_mentions(
        read_ctx,
        final_prompt,
        req.characters,
        req.reference_entities,
        req.reference_entity_names,
    )
    operation = _select_generation_operation(req, has_characters=bool(resolved_chars))
    quote = select_video_usage_and_quote(
        usages,
        operation=operation,
        model=req.model,
        aspect=req.aspect,
        resolution=req.resolution,
        duration_s=req.duration,
        service_tier=tier,
        account_credits=balance,
        quantity=req.count,
        has_entities=bool(resolved_chars),
        default_family=default_family,
    )
    img_inputs = _collect_gen_image_inputs(req, operation)
    if operation == "r2v" and quote.max_refs is not None:
        total_refs = len(img_inputs) + len(resolved_chars)
        if total_refs > quote.max_refs:
            raise ConfigurationError(
                f"{quote.wire_key} allows at most {quote.max_refs} references "
                f"(images + characters); got {total_refs}."
            )

    if req.dry_run:
        return await _build_generate_dry_run_plan(
            read_ctx,
            req=req,
            operation=operation,
            final_prompt=final_prompt,
            quote=quote,
            resolved_chars=resolved_chars,
            motion=motion,
            position=position,
        )

    enforce_video_credit_budget(quote, max_credits=req.max_credits)
    resolved_out = out_dir or cfg.output_dir
    owns_client = active_client is None
    client = active_client or FlowApiClient(profile_dir=profile_dir, out_dir=resolved_out)
    if owns_client:
        await client.__aenter__()
    try:
        effective_project = await _ensure_project(
            client,
            project_id=project_id,
            project_name=project_name,
            fallback_title=f"gflow-{req.mode}",
        )
        page, checked_out = await _page_for_client(client)
        try:
            run_ctx = _RuntimeCtx(
                profile_dir=profile_dir,
                project_id=effective_project,
                settings=cfg,
                active_client=client,
                page=page,
                tokens=_mint_source_for(client, page, effective_project, token_source),
                http_transport=http_transport,
            )
            start_ref, end_ref, refs = await _resolve_gen_media_refs(
                run_ctx, req=req, operation=operation, aspect_slot=quote.aspect_slot, dry_run=False
            )
            payload = _assemble_generate_payload(
                operation=operation,
                prompt=final_prompt,
                quote=quote,
                project_id=effective_project,
                start_frame=start_ref,
                end_frame=end_ref,
                references=refs,
                characters=resolved_chars,
            )
            record, local_path = await _submit_poll_download_video(
                run_ctx,
                rpc_id=quote.rpc_id,
                noun=f"video {req.mode}",
                payload=payload,
                out_dir=resolved_out,
                output_file=output_file,
                download=True,
                on_started=on_started,
            )
        finally:
            if checked_out:
                client._checkin_page(page)
    finally:
        if owns_client:
            await client.__aexit__(None, None, None)

    return _video_result_from_record(record, local_path=local_path, project_id=effective_project)


def _collect_gen_image_inputs(
    req: LumenVideoGenerateRequest, operation: VideoOperationKind
) -> tuple[str, ...]:
    if req.mode == "r2v":
        return req.refs
    if req.mode == "i2v" and operation == "r2v" and req.start_frame is not None:
        return (req.start_frame,)
    return ()


async def _resolve_gen_media_refs(
    ctx: _RuntimeCtx,
    *,
    req: LumenVideoGenerateRequest,
    operation: VideoOperationKind,
    aspect_slot: int,
    dry_run: bool,
) -> tuple[ResolvedMediaRef | None, ResolvedMediaRef | None, tuple[ResolvedMediaRef, ...]]:
    start_ref = (
        await _resolve_image_ref(req.start_frame, ctx, aspect_slot=aspect_slot, dry_run=dry_run)
        if operation in ("i2v", "i2v_fl") and req.start_frame is not None
        else None
    )
    end_ref = (
        await _resolve_image_ref(req.end_frame, ctx, aspect_slot=aspect_slot, dry_run=dry_run)
        if operation == "i2v_fl" and req.end_frame is not None
        else None
    )
    refs = tuple(
        [
            await _resolve_image_ref(raw_ref, ctx, aspect_slot=aspect_slot, dry_run=dry_run)
            for raw_ref in _collect_gen_image_inputs(req, operation)
        ]
    )
    return start_ref, end_ref, refs


def _assemble_generate_payload(
    *,
    operation: VideoOperationKind,
    prompt: str,
    quote: VideoCreditQuote,
    project_id: str,
    start_frame: ResolvedMediaRef | None,
    end_frame: ResolvedMediaRef | None,
    references: Sequence[ResolvedMediaRef],
    characters: Sequence[ResolvedCharacterRef],
    token_placeholder: str = _DRY_RUN_PLACEHOLDER,
) -> list[object]:
    batch_id = str(uuid.uuid4()).upper()
    item_ids = tuple(
        (str(uuid.uuid4()).upper(), str(uuid.uuid4()).upper()) for _ in range(quote.quantity)
    )
    if operation == "t2v":
        return build_t2v_payload(
            prompt=prompt,
            wire_key=quote.wire_key,
            aspect_slot=quote.aspect_slot,
            resolution_code=quote.resolution_code,
            project_id=project_id,
            recaptcha_token=token_placeholder,
            batch_id=batch_id,
            item_ids=item_ids,
        )
    if operation == "i2v":
        assert start_frame is not None
        return build_start_frame_payload(
            prompt=prompt,
            wire_key=quote.wire_key,
            aspect_slot=quote.aspect_slot,
            resolution_code=quote.resolution_code,
            start_frame=start_frame,
            project_id=project_id,
            recaptcha_token=token_placeholder,
            batch_id=batch_id,
            item_ids=item_ids,
        )
    if operation == "i2v_fl":
        assert start_frame is not None and end_frame is not None
        return build_interpolation_payload(
            prompt=prompt,
            wire_key=quote.wire_key,
            aspect_slot=quote.aspect_slot,
            start_frame=start_frame,
            end_frame=end_frame,
            project_id=project_id,
            recaptcha_token=token_placeholder,
            batch_id=batch_id,
            item_ids=item_ids,
        )
    return build_references_payload(
        prompt=prompt,
        wire_key=quote.wire_key,
        aspect_slot=quote.aspect_slot,
        resolution_code=quote.resolution_code,
        references=references,
        characters=characters,
        project_id=project_id,
        recaptcha_token=token_placeholder,
        batch_id=batch_id,
        item_ids=item_ids,
    )


async def _build_generate_dry_run_plan(
    ctx: _RuntimeCtx,
    *,
    req: LumenVideoGenerateRequest,
    operation: VideoOperationKind,
    final_prompt: str,
    quote: VideoCreditQuote,
    resolved_chars: tuple[ResolvedCharacterRef, ...],
    motion: CameraPreset | None,
    position: CameraPreset | None,
) -> VideoDryRunPlan:
    start_ref, end_ref, refs = await _resolve_gen_media_refs(
        ctx, req=req, operation=operation, aspect_slot=quote.aspect_slot, dry_run=True
    )
    payload = _assemble_generate_payload(
        operation=operation,
        prompt=final_prompt,
        quote=quote,
        project_id=ctx.project_id or "<new-project>",
        start_frame=start_ref,
        end_frame=end_ref,
        references=refs,
        characters=resolved_chars,
    )
    notes: list[str] = []
    if req.mode == "i2v" and operation == "r2v":
        notes.append(
            "Routed i2v + --character to MZZa6b (REFERENCES) because Flow's eb1hJf has no "
            "character entity slot."
        )
    if motion is not None or position is not None:
        notes.append(CAMERA_WIRE_STATUS)
    return VideoDryRunPlan(
        operation=operation,
        project_id=ctx.project_id,
        prompt=final_prompt,
        quote=quote,
        max_credits=req.max_credits,
        within_credit_cap=req.max_credits is None or quote.total_credits <= req.max_credits,
        sufficient_balance=(
            None if quote.account_credits is None else quote.account_credits >= quote.total_credits
        ),
        start_frame=start_ref,
        end_frame=end_ref,
        references=refs,
        characters=resolved_chars,
        camera_motion=motion,
        camera_position=position,
        wire_preview=sanitize_wire_preview(quote.rpc_id, payload),
        notes=tuple(notes),
    )


# ---------------------------------------------------------------------------
# High-level Runner 2: Video Edit (`jIps6` with remote UUID + `--ref` + `--character`)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class LumenVideoEditRequest:
    """Direct ``jIps6`` video-to-video edit request (remote UUID or local video + refs + chars)."""

    source: str
    prompt: str
    refs: tuple[str, ...] = ()
    characters: tuple[str, ...] = ()
    model: VideoModel | str = VideoModel.OMNI_1_2_FLASH
    aspect: str | None = None
    resolution: str | None = None
    max_credits: int | None = None
    dry_run: bool = False


async def _resolve_source_video(
    source: str, ctx: _RuntimeCtx, *, dry_run: bool
) -> ResolvedRemoteVideo:
    cleaned = source.strip()
    if is_media_uuid(cleaned):
        if ctx.project_id is None:
            raise ConfigurationError("--project is required when targeting a remote video UUID.")
        return await resolve_remote_video_target(
            ctx.profile_dir,
            ctx.project_id,
            cleaned,
            settings=ctx.settings,
            active_client=ctx.active_client,
        )
    path = Path(cleaned).expanduser().resolve(strict=True)
    if dry_run:
        return ResolvedRemoteVideo(
            media_id=f"<pending-upload:{path.name}>",
            workflow_id=f"<pending-workflow:{path.name}>",
            project_id=ctx.project_id or "<new-project>",
            display_name=path.stem,
            duration_s=8.0,
            aspect="16:9",
        )
    if ctx.project_id is None or ctx.page is None:
        raise ConfigurationError("Active Flow page and project_id required to upload source video.")
    uploaded = await upload_video_for_mention(ctx.page, ctx.project_id, path)
    return await resolve_remote_video_target(
        ctx.profile_dir,
        ctx.project_id,
        uploaded.workflow_id,
        settings=ctx.settings,
        active_client=ctx.active_client,
    )


# This is made by Lumen.
async def run_lumen_video_edit(
    req: LumenVideoEditRequest,
    *,
    profile_dir: Path,
    project_id: str | None,
    project_name: str | None = None,
    out_dir: Path | None = None,
    output_file: Path | None = None,
    active_client: FlowApiClient | None = None,
    settings: Settings | None = None,
    on_started: VideoStartedCallback | None = None,
    http_transport: httpx.AsyncBaseTransport | None = None,
    token_source: RecaptchaTokenSource | None = None,
    operation: Literal["edit", "camera"] = "edit",
    camera_motion: CameraPreset | None = None,
    camera_position: CameraPreset | None = None,
) -> VideoResult | VideoDryRunPlan:
    """Run or dry-run ``jIps6`` video edit / camera control on ``flow.google.com``."""
    detailed = await _run_lumen_video_edit_detailed(
        req,
        profile_dir=profile_dir,
        project_id=project_id,
        project_name=project_name,
        out_dir=out_dir,
        output_file=output_file,
        active_client=active_client,
        settings=settings,
        on_started=on_started,
        http_transport=http_transport,
        token_source=token_source,
        operation=operation,
        camera_motion=camera_motion,
        camera_position=camera_position,
    )
    return detailed if isinstance(detailed, VideoDryRunPlan) else detailed[0]


async def _run_lumen_video_edit_detailed(
    req: LumenVideoEditRequest,
    *,
    profile_dir: Path,
    project_id: str | None,
    project_name: str | None = None,
    out_dir: Path | None = None,
    output_file: Path | None = None,
    active_client: FlowApiClient | None = None,
    settings: Settings | None = None,
    on_started: VideoStartedCallback | None = None,
    http_transport: httpx.AsyncBaseTransport | None = None,
    token_source: RecaptchaTokenSource | None = None,
    operation: Literal["edit", "camera"] = "edit",
    camera_motion: CameraPreset | None = None,
    camera_position: CameraPreset | None = None,
) -> tuple[VideoResult, ResolvedRemoteVideo, VideoCreditQuote] | VideoDryRunPlan:
    cfg = settings or get_settings()
    if len(req.refs) > MAX_EDIT_REFERENCE_IMAGES:
        raise ConfigurationError(
            f"video {operation} accepts at most {MAX_EDIT_REFERENCE_IMAGES} --ref image(s); "
            f"got {len(req.refs)}."
        )
    if not req.prompt.strip():
        raise ConfigurationError("PROMPT must not be empty.")

    read_ctx = _RuntimeCtx(
        profile_dir=profile_dir,
        project_id=project_id,
        settings=cfg,
        active_client=active_client,
        http_transport=http_transport,
    )
    tier, balance, default_family, usages = await fetch_live_catalog_and_entitlements(
        profile_dir, settings=cfg, active_client=active_client
    )
    resolved_chars = await _resolve_characters_and_mentions(read_ctx, req.prompt, req.characters)
    is_remote_src = is_media_uuid(req.source.strip())
    source_video = (
        await _resolve_source_video(req.source, read_ctx, dry_run=req.dry_run or not is_remote_src)
        if (is_remote_src or req.dry_run)
        else None
    )
    quote = select_video_usage_and_quote(
        usages,
        operation=operation,
        model=req.model,
        aspect=req.aspect or (source_video.aspect if source_video else "16:9"),
        resolution=req.resolution,
        duration_s=None,
        service_tier=tier,
        account_credits=balance,
        quantity=1,
        has_entities=bool(resolved_chars),
        source_duration_s=source_video.duration_s if source_video else 8.0,
        default_family=default_family,
    )

    if req.dry_run:
        assert source_video is not None
        dry_refs = tuple(
            [
                await _resolve_image_ref(r, read_ctx, aspect_slot=quote.aspect_slot, dry_run=True)
                for r in req.refs
            ]
        )
        payload = build_video_edit_payload(
            source_video=source_video,
            prompt=req.prompt.strip(),
            wire_key=quote.wire_key,
            aspect_slot=quote.aspect_slot,
            resolution_code=quote.resolution_code,
            references=dry_refs,
            characters=resolved_chars,
            project_id=project_id or "<new-project>",
            recaptcha_token=_DRY_RUN_PLACEHOLDER,
            batch_id=str(uuid.uuid4()).upper(),
            request_id=str(uuid.uuid4()).upper(),
            placeholder_id=str(uuid.uuid4()).upper(),
        )
        return VideoDryRunPlan(
            operation=operation,
            project_id=project_id,
            prompt=req.prompt.strip(),
            quote=quote,
            max_credits=req.max_credits,
            within_credit_cap=req.max_credits is None or quote.total_credits <= req.max_credits,
            sufficient_balance=None if balance is None else balance >= quote.total_credits,
            source_video=source_video,
            references=dry_refs,
            characters=resolved_chars,
            camera_motion=camera_motion,
            camera_position=camera_position,
            wire_preview=sanitize_wire_preview(EDIT_VIDEO_RPC, payload),
            notes=(CAMERA_WIRE_STATUS,) if operation == "camera" else (),
        )

    enforce_video_credit_budget(quote, max_credits=req.max_credits)
    resolved_out = out_dir or cfg.output_dir
    owns_client = active_client is None
    client = active_client or FlowApiClient(profile_dir=profile_dir, out_dir=resolved_out)
    if owns_client:
        await client.__aenter__()
    try:
        effective_project = await _ensure_project(
            client,
            project_id=project_id,
            project_name=project_name,
            fallback_title=f"gflow-{operation}",
        )
        page, checked_out = await _page_for_client(client)
        try:
            run_ctx = _RuntimeCtx(
                profile_dir=profile_dir,
                project_id=effective_project,
                settings=cfg,
                active_client=client,
                page=page,
                tokens=_mint_source_for(client, page, effective_project, token_source),
                http_transport=http_transport,
            )
            live_source = source_video or await _resolve_source_video(
                req.source, run_ctx, dry_run=False
            )
            live_refs = tuple(
                [
                    await _resolve_image_ref(
                        r, run_ctx, aspect_slot=quote.aspect_slot, dry_run=False
                    )
                    for r in req.refs
                ]
            )
            payload = build_video_edit_payload(
                source_video=live_source,
                prompt=req.prompt.strip(),
                wire_key=quote.wire_key,
                aspect_slot=quote.aspect_slot,
                resolution_code=quote.resolution_code,
                references=live_refs,
                characters=resolved_chars,
                project_id=effective_project,
                recaptcha_token=_DRY_RUN_PLACEHOLDER,
                batch_id=str(uuid.uuid4()).upper(),
                request_id=str(uuid.uuid4()).upper(),
                placeholder_id=str(uuid.uuid4()).upper(),
            )
            record, local_path = await _submit_poll_download_video(
                run_ctx,
                rpc_id=EDIT_VIDEO_RPC,
                noun=f"video {operation}",
                payload=payload,
                out_dir=resolved_out,
                output_file=output_file,
                download=True,
                on_started=on_started,
            )
        finally:
            if checked_out:
                client._checkin_page(page)
    finally:
        if owns_client:
            await client.__aexit__(None, None, None)

    return (
        _video_result_from_record(record, local_path=local_path, project_id=effective_project),
        live_source,
        quote,
    )


# ---------------------------------------------------------------------------
# High-level Runner 3: Multi-Segment `video extend` Chain (`fZytfe`)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class LumenVideoExtendChainRequest:
    """Request for 1..30 chained ``fZytfe`` extend segments (standalone or inside a Flow scene)."""

    source: str
    prompts: tuple[str, ...]
    segments: int
    aspect: str | None = None
    duration: int | None = None
    resolution: str | None = None
    refs: tuple[str, ...] = ()
    characters: tuple[str, ...] = ()
    scene_id: str | None = None
    scene_position: int | None = None
    seed: int | None = None
    jitter_range: tuple[float, float] = (0.0, 0.0)
    max_credits: int | None = None
    stitch: bool = False
    dry_run: bool = False


def _expand_segment_prompts(prompts: Sequence[str], segments: int) -> tuple[str, ...]:
    cleaned = [p.strip() for p in prompts if p.strip()]
    if not cleaned:
        raise ConfigurationError("At least one non-empty PROMPT is required for video extend.")
    if segments < 1 or segments > 30:
        raise ConfigurationError(f"--segments must be between 1 and 30, got {segments}.")
    if len(cleaned) == 1:
        return tuple([cleaned[0]] * segments)
    if len(cleaned) < segments:
        return tuple(cleaned[i % len(cleaned)] for i in range(segments))
    return tuple(cleaned[:segments])


# This is made by Lumen.
async def run_lumen_video_extend_chain(
    req: LumenVideoExtendChainRequest,
    *,
    profile_dir: Path,
    project_id: str | None,
    project_name: str | None = None,
    out_dir: Path | None = None,
    output_file: Path | None = None,
    active_client: FlowApiClient | None = None,
    settings: Settings | None = None,
    on_started: VideoStartedCallback | None = None,
    http_transport: httpx.AsyncBaseTransport | None = None,
    token_source: RecaptchaTokenSource | None = None,
) -> ExtendChainStudioResult | VideoDryRunPlan:
    """Run or dry-run a 1..N segment ``fZytfe`` extend chain with cumulative pre-submit cap."""
    cfg = settings or get_settings()
    validate_seed_on_flow(req.seed)
    if len(req.refs) > MAX_EXTEND_REFERENCE_IMAGES:
        raise ConfigurationError(
            f"video extend accepts at most {MAX_EXTEND_REFERENCE_IMAGES} --ref image(s); "
            f"got {len(req.refs)}."
        )
    seg_prompts = _expand_segment_prompts(req.prompts, req.segments)
    read_ctx = _RuntimeCtx(
        profile_dir=profile_dir,
        project_id=project_id,
        settings=cfg,
        active_client=active_client,
        http_transport=http_transport,
    )
    tier, balance, default_family, usages = await fetch_live_catalog_and_entitlements(
        profile_dir, settings=cfg, active_client=active_client
    )
    resolved_chars = await _resolve_characters_and_mentions(
        read_ctx, " ".join(seg_prompts), req.characters
    )
    # This is made by Lumen.
    scene_target = (
        await lumen_scene_extend.resolve_scene_extend_target(
            profile_dir,
            project_id=project_id,
            scene_ref=req.scene_id,
            source=req.source,
            insert_at=req.scene_position,
            settings=cfg,
            active_client=active_client,
        )
        if req.scene_id is not None
        else None
    )
    resolved_scene_id = scene_target.scene.scene_id if scene_target else None
    resolved_scene_pos = scene_target.insert_position if scene_target else None
    effective_source = scene_target.effective_source if scene_target else req.source
    is_remote_src = is_media_uuid(effective_source.strip())
    source_video = (
        await _resolve_source_video(
            effective_source, read_ctx, dry_run=req.dry_run or not is_remote_src
        )
        if (is_remote_src or req.dry_run)
        else None
    )
    quote = select_video_usage_and_quote(
        usages,
        operation="extend",
        model=VideoModel.OMNI_1_2_FLASH,
        aspect=(
            req.aspect
            or (scene_target.scene.aspect_ratio if scene_target else None)
            or (source_video.aspect if source_video else "16:9")
        ),
        resolution=req.resolution,
        duration_s=req.duration,
        service_tier=tier,
        account_credits=balance,
        quantity=len(seg_prompts),
        has_entities=bool(resolved_chars),
        default_family=default_family,
    )
    usage_is_in_place = any(u.key == quote.wire_key and u.is_extend_in_place for u in usages)
    in_place_extend = resolved_scene_id is None and usage_is_in_place
    replace_in_scene = (
        resolved_scene_id is not None and usage_is_in_place and req.scene_position is None
    )
    replace_scene_source_wf = (
        scene_target.source_scene_workflow_id if (scene_target and replace_in_scene) else None
    )

    if req.dry_run:
        assert source_video is not None
        dry_refs = tuple(
            [
                await _resolve_image_ref(r, read_ctx, aspect_slot=quote.aspect_slot, dry_run=True)
                for r in req.refs
            ]
        )
        return lumen_scene_extend.build_extend_dry_run_plan(
            project_id=project_id,
            source_video=source_video,
            seg_prompts=seg_prompts,
            quote=quote,
            max_credits=req.max_credits,
            balance=balance,
            dry_refs=dry_refs,
            resolved_chars=resolved_chars,
            scene_id=resolved_scene_id,
            scene_position=resolved_scene_pos,
        )

    enforce_video_credit_budget(quote, max_credits=req.max_credits)
    resolved_out = out_dir or cfg.output_dir
    owns_client = active_client is None
    client = active_client or FlowApiClient(profile_dir=profile_dir, out_dir=resolved_out)
    if owns_client:
        await client.__aenter__()
    try:
        effective_project = await _ensure_project(
            client, project_id=project_id, project_name=project_name, fallback_title="gflow-extend"
        )
        page, checked_out = await _page_for_client(client)
        try:
            run_ctx = _RuntimeCtx(
                profile_dir=profile_dir,
                project_id=effective_project,
                settings=cfg,
                active_client=client,
                page=page,
                tokens=_mint_source_for(client, page, effective_project, token_source),
                http_transport=http_transport,
            )
            live_source = source_video or await _resolve_source_video(
                effective_source, run_ctx, dry_run=False
            )
            live_refs = tuple(
                [
                    await _resolve_image_ref(
                        r, run_ctx, aspect_slot=quote.aspect_slot, dry_run=False
                    )
                    for r in req.refs
                ]
            )
            return await _execute_extend_segments(
                run_ctx,
                live_source=live_source,
                seg_prompts=seg_prompts,
                quote=quote,
                live_refs=live_refs,
                resolved_chars=resolved_chars,
                out_dir=resolved_out,
                output_file=output_file,
                jitter_range=req.jitter_range,
                stitch=req.stitch,
                in_place=in_place_extend,
                scene_id=resolved_scene_id,
                scene_position=resolved_scene_pos,
                replace_in_scene=replace_in_scene,
                replace_source_wf=replace_scene_source_wf,
                on_started=on_started,
            )
        finally:
            if checked_out:
                client._checkin_page(page)
    finally:
        if owns_client:
            await client.__aexit__(None, None, None)


async def _execute_extend_segments(
    ctx: _RuntimeCtx,
    *,
    live_source: ResolvedRemoteVideo,
    seg_prompts: tuple[str, ...],
    quote: VideoCreditQuote,
    live_refs: tuple[ResolvedMediaRef, ...],
    resolved_chars: tuple[ResolvedCharacterRef, ...],
    out_dir: Path,
    output_file: Path | None,
    jitter_range: tuple[float, float],
    stitch: bool,
    in_place: bool,
    scene_id: str | None,
    scene_position: int | None,
    replace_in_scene: bool = False,
    replace_source_wf: str | None = None,
    on_started: VideoStartedCallback | None,
) -> ExtendChainStudioResult:
    assert ctx.project_id is not None
    current_media_id = live_source.media_id
    current_workflow_id = live_source.workflow_id
    next_scene_pos = scene_position
    pending_replace_wf = replace_source_wf if replace_in_scene else None
    completed: list[ExtendSegmentItem] = []
    partial_error: str | None = None
    total_segments = len(seg_prompts)
    stem = live_source.media_id[:12]
    src_path = f"/project/{ctx.project_id}/scene/{scene_id}" if scene_id is not None else None

    for idx, seg_prompt in enumerate(seg_prompts, start=1):
        if idx > 1 and jitter_range[1] > 0:
            pause = random.uniform(max(0.0, jitter_range[0]), jitter_range[1])  # noqa: S311
            if pause > 0:
                await asyncio.sleep(pause)
        seg_out = lumen_scene_extend.segment_output_path(
            out_dir=out_dir,
            output_file=output_file,
            source_stem=stem,
            segment_index=idx,
            total_segments=total_segments,
            for_scene=scene_id is not None,
        )
        payload = build_video_extend_payload(
            source_media_id=current_media_id,
            prompt=seg_prompt,
            wire_key=quote.wire_key,
            aspect_slot=quote.aspect_slot,
            resolution_code=quote.resolution_code,
            references=live_refs,
            characters=resolved_chars,
            project_id=ctx.project_id,
            recaptcha_token=_DRY_RUN_PLACEHOLDER,
            batch_id=str(uuid.uuid4()).upper(),
            request_id=str(uuid.uuid4()).upper(),
            placeholder_id=str(uuid.uuid4()).upper() if scene_id is not None else None,
            workflow_id=None if scene_id is not None else current_workflow_id,
            scene_id=scene_id,
            scene_position=next_scene_pos,
        )
        try:
            record, local_path = await _submit_poll_download_video(
                ctx,
                rpc_id=EXTEND_VIDEO_RPC,
                noun=f"video extend segment {idx}/{total_segments}",
                payload=payload,
                out_dir=out_dir,
                output_file=seg_out,
                download=True,
                on_started=on_started,
                source_path=src_path,
            )
            if not record.is_done:
                raise NetworkError(
                    detail=f"Segment {idx}/{total_segments} failed: {record.failure_message}",
                    route=f"batchexecute:{EXTEND_VIDEO_RPC}",
                    charged="yes",
                    next_action="reconcile",
                )
        except Exception as exc:
            if not completed:
                raise
            partial_error = f"Segment {idx}/{total_segments} failed: {exc}"
            log.warning(
                "lumen.video.extend_chain_partial",
                completed=len(completed),
                requested=total_segments,
                error=str(exc)[:160],
            )
            break

        next_media_id = record.workflow_id
        next_workflow_id = record.media_id or current_workflow_id
        if scene_id is not None and next_scene_pos is not None:
            updated_scene = await lumen_scene_extend.ensure_segment_in_scene(
                ctx.profile_dir,
                project_id=ctx.project_id,
                scene_id=scene_id,
                new_media_id=next_media_id,
                new_workflow_id=next_workflow_id,
                position=next_scene_pos,
                replace_source_workflow_id=pending_replace_wf,
                settings=ctx.settings,
                active_client=ctx.active_client,
            )
            next_scene_pos = lumen_scene_extend.next_scene_insert_position(
                updated_scene,
                new_media_id=next_media_id,
                new_workflow_id=next_workflow_id,
                fallback=next_scene_pos + 1,
            )
            if replace_in_scene:
                pending_replace_wf = next_workflow_id
        completed.append(
            ExtendSegmentItem(
                segment_index=idx,
                prompt=seg_prompt,
                source_media_id=current_media_id,
                media_id=next_media_id,
                workflow_id=next_workflow_id,
                wire_key=quote.wire_key,
                unit_credits=quote.unit_credits,
                local_path=str(local_path) if local_path is not None else None,
            )
        )
        current_media_id = next_media_id
        current_workflow_id = next_workflow_id

    stitched_path = lumen_scene_extend.stitch_or_copy_extend_segments(
        completed,
        stitch=stitch,
        in_place=in_place,
        out_dir=out_dir,
        output_file=output_file,
        stem=stem,
        assemble_fn=assemble_videos,
    )
    scene_export_path = await lumen_scene_extend.export_extended_scene_if_requested(
        ctx.profile_dir,
        project_id=ctx.project_id,
        scene_id=scene_id,
        output_file=output_file,
        stitch=stitch,
        settings=ctx.settings,
        active_client=ctx.active_client,
    )
    last = completed[-1]
    return ExtendChainStudioResult(
        project_id=ctx.project_id,
        source_media_id=live_source.media_id,
        source_workflow_id=live_source.workflow_id,
        aspect=quote.aspect,
        resolution=quote.resolution,
        duration_s=quote.duration_s,
        wire_key=quote.wire_key,
        segments_requested=total_segments,
        segments=tuple(completed),
        total_credits=quote.unit_credits * len(completed),
        final_media_id=last.media_id,
        final_workflow_id=last.workflow_id,
        final_path=last.local_path,
        stitched_path=stitched_path,
        scene_id=scene_id,
        scene_position=scene_position,
        scene_export_path=scene_export_path,
        in_place=in_place,
        partial=partial_error is not None,
        error_detail=partial_error,
    )


# ---------------------------------------------------------------------------
# High-level Runner 4: Native Flow Camera Controls (`gflow video camera`)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class LumenVideoCameraRequest:
    """Request for ``gflow video camera`` applying verified Flow motion/position presets."""

    source: str
    motion: str | None = None
    position: str | None = None
    prompt: str | None = None
    refs: tuple[str, ...] = ()
    characters: tuple[str, ...] = ()
    model: VideoModel | str = VideoModel.OMNI_1_2_FLASH
    aspect: str | None = None
    resolution: str | None = None
    max_credits: int | None = None
    dry_run: bool = False


# This is made by Lumen.
async def run_lumen_video_camera(
    req: LumenVideoCameraRequest,
    *,
    profile_dir: Path,
    project_id: str | None,
    project_name: str | None = None,
    out_dir: Path | None = None,
    output_file: Path | None = None,
    active_client: FlowApiClient | None = None,
    settings: Settings | None = None,
    on_started: VideoStartedCallback | None = None,
    http_transport: httpx.AsyncBaseTransport | None = None,
    token_source: RecaptchaTokenSource | None = None,
) -> VideoCameraResult | VideoDryRunPlan:
    """Apply verified Flow camera motion and/or position presets to a clip via ``jIps6``."""
    motion = resolve_camera_motion(req.motion)
    position = resolve_camera_position(req.position)
    if motion is None and position is None:
        raise ConfigurationError(
            "Specify at least one of --motion or --position (use --list-presets to inspect)."
        )
    composed_prompt = compose_camera_prompt(
        req.prompt, motion=motion, position=position, clip_edit=True
    )
    edit_req = LumenVideoEditRequest(
        source=req.source,
        prompt=composed_prompt,
        refs=req.refs,
        characters=req.characters,
        model=req.model,
        aspect=req.aspect,
        resolution=req.resolution,
        max_credits=req.max_credits,
        dry_run=req.dry_run,
    )
    detailed = await _run_lumen_video_edit_detailed(
        edit_req,
        profile_dir=profile_dir,
        project_id=project_id,
        project_name=project_name,
        out_dir=out_dir,
        output_file=output_file,
        active_client=active_client,
        settings=settings,
        on_started=on_started,
        http_transport=http_transport,
        token_source=token_source,
        operation="camera",
        camera_motion=motion,
        camera_position=position,
    )
    if isinstance(detailed, VideoDryRunPlan):
        return detailed

    outcome, live_source, quote = detailed
    return VideoCameraResult(
        project_id=outcome.project_id or project_id or "",
        source_media_id=live_source.media_id,
        source_workflow_id=live_source.workflow_id,
        media_id=outcome.status.media_id,
        workflow_id=outcome.workflow_id or outcome.status.media_id,
        wire_key=quote.wire_key,
        rpc_id=quote.rpc_id,
        aspect=quote.aspect,
        resolution=quote.resolution,
        prompt_sent=composed_prompt,
        credits_quoted=quote.total_credits,
        motion=motion,
        position=position,
        local_path=str(outcome.local_path) if outcome.local_path is not None else None,
        transport=outcome.transport or "direct_http",
    )


__all__ = [
    "LumenVideoCameraRequest",
    "LumenVideoEditRequest",
    "LumenVideoExtendChainRequest",
    "LumenVideoGenerateRequest",
    "enforce_video_credit_budget",
    "fetch_live_catalog_and_entitlements",
    "resolve_remote_video_target",
    "run_lumen_video_camera",
    "run_lumen_video_edit",
    "run_lumen_video_extend_chain",
    "run_lumen_video_generate",
    "supports_lumen_video_direct",
    "validate_seed_on_flow",
]
