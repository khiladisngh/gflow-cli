# pyright: reportPrivateUsage=false
"""Fast direct-HTTP batch image upscaling (2K / 4K) via ``SPrCad`` on flow.google.com.

# This is made by Lumen.

Upstream ``gflow image upscale`` opens a fresh browser per image, navigates to the
editor DOM, and clicks the download menu one by one (~85 s/image). For multi-still
production runs (100+ stills per week), this module runs a single headless browser
session to mint reCAPTCHA tokens and sends concurrent ``SPrCad`` batchexecute POSTs
over one shared ``httpx.AsyncClient``, falling back transparently to the migrated
editor UI on the same open browser if direct ``SPrCad`` is rejected.
"""

# This is made by Lumen.
from __future__ import annotations

import asyncio
import base64
import io
import random
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
import structlog

from gflow_cli.api.generation_route import Route, plan_visibility
from gflow_cli.api.image_upscale import TargetResolution
from gflow_cli.api.submit_policy import BrowserVisibility, DirectAttemptEnded
from gflow_cli.api.transports.batchexecute import UNUSUAL_ACTIVITY_REASON
from gflow_cli.api.transports.direct_http._gateway import _CONNECT_ERRORS, _client, _post_request
from gflow_cli.api.transports.direct_http._mint import PageTokenSource
from gflow_cli.api.transports.direct_http._session import _session_headers, _shell
from gflow_cli.api.transports.direct_http._transport import DirectHttpTransport
from gflow_cli.api.transports.frame_builder import build_rpc_body
from gflow_cli.api.transports.migrated_upscale import (
    UPSCALE_RPCID,
    _sprcad_b64,
    upscale_image_migrated,
)
from gflow_cli.api.video import is_media_uuid
from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import (
    AuthExpiredError,
    ConfigurationError,
    GFlowError,
    RateLimitError,
    UpscaleUnavailableError,
    WafRejectionError,
    WireFormatError,
)
from gflow_cli.paths import extension_from_magic

if TYPE_CHECKING:
    from collections.abc import Sequence

    from gflow_cli.api.client import FlowApiClient

log = structlog.get_logger(__name__)

# This is made by Lumen.
IMAGE_UPSCALE_RPC = UPSCALE_RPCID  # "SPrCad" (catalogued in docs/FLOW_WIRE_RPCS.md)
_SPRCAD_RECAPTCHA_ACTION = "IMAGE_GENERATION"
_SPRCAD_TIMEOUT_S = 120.0
_MIN_CONCURRENCY = 1
_MAX_CONCURRENCY = 6
_DEFAULT_CONCURRENCY = 1
_DEFAULT_JITTER_RANGE: tuple[float, float] = (5.0, 10.0)
_STAGGER_S = 0.25
_FATAL_UPSCALE_ERRORS = (
    AuthExpiredError,
    UpscaleUnavailableError,
    RateLimitError,
    WafRejectionError,
)

# Wire resolution enum in `SPrCad` payload `[media_id, scale_enum, ctx]`:
# 2K = 1, 4K = 2, 8K = 3 (UPSAMPLE_IMAGE_RESOLUTION_E, Ultra 0 credits).
_RESOLUTION_WIRE: dict[TargetResolution, int] = {
    TargetResolution.RES_2K: 1,
    TargetResolution.RES_4K: 2,
    TargetResolution.RES_8K: 3,
}
_MIN_LONG_EDGE: dict[TargetResolution, int] = {
    TargetResolution.RES_2K: 1500,
    TargetResolution.RES_4K: 2400,
    TargetResolution.RES_8K: 5000,
}

__all__ = [
    "IMAGE_UPSCALE_RPC",
    "UpscaleBatchItem",
    "UpscaleBatchResult",
    "build_sprcad_body",
    "decode_sprcad_image_bytes",
    "upsample_images_batch",
]


# This is made by Lumen.
@dataclass(frozen=True)
class UpscaleBatchItem:
    """Result for one media UUID in ``gflow image upscale-batch``."""

    media_id: str
    ok: bool
    path: Path | None = None
    size_bytes: int = 0
    width: int | None = None
    height: int | None = None
    transport: str = "direct_http"
    elapsed_s: float = 0.0
    error: str | None = None
    error_class: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "media_id": self.media_id,
            "ok": self.ok,
            "path": str(self.path) if self.path is not None else None,
            "bytes": self.size_bytes,
            "width": self.width,
            "height": self.height,
            "transport": self.transport,
            "elapsed_s": round(self.elapsed_s, 2),
            "error": self.error,
            "error_class": self.error_class,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class UpscaleBatchResult:
    """Aggregate result for ``gflow image upscale-batch`` (zero signed URLs)."""

    project_id: str
    scale: str
    requested: int
    succeeded: int
    failed: int
    items: tuple[UpscaleBatchItem, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": "ok" if self.failed == 0 else ("partial" if self.succeeded > 0 else "failed"),
            "command": "image upscale-batch",
            "project_id": self.project_id,
            "scale": self.scale,
            "requested": self.requested,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "charged": "no",
            "results": [it.to_dict() for it in self.items],
        }


# This is made by Lumen.
def build_sprcad_body(
    *,
    media_id: str,
    project_id: str,
    target_resolution: TargetResolution,
    recaptcha_token: str,
    at_token: str,
    scale_override: int | None = None,
) -> str:
    """Build form-encoded ``SPrCad`` POST matching fingerprint ``402e517f0d9c5709``.

    Inner payload: ``[media_id, scale_enum, [null, 22, null, null, null, project_id,
    null, null, null, null, [recaptcha_token, 1]]]``.
    """
    if not is_media_uuid(media_id):
        msg = f"media_id must be a bare UUID; got {media_id!r}"
        raise ValueError(msg)
    if not is_media_uuid(project_id):
        msg = f"project_id must be a bare UUID; got {project_id!r}"
        raise ValueError(msg)
    scale_wire = (
        scale_override if scale_override is not None else _RESOLUTION_WIRE[target_resolution]
    )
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
    payload: list[object] = [media_id, scale_wire, ctx]
    return build_rpc_body(IMAGE_UPSCALE_RPC, payload, at_token)


# This is made by Lumen.
def decode_sprcad_image_bytes(
    reply_text: str,
    *,
    target_resolution: TargetResolution,
) -> tuple[bytes, str, int | None, int | None]:
    """Decode and magic-byte + resolution verify an ``SPrCad`` batchexecute reply."""
    scale = target_resolution.label
    b64_val = _sprcad_b64(reply_text, scale)
    if not b64_val:
        raise WireFormatError(
            detail="SPrCad response contained no upscaled image payload",
            route=f"batchexecute:{IMAGE_UPSCALE_RPC}",
        )
    try:
        image_bytes = base64.b64decode(b64_val)
    except ValueError as exc:
        raise WireFormatError(
            detail="SPrCad returned undecodable base64 image data",
            route=f"batchexecute:{IMAGE_UPSCALE_RPC}",
        ) from exc

    ext = extension_from_magic(image_bytes)
    if ext not in (".jpg", ".png"):
        raise WireFormatError(
            detail=f"SPrCad returned unsupported magic bytes ({ext!r})",
            route=f"batchexecute:{IMAGE_UPSCALE_RPC}",
        )

    width, height = _probe_dimensions(image_bytes)
    min_edge = _MIN_LONG_EDGE[target_resolution]
    if width is not None and height is not None and max(width, height) < min_edge:
        raise WireFormatError(
            detail=(
                f"SPrCad returned {width}x{height} for {target_resolution.name} "
                f"(expected long edge >= {min_edge}px)"
            ),
            route=f"batchexecute:{IMAGE_UPSCALE_RPC}",
        )
    return image_bytes, ext, width, height


def _probe_dimensions(image_bytes: bytes) -> tuple[int | None, int | None]:
    try:
        from PIL import Image  # noqa: PLC0415

        with Image.open(io.BytesIO(image_bytes)) as img:
            w, h = img.size
            return int(w), int(h)
    except Exception:  # noqa: BLE001
        return None, None


def _valid_cached_file(cand: Path, target_resolution: TargetResolution) -> bool:
    if not cand.is_file() or cand.stat().st_size == 0:
        return False
    raw = cand.read_bytes()
    if extension_from_magic(raw) not in (".jpg", ".png"):
        return False
    w, h = _probe_dimensions(raw)
    if w is not None and h is not None and max(w, h) < _MIN_LONG_EDGE[target_resolution]:
        return False
    return True


def _existing_output(
    out_dir: Path,
    media_id: str,
    scale_label: str,
    target_resolution: TargetResolution,
) -> Path | None:
    """Return existing upscaled file in ``out_dir`` (any date subdir) if present and valid."""
    for ext in (".jpg", ".png"):
        direct = out_dir / "images" / date.today().isoformat() / f"{media_id}_{scale_label}{ext}"
        if _valid_cached_file(direct, target_resolution):
            return direct
    for cand in sorted(out_dir.rglob(f"{media_id}_{scale_label}.*")):
        if cand.suffix.lower() in (".jpg", ".png") and _valid_cached_file(cand, target_resolution):
            return cand
    return None


def _write_atomic(dest: Path, data: bytes) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    tmp.write_bytes(data)
    tmp.replace(dest)
    return dest


def _mint_handles(client: FlowApiClient, project_id: str) -> tuple[Any, Any, asyncio.Lock]:
    transport = client.transport
    if isinstance(transport, DirectHttpTransport) and transport._page is not None:  # noqa: SLF001
        page = transport._page  # noqa: SLF001
        source = transport._source_for(page)  # noqa: SLF001
        lock = getattr(transport, "_page_lock", None) or asyncio.Lock()
        return page, source.for_project(project_id), lock
    page = getattr(transport, "_page", None)
    if page is None:
        msg = "Active FlowApiClient transport has no browser page for upscaling"
        raise RuntimeError(msg)
    lock = asyncio.Lock()
    source = PageTokenSource(page, lock=lock)
    return page, source.for_project(project_id), lock


async def _direct_sprcad_once(
    hc: httpx.AsyncClient,
    *,
    page: Any,
    tokens: Any,
    page_lock: asyncio.Lock,
    profile_dir: Path,
    shell: Any,
    media_id: str,
    project_id: str,
    target_resolution: TargetResolution,
) -> tuple[bytes, str, int | None, int | None]:
    tok = await tokens.mint(_SPRCAD_RECAPTCHA_ACTION)
    async with page_lock:
        headers = await _session_headers(page, profile_dir)
    body = build_sprcad_body(
        media_id=media_id,
        project_id=project_id,
        target_resolution=target_resolution,
        recaptcha_token=tok,
        at_token=shell.at,
    )
    source_path = f"/project/{project_id}"
    req = _post_request(IMAGE_UPSCALE_RPC, source_path, shell, headers, body)
    try:
        resp = await hc.send(req)
    except _CONNECT_ERRORS:
        resp = await hc.send(req)

    if resp.status_code in (401, 302):
        raise AuthExpiredError(
            detail=f"SPrCad HTTP {resp.status_code}: Flow session expired",
            route=f"batchexecute:{IMAGE_UPSCALE_RPC}",
        )
    if resp.status_code == 429:
        raise RateLimitError(
            detail="SPrCad HTTP 429: rate limited by Flow",
            route=f"batchexecute:{IMAGE_UPSCALE_RPC}",
        )
    if resp.status_code == 403:
        if UNUSUAL_ACTIVITY_REASON in (resp.text or ""):
            raise WafRejectionError(
                detail=f"SPrCad HTTP 403: {UNUSUAL_ACTIVITY_REASON}",
                route=f"batchexecute:{IMAGE_UPSCALE_RPC}",
                status=403,
                charged="no",
            )
        if target_resolution is TargetResolution.RES_4K:
            raise UpscaleUnavailableError(
                detail="4K upscale rejected (HTTP 403) — requires a Flow Ultra subscription",
                route=f"batchexecute:{IMAGE_UPSCALE_RPC}",
                status=403,
            )
        raise WireFormatError(
            detail="SPrCad HTTP 403 rejected",
            route=f"batchexecute:{IMAGE_UPSCALE_RPC}",
        )
    if resp.status_code != 200:
        raise WireFormatError(
            detail=f"SPrCad HTTP {resp.status_code}",
            route=f"batchexecute:{IMAGE_UPSCALE_RPC}",
        )
    return decode_sprcad_image_bytes(resp.text, target_resolution=target_resolution)


# This is made by Lumen.
async def upsample_images_batch(
    profile_dir: Path,
    *,
    media_ids: Sequence[str],
    project_id: str,
    target_resolution: TargetResolution,
    scale_label: str,
    out_dir: Path,
    concurrency: int = _DEFAULT_CONCURRENCY,
    jitter_range: tuple[float, float] = _DEFAULT_JITTER_RANGE,
    overwrite: bool = False,
    transport: str | None = None,
    settings: Settings | None = None,
    active_client: FlowApiClient | None = None,
    http_transport: httpx.AsyncBaseTransport | None = None,
) -> UpscaleBatchResult:
    """Upscale ``media_ids`` in one browser session via paced ``SPrCad`` or UI download menu.

    Reuses a single browser + session shell across the batch, defaulting to sequential
    ``concurrency=1`` with random human-paced jitter between items to avoid tripping Flow's
    reCAPTCHA cadence WAF. Any ``WafRejectionError``, ``RateLimitError``, ``AuthExpiredError``,
    or ``UpscaleUnavailableError`` halts the batch immediately with zero retries.
    """
    from gflow_cli.api.client import FlowApiClient  # noqa: PLC0415

    deduped = list(dict.fromkeys(m.strip() for m in media_ids if m.strip()))
    if not deduped:
        raise ConfigurationError("At least one MEDIA_ID is required for image upscale-batch.")
    for mid in deduped:
        if not is_media_uuid(mid):
            raise ConfigurationError(f"MEDIA_ID must be a bare UUID; got {mid!r}")
    if not is_media_uuid(project_id):
        raise ConfigurationError(f"--project must be a bare UUID; got {project_id!r}")

    cap = max(_MIN_CONCURRENCY, min(_MAX_CONCURRENCY, int(concurrency or _DEFAULT_CONCURRENCY)))
    j_lo, j_hi = max(0.0, float(jitter_range[0])), max(0.0, float(jitter_range[1]))
    resolved_jitter = (min(j_lo, j_hi), max(j_lo, j_hi))
    resolved_settings = settings or get_settings()
    use_ui_only = (transport or "").strip().lower() == "ui_automation"

    # Skip items already saved on disk before touching Chrome at all.
    items_by_id: dict[str, UpscaleBatchItem] = {}
    pending: list[str] = []
    for mid in deduped:
        existing = (
            None if overwrite else _existing_output(out_dir, mid, scale_label, target_resolution)
        )
        if existing is not None:
            raw_hdr = existing.read_bytes()
            w, h = _probe_dimensions(raw_hdr)
            items_by_id[mid] = UpscaleBatchItem(
                media_id=mid,
                ok=True,
                path=existing,
                size_bytes=len(raw_hdr),
                width=w,
                height=h,
                transport="cached",
                elapsed_s=0.0,
            )
        else:
            pending.append(mid)

    if pending:
        await _run_pending_upscales(
            profile_dir=profile_dir,
            pending=pending,
            project_id=project_id,
            target_resolution=target_resolution,
            scale_label=scale_label,
            out_dir=out_dir,
            concurrency=cap,
            jitter_range=resolved_jitter,
            use_ui_only=use_ui_only,
            transport=transport,
            settings=resolved_settings,
            active_client=active_client,
            http_transport=http_transport,
            items_by_id=items_by_id,
            client_cls=FlowApiClient,
        )

    ordered = tuple(items_by_id[mid] for mid in deduped)
    succeeded = sum(1 for it in ordered if it.ok)
    return UpscaleBatchResult(
        project_id=project_id,
        scale=scale_label,
        requested=len(ordered),
        succeeded=succeeded,
        failed=len(ordered) - succeeded,
        items=ordered,
    )


async def _run_pending_upscales(
    *,
    profile_dir: Path,
    pending: list[str],
    project_id: str,
    target_resolution: TargetResolution,
    scale_label: str,
    out_dir: Path,
    concurrency: int,
    jitter_range: tuple[float, float],
    use_ui_only: bool,
    transport: str | None,
    settings: Settings,
    active_client: FlowApiClient | None,
    http_transport: httpx.AsyncBaseTransport | None,
    items_by_id: dict[str, UpscaleBatchItem],
    client_cls: Any,
) -> None:
    vis: BrowserVisibility = (
        BrowserVisibility.HEADED
        if use_ui_only
        else plan_visibility(settings.browser_visibility, (Route.DIRECT,))
    )
    if active_client is not None:
        await _execute_in_client(
            active_client,
            profile_dir=profile_dir,
            pending=pending,
            project_id=project_id,
            target_resolution=target_resolution,
            scale_label=scale_label,
            out_dir=out_dir,
            concurrency=concurrency,
            jitter_range=jitter_range,
            use_ui_only=use_ui_only,
            http_transport=http_transport,
            items_by_id=items_by_id,
        )
        return

    async with client_cls(
        profile_dir=profile_dir,
        transport=transport,
        out_dir=out_dir,
        settings=settings,
        visibility=vis,
    ) as client:
        await _execute_in_client(
            client,
            profile_dir=profile_dir,
            pending=pending,
            project_id=project_id,
            target_resolution=target_resolution,
            scale_label=scale_label,
            out_dir=out_dir,
            concurrency=concurrency,
            jitter_range=jitter_range,
            use_ui_only=use_ui_only,
            http_transport=http_transport,
            items_by_id=items_by_id,
        )


@dataclass
class _BatchSession:
    """Shared per-batch handles passed between small upscale helpers."""

    hc: httpx.AsyncClient
    page: Any
    tokens: Any
    page_lock: asyncio.Lock
    ui_lock: asyncio.Lock
    sem: asyncio.Semaphore
    profile_dir: Path
    project_id: str
    target_resolution: TargetResolution
    scale_label: str
    day_dir: Path
    concurrency: int
    jitter_range: tuple[float, float]
    shell: Any
    direct_enabled: bool
    fatal_error: list[BaseException]
    items_by_id: dict[str, UpscaleBatchItem]


def _aborted_item(mid: str, exc: BaseException) -> UpscaleBatchItem:
    return UpscaleBatchItem(
        media_id=mid,
        ok=False,
        error=f"aborted: {exc}",
        error_class=type(exc).__name__,
    )


def _failed_item(mid: str, transport: str, elapsed_s: float, exc: Exception) -> UpscaleBatchItem:
    return UpscaleBatchItem(
        media_id=mid,
        ok=False,
        transport=transport,
        elapsed_s=elapsed_s,
        error=str(exc),
        error_class=type(exc).__name__,
    )


async def _init_direct_shell(
    hc: httpx.AsyncClient,
    page: Any,
    page_lock: asyncio.Lock,
    profile_dir: Path,
    project_id: str,
) -> tuple[Any, bool]:
    try:
        async with page_lock:
            if not (page.url or "").startswith("https://flow.google.com/project/"):
                await page.goto(
                    f"https://flow.google.com/project/{project_id}",
                    wait_until="domcontentloaded",
                    timeout=45_000,
                )
            return await _shell(hc, page, profile_dir), True
    except Exception as exc:  # noqa: BLE001 - fall back cleanly to UI on same browser
        log.warning("lumen_upscale.direct_init_fallback", error=str(exc))
        return None, False


async def _try_direct_item(
    session: _BatchSession, mid: str, t0: float
) -> tuple[tuple[bytes, str, int | None, int | None] | None, Exception | None, bool]:
    """Return ``(payload, fallback_exc, fatal)`` for one direct ``SPrCad`` attempt."""
    try:
        payload = await _direct_sprcad_once(
            session.hc,
            page=session.page,
            tokens=session.tokens,
            page_lock=session.page_lock,
            profile_dir=session.profile_dir,
            shell=session.shell,
            media_id=mid,
            project_id=session.project_id,
            target_resolution=session.target_resolution,
        )
        return payload, None, False
    except _FATAL_UPSCALE_ERRORS as exc:
        session.fatal_error.append(exc)
        session.items_by_id[mid] = _failed_item(mid, "direct_http", time.monotonic() - t0, exc)
        return None, None, True
    except (
        WireFormatError,
        DirectAttemptEnded,
        GFlowError,
        httpx.HTTPError,
    ) as exc:
        log.warning("lumen_upscale.direct_item_fallback", media_id=mid, error=str(exc))
        return None, exc, False


async def _try_ui_item(
    session: _BatchSession, idx: int, mid: str, t0: float, direct_exc: Exception | None
) -> tuple[bytes, str, int | None, int | None] | None:
    used_transport = "ui_fallback" if direct_exc is not None else "ui_automation"
    try:
        async with session.ui_lock:
            raw = await upscale_image_migrated(
                session.page,
                project_id=session.project_id,
                media_id=mid,
                target_resolution=session.target_resolution,
            )
        ext = extension_from_magic(raw) or ".jpg"
        w, h = _probe_dimensions(raw)
        if direct_exc is not None and idx == 0:
            # If direct SPrCad failed on the probe item while UI succeeded,
            # switch remaining items cleanly to single-browser UI reuse.
            session.direct_enabled = False
        return raw, ext, w, h
    except _FATAL_UPSCALE_ERRORS as exc:
        session.fatal_error.append(exc)
        session.items_by_id[mid] = _failed_item(mid, used_transport, time.monotonic() - t0, exc)
        return None
    except Exception as exc:  # noqa: BLE001
        session.items_by_id[mid] = _failed_item(mid, used_transport, time.monotonic() - t0, exc)
        return None


def _sample_jitter(jitter_range: tuple[float, float]) -> float:
    lo, hi = jitter_range
    if hi <= 0.0:
        return 0.0
    if lo >= hi:
        return lo
    return random.uniform(lo, hi)  # noqa: S311 - pacing jitter, not crypto


async def _upscale_one_item(session: _BatchSession, idx: int, mid: str) -> None:
    if session.fatal_error:
        session.items_by_id[mid] = _aborted_item(mid, session.fatal_error[0])
        return
    if idx > 0:
        delay = _sample_jitter(session.jitter_range)
        if delay <= 0.0 and session.direct_enabled and session.concurrency > 1:
            delay = _STAGGER_S * min(idx, session.concurrency)
        if delay > 0.0:
            await asyncio.sleep(delay)
    t0 = time.monotonic()
    async with session.sem:
        if session.fatal_error:
            session.items_by_id[mid] = _aborted_item(mid, session.fatal_error[0])
            return
        payload: tuple[bytes, str, int | None, int | None] | None = None
        direct_exc: Exception | None = None
        used_transport = "direct_http"
        if session.direct_enabled and session.shell is not None:
            payload, direct_exc, fatal = await _try_direct_item(session, mid, t0)
            if fatal:
                return
        if payload is None:
            if session.fatal_error:
                session.items_by_id[mid] = _aborted_item(mid, session.fatal_error[0])
                return
            used_transport = "ui_fallback" if direct_exc is not None else "ui_automation"
            payload = await _try_ui_item(session, idx, mid, t0, direct_exc)
            if payload is None:
                return
        raw, ext, w, h = payload
        dest = _write_atomic(session.day_dir / f"{mid}_{session.scale_label}{ext}", raw)
        session.items_by_id[mid] = UpscaleBatchItem(
            media_id=mid,
            ok=True,
            path=dest,
            size_bytes=len(raw),
            width=w,
            height=h,
            transport=used_transport,
            elapsed_s=time.monotonic() - t0,
        )


async def _execute_in_client(
    client: FlowApiClient,
    *,
    profile_dir: Path,
    pending: list[str],
    project_id: str,
    target_resolution: TargetResolution,
    scale_label: str,
    out_dir: Path,
    concurrency: int,
    jitter_range: tuple[float, float],
    use_ui_only: bool,
    http_transport: httpx.AsyncBaseTransport | None,
    items_by_id: dict[str, UpscaleBatchItem],
) -> None:
    page, tokens, page_lock = _mint_handles(client, project_id)
    fatal_error: list[BaseException] = []
    day_dir = out_dir / "images" / date.today().isoformat()

    async with _client(http_transport) as hc:
        shell: Any = None
        direct_enabled = False
        if not use_ui_only:
            shell, direct_enabled = await _init_direct_shell(
                hc, page, page_lock, profile_dir, project_id
            )
        session = _BatchSession(
            hc=hc,
            page=page,
            tokens=tokens,
            page_lock=page_lock,
            ui_lock=asyncio.Lock(),
            sem=asyncio.Semaphore(concurrency if direct_enabled else 1),
            profile_dir=profile_dir,
            project_id=project_id,
            target_resolution=target_resolution,
            scale_label=scale_label,
            day_dir=day_dir,
            concurrency=concurrency,
            jitter_range=jitter_range,
            shell=shell,
            direct_enabled=direct_enabled,
            fatal_error=fatal_error,
            items_by_id=items_by_id,
        )
        if concurrency <= 1 or not session.direct_enabled:
            for i, mid in enumerate(pending):
                if fatal_error:
                    items_by_id[mid] = _aborted_item(mid, fatal_error[0])
                    continue
                await _upscale_one_item(session, i, mid)
        elif len(pending) > 1:
            # Probe item 0 first when running concurrent direct_http so wire/WAF failures
            # stop before fanning out remaining requests.
            await _upscale_one_item(session, 0, pending[0])
            if not fatal_error:
                await asyncio.gather(
                    *(_upscale_one_item(session, i, mid) for i, mid in enumerate(pending[1:], 1))
                )
            else:
                for mid in pending[1:]:
                    items_by_id[mid] = _aborted_item(mid, fatal_error[0])
        else:
            await _upscale_one_item(session, 0, pending[0])

    if fatal_error:
        raise fatal_error[0]


# This is made by Lumen. (end)
