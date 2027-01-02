# pyright: reportPrivateUsage=false
"""Shared batchexecute wire, error-classification, redaction, and download helpers for Lumen.

# This is made by Lumen.

Centralizes duplicated proto extraction, ``batchexecute`` framing (via upstream
:func:`gflow_cli.api.transports.frame_builder.build_rpc_body`), browserless cookie/WIZ
reading (via upstream :mod:`gflow_cli.api.flow_wire`), HTTP/gRPC/ErrorInfo classification,
double-write protection for non-idempotent mutations, and SSRF-/redirect-safe downloads.
"""

from __future__ import annotations

import os
import re
import secrets
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from http.cookiejar import CookieJar, DefaultCookiePolicy
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

import httpx
import structlog

from gflow_cli.api import flow_wire
from gflow_cli.api._engine import mint_evaluate_kwargs, retryable_engine_errors
from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.flow_wire import WireFallbackReason, WireReadUnavailable
from gflow_cli.api.refusal import unusual_activity_refusal
from gflow_cli.api.transports._common import raise_if_known_landing
from gflow_cli.api.transports._media_trash_wire import (
    EVAL_FETCH_JS,
    SCRAPE_WIZ_JS,
    extract_wiz_token,
)
from gflow_cli.api.transports._ui_common import download_refusal, refused_download
from gflow_cli.api.transports.batchexecute import (
    UNUSUAL_ACTIVITY_REASON,
    parse_frames,
    rpc_errors,
)
from gflow_cli.api.transports.frame_builder import build_rpc_body
from gflow_cli.auth.cookies import CookieStoreUnreadable, require_in_home
from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import (
    CONTENT_SAFETY_REASONS,
    AuthExpiredError,
    Charged,
    ContentPolicyError,
    FlowApiError,
    GFlowError,
    MediaDownloadError,
    ModelQuotaReachedError,
    NetworkError,
    NextAction,
    RateLimitError,
    RpcResponseUnavailableError,
    content_safety_remediation,
    model_quota_reason,
)
from gflow_cli.redaction import download_host, redact_sensitive_text

if TYPE_CHECKING:
    from playwright.async_api import Page

log = structlog.get_logger(__name__)

ORIGIN = "https://flow.google.com"
BATCHEXECUTE_URL = f"{ORIGIN}/_/AiSandboxAngularFrontend/data/batchexecute"
CONNECT_TIMEOUT_S = 5.0
RPC_TIMEOUT_S = 30.0
GRPC_NOT_FOUND = 5
GRPC_RESOURCE_EXHAUSTED = 8
GRPC_UNAUTHENTICATED = 16
_MAX_REDIRECTS = 3

#: Mutation RPCs that must never fall back to Playwright after POST leaves the client.
LUMEN_WRITE_RPCS: frozenset[str] = frozenset(
    {
        "Uxbujd",  # create collection
        "O2COMe",  # update collection
        "kVdhHf",  # move collection items
        "QI2zvc",  # delete project
        "mYWVGd",  # update workflow metadata
        "cz8Z4b",  # batch delete
        "Kcr7Ub",  # patch project brief
        "TunYMc",  # rename agent thread
        "Dcn2Le",  # delete agent thread
        "OSd63c",  # copy scene
    }
)

SIGNED_URL_RE = re.compile(
    r"https?://(?:flow-content\.google|lh\d+\.google(?:usercontent)?\.com"
    r"|storage\.googleapis\.com|[A-Za-z0-9.-]+\.googlevideo\.com)/[^\s\"'<>]+"
)
_LH_IMAGE_HOST_RE = re.compile(r"^lh\d+\.google(?:usercontent)?\.com$", re.IGNORECASE)
_FIFE_SIZE_RE = re.compile(r"=(?:s\d+|w\d+|h\d+)[^/?#]*$")
_SIGNED_QUERY_KEYS: frozenset[str] = frozenset(
    {"signature", "expires", "keyname", "googleaccessid", "x-goog-signature"}
)
_HTML_BODY_RE = re.compile(r"<\s*(?:!doctype\s+html|html\b)", re.IGNORECASE)

_T = TypeVar("_T")


# ---------------------------------------------------------------------------
# Proto / JSON-array extractors
# ---------------------------------------------------------------------------


def as_list(node: object) -> list[Any] | None:
    """Return ``node`` as ``list[Any]`` if it is a list, else ``None``."""
    return cast("list[Any]", node) if isinstance(node, list) else None


def as_str(node: object) -> str | None:
    """Return ``node`` when it is a non-empty ``str``, else ``None``."""
    return node if isinstance(node, str) and node else None


def as_int(node: object) -> int | None:
    """Return ``node`` when it is an exact ``int`` (excluding ``bool``), else ``None``."""
    return node if type(node) is int else None


def as_non_neg_int(node: object) -> int | None:
    """Return ``node`` when it is a non-negative ``int`` (excluding ``bool``), else ``None``."""
    return node if type(node) is int and node >= 0 else None


def at(node: object, *path: int) -> Any:
    """Safely index nested JSON lists along ``path``; return ``None`` on miss."""
    current: Any = node
    for idx in path:
        items = as_list(current)
        if items is None or idx >= len(items):
            return None
        current = items[idx]
    return current


def parse_proto_timestamp(node: object) -> str | None:
    """Convert ``[epoch_seconds, nanos?]`` proto timestamp to UTC ISO-8601 string."""
    parts = as_list(node)
    if not parts:
        return None
    secs = parts[0]
    if isinstance(secs, bool) or not isinstance(secs, int | float):
        return None
    try:
        return datetime.fromtimestamp(int(secs), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (OverflowError, OSError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Redaction & FIFE image URL normalization
# ---------------------------------------------------------------------------


def strip_signed_urls(text: str) -> str:
    """Replace signed Google/Flow media URLs in free text with a placeholder."""
    if not text:
        return ""
    return SIGNED_URL_RE.sub("[redacted-media-url]", text)


def redact_error_text(text: str) -> str:
    """Scrub secrets, signed CDN URLs, and raw HTML bodies from diagnostic strings."""
    if not text:
        return ""
    if _HTML_BODY_RE.search(text):
        return "<HTML error body omitted>"
    return strip_signed_urls(redact_sensitive_text(text))


def upgrade_fife_image_url(url: str) -> str:
    """Upgrade unsigned FIFE / ``/asb/<token>`` image URLs to ``=s0`` full resolution."""
    try:
        parts = urlsplit(url)
    except ValueError:
        return url
    host = (parts.hostname or "").lower()
    if not _LH_IMAGE_HOST_RE.fullmatch(host):
        return url
    if parts.query:
        query_keys = {k.lower() for k, _ in parse_qsl(parts.query, keep_blank_values=True)}
        if query_keys & _SIGNED_QUERY_KEYS:
            return url
    path = parts.path
    if not path:
        return url
    if _FIFE_SIZE_RE.search(path):
        upgraded_path = _FIFE_SIZE_RE.sub("=s0", path)
    elif path.startswith("/asb/") or "=" not in path.rsplit("/", 1)[-1]:
        upgraded_path = f"{path}=s0"
    else:
        return url
    return urlunsplit((parts.scheme, parts.netloc, upgraded_path, parts.query, parts.fragment))


# ---------------------------------------------------------------------------
# Batchexecute framing & error classification
# ---------------------------------------------------------------------------


def build_batchexecute_post(
    rpcid: str,
    payload_obj: object,
    *,
    at: str,
    fsid: str | None,
    bl: str | None,
    source_path: str = "/",
) -> tuple[str, str]:
    """Build ``(url, form_body)`` using upstream :func:`frame_builder.build_rpc_body`."""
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
    url = f"{BATCHEXECUTE_URL}?{urlencode(params)}"
    body = build_rpc_body(rpcid, payload_obj, at)
    return url, body


def _make_rate_limit_error(
    detail: str,
    *,
    status: int | None,
    code: int | None = None,
    route: str,
) -> RateLimitError:
    err = RateLimitError(detail, status=status, route=route, charged="no")
    err.code = code
    err.next_action = "wait"
    err.retryable = False
    return err


def classify_error_reasons(
    reasons: Sequence[str],
    *,
    route: str,
    charged: Charged = "no",
    next_action: NextAction = "wait",
    detail: str | None = None,
) -> GFlowError | None:
    """Map Google RPC ``ErrorInfo`` reason tokens to typed gflow errors."""
    if not reasons:
        return None
    if UNUSUAL_ACTIVITY_REASON in reasons:
        return unusual_activity_refusal(
            detail or f"Flow refused the request: {UNUSUAL_ACTIVITY_REASON}",
            route=route,
            charged=charged,
            next_action=next_action,
        )
    safety = next((r for r in reasons if r in CONTENT_SAFETY_REASONS), None)
    if safety is not None:
        return ContentPolicyError(
            detail or f"Flow rejected the request under content policy ({safety})",
            route=route,
            remediation=content_safety_remediation(safety),
            retryable=False,
            charged=charged,
        )
    quota = model_quota_reason(list(reasons))
    if quota is not None:
        return ModelQuotaReachedError(
            detail or f"Flow daily model quota reached ({quota})",
            route=route,
            retryable=False,
            charged=charged,
        )
    return None


def _rpc_rejection_error(
    rpcid: str,
    code: int | None,
    reasons: Sequence[str],
    *,
    http_status: int,
    target_label: str | None = None,
) -> GFlowError:
    route = f"batchexecute:{rpcid}"
    typed = classify_error_reasons(reasons, route=route, charged="no", next_action="wait")
    if typed is not None:
        return typed
    if code == GRPC_UNAUTHENTICATED:
        return AuthExpiredError(
            f"{rpcid} returned UNAUTHENTICATED (gRPC {code})",
            status=401,
            code=code,
            route=route,
            charged="no",
            next_action="reauth",
        )
    if code == GRPC_RESOURCE_EXHAUSTED:
        return _make_rate_limit_error(
            f"{rpcid} returned RESOURCE_EXHAUSTED (gRPC {code})",
            status=429,
            code=code,
            route=route,
        )
    if code == GRPC_NOT_FOUND:
        label = target_label or "Resource"
        return FlowApiError(
            f"{label} not found on flow.google.com (rpc={rpcid}, code={code})",
            status=404,
            code=code,
            route=route,
            charged="no",
        )
    return FlowApiError(
        f"{rpcid} rejected by Flow (code={code})",
        status=http_status,
        code=code,
        route=route,
        charged="no",
    )


def _is_write_rpc(rpcid: str, is_write: bool | None) -> bool:
    return (rpcid in LUMEN_WRITE_RPCS) if is_write is None else is_write


def _raise_non_200_fallback_or_api(status: int, rpcid: str, *, route: str, direct: bool) -> None:
    if direct:
        if 300 <= status < 400:
            raise WireReadUnavailable(WireFallbackReason.REDIRECT)
        if status == 400:
            raise WireReadUnavailable(WireFallbackReason.HTTP_400)
        raise WireReadUnavailable(WireFallbackReason.HTTP_ERROR)
    raise FlowApiError(
        f"HTTP {status} from Flow batchexecute {rpcid}",
        status=status,
        route=route,
        charged="no",
    )


def check_http_status(
    status: int,
    rpcid: str,
    *,
    text: str = "",
    is_write: bool | None = None,
    direct: bool = False,
    profile_dir: Path | None = None,
) -> None:
    """Classify non-200 HTTP responses consistently across direct and page RPC callers."""
    if status == 200:
        return
    if profile_dir is not None:
        flow_wire.forget_tokens(profile_dir)
    route = f"batchexecute:{rpcid}"
    if status == 401:
        raise AuthExpiredError(
            f"HTTP 401 from Flow batchexecute {rpcid}",
            status=401,
            route=route,
            charged="no",
            next_action="reauth",
        )
    if status == 403 or UNUSUAL_ACTIVITY_REASON in text:
        snippet = redact_error_text(text)[:200]
        suffix = f": {snippet}" if snippet else ""
        detail = f"HTTP {status} from Flow batchexecute {rpcid}{suffix}"
        raise unusual_activity_refusal(detail, route=route, charged="no", next_action="wait")
    if status == 429:
        raise _make_rate_limit_error("HTTP 429 from Flow batchexecute", status=429, route=route)
    if status >= 500:
        if _is_write_rpc(rpcid, is_write):
            raise RpcResponseUnavailableError(
                f"HTTP {status} from Flow write RPC {rpcid}; outcome unknown",
                status=status,
                route=route,
                charged="no",
                next_action="reconcile",
            )
        raise NetworkError(
            f"HTTP {status} from Flow batchexecute", status=status, route=route, charged="no"
        )
    _raise_non_200_fallback_or_api(status, rpcid, route=route, direct=direct)


def decode_rpc_body(
    rpcid: str,
    text: str,
    *,
    http_status: int,
    target_label: str | None = None,
    direct: bool = False,
    is_write: bool | None = None,
) -> Any:
    """Decode the first matching ``wrb.fr`` frame or raise a classified error."""
    frames = [p for r, p in parse_frames(text) if r == rpcid]
    if frames:
        return frames[0]
    errors = rpc_errors(text)
    if errors:
        relevant = [e for e in errors if e.rpcid == rpcid] or errors
        chosen = next((e for e in relevant if e.reasons or e.code is not None), relevant[0])
        all_reasons = tuple(r for e in relevant for r in e.reasons)
        raise _rpc_rejection_error(
            rpcid,
            chosen.code,
            all_reasons,
            http_status=http_status,
            target_label=target_label,
        )
    if direct and _is_write_rpc(rpcid, is_write):
        raise RpcResponseUnavailableError(
            f"{rpcid} reply unreadable; outcome unknown",
            route=f"batchexecute:{rpcid}",
            charged="no",
            next_action="reconcile",
        )
    if direct:
        raise WireReadUnavailable(WireFallbackReason.UNPARSEABLE)
    raise _rpc_rejection_error(rpcid, None, (), http_status=http_status, target_label=target_label)


# ---------------------------------------------------------------------------
# Direct HTTP & Playwright RPC execution with double-write guard
# ---------------------------------------------------------------------------


def _direct_wire_disabled(settings: Settings | None = None) -> bool:
    """True when `ui_automation` forbids direct Python `httpx` cookie-mixing calls."""
    env_val = os.environ.get("GFLOW_CLI_TRANSPORT", "").strip().lower()
    if env_val == "ui_automation":
        return True
    if env_val:
        return False
    resolved = settings or get_settings()
    return str(getattr(resolved, "transport", None) or "").strip().lower() == "ui_automation"


async def direct_headers(profile_dir: Path, *, settings: Settings | None = None) -> dict[str, str]:
    """Read profile cookies via upstream daemon-threaded reader and build HTTP headers."""
    resolved = settings or get_settings()
    if _direct_wire_disabled(resolved):
        raise WireReadUnavailable(WireFallbackReason.UI_AUTOMATION)
    if not resolved.wire_reads:
        raise WireReadUnavailable(WireFallbackReason.DISABLED)
    require_in_home(profile_dir)
    if flow_wire.proxy_configured():
        raise WireReadUnavailable(WireFallbackReason.PROXY_CONFIGURED)
    ua = flow_wire.user_agent(profile_dir)
    if ua is None:
        raise WireReadUnavailable(WireFallbackReason.NO_CHROME_VERSION)
    try:
        cookies = await flow_wire._read_cookies(profile_dir)
    except (CookieStoreUnreadable, TimeoutError):
        raise WireReadUnavailable(WireFallbackReason.STORE_UNREADABLE) from None
    if not cookies:
        raise WireReadUnavailable(WireFallbackReason.STORE_UNREADABLE)
    return {
        "user-agent": ua,
        "accept-language": "en-US,en;q=0.9",
        "cookie": "; ".join(f"{name}={value}" for name, value in cookies),
    }


async def direct_rpc(
    client: httpx.AsyncClient,
    profile_dir: Path,
    headers: dict[str, str],
    rpcid: str,
    payload_obj: object,
    *,
    source_path: str = "/",
    target_label: str | None = None,
    is_write: bool | None = None,
) -> Any:
    """Execute one direct HTTP batchexecute RPC with strict double-write protection."""
    write = _is_write_rpc(rpcid, is_write)
    try:
        tokens = await flow_wire.shell_tokens(client, profile_dir, headers)
    except (TimeoutError, httpx.TransportError):
        raise WireReadUnavailable(WireFallbackReason.NETWORK) from None
    url, body = build_batchexecute_post(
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
        "origin": ORIGIN,
        "referer": f"{ORIGIN}{source_path}",
        "sec-fetch-site": "same-origin",
        "sec-fetch-mode": "cors",
        "sec-fetch-dest": "empty",
    }
    try:
        resp = await client.post(url, content=body, headers=post_headers)
    except (httpx.ConnectError, httpx.ConnectTimeout):
        raise WireReadUnavailable(WireFallbackReason.NETWORK) from None
    except (TimeoutError, httpx.TransportError):
        if write:
            raise RpcResponseUnavailableError(
                f"{rpcid} reply lost after send; outcome unknown",
                route=f"batchexecute:{rpcid}",
                charged="no",
                next_action="reconcile",
            ) from None
        raise WireReadUnavailable(WireFallbackReason.NETWORK) from None
    check_http_status(
        resp.status_code,
        rpcid,
        text=resp.text,
        is_write=write,
        direct=True,
        profile_dir=profile_dir,
    )
    try:
        return decode_rpc_body(
            rpcid,
            resp.text,
            http_status=resp.status_code,
            target_label=target_label,
            direct=True,
            is_write=write,
        )
    except WireReadUnavailable:
        flow_wire.forget_tokens(profile_dir)
        raise


async def page_tokens(
    page: Page,
    source_path: str = "/",
    *,
    at_label: str = "lumen.wire",
) -> tuple[str, str | None, str | None]:
    """Read ``(at, fsid, bl)`` WIZ tokens from an authenticated Flow Playwright page."""
    target = f"{ORIGIN}{source_path}"
    cur = getattr(page, "url", "") or ""
    if not cur.startswith(ORIGIN):
        await page.goto(target, wait_until="domcontentloaded", timeout=45_000)
        await raise_if_known_landing(page, requested=target, at=at_label)
    raw_eval = await cast("Any", page.evaluate)(SCRAPE_WIZ_JS, **mint_evaluate_kwargs())
    tokens_res: dict[str, str] = (
        cast("dict[str, str]", raw_eval) if isinstance(raw_eval, dict) else {}
    )
    at_tok = str(tokens_res.get("at", "")).strip()
    fsid = str(tokens_res.get("fsid", "")).strip() or None
    bl = str(tokens_res.get("bl", "")).strip() or None
    if not at_tok:
        try:
            content = await page.content()
        except retryable_engine_errors():
            content = ""
        at_tok = extract_wiz_token(content, "SNlM0e") or ""
        fsid = fsid or extract_wiz_token(content, "FdrFJe")
        bl = bl or extract_wiz_token(content, "cfb2h")
    if not at_tok:
        raise AuthExpiredError("Signed out of Flow: missing 'at' token in page", charged="no")
    return at_tok, fsid, bl


async def page_rpc(
    page: Page,
    rpcid: str,
    payload_obj: object,
    *,
    source_path: str = "/",
    target_label: str | None = None,
    at_label: str = "lumen.wire",
    is_write: bool | None = None,
) -> Any:
    """Execute one batchexecute RPC inside a Playwright ``Page`` context."""
    at_tok, fsid, bl = await page_tokens(page, source_path, at_label=at_label)
    url, body = build_batchexecute_post(
        rpcid, payload_obj, at=at_tok, fsid=fsid, bl=bl, source_path=source_path
    )
    res = cast("dict[str, Any]", await page.evaluate(EVAL_FETCH_JS, {"url": url, "body": body}))
    status = cast("int", res.get("status", 0))
    text = cast("str", res.get("text", ""))
    check_http_status(status, rpcid, text=text, is_write=is_write, direct=False)
    return decode_rpc_body(
        rpcid,
        text,
        http_status=status,
        target_label=target_label,
        direct=False,
        is_write=is_write,
    )


async def run_with_fallback(
    profile_dir: Path,
    *,
    settings: Settings | None,
    direct_fn: Callable[[httpx.AsyncClient, dict[str, str]], Awaitable[_T]],
    page_fn: Callable[[Page], Awaitable[_T]],
    op_name: str,
    headers_fn: Callable[[Path], Awaitable[dict[str, str]]] | None = None,
    client_cls: type[Any] | None = None,
    log_event: str = "lumen.wire.fallback",
    timeout_s: float = RPC_TIMEOUT_S,
) -> _T:
    """Attempt direct HTTP first, falling back to a Playwright page on ``WireReadUnavailable``."""
    if not _direct_wire_disabled(settings):
        try:
            headers = (
                await headers_fn(profile_dir)
                if headers_fn is not None
                else await direct_headers(profile_dir, settings=settings)
            )
            async with httpx.AsyncClient(
                follow_redirects=False,
                trust_env=False,
                timeout=httpx.Timeout(timeout_s, connect=CONNECT_TIMEOUT_S),
                cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])),
            ) as http_client:
                return await direct_fn(http_client, headers)
        except WireReadUnavailable as exc:
            log.info(log_event, op=op_name, reason=exc.reason.value)
    else:
        log.info(log_event, op=op_name, reason="ui_automation_transport")

    factory = client_cls if client_cls is not None else FlowApiClient
    async with factory(profile_dir=profile_dir, settings=settings) as client:
        page = await client._checkout_page()
        try:
            return await page_fn(page)
        finally:
            client._checkin_page(page)


# ---------------------------------------------------------------------------
# SSRF- and redirect-safe verified media downloads
# ---------------------------------------------------------------------------


def assert_allowed_download_url(
    url: str,
    *,
    route: str,
    item: str = "media",
    media_id: str = "",
    charged: Charged | None = None,
) -> None:
    """Validate ``url`` via upstream :func:`_ui_common.download_refusal` / ``refused_download``."""
    reason = download_refusal(url)
    if reason is not None:
        raise refused_download(
            url,
            detail=f"Refusing to download {item} from disallowed host {download_host(url)!r}",
            route=route,
            item=item,
            media_id=media_id,
            charged=charged,
            reason=reason,
        )


def _header_ci(headers: Any, name: str) -> str | None:
    if hasattr(headers, "get"):
        val = headers.get(name)
        if isinstance(val, str):
            return val
    target = name.lower()
    if hasattr(headers, "items"):
        for k, v in headers.items():
            if str(k).lower() == target:
                return str(v)
    return None


async def fetch_signed_direct(
    client: httpx.AsyncClient,
    url: str,
    *,
    user_agent: str,
    media_id: str = "",
    route: str = "flow-content.google",
    item: str = "media",
    charged: Charged = "no",
    max_redirects: int = _MAX_REDIRECTS,
) -> tuple[bytes, str | None]:
    """Download from a signed URL without cookies, validating every redirect hop."""
    cur_url = url
    for _ in range(max_redirects + 1):
        assert_allowed_download_url(
            cur_url, route=route, item=item, media_id=media_id, charged=charged
        )
        try:
            resp = await client.get(
                cur_url,
                headers={"user-agent": user_agent},
                follow_redirects=False,
            )
        except (TimeoutError, httpx.TransportError) as exc:
            raise MediaDownloadError(
                media_id=media_id,
                detail=f"Network error downloading {item} {media_id}: {type(exc).__name__}",
                route=route,
                charged=charged,
            ) from exc
        if resp.status_code in (301, 302, 303, 307, 308):
            location = _header_ci(resp.headers, "location")
            if not location:
                raise MediaDownloadError(
                    media_id=media_id,
                    detail=f"Redirect without Location downloading {item} {media_id}",
                    status=resp.status_code,
                    route=route,
                    charged=charged,
                )
            cur_url = urljoin(cur_url, location)
            continue
        if resp.status_code != 200:
            raise MediaDownloadError(
                media_id=media_id,
                detail=f"Signed {item} URL returned HTTP {resp.status_code} for {media_id}",
                status=resp.status_code,
                route=route,
                charged=charged,
            )
        return resp.content, _header_ci(resp.headers, "content-type")
    raise MediaDownloadError(
        media_id=media_id,
        detail=f"Too many redirects downloading {item} {media_id}",
        route=route,
        charged=charged,
    )


async def fetch_signed_page(
    page: Page,
    url: str,
    *,
    media_id: str = "",
    route: str = "flow-content.google",
    item: str = "media",
    charged: Charged = "no",
    max_redirects: int = _MAX_REDIRECTS,
) -> tuple[bytes, str | None]:
    """Download via ``page.request.get(..., max_redirects=0)``, validating every redirect hop."""
    cur_url = url
    for _ in range(max_redirects + 1):
        assert_allowed_download_url(
            cur_url, route=route, item=item, media_id=media_id, charged=charged
        )
        resp = await page.request.get(cur_url, max_redirects=0)
        if resp.status in (301, 302, 303, 307, 308):
            location = _header_ci(resp.headers, "location")
            if not location:
                raise MediaDownloadError(
                    media_id=media_id,
                    detail=f"Redirect without Location downloading {item} {media_id}",
                    status=resp.status,
                    route=route,
                    charged=charged,
                )
            cur_url = urljoin(cur_url, location)
            continue
        if resp.status != 200:
            raise MediaDownloadError(
                media_id=media_id,
                detail=f"Signed {item} URL returned HTTP {resp.status} for {media_id}",
                status=resp.status,
                route=route,
                charged=charged,
            )
        return await resp.body(), _header_ci(resp.headers, "content-type")
    raise MediaDownloadError(
        media_id=media_id,
        detail=f"Too many redirects downloading {item} {media_id}",
        route=route,
        charged=charged,
    )


__all__ = [
    "BATCHEXECUTE_URL",
    "CONNECT_TIMEOUT_S",
    "GRPC_NOT_FOUND",
    "GRPC_RESOURCE_EXHAUSTED",
    "GRPC_UNAUTHENTICATED",
    "LUMEN_WRITE_RPCS",
    "ORIGIN",
    "RPC_TIMEOUT_S",
    "SIGNED_URL_RE",
    "as_int",
    "as_list",
    "as_non_neg_int",
    "as_str",
    "assert_allowed_download_url",
    "at",
    "build_batchexecute_post",
    "check_http_status",
    "classify_error_reasons",
    "decode_rpc_body",
    "direct_headers",
    "direct_rpc",
    "fetch_signed_direct",
    "fetch_signed_page",
    "page_rpc",
    "page_tokens",
    "parse_proto_timestamp",
    "redact_error_text",
    "run_with_fallback",
    "strip_signed_urls",
    "upgrade_fife_image_url",
    "_direct_wire_disabled",
]
