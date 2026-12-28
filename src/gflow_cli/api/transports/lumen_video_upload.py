# pyright: reportPrivateUsage=false
"""Standalone local video upload to ``flow.google.com`` via Scotty resumable HTTP (0 credits).

# This is made by Lumen.

Verified wire flow on ``flow.google.com`` (``SCOTTY_UPLOADER_FACTORY`` / ``bzb`` in
``AiSandboxAngularFrontend`` bundle ``m=wO1vlb``, measured live 2026-11-29 at 0 credits):

1. **Start:** ``POST https://flow.google.com/upload/v1/flow/upload/video/<project_id>``
   with session cookies, ``X-Framework-Xsrf-Token: <SNlM0e>``, ``Slug: <url-encoded name>``,
   ``X-Goog-Upload-Protocol: resumable``, ``X-Goog-Upload-Command: start``,
   ``X-Goog-Upload-Header-Content-Length: <size>``,
   ``X-Goog-Upload-Header-Content-Type: <mime>``.
   Returns HTTP 200 with ``X-Goog-Upload-Status: active``, ``X-Goog-Upload-URL`` (same-origin
   ``https://flow.google.com/upload/v1/flow/upload/video/...``), and
   ``X-Goog-Upload-Chunk-Granularity`` (typically ``1048576`` = 1 MiB).
2. **Upload & finalize:** ``POST <X-Goog-Upload-URL>`` streaming file chunks (never loading
   up to 1 GiB into RAM) with ``X-Goog-Upload-Command: upload`` (intermediate) /
   ``upload, finalize`` (final), ``X-Goog-Upload-Offset: <offset>``, ``Content-Length``,
   and ``Content-Type``. Returns HTTP 200 with ``X-Goog-Upload-Status: final`` and JSON
   carrying ``mediaId`` (``Zzl0ze`` / ``as29s`` ``rec[0]``) and ``workflow.name`` /
   ``media.workflowId`` (``Zzl0ze`` ``rec[2]``).
3. **Ingest settle:** Flow transcodes uploaded clips asynchronously (``rec[5][8] == [1]`` ->
   ``[3]`` in ``as29s``). Polling ``as29s`` until ready ensures immediate downstream
   ``gflow media download``, ``gflow scene create``, and ``gflow video edit`` calls succeed.

Direct HTTP (cookie jar + WIZ ``SNlM0e`` via :mod:`gflow_cli.api.flow_wire`) is attempted
first when ``settings.wire_reads`` is enabled, falling back transparently to Playwright's
authenticated ``page.request.post`` Scotty flow. Flow's rights-consent UI dialog is never
auto-clicked or auto-accepted.
"""

# This is made by Lumen.
from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, replace
from http.cookiejar import CookieJar, DefaultCookiePolicy
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import quote, unquote, urlsplit

import httpx
import structlog

from gflow_cli.api import flow_wire
from gflow_cli.api._retry import parse_retry_after
from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.flow_wire import WireFallbackReason, WireReadUnavailable
from gflow_cli.api.refusal import unusual_activity_refusal
from gflow_cli.api.transports import _lumen_wire, lumen_media
from gflow_cli.api.transports._lumen_video_wire import parse_video_metadata_from_row
from gflow_cli.api.transports._mc_common import UUID_RE
from gflow_cli.api.transports._mc_upload_consent import upload_terms_remediation
from gflow_cli.api.transports._mc_upload_video import video_upload_timeout_s
from gflow_cli.api.transports.batchexecute import UNUSUAL_ACTIVITY_REASON
from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import (
    AuthExpiredError,
    ConfigurationError,
    FlowApiError,
    MediaUploadRejectedError,
    NetworkError,
    RateLimitError,
    UploadConsentRequiredError,
    WireFormatError,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Mapping

    from playwright.async_api import Page

log = structlog.get_logger(__name__)

# This is made by Lumen.
_ORIGIN = "https://flow.google.com"
VIDEO_UPLOAD_PATH_PREFIX = "/upload/v1/flow/upload/video/"
VIDEO_UPLOAD_URL_TEMPLATE = f"{_ORIGIN}{VIDEO_UPLOAD_PATH_PREFIX}{{project_id}}"
VIDEO_UPLOAD_ROUTE = "flow:upload/video"

# This is made by Lumen.
MAX_VIDEO_UPLOAD_BYTES = 1024 * 1024 * 1024  # 1 GiB
MAX_FILENAME_CHARS = 256
VIDEO_MIME_BY_EXTENSION: Mapping[str, str] = {
    ".mp4": "video/mp4",
    ".m4v": "video/x-m4v",
    ".mov": "video/quicktime",
    ".webm": "video/webm",
    ".3gp": "video/3gpp",
    ".avi": "video/x-msvideo",
}
ALLOWED_VIDEO_EXTENSIONS: frozenset[str] = frozenset(VIDEO_MIME_BY_EXTENSION)

_QUICKTIME_TOP_ATOMS: frozenset[bytes] = frozenset(
    {b"moov", b"mdat", b"wide", b"free", b"skip", b"pnot"}
)
_EBML_MAGIC = b"\x1a\x45\xdf\xa3"
_ISOBMFF_EXTENSIONS: frozenset[str] = frozenset({".mp4", ".m4v", ".mov", ".3gp"})

_CONNECT_TIMEOUT_S = 10.0
_STREAM_READ_BYTES = 262_144  # 256 KiB streaming read buffer
_DEFAULT_WIRE_CHUNK_BYTES = 32 * 1024 * 1024  # 32 MiB aligned Scotty chunk
_DEFAULT_PAGE_CHUNK_BYTES = 8 * 1024 * 1024  # 8 MiB aligned chunk for Playwright fallback
_DEFAULT_INGEST_TIMEOUT_S = 120.0
_DEFAULT_INGEST_POLL_S = 2.0
_INGEST_PENDING = 1
_INGEST_READY = 3
_INGEST_FAILED_CODES: frozenset[int] = frozenset({4, 5, 7})


# ---------------------------------------------------------------------------
# DTOs (zero signed URLs, tokens, or cookies exposed)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True, slots=True)
class ValidatedVideoFile:
    """Offline-validated local video ready for streaming Scotty upload."""

    path: Path
    size_bytes: int
    mime_type: str


# This is made by Lumen.
@dataclass(frozen=True, slots=True)
class ParsedVideoUpload:
    """Normalized Flow upload metadata using ``Zzl0ze`` / ``as29s`` coordinates."""

    media_id: str  # Zzl0ze / as29s rec[0] (REST mediaId / media.name)
    workflow_id: str  # Zzl0ze / as29s rec[2] (REST workflow.name / media.workflowId)
    project_id: str
    display_name: str
    width: int | None = None
    height: int | None = None
    duration_s: float | None = None


# This is made by Lumen.
@dataclass(frozen=True, slots=True)
class UploadedRemoteVideo:
    """Result of uploading a local video file to ``flow.google.com`` (0 credits)."""

    media_id: str
    workflow_id: str
    project_id: str
    file_path: Path
    size_bytes: int
    mime_type: str
    display_name: str
    width: int | None = None
    height: int | None = None
    duration_s: float | None = None
    transport: Literal["wire", "page"] = "wire"

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output (never exposes signed URLs or tokens)."""
        return {
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "project_id": self.project_id,
            "file_path": str(self.file_path),
            "display_name": self.display_name,
            "size_bytes": self.size_bytes,
            "mime_type": self.mime_type,
            "width": self.width,
            "height": self.height,
            "duration_s": self.duration_s,
            "transport": self.transport,
        }


# ---------------------------------------------------------------------------
# Pure offline video validation & magic-byte detection
# ---------------------------------------------------------------------------


# This is made by Lumen.
def is_supported_video_header(header: bytes, *, extension: str | None = None) -> bool:
    """Return True if *header* (first 12+ bytes) matches a supported Flow video container."""
    if len(header) < 12:
        return False
    ext = extension.lower() if extension is not None else None
    is_isobmff = _is_isobmff_or_quicktime(header)
    is_ebml = header[:4] == _EBML_MAGIC
    is_avi = header[:4] == b"RIFF" and header[8:12] == b"AVI "
    if ext == ".webm":
        return is_ebml
    if ext == ".avi":
        return is_avi
    if ext in _ISOBMFF_EXTENSIONS:
        return is_isobmff
    return is_isobmff or is_ebml or is_avi


def _is_isobmff_or_quicktime(header: bytes) -> bool:
    box_type = header[4:8]
    if box_type == b"ftyp":
        return True
    if box_type in _QUICKTIME_TOP_ATOMS:
        atom_size = int.from_bytes(header[:4], "big")
        return atom_size == 1 or atom_size >= 8
    return False


# This is made by Lumen.
def validate_video_upload_file(video_path: Path) -> ValidatedVideoFile:
    """Validate a local video file offline before any network request or project creation.

    Checks existence, regular file, supported extension (``.mp4``, ``.m4v``, ``.mov``,
    ``.webm``, ``.3gp``, ``.avi``), filename length, non-empty size within 1 GiB, and
    container magic bytes. Raises ``FileNotFoundError`` or ``ValueError`` on failure.
    """
    expanded = video_path.expanduser()
    if not expanded.exists():
        raise FileNotFoundError(expanded)
    resolved = expanded.resolve()
    if not resolved.is_file():
        msg = f"Video path is not a regular file: {resolved.name}"
        raise ValueError(msg)
    if len(resolved.name) > MAX_FILENAME_CHARS:
        msg = f"Video filename exceeds {MAX_FILENAME_CHARS} characters: {resolved.name[:60]}..."
        raise ValueError(msg)
    ext = resolved.suffix.lower()
    mime_type = VIDEO_MIME_BY_EXTENSION.get(ext)
    if mime_type is None:
        allowed = ", ".join(sorted(ALLOWED_VIDEO_EXTENSIONS))
        msg = (
            f"Unsupported video extension {resolved.suffix!r} for {resolved.name}; "
            f"Flow accepts {allowed}"
        )
        raise ValueError(msg)
    size = resolved.stat().st_size
    if size <= 0:
        msg = f"Video file is empty: {resolved.name}"
        raise ValueError(msg)
    if size > MAX_VIDEO_UPLOAD_BYTES:
        cap_mib = MAX_VIDEO_UPLOAD_BYTES // (1024 * 1024)
        msg = f"Video too large: {size / 1_048_576:.1f} MiB exceeds {cap_mib} MiB (1 GiB) limit"
        raise ValueError(msg)
    with resolved.open("rb") as fh:
        header = fh.read(16)
    if not is_supported_video_header(header, extension=ext):
        msg = f"Not a valid {ext} video container (unrecognized header magic): {resolved.name}"
        raise ValueError(msg)
    return ValidatedVideoFile(path=resolved, size_bytes=size, mime_type=mime_type)


# ---------------------------------------------------------------------------
# Pure Scotty response & header helpers
# ---------------------------------------------------------------------------


def _as_dict(value: object) -> dict[str, Any]:
    return cast("dict[str, Any]", value) if isinstance(value, dict) else {}


def _as_str(value: object) -> str | None:
    return value.strip() if isinstance(value, str) and value.strip() else None


def _as_pos_int(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and value > 0:
        return value
    if isinstance(value, str) and value.strip().isdigit():
        parsed = int(value.strip())
        return parsed if parsed > 0 else None
    return None


def _strip_uuid(value: object) -> str | None:
    raw = _as_str(value)
    if raw is None:
        return None
    tail = raw.rsplit("/", 1)[-1]
    return tail if UUID_RE.fullmatch(tail) else None


def _parse_duration_str(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return round(float(value), 3) if value > 0 else None
    raw = _as_str(value)
    if raw is None:
        return None
    cleaned = raw[:-1].strip() if raw.endswith("s") else raw
    try:
        secs = float(cleaned)
    except ValueError:
        return None
    return round(secs, 3) if secs > 0 else None


def _decode_display_name(raw_name: str | None, fallback: str) -> str:
    if not raw_name:
        return fallback
    try:
        return unquote(raw_name)
    except Exception:  # noqa: BLE001 - malformed percent-encoding keeps raw name
        return raw_name


# This is made by Lumen.
def parse_video_upload_response(
    raw: str | dict[str, Any],
    *,
    project_id: str,
    fallback_display_name: str = "",
) -> ParsedVideoUpload:
    """Decode Flow's Scotty upload JSON into ``Zzl0ze`` / ``as29s`` coordinates.

    Returns ``media_id`` = REST ``mediaId`` / ``media.name`` (``rec[0]``) and
    ``workflow_id`` = REST ``workflow.name`` / ``media.workflowId`` (``rec[2]``),
    matching ``gflow media list``, ``gflow media download``, ``gflow scene create``,
    and ``gflow video edit``. Signed URLs are never extracted or returned.
    """
    data: dict[str, Any]
    if isinstance(raw, dict):
        data = raw
    else:
        try:
            loaded: Any = json.loads(raw.strip())
        except ValueError as exc:
            raise MediaUploadRejectedError(
                detail="Flow video upload answered 200 with non-JSON body",
                status=200,
                route=VIDEO_UPLOAD_ROUTE,
            ) from exc
        data = _as_dict(loaded)
    if not data:
        raise MediaUploadRejectedError(
            detail="Flow video upload answered 200 with empty JSON payload",
            status=200,
            route=VIDEO_UPLOAD_ROUTE,
        )
    media = _as_dict(data.get("media"))
    workflow = _as_dict(data.get("workflow"))
    media_id = _strip_uuid(data.get("mediaId")) or _strip_uuid(media.get("name"))
    workflow_id = (
        _strip_uuid(workflow.get("name"))
        or _strip_uuid(media.get("workflowId"))
        or _strip_uuid(data.get("workflowId"))
    )
    if (
        media_id is None
        or workflow_id is None
        or media_id.lower() == project_id.lower()
        or workflow_id.lower() == project_id.lower()
    ):
        raise MediaUploadRejectedError(
            detail="Flow video upload answered 200 without valid mediaId/workflowId UUIDs",
            status=200,
            route=VIDEO_UPLOAD_ROUTE,
        )
    wf_meta = _as_dict(workflow.get("metadata"))
    display_name = _decode_display_name(_as_str(wf_meta.get("displayName")), fallback_display_name)
    video_obj = _as_dict(media.get("video"))
    dims = _as_dict(video_obj.get("dimensions"))
    resolved_project = _strip_uuid(media.get("projectId")) or _strip_uuid(workflow.get("projectId"))
    return ParsedVideoUpload(
        media_id=media_id,
        workflow_id=workflow_id,
        project_id=resolved_project or project_id,
        display_name=display_name,
        width=_as_pos_int(dims.get("width")),
        height=_as_pos_int(dims.get("height")),
        duration_s=_parse_duration_str(dims.get("length")),
    )


def _validate_upload_url(upload_url: str | None) -> str:
    if not upload_url:
        raise WireFormatError(
            detail="Flow video upload start response lacked X-Goog-Upload-URL",
            route=VIDEO_UPLOAD_ROUTE,
        )
    parts = urlsplit(upload_url)
    if (
        parts.scheme != "https"
        or parts.hostname != "flow.google.com"
        or not parts.path.startswith(VIDEO_UPLOAD_PATH_PREFIX)
    ):
        raise WireFormatError(
            detail=(
                "Refusing to stream video upload to unexpected host/path "
                f"{parts.hostname!r}{parts.path[:40]!r}"
            ),
            route=VIDEO_UPLOAD_ROUTE,
        )
    return upload_url


def _aligned_chunk_size(granularity_raw: str | None, *, default_bytes: int) -> int:
    granularity = 1
    if granularity_raw and granularity_raw.strip().isdigit():
        parsed = int(granularity_raw.strip())
        if parsed > 0:
            granularity = parsed
    if granularity >= default_bytes:
        return granularity
    return max(granularity, (default_bytes // granularity) * granularity)


def _header_ci(headers: Mapping[str, str], name: str) -> str | None:
    target = name.lower()
    for key, value in headers.items():
        if key.lower() == target:
            return value
    return None


def _retry_after_from_headers(headers: Mapping[str, str] | None) -> float | None:
    if not headers:
        return None
    raw = _header_ci(headers, "retry-after")
    if not raw:
        return None
    dummy = httpx.Response(429, headers={"retry-after": raw})
    return parse_retry_after(dummy)


def _raise_auth_or_redirect(status: int, *, direct: bool) -> None:
    if status == 401:
        if direct:
            raise WireReadUnavailable(WireFallbackReason.HTTP_401)
        raise AuthExpiredError(
            "Signed out of Flow (HTTP 401 from video upload)",
            status=401,
            route=VIDEO_UPLOAD_ROUTE,
            charged="no",
        )
    if 300 <= status < 400:
        if direct:
            raise WireReadUnavailable(WireFallbackReason.REDIRECT)
        raise AuthExpiredError(
            f"Flow video upload redirected (HTTP {status}; session expired)",
            status=status,
            route=VIDEO_UPLOAD_ROUTE,
            charged="no",
        )


def _is_waf_upload_refusal(body: str) -> bool:
    if not body:
        return False
    if UNUSUAL_ACTIVITY_REASON in body:
        return True
    low = body.lower()
    return any(marker in low for marker in ("unusual activity", "recaptcha", "captcha"))


def _check_upload_status(
    status: int,
    *,
    headers: Mapping[str, str] | None,
    direct: bool,
    profile_dir: Path,
    body: str = "",
) -> None:
    if status == 200:
        return
    if direct:
        flow_wire.forget_tokens(profile_dir)
    if status == 429:
        raise RateLimitError(
            "HTTP 429 from Flow video upload",
            status=429,
            route=VIDEO_UPLOAD_ROUTE,
            retry_after=_retry_after_from_headers(headers),
            charged="no",
        )
    if status == 503:
        raise NetworkError(
            "HTTP 503 from Flow video upload",
            status=503,
            route=VIDEO_UPLOAD_ROUTE,
            charged="no",
        )
    if status == 413:
        raise MediaUploadRejectedError(
            detail="Flow rejected video upload (HTTP 413: payload too large)",
            status=413,
            route=VIDEO_UPLOAD_ROUTE,
            remediation=(
                "Trim or re-encode the video to a smaller file size and re-run. Nothing was spent."
            ),
        )
    if status == 403:
        if _is_waf_upload_refusal(body):
            snippet = _lumen_wire.redact_error_text(body)[:200]
            detail = "Flow video upload refused (HTTP 403)" + (f": {snippet}" if snippet else "")
            raise unusual_activity_refusal(
                detail,
                route=VIDEO_UPLOAD_ROUTE,
                charged="no",
                next_action="wait",
            )
        raise UploadConsentRequiredError(
            detail="Flow rejected video upload (HTTP 403 Forbidden)",
            status=403,
            route=VIDEO_UPLOAD_ROUTE,
            remediation=upload_terms_remediation("video"),
        )
    _raise_auth_or_redirect(status, direct=direct)
    raise MediaUploadRejectedError(
        detail=f"Flow video upload answered HTTP {status}",
        status=status,
        route=VIDEO_UPLOAD_ROUTE,
    )


# ---------------------------------------------------------------------------
# Streaming file chunk helpers (never loads full 1 GiB file into RAM)
# ---------------------------------------------------------------------------


def _read_slice_sync(path: Path, offset: int, length: int) -> bytes:
    with path.open("rb") as fh:
        fh.seek(offset)
        return fh.read(length)


async def _stream_file_slice(
    path: Path, offset: int, length: int, *, buf_bytes: int = _STREAM_READ_BYTES
) -> AsyncIterator[bytes]:
    remaining = length
    cursor = offset
    while remaining > 0:
        to_read = min(buf_bytes, remaining)
        chunk = await asyncio.to_thread(_read_slice_sync, path, cursor, to_read)
        if not chunk:
            break
        cursor += len(chunk)
        remaining -= len(chunk)
        yield chunk


def _build_scotty_common_headers(
    base_headers: Mapping[str, str],
    *,
    project_id: str,
    xsrf_token: str,
    filename: str,
) -> dict[str, str]:
    return {
        **base_headers,
        "origin": _ORIGIN,
        "referer": f"{_ORIGIN}/project/{project_id}",
        "x-framework-xsrf-token": xsrf_token,
        "slug": quote(filename, safe=""),
        "sec-fetch-site": "same-origin",
        "sec-fetch-mode": "cors",
        "sec-fetch-dest": "empty",
    }


def _as_list(value: object) -> list[Any] | None:
    return cast("list[Any]", value) if isinstance(value, list) else None


def _ingest_status_code(raw_as29s: object) -> int | None:
    row = _as_list(raw_as29s)
    if row is None or len(row) <= 5:
        return None
    details = _as_list(row[5])
    if details is None or len(details) <= 8:
        return None
    flag = _as_list(details[8])
    if flag and isinstance(flag[0], int) and not isinstance(flag[0], bool):
        return flag[0]
    return None


def _merge_ingested_metadata(
    parsed: ParsedVideoUpload, raw_as29s: object, *, project_id: str
) -> ParsedVideoUpload:
    if not isinstance(raw_as29s, list):
        return parsed
    resolved = parse_video_metadata_from_row(
        cast("list[Any]", raw_as29s),
        project_id=project_id,
        fallback_title=parsed.display_name,
    )
    if resolved is None:
        return parsed
    return replace(
        parsed,
        width=resolved.width or parsed.width,
        height=resolved.height or parsed.height,
        duration_s=resolved.duration_s or parsed.duration_s,
    )


async def _wait_for_video_ingest(
    fetch_as29s: Callable[[str], Awaitable[Any]],
    parsed: ParsedVideoUpload,
    *,
    project_id: str,
    timeout_s: float = _DEFAULT_INGEST_TIMEOUT_S,
    poll_s: float = _DEFAULT_INGEST_POLL_S,
) -> ParsedVideoUpload:
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            raw = await fetch_as29s(parsed.media_id)
        except (WireReadUnavailable, FlowApiError, NetworkError, RateLimitError) as exc:
            log.debug("lumen.video_upload.ingest_poll_retry", error=type(exc).__name__)
            raw = None
        code = _ingest_status_code(raw)
        if code == _INGEST_READY:
            return _merge_ingested_metadata(parsed, raw, project_id=project_id)
        if code in _INGEST_FAILED_CODES:
            raise MediaUploadRejectedError(
                detail=(
                    f"Flow failed to process uploaded video {parsed.media_id} "
                    f"(ingest status code={code})"
                ),
                route=VIDEO_UPLOAD_ROUTE,
                remediation=(
                    "Re-encode the clip as standard H.264/AAC MP4 and try again. Nothing was spent."
                ),
            )
        if raw is not None and code is not None and code != _INGEST_PENDING:
            return _merge_ingested_metadata(parsed, raw, project_id=project_id)
        if time.monotonic() >= deadline:
            log.warning("lumen.video_upload.ingest_still_pending", media_id=parsed.media_id)
            return parsed
        await asyncio.sleep(poll_s)


# ---------------------------------------------------------------------------
# Direct HTTP Scotty upload (zero browser)
# ---------------------------------------------------------------------------


async def _direct_scotty_upload(
    profile_dir: Path,
    project_id: str,
    validated: ValidatedVideoFile,
    *,
    settings: Settings,
    wait_for_ingest: bool,
    ingest_timeout_s: float,
    ingest_poll_s: float,
    chunk_bytes: int,
    http_transport: httpx.AsyncBaseTransport | None,
    resume_state: dict[str, Any] | None = None,
) -> UploadedRemoteVideo:
    base_headers = await lumen_media._direct_headers(profile_dir, settings=settings)
    timeout_s = video_upload_timeout_s(validated.size_bytes)
    client_kwargs: dict[str, Any] = {
        "follow_redirects": False,
        "trust_env": False,
        "timeout": httpx.Timeout(timeout_s, connect=_CONNECT_TIMEOUT_S),
        "cookies": CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])),
    }
    if http_transport is not None:
        client_kwargs["transport"] = http_transport

    async with httpx.AsyncClient(**client_kwargs) as http:
        try:
            tokens = await flow_wire.shell_tokens(http, profile_dir, base_headers)
            common = _build_scotty_common_headers(
                base_headers,
                project_id=project_id,
                xsrf_token=tokens.at,
                filename=validated.path.name,
            )
            start_url = VIDEO_UPLOAD_URL_TEMPLATE.format(project_id=project_id)
            start_headers = {
                **common,
                "x-goog-upload-protocol": "resumable",
                "x-goog-upload-command": "start",
                "x-goog-upload-header-content-length": str(validated.size_bytes),
                "x-goog-upload-header-content-type": validated.mime_type,
            }
            r_start = await http.post(start_url, headers=start_headers, content=b"")
        except (TimeoutError, httpx.TransportError):
            raise WireReadUnavailable(WireFallbackReason.NETWORK) from None

        _check_upload_status(
            r_start.status_code,
            headers=r_start.headers,
            direct=True,
            profile_dir=profile_dir,
            body=r_start.text,
        )
        upload_url = _validate_upload_url(r_start.headers.get("x-goog-upload-url"))
        step = _aligned_chunk_size(
            r_start.headers.get("x-goog-upload-chunk-granularity"), default_bytes=chunk_bytes
        )
        if resume_state is not None:
            resume_state["upload_url"] = upload_url
            resume_state["step"] = step
        final_text = await _direct_stream_chunks(
            http,
            upload_url,
            common=common,
            validated=validated,
            step=step,
            profile_dir=profile_dir,
            resume_state=resume_state,
        )
        parsed = parse_video_upload_response(
            final_text,
            project_id=project_id,
            fallback_display_name=validated.path.stem,
        )
        if wait_for_ingest:
            parsed = await _wait_for_video_ingest(
                lambda mid: lumen_media._direct_rpc(
                    http,
                    profile_dir,
                    base_headers,
                    lumen_media.GET_MEDIA_RPC,
                    lumen_media.build_get_media_payload(mid),
                    source_path=f"/project/{project_id}",
                    target_label=mid,
                ),
                parsed,
                project_id=project_id,
                timeout_s=ingest_timeout_s,
                poll_s=ingest_poll_s,
            )
    log.info(
        "lumen.video_upload.complete",
        transport="wire",
        media_id=parsed.media_id,
        workflow_id=parsed.workflow_id,
        size_bytes=validated.size_bytes,
    )
    return UploadedRemoteVideo(
        media_id=parsed.media_id,
        workflow_id=parsed.workflow_id,
        project_id=parsed.project_id,
        file_path=validated.path,
        size_bytes=validated.size_bytes,
        mime_type=validated.mime_type,
        display_name=parsed.display_name,
        width=parsed.width,
        height=parsed.height,
        duration_s=parsed.duration_s,
        transport="wire",
    )


def _parse_received_offset(headers: Mapping[str, str] | None, *, size_bytes: int) -> int | None:
    if not headers:
        return None
    raw = _header_ci(headers, "x-goog-upload-size-received")
    if raw is None or not raw.strip().isdigit():
        return None
    val = int(raw.strip())
    return val if 0 <= val <= size_bytes else None


async def _direct_query_upload_state(
    http: httpx.AsyncClient,
    upload_url: str,
    *,
    common: dict[str, str],
    size_bytes: int,
    profile_dir: Path,
) -> tuple[str, int | None, str]:
    try:
        q_resp = await http.post(
            upload_url,
            headers={**common, "x-goog-upload-command": "query", "content-length": "0"},
            content=b"",
        )
    except (TimeoutError, httpx.TransportError):
        raise WireReadUnavailable(WireFallbackReason.NETWORK) from None
    _check_upload_status(
        q_resp.status_code,
        headers=q_resp.headers,
        direct=True,
        profile_dir=profile_dir,
        body=q_resp.text,
    )
    status_hdr = (q_resp.headers.get("x-goog-upload-status") or "").lower()
    if status_hdr == "final":
        return "final", size_bytes, q_resp.text
    received = _parse_received_offset(q_resp.headers, size_bytes=size_bytes)
    return status_hdr or "active", received, ""


async def _resume_or_fail_direct_chunk(
    http: httpx.AsyncClient,
    upload_url: str,
    *,
    common: dict[str, str],
    size_bytes: int,
    offset: int,
    resume_attempts: int,
    profile_dir: Path,
    resume_state: dict[str, Any] | None,
) -> tuple[int | None, str | None]:
    if resume_attempts >= 2:
        if resume_state is not None:
            resume_state["offset"] = offset
        raise WireReadUnavailable(WireFallbackReason.NETWORK)
    q_status, received, q_text = await _direct_query_upload_state(
        http, upload_url, common=common, size_bytes=size_bytes, profile_dir=profile_dir
    )
    if q_status == "final":
        return None, q_text
    if received is not None and received >= offset:
        if resume_state is not None:
            resume_state["offset"] = received
        return received, None
    if resume_state is not None:
        resume_state["offset"] = offset
    raise WireReadUnavailable(WireFallbackReason.NETWORK)


async def _direct_stream_chunks(
    http: httpx.AsyncClient,
    upload_url: str,
    *,
    common: dict[str, str],
    validated: ValidatedVideoFile,
    step: int,
    profile_dir: Path,
    resume_state: dict[str, Any] | None = None,
) -> str:
    offset = 0
    resume_attempts = 0
    while offset < validated.size_bytes:
        length = min(step, validated.size_bytes - offset)
        is_final = offset + length >= validated.size_bytes
        chunk_headers = {
            **common,
            "x-goog-upload-command": "upload, finalize" if is_final else "upload",
            "x-goog-upload-offset": str(offset),
            "content-length": str(length),
            "content-type": validated.mime_type,
        }
        try:
            resp = await http.post(
                upload_url,
                headers=chunk_headers,
                content=_stream_file_slice(validated.path, offset, length),
            )
        except (TimeoutError, httpx.TransportError):
            new_offset, final_text = await _resume_or_fail_direct_chunk(
                http,
                upload_url,
                common=common,
                size_bytes=validated.size_bytes,
                offset=offset,
                resume_attempts=resume_attempts,
                profile_dir=profile_dir,
                resume_state=resume_state,
            )
            if final_text is not None:
                return final_text
            assert new_offset is not None
            offset = new_offset
            resume_attempts += 1
            continue
        _check_upload_status(
            resp.status_code,
            headers=resp.headers,
            direct=True,
            profile_dir=profile_dir,
            body=resp.text,
        )
        status_hdr = (resp.headers.get("x-goog-upload-status") or "").lower()
        if is_final or status_hdr == "final":
            return resp.text
        if status_hdr and status_hdr != "active":
            raise MediaUploadRejectedError(
                detail=f"Flow video upload returned unexpected status {status_hdr!r} mid-stream",
                status=resp.status_code,
                route=VIDEO_UPLOAD_ROUTE,
            )
        offset += length
        if resume_state is not None:
            resume_state["offset"] = offset
    raise MediaUploadRejectedError(
        detail="Flow video upload stream ended without a finalize response",
        route=VIDEO_UPLOAD_ROUTE,
    )


# ---------------------------------------------------------------------------
# Playwright page.request Scotty fallback (authenticated Chromium context)
# ---------------------------------------------------------------------------


async def _page_scotty_upload(
    page: Page,
    profile_dir: Path,
    project_id: str,
    validated: ValidatedVideoFile,
    *,
    wait_for_ingest: bool,
    ingest_timeout_s: float,
    ingest_poll_s: float,
    chunk_bytes: int,
    resume_state: dict[str, Any] | None = None,
) -> UploadedRemoteVideo:
    source_path = f"/project/{project_id}"
    at_token, _, _ = await lumen_media._page_tokens(page, source_path)
    timeout_ms = int(video_upload_timeout_s(validated.size_bytes) * 1000)
    common = _build_scotty_common_headers(
        {},
        project_id=project_id,
        xsrf_token=at_token,
        filename=validated.path.name,
    )
    upload_url = ""
    step = chunk_bytes
    start_offset = 0
    final_text: str | None = None
    if resume_state and resume_state.get("upload_url"):
        candidate_url = str(resume_state["upload_url"])
        q_resp = await page.request.post(
            candidate_url,
            headers={**common, "x-goog-upload-command": "query", "content-length": "0"},
            data=b"",
            max_redirects=0,
            timeout=timeout_ms,
        )
        if q_resp.status == 200:
            q_status = (_header_ci(q_resp.headers, "x-goog-upload-status") or "").lower()
            if q_status == "final":
                final_text = await q_resp.text()
            else:
                received = _parse_received_offset(q_resp.headers, size_bytes=validated.size_bytes)
                if received is not None and received > 0:
                    upload_url = candidate_url
                    step = int(resume_state.get("step") or chunk_bytes)
                    start_offset = received
    if final_text is None and not upload_url:
        start_url = VIDEO_UPLOAD_URL_TEMPLATE.format(project_id=project_id)
        r_start = await page.request.post(
            start_url,
            headers={
                **common,
                "x-goog-upload-protocol": "resumable",
                "x-goog-upload-command": "start",
                "x-goog-upload-header-content-length": str(validated.size_bytes),
                "x-goog-upload-header-content-type": validated.mime_type,
            },
            data=b"",
            max_redirects=0,
            timeout=timeout_ms,
        )
        _check_upload_status(
            r_start.status,
            headers=r_start.headers,
            direct=False,
            profile_dir=profile_dir,
            body=await r_start.text(),
        )
        upload_url = _validate_upload_url(_header_ci(r_start.headers, "x-goog-upload-url"))
        step = _aligned_chunk_size(
            _header_ci(r_start.headers, "x-goog-upload-chunk-granularity"),
            default_bytes=chunk_bytes,
        )
    if final_text is None:
        final_text = await _page_stream_chunks(
            page,
            upload_url,
            common=common,
            validated=validated,
            step=step,
            timeout_ms=timeout_ms,
            profile_dir=profile_dir,
            start_offset=start_offset,
        )
    parsed = parse_video_upload_response(
        final_text,
        project_id=project_id,
        fallback_display_name=validated.path.stem,
    )
    if wait_for_ingest:
        parsed = await _wait_for_video_ingest(
            lambda mid: lumen_media._page_rpc(
                page,
                lumen_media.GET_MEDIA_RPC,
                lumen_media.build_get_media_payload(mid),
                source_path=source_path,
                target_label=mid,
            ),
            parsed,
            project_id=project_id,
            timeout_s=ingest_timeout_s,
            poll_s=ingest_poll_s,
        )
    log.info(
        "lumen.video_upload.complete",
        transport="page",
        media_id=parsed.media_id,
        workflow_id=parsed.workflow_id,
        size_bytes=validated.size_bytes,
    )
    return UploadedRemoteVideo(
        media_id=parsed.media_id,
        workflow_id=parsed.workflow_id,
        project_id=parsed.project_id,
        file_path=validated.path,
        size_bytes=validated.size_bytes,
        mime_type=validated.mime_type,
        display_name=parsed.display_name,
        width=parsed.width,
        height=parsed.height,
        duration_s=parsed.duration_s,
        transport="page",
    )


async def _page_stream_chunks(
    page: Page,
    upload_url: str,
    *,
    common: dict[str, str],
    validated: ValidatedVideoFile,
    step: int,
    timeout_ms: int,
    profile_dir: Path,
    start_offset: int = 0,
) -> str:
    offset = start_offset
    while offset < validated.size_bytes:
        length = min(step, validated.size_bytes - offset)
        is_final = offset + length >= validated.size_bytes
        chunk_bytes = await asyncio.to_thread(_read_slice_sync, validated.path, offset, length)
        resp = await page.request.post(
            upload_url,
            headers={
                **common,
                "x-goog-upload-command": "upload, finalize" if is_final else "upload",
                "x-goog-upload-offset": str(offset),
                "content-type": validated.mime_type,
            },
            data=chunk_bytes,
            max_redirects=0,
            timeout=timeout_ms,
        )
        _check_upload_status(
            resp.status,
            headers=resp.headers,
            direct=False,
            profile_dir=profile_dir,
            body=await resp.text(),
        )
        if is_final:
            return await resp.text()
        status_hdr = (_header_ci(resp.headers, "x-goog-upload-status") or "").lower()
        if status_hdr == "final":
            return await resp.text()
        if status_hdr and status_hdr != "active":
            raise MediaUploadRejectedError(
                detail=f"Flow video upload returned unexpected status {status_hdr!r} mid-stream",
                status=resp.status,
                route=VIDEO_UPLOAD_ROUTE,
            )
        offset += length
    raise MediaUploadRejectedError(
        detail="Flow video upload stream ended without a finalize response",
        route=VIDEO_UPLOAD_ROUTE,
    )


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


async def _upload_via_open_client(
    client: FlowApiClient,
    profile_dir: Path,
    project_id: str,
    validated: ValidatedVideoFile,
    *,
    wait_for_ingest: bool,
    ingest_timeout_s: float,
    ingest_poll_s: float,
    page_chunk_bytes: int,
    resume_state: dict[str, Any] | None = None,
) -> UploadedRemoteVideo:
    page = await client._checkout_page()  # noqa: SLF001
    try:
        return await _page_scotty_upload(
            page,
            profile_dir,
            project_id,
            validated,
            wait_for_ingest=wait_for_ingest,
            ingest_timeout_s=ingest_timeout_s,
            ingest_poll_s=ingest_poll_s,
            chunk_bytes=page_chunk_bytes,
            resume_state=resume_state,
        )
    finally:
        client._checkin_page(page)  # noqa: SLF001


# This is made by Lumen.
async def upload_remote_video(
    profile_dir: Path,
    video_path: Path,
    *,
    project_id: str | None = None,
    settings: Settings | None = None,
    wait_for_ingest: bool = True,
    ingest_timeout_s: float = _DEFAULT_INGEST_TIMEOUT_S,
    ingest_poll_s: float = _DEFAULT_INGEST_POLL_S,
    wire_chunk_bytes: int = _DEFAULT_WIRE_CHUNK_BYTES,
    page_chunk_bytes: int = _DEFAULT_PAGE_CHUNK_BYTES,
    http_transport: httpx.AsyncBaseTransport | None = None,
) -> UploadedRemoteVideo:
    """Upload a local video into ``project_id`` (creating one when omitted) at 0 credits."""
    try:
        validated = await asyncio.to_thread(validate_video_upload_file, video_path)
    except (FileNotFoundError, ValueError) as exc:
        raise ConfigurationError(detail=str(exc), charged="no", next_action="fix_input") from exc

    cfg = settings or get_settings()
    if project_id is None:
        async with FlowApiClient(profile_dir=profile_dir, settings=cfg) as client:
            created = await client.create_project(title="gflow-cli upload")
            project_id = created.project_id
            if not cfg.wire_reads:
                return await _upload_via_open_client(
                    client,
                    profile_dir,
                    project_id,
                    validated,
                    wait_for_ingest=wait_for_ingest,
                    ingest_timeout_s=ingest_timeout_s,
                    ingest_poll_s=ingest_poll_s,
                    page_chunk_bytes=page_chunk_bytes,
                )

    resume_state: dict[str, Any] = {}
    try:
        return await _direct_scotty_upload(
            profile_dir,
            project_id,
            validated,
            settings=cfg,
            wait_for_ingest=wait_for_ingest,
            ingest_timeout_s=ingest_timeout_s,
            ingest_poll_s=ingest_poll_s,
            chunk_bytes=wire_chunk_bytes,
            http_transport=http_transport,
            resume_state=resume_state,
        )
    except WireReadUnavailable as exc:
        log.info("lumen.video_upload.wire_fallback", reason=exc.reason.value)

    async with FlowApiClient(profile_dir=profile_dir, settings=cfg) as client:
        return await _upload_via_open_client(
            client,
            profile_dir,
            project_id,
            validated,
            wait_for_ingest=wait_for_ingest,
            ingest_timeout_s=ingest_timeout_s,
            ingest_poll_s=ingest_poll_s,
            page_chunk_bytes=page_chunk_bytes,
            resume_state=resume_state or None,
        )


__all__ = [
    "ALLOWED_VIDEO_EXTENSIONS",
    "MAX_VIDEO_UPLOAD_BYTES",
    "VIDEO_MIME_BY_EXTENSION",
    "VIDEO_UPLOAD_ROUTE",
    "VIDEO_UPLOAD_URL_TEMPLATE",
    "ParsedVideoUpload",
    "UploadedRemoteVideo",
    "ValidatedVideoFile",
    "is_supported_video_header",
    "parse_video_upload_response",
    "upload_remote_video",
    "validate_video_upload_file",
]
