# pyright: reportPrivateUsage=false
"""Phase-tracked submit attempt, jwpduf poller, and verified MP4 fetcher for Lumen video studio.

# This is made by Lumen.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import httpx
import structlog

from gflow_cli.api import flow_wire
from gflow_cli.api.submit_policy import (
    Accepted,
    DirectAttemptEnded,
    Indeterminate,
    NotSent,
    RefusedNotBilled,
    classify_reply,
    not_sent,
    note_finished,
)
from gflow_cli.api.transports._common import recoverable_clip_hint
from gflow_cli.api.transports._lumen_video_wire import (
    POLL_VIDEO_RPC,
    VIDEO_WRITE_RPCS,
    is_terminal_poll_record,
    raise_if_refusal_frame,
)
from gflow_cli.api.transports._mc_refusal import _submit_refusal
from gflow_cli.api.transports._ui_common import download_refusal, refused_download
from gflow_cli.api.transports.batchexecute import (
    GenerationRecord,
    generation_record,
    parse_frames,
)
from gflow_cli.api.transports.direct_http._gateway import _CONNECT_ERRORS, _first_line
from gflow_cli.api.transports.direct_http._parse import (
    existing_record,
    failed_record,
    original_video_url,
)
from gflow_cli.api.transports.migrated_recover import _verify
from gflow_cli.errors import (
    ContentPolicyError,
    GFlowError,
    MediaDownloadError,
    ModelAccessDeniedError,
    ModelQuotaReachedError,
    NetworkError,
    TransportTimeoutError,
    WireFormatError,
)
from gflow_cli.redaction import download_host

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from types import TracebackType

    from gflow_cli.api.submit_policy import RecaptchaTokenSource

log = structlog.get_logger(__name__)

_DOWNLOAD_TIMEOUT_S = 180.0
_RECONCILE_HINT = (
    "Flow may have accepted this video request before the error, so gflow did not resend "
    "it. Check the project in Flow for the new clip before running the command again."
)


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
        self._accepted: str | None = None
        self._recover_hint = ""
        self._profile_dir = profile_dir
        self._token_source = token_source

    def note_accepted(self, media_id: str | None, *, recover_hint: str) -> None:
        if media_id and self._accepted is None:
            self._accepted, self._recover_hint = media_id, recover_hint

    def _name_accepted(self, error: GFlowError | None) -> None:
        if error is not None and self._accepted and not getattr(error, "completed_media_ids", None):
            note_finished(error, [self._accepted], self._recover_hint)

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
        if isinstance(exc, (ContentPolicyError, ModelQuotaReachedError, ModelAccessDeniedError)):
            flow_wire.forget_tokens(self._profile_dir)
            return
        if isinstance(exc, DirectAttemptEnded) and not isinstance(exc.outcome, NotSent):
            self._name_accepted(exc.error)
            return
        outcome = Indeterminate(
            rpcid=self.rpc_id, cause=f"{type(exc).__name__} ({_first_line(exc)})"
        )
        if isinstance(exc, GFlowError):
            exc.retryable = False
            self._name_accepted(exc)
            log.warning("lumen.video.indeterminate", rpcid=outcome.rpcid, cause=outcome.cause)
            raise DirectAttemptEnded(outcome, error=exc) from exc
        cause = outcome.reason if isinstance(outcome, NotSent) else outcome.cause
        err = NetworkError(
            detail=f"{cause} on a {self.noun}; not resent",
            status=outcome.status,
            route=f"batchexecute:{self.rpc_id}",
            next_action="reconcile",
            remediation=_RECONCILE_HINT,
        )
        self._name_accepted(err)
        raise DirectAttemptEnded(outcome, error=err) from exc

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
                remediation=_RECONCILE_HINT,
            ),
        )

    async def _open(self, client: httpx.AsyncClient, request: httpx.Request) -> httpx.Response:
        self.sent = True
        try:
            return await client.send(request)
        except _CONNECT_ERRORS:
            self.sent = False
            raise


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


def _is_transient_poll_error(exc: Exception) -> bool:
    if isinstance(exc, (*_CONNECT_ERRORS, httpx.TimeoutException)):
        return True
    return isinstance(exc, NetworkError) and (
        exc.status is None or exc.status == 429 or exc.status >= 500
    )


def _lookup_poll_record(
    text: str, record_id: str, alt_id: str | None = None
) -> GenerationRecord | None:
    record = existing_record(text, POLL_VIDEO_RPC, record_id) or failed_record(
        text, POLL_VIDEO_RPC, record_id
    )
    if record is None and alt_id and alt_id != record_id:
        record = existing_record(text, POLL_VIDEO_RPC, alt_id) or failed_record(
            text, POLL_VIDEO_RPC, alt_id
        )
    return record


async def _poll_jwpduf(
    read: Callable[[str, object], Awaitable[str]],
    record_id: str,
    *,
    alt_id: str | None = None,
    timeout_s: float,
    interval_s: float,
) -> GenerationRecord:
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            text = await read(POLL_VIDEO_RPC, [None, None, [[record_id]]])
        except Exception as exc:
            if not _is_transient_poll_error(exc) or time.monotonic() >= deadline:
                if isinstance(exc, NetworkError):
                    exc.charged = "maybe"
                    exc.next_action = "reconcile"
                    exc.retryable = False
                    exc.completed_media_ids = [record_id]
                raise
            log.warning("lumen.video.poll_retry", record_id=record_id, error=_first_line(exc))
            await asyncio.sleep(min(interval_s, max(0.0, deadline - time.monotonic())))
            continue
        raise_if_refusal_frame(text, POLL_VIDEO_RPC, f"the status poll for {record_id}")
        record = _lookup_poll_record(text, record_id, alt_id)
        if record is not None and is_terminal_poll_record(record):
            return record
        if time.monotonic() >= deadline:
            raise TransportTimeoutError(
                detail=f"video {record_id} did not finish after {timeout_s:.0f}s of jwpduf",
                route=f"batchexecute:{POLL_VIDEO_RPC}",
                next_action="reconcile",
                remediation=recoverable_clip_hint(record_id),
            )
        await asyncio.sleep(min(interval_s, max(0.0, deadline - time.monotonic())))


async def _fetch_verified_mp4(
    client: httpx.AsyncClient,
    read: Callable[[str, object], Awaitable[str]],
    record: GenerationRecord,
) -> bytes:
    text = await read("as29s", [record.workflow_id])
    raise_if_refusal_frame(text, "as29s", f"the download read for {record.workflow_id}")
    url = original_video_url(text, record.workflow_id)
    if url is None:
        err = WireFormatError(
            detail=f"as29s named no original mp4 for {record.workflow_id}",
            route="batchexecute:as29s",
            remediation_hint=recoverable_clip_hint(record.workflow_id),
            charged="yes",
            next_action="reconcile",
        )
        err.completed_media_ids = [record.workflow_id]
        raise err
    reason = download_refusal(url)
    if reason is not None:
        refused = refused_download(
            url,
            detail=f"as29s video URL host {download_host(url)!r} is outside Google's allowlist",
            route="batchexecute:as29s",
            item="video",
            media_id=record.workflow_id,
            charged="yes",
            reason=reason,
        )
        refused.next_action = "reconcile"
        refused.retryable = False
        refused.completed_media_ids = [record.workflow_id]
        raise refused
    reply = await client.get(url, timeout=_DOWNLOAD_TIMEOUT_S)
    if reply.status_code != 200:
        dl_err = MediaDownloadError(
            media_id=record.workflow_id,
            detail=f"video CDN download returned HTTP {reply.status_code}",
            status=reply.status_code,
            route="batchexecute:as29s",
            remediation=recoverable_clip_hint(record.workflow_id),
            charged="yes",
            next_action="reconcile",
            retryable=False,
        )
        dl_err.completed_media_ids = [record.workflow_id]
        raise dl_err
    expected = existing_record(text, "as29s", record.workflow_id)
    expected_size = expected.size_bytes if expected is not None and expected.size_bytes else None
    data = reply.content
    try:
        _verify(data, expected=expected_size or record.size_bytes, media_id=record.workflow_id)
    except (MediaDownloadError, WireFormatError) as exc:
        exc.charged = "yes"
        exc.next_action = "reconcile"
        exc.retryable = False
        exc.completed_media_ids = [record.workflow_id]
        raise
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


__all__ = [
    "_RECONCILE_HINT",
    "_LumenVideoSubmitAttempt",
    "_fetch_verified_mp4",
    "_inject_recaptcha_token",
    "_lookup_poll_record",
    "_parse_submit_record",
    "_poll_jwpduf",
    "_write_video_file",
]
