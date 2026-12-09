# pyright: reportPrivateUsage=false
"""Tier 1 unit, wire, fallback, and CLI tests for ``gflow video upload`` (0 credits).

# This is made by Lumen.
"""

# This is made by Lumen.
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

import httpx
import pytest
from click.testing import CliRunner

from gflow_cli.api import flow_wire
from gflow_cli.api.dto import ProjectInfo
from gflow_cli.api.flow_wire import WireFallbackReason, WireReadUnavailable
from gflow_cli.api.transports import lumen_media, lumen_video_upload
from gflow_cli.cli import main
from gflow_cli.config import Settings, reset_settings
from gflow_cli.errors import (
    AuthExpiredError,
    ConfigurationError,
    MediaUploadRejectedError,
    NetworkError,
    RateLimitError,
    WireFormatError,
)

if TYPE_CHECKING:
    from pathlib import Path

# This is made by Lumen.
_PID = "11111111-1111-4111-8111-111111111111"
_MID = "22222222-2222-4222-8222-222222222222"
_WFID = "33333333-3333-4333-8333-333333333333"
_CREATED_PID = "44444444-4444-4444-8444-444444444444"

_MP4_BYTES = b"\x00\x00\x00\x20ftypisom\x00\x00\x02\x00isomiso2mp41" + b"\xab" * 4096
_MOV_ATOM_BYTES = b"\x00\x00\x00\x14moov\x00\x00\x00\x08free\x00\x00\x00\x00"
_WEBM_BYTES = b"\x1a\x45\xdf\xa3\x9f\x42\x86\x81\x01\x42\xf7\x81\x01\x00\x00\x00"
_AVI_BYTES = b"RIFF\x24\x00\x00\x00AVI LIST\x00\x00\x00\x00"
_PNG_BYTES = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"

_SCOTTY_REPLY: dict[str, Any] = {
    "mediaId": _MID,
    "media": {
        "name": _MID,
        "projectId": _PID,
        "workflowId": _WFID,
        "mediaMetadata": {
            "mediaStatus": {"mediaGenerationStatus": "MEDIA_GENERATION_STATUS_PENDING"}
        },
        "video": {
            "dimensions": {"width": 640, "height": 360, "length": "2s"},
            "userUploadedVideo": {
                "encodedVideo": "",
                "fifeUrl": "https://flow-content.google/video/secret-signed-token",
            },
        },
    },
    "workflow": {
        "name": _WFID,
        "metadata": {
            "displayName": "sample%20clip",
            "primaryMediaId": _MID,
        },
        "projectId": _PID,
    },
}


# This is made by Lumen.
def _batchexecute_frame(rpcid: str, payload: Any) -> str:
    inner = json.dumps(payload, separators=(",", ":"))
    envelope = json.dumps([["wrb.fr", rpcid, inner, None, None, None, "generic"]])
    return f")]}}'\n\n{len(envelope)}\n{envelope}\n"


# This is made by Lumen.
def _as29s_uploaded_row(*, status_code: int = 3, width: int = 1280, height: int = 720) -> list[Any]:
    return [
        _MID,
        _PID,
        _WFID,
        None,
        None,
        [
            [1795929625, 0],
            None,
            None,
            None,
            None,
            None,
            [None, None, None, None, 1],
            None,
            [status_code],
            1,
            "https://flow-content.google/image/thumb-signed",
            None,
            None,
            475972,
        ],
        None,
        [
            None,
            [width, height, [2, 10_000_000]],
            None,
            None,
            ["", None, "https://flow-content.google/video/signed-uploaded-mp4"],
            [
                None,
                [
                    "https://flow-content.google/video/signed-uploaded-mp4",
                    "https://flow-content.google/image/thumb-signed",
                ],
            ],
        ],
    ]


# ---------------------------------------------------------------------------
# 1. Offline file validation tests
# ---------------------------------------------------------------------------


# This is made by Lumen.
@pytest.mark.parametrize(
    ("name", "payload", "expected_mime"),
    [
        ("clip.mp4", _MP4_BYTES, "video/mp4"),
        ("clip.m4v", _MP4_BYTES, "video/x-m4v"),
        ("clip.mov", _MP4_BYTES, "video/quicktime"),
        ("qt_atom.mov", _MOV_ATOM_BYTES, "video/quicktime"),
        ("clip.webm", _WEBM_BYTES, "video/webm"),
        ("clip.3gp", _MP4_BYTES, "video/3gpp"),
        ("clip.avi", _AVI_BYTES, "video/x-msvideo"),
    ],
)
def test_validate_video_upload_file_supported_formats(
    tmp_path: Path, name: str, payload: bytes, expected_mime: str
) -> None:
    clip = tmp_path / name
    clip.write_bytes(payload)
    validated = lumen_video_upload.validate_video_upload_file(clip)
    assert validated.path == clip.resolve()
    assert validated.size_bytes == len(payload)
    assert validated.mime_type == expected_mime


# This is made by Lumen.
def test_validate_video_upload_file_rejects_invalid_inputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(FileNotFoundError):
        lumen_video_upload.validate_video_upload_file(tmp_path / "missing.mp4")

    folder = tmp_path / "dir.mp4"
    folder.mkdir()
    with pytest.raises(ValueError, match="not a regular file"):
        lumen_video_upload.validate_video_upload_file(folder)

    empty = tmp_path / "empty.mp4"
    empty.write_bytes(b"")
    with pytest.raises(ValueError, match="empty"):
        lumen_video_upload.validate_video_upload_file(empty)

    bad_ext = tmp_path / "clip.mkv"
    bad_ext.write_bytes(_WEBM_BYTES)
    with pytest.raises(ValueError, match="Unsupported video extension"):
        lumen_video_upload.validate_video_upload_file(bad_ext)

    bad_magic = tmp_path / "fake.mp4"
    bad_magic.write_bytes(_PNG_BYTES)
    with pytest.raises(ValueError, match="unrecognized header magic"):
        lumen_video_upload.validate_video_upload_file(bad_magic)

    mismatched_webm = tmp_path / "wrong.webm"
    mismatched_webm.write_bytes(_MP4_BYTES)
    with pytest.raises(ValueError, match="unrecognized header magic"):
        lumen_video_upload.validate_video_upload_file(mismatched_webm)

    oversized = tmp_path / "huge.mp4"
    oversized.write_bytes(_MP4_BYTES)
    monkeypatch.setattr(lumen_video_upload, "MAX_VIDEO_UPLOAD_BYTES", len(_MP4_BYTES) - 1)
    with pytest.raises(ValueError, match="too large"):
        lumen_video_upload.validate_video_upload_file(oversized)


# ---------------------------------------------------------------------------
# 2. Scotty response parser & uploaded-video as29s compatibility
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_parse_video_upload_response_coordinates_and_no_signed_urls() -> None:
    parsed = lumen_video_upload.parse_video_upload_response(
        json.dumps(_SCOTTY_REPLY),
        project_id=_PID,
        fallback_display_name="fallback",
    )
    # Exact Zzl0ze / as29s coordinate convention: media_id = rec[0], workflow_id = rec[2].
    assert parsed.media_id == _MID
    assert parsed.workflow_id == _WFID
    assert parsed.project_id == _PID
    assert parsed.display_name == "sample clip"
    assert parsed.width == 640
    assert parsed.height == 360
    assert parsed.duration_s == 2.0

    dto = lumen_video_upload.UploadedRemoteVideo(
        media_id=parsed.media_id,
        workflow_id=parsed.workflow_id,
        project_id=parsed.project_id,
        file_path=lumen_video_upload.Path("sample.mp4"),
        size_bytes=len(_MP4_BYTES),
        mime_type="video/mp4",
        display_name=parsed.display_name,
        width=parsed.width,
        height=parsed.height,
        duration_s=parsed.duration_s,
        transport="wire",
    )
    serialized = json.dumps(dto.to_dict())
    assert "https://" not in serialized
    assert "flow-content.google" not in serialized
    assert "secret-signed-token" not in serialized


# This is made by Lumen.
def test_parse_video_upload_response_rejects_bad_payloads() -> None:
    with pytest.raises(MediaUploadRejectedError, match="non-JSON"):
        lumen_video_upload.parse_video_upload_response("not-json", project_id=_PID)

    with pytest.raises(MediaUploadRejectedError, match="empty JSON"):
        lumen_video_upload.parse_video_upload_response("{}", project_id=_PID)

    with pytest.raises(MediaUploadRejectedError, match="without valid mediaId/workflowId"):
        lumen_video_upload.parse_video_upload_response(
            {"mediaId": _PID, "media": {"workflowId": _WFID}},
            project_id=_PID,
        )

    # Resource-path prefixed names also parse cleanly
    prefixed = {
        "media": {"name": f"projects/{_PID}/media/{_MID}", "workflowId": _WFID},
        "workflow": {"name": f"workflows/{_WFID}", "metadata": {"displayName": "ok"}},
    }
    parsed = lumen_video_upload.parse_video_upload_response(prefixed, project_id=_PID)
    assert parsed.media_id == _MID
    assert parsed.workflow_id == _WFID


# This is made by Lumen.
def test_lumen_media_decodes_uploaded_video_download_url_and_dimensions() -> None:
    row = _as29s_uploaded_row(status_code=3, width=1280, height=720)
    target = lumen_media.parse_get_media_response(row)
    assert target.media_id == _MID
    assert target.workflow_id == _WFID
    assert target.media_type == "video"
    assert target.download_url == "https://flow-content.google/video/signed-uploaded-mp4"
    assert target.width == 1280
    assert target.height == 720
    assert target.expected_size == 475972


# ---------------------------------------------------------------------------
# 3. Direct HTTP Scotty streaming + multi-chunk + ingest settle + error codes
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _patch_direct_session(monkeypatch: pytest.MonkeyPatch, profile_dir: Path) -> None:
    async def _fake_headers(_pdir: Path, *, settings: Any = None) -> dict[str, str]:
        return {"user-agent": "Chrome/130", "cookie": "SID=abc"}

    async def _fake_tokens(_client: Any, _pdir: Path, _hdrs: dict[str, str]) -> flow_wire.Tokens:
        return flow_wire.Tokens(at="XSRF-AT-TOKEN", fsid="12345", bl="boq_test")

    monkeypatch.setattr(lumen_media, "_direct_headers", _fake_headers)
    monkeypatch.setattr(flow_wire, "shell_tokens", _fake_tokens)
    flow_wire.forget_tokens(profile_dir)


# This is made by Lumen.
@pytest.mark.asyncio
async def test_direct_scotty_multi_chunk_streaming_and_ingest_poll(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile_dir = tmp_path / "profile_test"
    profile_dir.mkdir()
    _patch_direct_session(monkeypatch, profile_dir)

    clip = tmp_path / "my clip.mp4"
    clip.write_bytes(_MP4_BYTES)

    upload_url = f"https://flow.google.com/upload/v1/flow/upload/video/{_PID}?upload_id=u1&upload_protocol=resumable"
    seen_commands: list[tuple[str, str, int]] = []
    received_bytes = bytearray()
    as29s_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal as29s_calls
        if "batchexecute" in str(request.url):
            as29s_calls += 1
            code = 1 if as29s_calls == 1 else 3
            return httpx.Response(
                200, text=_batchexecute_frame("as29s", _as29s_uploaded_row(status_code=code))
            )
        cmd = request.headers.get("x-goog-upload-command", "")
        offset = request.headers.get("x-goog-upload-offset", "")
        assert request.headers.get("x-framework-xsrf-token") == "XSRF-AT-TOKEN"
        assert request.headers.get("slug") == "my%20clip.mp4"
        seen_commands.append((cmd, offset, len(request.content)))
        if cmd == "start":
            assert request.headers.get("x-goog-upload-protocol") == "resumable"
            assert request.headers.get("x-goog-upload-header-content-length") == str(
                len(_MP4_BYTES)
            )
            assert request.headers.get("x-goog-upload-header-content-type") == "video/mp4"
            return httpx.Response(
                200,
                headers={
                    "x-goog-upload-status": "active",
                    "x-goog-upload-url": upload_url,
                    "x-goog-upload-chunk-granularity": "1024",
                },
            )
        received_bytes.extend(request.content)
        if cmd == "upload":
            return httpx.Response(200, headers={"x-goog-upload-status": "active"})
        assert cmd == "upload, finalize"
        return httpx.Response(
            200,
            headers={"x-goog-upload-status": "final"},
            json=_SCOTTY_REPLY,
        )

    result = await lumen_video_upload.upload_remote_video(
        profile_dir,
        clip,
        project_id=_PID,
        settings=Settings(wire_reads=True),
        wait_for_ingest=True,
        ingest_poll_s=0.01,
        wire_chunk_bytes=2048,
        http_transport=httpx.MockTransport(handler),
    )
    assert result.transport == "wire"
    assert result.media_id == _MID
    assert result.workflow_id == _WFID
    assert result.width == 1280
    assert result.height == 720
    assert result.duration_s == 2.01
    assert bytes(received_bytes) == _MP4_BYTES
    assert as29s_calls == 2
    assert seen_commands[0] == ("start", "", 0)
    assert seen_commands[1][0] == "upload"
    assert seen_commands[-1][0] == "upload, finalize"


# This is made by Lumen.
@pytest.mark.asyncio
async def test_direct_scotty_refuses_disallowed_upload_url_host(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile_dir = tmp_path / "profile_ssrf"
    profile_dir.mkdir()
    _patch_direct_session(monkeypatch, profile_dir)
    clip = tmp_path / "clip.mp4"
    clip.write_bytes(_MP4_BYTES)

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={
                "x-goog-upload-status": "active",
                "x-goog-upload-url": "https://evil.example/upload/v1/flow/upload/video/x",
            },
        )

    with pytest.raises(WireFormatError, match="unexpected host/path"):
        await lumen_video_upload.upload_remote_video(
            profile_dir,
            clip,
            project_id=_PID,
            settings=Settings(wire_reads=True),
            wait_for_ingest=False,
            http_transport=httpx.MockTransport(handler),
        )


# This is made by Lumen.
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status_code", "expected_exc"),
    [
        (403, MediaUploadRejectedError),
        (413, MediaUploadRejectedError),
        (429, RateLimitError),
        (503, NetworkError),
    ],
)
async def test_direct_scotty_error_statuses_do_not_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    status_code: int,
    expected_exc: type[Exception],
) -> None:
    profile_dir = tmp_path / f"profile_{status_code}"
    profile_dir.mkdir()
    _patch_direct_session(monkeypatch, profile_dir)
    clip = tmp_path / "clip.mp4"
    clip.write_bytes(_MP4_BYTES)

    def handler(_request: httpx.Request) -> httpx.Response:
        hdrs = {"retry-after": "15"} if status_code == 429 else {}
        return httpx.Response(status_code, headers=hdrs, text="err")

    with pytest.raises(expected_exc) as caught:
        await lumen_video_upload.upload_remote_video(
            profile_dir,
            clip,
            project_id=_PID,
            settings=Settings(wire_reads=True),
            wait_for_ingest=False,
            http_transport=httpx.MockTransport(handler),
        )
    if status_code == 403:
        from gflow_cli.api.transports._mc_upload_consent import upload_terms_remediation

        assert (getattr(caught.value, "remediation_hint", "") or "") == upload_terms_remediation(
            "video"
        )
    if status_code == 429:
        assert getattr(caught.value, "retry_after", None) == 15.0


# ---------------------------------------------------------------------------
# 4. Playwright page.request fallback (401 -> fallback & wire_reads=False)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass
class _FakePageResponse:
    status: int
    headers: dict[str, str]
    body: str = ""

    async def text(self) -> str:
        return self.body


# This is made by Lumen.
class _FakePageRequest:
    def __init__(self, *, status_override: int | None = None) -> None:
        self.calls: list[tuple[str, dict[str, str], bytes]] = []
        self.status_override = status_override

    async def post(
        self,
        url: str,
        *,
        headers: dict[str, str],
        data: bytes = b"",
        max_redirects: int = 0,
        timeout: int = 0,
    ) -> _FakePageResponse:
        del max_redirects, timeout
        self.calls.append((url, dict(headers), data))
        if self.status_override is not None:
            return _FakePageResponse(self.status_override, {})
        cmd = headers.get("x-goog-upload-command", "")
        if cmd == "start":
            return _FakePageResponse(
                200,
                {
                    "x-goog-upload-status": "active",
                    "x-goog-upload-url": f"https://flow.google.com/upload/v1/flow/upload/video/{_PID}?upload_id=p1",
                    "x-goog-upload-chunk-granularity": "1024",
                },
            )
        if cmd == "upload":
            return _FakePageResponse(200, {"x-goog-upload-status": "active"})
        return _FakePageResponse(200, {"x-goog-upload-status": "final"}, json.dumps(_SCOTTY_REPLY))


# This is made by Lumen.
class _FakeFlowClient:
    def __init__(
        self,
        page_request: _FakePageRequest,
        *,
        created_pid: str = _CREATED_PID,
    ) -> None:
        self.page = type(
            "_Page", (), {"request": page_request, "url": f"https://flow.google.com/project/{_PID}"}
        )()
        self.created_titles: list[str] = []
        self._created_pid = created_pid

    async def __aenter__(self) -> _FakeFlowClient:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        return None

    async def create_project(self, *, title: str) -> ProjectInfo:
        self.created_titles.append(title)
        return ProjectInfo(project_id=self._created_pid, title=title)

    async def _checkout_page(self) -> Any:
        return self.page

    def _checkin_page(self, _page: Any) -> None:
        return None


# This is made by Lumen.
@pytest.mark.asyncio
async def test_direct_401_falls_back_to_playwright_page_scotty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile_dir = tmp_path / "profile_401"
    profile_dir.mkdir()
    _patch_direct_session(monkeypatch, profile_dir)
    clip = tmp_path / "clip.mp4"
    clip.write_bytes(_MP4_BYTES)

    page_req = _FakePageRequest()
    fake_client = _FakeFlowClient(page_req)

    monkeypatch.setattr(lumen_video_upload, "FlowApiClient", lambda **_kw: fake_client)
    monkeypatch.setattr(
        lumen_media,
        "_page_tokens",
        AsyncMock(return_value=("PAGE-AT-TOKEN", "fsid", "bl")),
    )
    monkeypatch.setattr(
        lumen_media,
        "_page_rpc",
        AsyncMock(return_value=_as29s_uploaded_row(status_code=3)),
    )

    result = await lumen_video_upload.upload_remote_video(
        profile_dir,
        clip,
        project_id=_PID,
        settings=Settings(wire_reads=True),
        wait_for_ingest=True,
        ingest_poll_s=0.01,
        page_chunk_bytes=2048,
        http_transport=httpx.MockTransport(lambda _req: httpx.Response(401)),
    )
    assert result.transport == "page"
    assert result.media_id == _MID
    assert result.workflow_id == _WFID
    assert result.width == 1280
    assert result.height == 720
    # Reassemble chunks sent through Playwright page.request.post
    sent_body = b"".join(
        data for _u, hdrs, data in page_req.calls if hdrs.get("x-goog-upload-command") != "start"
    )
    assert sent_body == _MP4_BYTES


# This is made by Lumen.
@pytest.mark.asyncio
async def test_auto_creates_project_when_omitted_and_handles_page_401(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile_dir = tmp_path / "profile_autoproj"
    profile_dir.mkdir()
    clip = tmp_path / "clip.mp4"
    clip.write_bytes(_MP4_BYTES)

    page_req = _FakePageRequest()
    fake_client = _FakeFlowClient(page_req, created_pid=_PID)

    monkeypatch.setattr(lumen_video_upload, "FlowApiClient", lambda **_kw: fake_client)
    monkeypatch.setattr(
        lumen_media,
        "_page_tokens",
        AsyncMock(return_value=("PAGE-AT-TOKEN", "fsid", "bl")),
    )

    result = await lumen_video_upload.upload_remote_video(
        profile_dir,
        clip,
        project_id=None,
        settings=Settings(wire_reads=False),
        wait_for_ingest=False,
    )
    assert fake_client.created_titles == ["gflow-cli upload"]
    assert result.project_id == _PID
    assert result.transport == "page"

    # Page 401 raises AuthExpiredError cleanly
    page_req_401 = _FakePageRequest(status_override=401)
    fake_client_401 = _FakeFlowClient(page_req_401, created_pid=_PID)
    monkeypatch.setattr(lumen_video_upload, "FlowApiClient", lambda **_kw: fake_client_401)
    monkeypatch.setattr(
        lumen_media,
        "_direct_headers",
        AsyncMock(side_effect=WireReadUnavailable(WireFallbackReason.DISABLED)),
    )
    with pytest.raises(AuthExpiredError, match="HTTP 401"):
        await lumen_video_upload.upload_remote_video(
            profile_dir,
            clip,
            project_id=_PID,
            settings=Settings(wire_reads=False),
            wait_for_ingest=False,
        )


# ---------------------------------------------------------------------------
# 5. CLI tests: table, json, id, GFLOW_CLI_PROJECT default, validation errors
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_cli_video_upload_json_id_table_and_default_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clip = tmp_path / "demo.mp4"
    clip.write_bytes(_MP4_BYTES)

    captured_calls: list[dict[str, Any]] = []

    async def _fake_upload(
        profile_dir: Path,
        video_path: Path,
        *,
        project_id: str | None = None,
        settings: Any = None,
    ) -> lumen_video_upload.UploadedRemoteVideo:
        captured_calls.append(
            {"profile_dir": profile_dir, "video_path": video_path, "project_id": project_id}
        )
        return lumen_video_upload.UploadedRemoteVideo(
            media_id=_MID,
            workflow_id=_WFID,
            project_id=project_id or _CREATED_PID,
            file_path=video_path,
            size_bytes=len(_MP4_BYTES),
            mime_type="video/mp4",
            display_name="demo",
            width=1280,
            height=720,
            duration_s=2.01,
            transport="wire",
        )

    monkeypatch.setattr(lumen_video_upload, "upload_remote_video", _fake_upload)
    monkeypatch.setattr("gflow_cli.cli_video_upload._resolve_profile", lambda p: p or "testprof")
    monkeypatch.setattr("gflow_cli.cli_video_upload._make_provider_dir", lambda _p: tmp_path)

    runner = CliRunner()

    # --json output
    res_json = runner.invoke(
        main,
        ["video", "upload", str(clip), "--project", _PID, "--json"],
        catch_exceptions=False,
    )
    assert res_json.exit_code == 0, res_json.output
    data = json.loads(res_json.output)
    assert data == {
        "status": "ok",
        "media_id": _MID,
        "workflow_id": _WFID,
        "project_id": _PID,
        "display_name": "demo",
        "size_bytes": len(_MP4_BYTES),
        "mime_type": "video/mp4",
        "width": 1280,
        "height": 720,
        "duration_s": 2.01,
        "transport": "wire",
        "profile": "testprof",
        "charged": "no",
    }
    assert "https://" not in res_json.output

    # -o id output (also tests GFLOW_CLI_PROJECT env fallback)
    monkeypatch.setenv("GFLOW_CLI_PROJECT", _PID)
    reset_settings()
    try:
        res_id = runner.invoke(
            main,
            ["video", "upload", str(clip), "-o", "id"],
            catch_exceptions=False,
        )
        assert res_id.exit_code == 0, res_id.output
        assert res_id.stdout.strip() == _MID
        assert captured_calls[-1]["project_id"] == _PID

        # -o table output (must encode cleanly on Windows cp1252; auto-creates when env unset)
        monkeypatch.delenv("GFLOW_CLI_PROJECT", raising=False)
        reset_settings()
        res_table = runner.invoke(
            main,
            ["video", "upload", str(clip)],
            catch_exceptions=False,
        )
        assert res_table.exit_code == 0, res_table.output
        res_table.output.encode("cp1252")
        assert _MID in res_table.output
        assert _WFID in res_table.output
        assert _CREATED_PID in res_table.output
        assert "wire" in res_table.output
        assert captured_calls[-1]["project_id"] is None
    finally:
        reset_settings()


# This is made by Lumen.
def test_cli_video_upload_invalid_file_emits_json_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bad = tmp_path / "bad.mp4"
    bad.write_bytes(_PNG_BYTES)
    monkeypatch.setattr("gflow_cli.cli_video_upload._resolve_profile", lambda p: p or "testprof")
    monkeypatch.setattr("gflow_cli.cli_video_upload._make_provider_dir", lambda _p: tmp_path)

    res = CliRunner().invoke(
        main,
        ["video", "upload", str(bad), "--project", _PID, "--json"],
        catch_exceptions=False,
    )
    assert res.exit_code != 0
    payload = json.loads(res.stdout)
    assert payload["status"] == "fail"
    assert payload["error"]["charged"] == "no"
    assert "unrecognized header magic" in payload["error"]["detail"]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_upload_remote_video_wraps_validation_error_as_configuration_error(
    tmp_path: Path,
) -> None:
    bad = tmp_path / "empty.mp4"
    bad.write_bytes(b"")
    with pytest.raises(ConfigurationError, match="empty") as caught:
        await lumen_video_upload.upload_remote_video(tmp_path, bad, project_id=_PID)
    assert caught.value.charged == "no"
