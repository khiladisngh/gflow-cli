"""Offline unit tests for Lumen single-session concurrent 2K/4K batch upscaling.

# This is made by Lumen.
"""

from __future__ import annotations

import base64
import io
import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs

import httpx
import pytest
from click.testing import CliRunner
from PIL import Image

from gflow_cli import cli_image_lumen
from gflow_cli.api import flow_wire
from gflow_cli.api.image_upscale import TargetResolution
from gflow_cli.api.transports import lumen_image_upscale
from gflow_cli.cli import main
from gflow_cli.errors import (
    ConfigurationError,
    UpscaleUnavailableError,
    WafRejectionError,
    WireFormatError,
)

if TYPE_CHECKING:
    from pathlib import Path

PID = "849c1a61-cc40-4f00-a3a9-a3069ba39b7c"
U1 = "11111111-1111-4111-8111-111111111111"
U2 = "22222222-2222-4222-8222-222222222222"
U3 = "33333333-3333-4333-8333-333333333333"


def _make_jpeg(width: int, height: int) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (width, height), color=(180, 140, 120)).save(buf, format="JPEG", quality=60)
    return buf.getvalue()


def _sprcad_reply(image_bytes: bytes) -> str:
    b64 = base64.b64encode(image_bytes).decode("ascii")
    inner = json.dumps([["ok"], b64])
    outer = json.dumps([["wrb.fr", "SPrCad", inner, None, None, None, "generic"]])
    return f")]}}'\n\n{len(outer)}\n{outer}\n"


@dataclass
class _FakeContext:
    async def cookies(self) -> list[dict[str, str]]:
        return [{"name": "__Secure-1PSID", "value": "tok", "domain": ".google.com"}]


class _FakePage:
    def __init__(self, url: str = f"https://flow.google.com/project/{PID}") -> None:
        self.url = url
        self.context = _FakeContext()
        self.gotos: list[str] = []

    async def goto(self, url: str, **_kwargs: Any) -> None:
        self.gotos.append(url)
        self.url = url


class _FakeTokens:
    def __init__(self) -> None:
        self.actions: list[str] = []

    async def mint(self, action: str) -> str:
        self.actions.append(action)
        return f"rc-tok-{len(self.actions)}"


class _FakeClient:
    def __init__(self, page: _FakePage) -> None:
        self.transport = type("_T", (), {"_page": page})()


def test_build_sprcad_body_matches_captured_skeleton() -> None:
    body_2k = lumen_image_upscale.build_sprcad_body(
        media_id=U1,
        project_id=PID,
        target_resolution=TargetResolution.RES_2K,
        recaptcha_token="rc-abc",
        at_token="at-xyz",
    )
    qs = parse_qs(body_2k)
    assert qs["at"] == ["at-xyz"]
    outer = json.loads(qs["f.req"][0])
    rpc_id, inner_raw = outer[0][0][0], outer[0][0][1]
    assert rpc_id == "SPrCad"
    inner = json.loads(inner_raw)
    assert inner == [
        U1,
        1,
        [None, 22, None, None, None, PID, None, None, None, None, ["rc-abc", 1]],
    ]

    body_4k = lumen_image_upscale.build_sprcad_body(
        media_id=U2,
        project_id=PID,
        target_resolution=TargetResolution.RES_4K,
        recaptcha_token="rc-4k",
        at_token="at-xyz",
    )
    inner_4k = json.loads(json.loads(parse_qs(body_4k)["f.req"][0])[0][0][1])
    assert inner_4k[0] == U2
    assert inner_4k[1] == 2


def test_build_sprcad_body_rejects_non_uuid() -> None:
    with pytest.raises(ValueError, match="media_id"):
        lumen_image_upscale.build_sprcad_body(
            media_id="not-a-uuid",
            project_id=PID,
            target_resolution=TargetResolution.RES_4K,
            recaptcha_token="rc",
            at_token="at",
        )


def test_decode_sprcad_image_bytes_validates_magic_and_4k_resolution() -> None:
    jpeg_4k = _make_jpeg(2752, 4896)
    raw, ext, w, h = lumen_image_upscale.decode_sprcad_image_bytes(
        _sprcad_reply(jpeg_4k), target_resolution=TargetResolution.RES_4K
    )
    assert raw == jpeg_4k
    assert ext == ".jpg"
    assert (w, h) == (2752, 4896)

    # Rejects 1K image when 4K was requested
    jpeg_1k = _make_jpeg(768, 1376)
    with pytest.raises(WireFormatError, match="expected long edge >= 2400px"):
        lumen_image_upscale.decode_sprcad_image_bytes(
            _sprcad_reply(jpeg_1k), target_resolution=TargetResolution.RES_4K
        )

    # Rejects non-image payload
    with pytest.raises(WireFormatError, match="unsupported magic bytes"):
        lumen_image_upscale.decode_sprcad_image_bytes(
            _sprcad_reply(b"not-an-image-at-all"), target_resolution=TargetResolution.RES_2K
        )


@pytest.mark.asyncio
async def test_upsample_images_batch_skips_valid_cached_and_runs_concurrent_direct(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    jpeg_4k = _make_jpeg(2752, 4896)
    out_dir = tmp_path / "4k"
    cached_path = out_dir / "images" / "2026-12-01" / f"{U1}_4k.jpg"
    cached_path.parent.mkdir(parents=True, exist_ok=True)
    cached_path.write_bytes(jpeg_4k)

    # Put a stale 1K file for U2 — must NOT be treated as valid 4K cache
    stale_1k = out_dir / "images" / "2026-12-01" / f"{U2}_4k.jpg"
    stale_1k.write_bytes(_make_jpeg(768, 1376))

    seen_ids: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params.get("rpcids") == "SPrCad"
        assert request.url.params.get("source-path") == f"/project/{PID}"
        qs = parse_qs(request.content.decode("utf-8"))
        inner = json.loads(json.loads(qs["f.req"][0])[0][0][1])
        seen_ids.append(inner[0])
        assert inner[1] == 2
        return httpx.Response(200, text=_sprcad_reply(jpeg_4k))

    page = _FakePage()
    tokens = _FakeTokens()
    monkeypatch.setattr(
        lumen_image_upscale,
        "_mint_handles",
        lambda _c, _p: (page, tokens, lumen_image_upscale.asyncio.Lock()),
    )

    async def fake_shell(_hc: Any, _page: Any, _pdir: Any) -> flow_wire.Tokens:
        return flow_wire.Tokens(at="at-tok", fsid="sid-1", bl="boq_test")

    monkeypatch.setattr(lumen_image_upscale, "_shell", fake_shell)

    res = await lumen_image_upscale.upsample_images_batch(
        tmp_path / "profile",
        media_ids=[U1, U2, U3],
        project_id=PID,
        target_resolution=TargetResolution.RES_4K,
        scale_label="4k",
        out_dir=out_dir,
        concurrency=3,
        jitter_range=(0.0, 0.0),
        active_client=_FakeClient(page),  # type: ignore[arg-type]
        http_transport=httpx.MockTransport(handler),
    )

    assert res.requested == 3
    assert res.succeeded == 3
    assert res.failed == 0
    assert res.items[0].transport == "cached"
    assert res.items[0].path == cached_path
    assert set(seen_ids) == {U2, U3}
    assert res.items[1].transport == "direct_http"
    assert res.items[2].transport == "direct_http"
    assert res.items[1].path is not None and res.items[1].path.is_file()
    assert res.items[2].path is not None and res.items[2].path.is_file()
    assert res.items[2].width == 2752 and res.items[2].height == 4896


@pytest.mark.asyncio
async def test_upsample_images_batch_falls_back_to_same_browser_ui_on_wire_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    jpeg_4k = _make_jpeg(2752, 4896)
    http_calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        return httpx.Response(200, text=")]}'\n\n[]\n")

    ui_calls: list[str] = []

    async def fake_ui(
        _page: Any, *, project_id: str, media_id: str, target_resolution: TargetResolution
    ) -> bytes:
        assert project_id == PID
        assert target_resolution is TargetResolution.RES_4K
        ui_calls.append(media_id)
        return jpeg_4k

    page = _FakePage()
    tokens = _FakeTokens()
    monkeypatch.setattr(
        lumen_image_upscale,
        "_mint_handles",
        lambda _c, _p: (page, tokens, lumen_image_upscale.asyncio.Lock()),
    )

    async def fake_shell(_hc: Any, _page: Any, _pdir: Any) -> flow_wire.Tokens:
        return flow_wire.Tokens(at="at-tok", fsid="sid-1", bl="boq_test")

    monkeypatch.setattr(lumen_image_upscale, "_shell", fake_shell)
    monkeypatch.setattr(lumen_image_upscale, "upscale_image_migrated", fake_ui)

    res = await lumen_image_upscale.upsample_images_batch(
        tmp_path / "profile",
        media_ids=[U1, U2],
        project_id=PID,
        target_resolution=TargetResolution.RES_4K,
        scale_label="4k",
        out_dir=tmp_path / "4k",
        concurrency=2,
        jitter_range=(0.0, 0.0),
        active_client=_FakeClient(page),  # type: ignore[arg-type]
        http_transport=httpx.MockTransport(handler),
    )

    # Probe item 0 failed direct SPrCad once, succeeded via UI, and flipped item 1 directly to UI.
    assert http_calls == 1
    assert ui_calls == [U1, U2]
    assert res.succeeded == 2
    assert res.items[0].transport == "ui_fallback"
    assert res.items[1].transport == "ui_automation"


@pytest.mark.asyncio
async def test_upsample_images_batch_raises_upscale_unavailable_on_403(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, text="Forbidden")

    page = _FakePage()
    tokens = _FakeTokens()
    monkeypatch.setattr(
        lumen_image_upscale,
        "_mint_handles",
        lambda _c, _p: (page, tokens, lumen_image_upscale.asyncio.Lock()),
    )

    async def fake_shell(_hc: Any, _page: Any, _pdir: Any) -> flow_wire.Tokens:
        return flow_wire.Tokens(at="at-tok", fsid="sid-1", bl="boq_test")

    monkeypatch.setattr(lumen_image_upscale, "_shell", fake_shell)

    with pytest.raises(UpscaleUnavailableError):
        await lumen_image_upscale.upsample_images_batch(
            tmp_path / "profile",
            media_ids=[U1],
            project_id=PID,
            target_resolution=TargetResolution.RES_4K,
            scale_label="4k",
            out_dir=tmp_path / "4k",
            active_client=_FakeClient(page),  # type: ignore[arg-type]
            http_transport=httpx.MockTransport(handler),
        )


@pytest.mark.asyncio
async def test_upsample_images_batch_validates_inputs(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError, match="At least one MEDIA_ID"):
        await lumen_image_upscale.upsample_images_batch(
            tmp_path,
            media_ids=[],
            project_id=PID,
            target_resolution=TargetResolution.RES_4K,
            scale_label="4k",
            out_dir=tmp_path,
        )


def test_cli_image_upscale_batch_ids_file_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ids_file = tmp_path / "ids.json"
    ids_file.write_text(json.dumps([U1, U2]), encoding="utf-8")
    out_dir = tmp_path / "4k"
    captured: dict[str, Any] = {}

    async def fake_batch(
        _profile_dir: Path, **kwargs: Any
    ) -> lumen_image_upscale.UpscaleBatchResult:
        captured.update(kwargs)
        return lumen_image_upscale.UpscaleBatchResult(
            project_id=PID,
            scale="4k",
            requested=2,
            succeeded=2,
            failed=0,
            items=(
                lumen_image_upscale.UpscaleBatchItem(
                    media_id=U1,
                    ok=True,
                    path=out_dir / f"{U1}_4k.jpg",
                    size_bytes=123456,
                    width=2752,
                    height=4896,
                    transport="direct_http",
                    elapsed_s=3.2,
                ),
                lumen_image_upscale.UpscaleBatchItem(
                    media_id=U2,
                    ok=True,
                    path=out_dir / f"{U2}_4k.jpg",
                    size_bytes=123456,
                    width=2752,
                    height=4896,
                    transport="direct_http",
                    elapsed_s=3.4,
                ),
            ),
        )

    monkeypatch.setattr(cli_image_lumen, "_resolve_profile", lambda _p: "default")
    monkeypatch.setattr(cli_image_lumen, "_make_provider_dir", lambda _p: tmp_path / "profile")
    monkeypatch.setattr(lumen_image_upscale, "upsample_images_batch", fake_batch)
    result = CliRunner().invoke(
        main,
        [
            "image",
            "upscale-batch",
            "--ids-file",
            str(ids_file),
            "--scale",
            "4k",
            "--project",
            PID,
            "--out",
            str(out_dir),
            "--concurrency",
            "4",
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert data["status"] == "ok"
    assert data["succeeded"] == 2
    assert data["charged"] == "no"
    assert captured["media_ids"] == (U1, U2)
    assert captured["concurrency"] == 4
    assert captured["jitter_range"] == (5.0, 10.0)
    assert captured["target_resolution"] is TargetResolution.RES_4K


@pytest.mark.asyncio
async def test_upsample_images_batch_halts_immediately_on_waf_with_zero_ui_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """WafRejectionError on SPrCad must abort instantly with zero UI retry."""
    http_calls = 0

    def waf_reply() -> str:
        err_info = [
            "type.googleapis.com/google.rpc.ErrorInfo",
            ["PUBLIC_ERROR_UNUSUAL_ACTIVITY"],
        ]
        err_frame = json.dumps(
            [
                [
                    "wrb.fr",
                    "SPrCad",
                    None,
                    None,
                    None,
                    [7, None, [err_info]],
                    "generic",
                ]
            ]
        )
        return f")]}}'\n\n{len(err_frame)}\n{err_frame}\n"

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        return httpx.Response(200, text=waf_reply())

    ui_calls: list[str] = []

    async def fake_ui(*_a: Any, media_id: str, **_k: Any) -> bytes:
        ui_calls.append(media_id)
        return _make_jpeg(2752, 4896)

    page = _FakePage()
    tokens = _FakeTokens()
    monkeypatch.setattr(
        lumen_image_upscale,
        "_mint_handles",
        lambda _c, _p: (page, tokens, lumen_image_upscale.asyncio.Lock()),
    )

    async def fake_shell(_hc: Any, _page: Any, _pdir: Any) -> flow_wire.Tokens:
        return flow_wire.Tokens(at="at-tok", fsid="sid-1", bl="boq_test")

    monkeypatch.setattr(lumen_image_upscale, "_shell", fake_shell)
    monkeypatch.setattr(lumen_image_upscale, "upscale_image_migrated", fake_ui)

    with pytest.raises(WafRejectionError):
        await lumen_image_upscale.upsample_images_batch(
            tmp_path / "profile",
            media_ids=[U1, U2, U3],
            project_id=PID,
            target_resolution=TargetResolution.RES_4K,
            scale_label="4k",
            out_dir=tmp_path / "4k",
            concurrency=1,
            jitter_range=(0.0, 0.0),
            active_client=_FakeClient(page),  # type: ignore[arg-type]
            http_transport=httpx.MockTransport(handler),
        )

    assert http_calls == 1
    assert ui_calls == []


@pytest.mark.asyncio
async def test_upsample_images_batch_raises_waf_on_403_unusual_activity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, text="PUBLIC_ERROR_UNUSUAL_ACTIVITY")

    page = _FakePage()
    tokens = _FakeTokens()
    monkeypatch.setattr(
        lumen_image_upscale,
        "_mint_handles",
        lambda _c, _p: (page, tokens, lumen_image_upscale.asyncio.Lock()),
    )

    async def fake_shell(_hc: Any, _page: Any, _pdir: Any) -> flow_wire.Tokens:
        return flow_wire.Tokens(at="at-tok", fsid="sid-1", bl="boq_test")

    monkeypatch.setattr(lumen_image_upscale, "_shell", fake_shell)

    with pytest.raises(WafRejectionError):
        await lumen_image_upscale.upsample_images_batch(
            tmp_path / "profile",
            media_ids=[U1, U2],
            project_id=PID,
            target_resolution=TargetResolution.RES_4K,
            scale_label="4k",
            out_dir=tmp_path / "4k",
            concurrency=1,
            jitter_range=(0.0, 0.0),
            active_client=_FakeClient(page),  # type: ignore[arg-type]
            http_transport=httpx.MockTransport(handler),
        )


@pytest.mark.asyncio
async def test_upsample_images_batch_applies_between_item_jitter_in_sequential_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    jpeg_4k = _make_jpeg(2752, 4896)
    sleeps: list[float] = []

    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    monkeypatch.setattr(lumen_image_upscale.asyncio, "sleep", fake_sleep)

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=_sprcad_reply(jpeg_4k))

    page = _FakePage()
    tokens = _FakeTokens()
    monkeypatch.setattr(
        lumen_image_upscale,
        "_mint_handles",
        lambda _c, _p: (page, tokens, lumen_image_upscale.asyncio.Lock()),
    )

    async def fake_shell(_hc: Any, _page: Any, _pdir: Any) -> flow_wire.Tokens:
        return flow_wire.Tokens(at="at-tok", fsid="sid-1", bl="boq_test")

    monkeypatch.setattr(lumen_image_upscale, "_shell", fake_shell)

    res = await lumen_image_upscale.upsample_images_batch(
        tmp_path / "profile",
        media_ids=[U1, U2, U3],
        project_id=PID,
        target_resolution=TargetResolution.RES_4K,
        scale_label="4k",
        out_dir=tmp_path / "4k",
        concurrency=1,
        jitter_range=(6.0, 9.0),
        active_client=_FakeClient(page),  # type: ignore[arg-type]
        http_transport=httpx.MockTransport(handler),
    )

    assert res.succeeded == 3
    assert len(sleeps) == 2
    assert all(6.0 <= s <= 9.0 for s in sleeps)
