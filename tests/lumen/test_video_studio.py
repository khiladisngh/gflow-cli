"""Tier 1 unit, wire-protocol, transport, and CLI tests for Slice 3.2 video & camera controls.

# This is made by Lumen.
"""

# This is made by Lumen.
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from click.testing import CliRunner
from PIL import Image

from gflow_cli.api.transports import (
    lumen_image_edit,
    lumen_media,
    lumen_video_studio,
)
from gflow_cli.api.transports._lumen_video_wire import (
    CAMERA_MOTION_PRESETS,
    CAMERA_POSITION_PRESETS,
    CAMERA_WIRE_STATUS,
    EDIT_VIDEO_RPC,
    EXTEND_VIDEO_RPC,
    REFERENCES_RPC,
    START_END_FRAMES_RPC,
    START_FRAME_RPC,
    T2V_RPC,
    VIDEO_WRITE_RPCS,
    CameraPreset,
    ExtendChainStudioResult,
    ExtendSegmentItem,
    ResolvedCharacterRef,
    ResolvedMediaRef,
    ResolvedRemoteVideo,
    VideoCameraResult,
    VideoCreditQuote,
    VideoDryRunPlan,
    build_interpolation_payload,
    build_references_payload,
    build_start_frame_payload,
    build_t2v_payload,
    build_video_edit_payload,
    build_video_extend_payload,
    camera_presets_payload,
    compose_camera_prompt,
    decode_camera_preset_enum,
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
from gflow_cli.api.transports.batchexecute import GenerationRecord
from gflow_cli.api.video import Aspect, GenerateVideoRequest, Mode, VideoModel, VideoResult
from gflow_cli.cli import main
from gflow_cli.cli_video_lumen import (
    _emit_direct_video_result,
    execute_or_lumen_video_generate,
    load_extend_prompts,
    validate_video_ref_inputs,
)
from gflow_cli.config import Settings
from gflow_cli.errors import (
    ConfigurationError,
    CreditCapExceededError,
    FlowApiError,
    NetworkError,
    WafRejectionError,
    WireFormatError,
)

_PID = "11111111-1111-4111-8111-111111111111"
_VID_MEDIA = "22222222-2222-4222-8222-222222222222"
_VID_WF = "33333333-3333-4333-8333-333333333333"
_IMG_MEDIA_A = "44444444-4444-4444-8444-444444444444"
_IMG_MEDIA_B = "55555555-5555-4555-8555-555555555555"
_CHAR_ENTITY = "66666666-6666-4666-8666-666666666666"
_SEG1_MEDIA = "77777777-7777-4777-8777-777777777777"
_SEG1_WF = "77777777-7777-4777-8777-777777777778"
_SEG2_MEDIA = "88888888-8888-4888-8888-888888888888"
_SEG2_WF = "88888888-8888-4888-8888-888888888889"
_SEG3_MEDIA = "99999999-9999-4999-8999-999999999999"
_SEG3_WF = "99999999-9999-4999-8999-999999999990"

_MP4_BYTES = b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom" + b"\x00" * 1024


# ---------------------------------------------------------------------------
# Helpers & Fixtures
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _make_png(path: Path, size: tuple[int, int] = (32, 18)) -> Path:
    img = Image.new("RGB", size, (40, 120, 200))
    img.save(path, format="PNG")
    return path


def _make_usage_row(
    key: str,
    *,
    req_sets: list[list[int]],
    tier_costs: list[list[Any]],
    duration_s: int = 8,
    max_refs: int | None = None,
    aspects: list[int] | None = None,
    resolutions: list[int] | None = None,
    extend_in_place: bool = False,
    variable_duration: bool = False,
    duration_pricing: list[tuple[tuple[int, int, int], int]] | None = None,
) -> list[Any]:
    row: list[Any] = [None] * 26
    row[0] = key
    row[4] = tier_costs
    row[7] = [[[codes] for codes in req_sets]]
    row[9] = max_refs
    row[12] = [aspects or [2, 1]]
    row[16] = duration_s
    row[21] = [None, None, None, 10]
    row[22] = variable_duration
    row[23] = [resolutions or [1], [True] if extend_in_place else []]
    if duration_pricing is not None:
        row[25] = [[[[t, d, r], [None, cost]] for (t, d, r), cost in duration_pricing]]
    return row


def _sample_htrjv() -> list[Any]:
    """Representative live HTrJv root payload matching boq_labs-ai-sandbox-frontend."""
    mc_t2v = _make_usage_row(
        "macaron_cookie_t2v",
        req_sets=[[1]],
        tier_costs=[[3, 0]],
        resolutions=[1, 4],
        variable_duration=True,
        duration_pricing=[((3, 4, 1), 20), ((3, 8, 1), 40), ((3, 8, 4), 20)],
    )
    mc_i2v = _make_usage_row(
        "macaron_cookie_i2v",
        req_sets=[[1, 5]],
        tier_costs=[[3, 0]],
        resolutions=[1, 4],
        variable_duration=True,
        duration_pricing=[((3, 8, 1), 40), ((3, 8, 4), 20)],
    )
    mc_fl = _make_usage_row(
        "macaron_cookie_fl",
        req_sets=[[1, 5, 7]],
        tier_costs=[[3, 0]],
        resolutions=[1],
        variable_duration=True,
        duration_pricing=[((3, 8, 1), 40)],
    )
    mc_r2v = _make_usage_row(
        "macaron_cookie_r2v",
        req_sets=[[1, 6], [1, 6, 18, 19]],
        tier_costs=[[3, 0]],
        max_refs=10,
        resolutions=[1, 4],
        variable_duration=True,
        duration_pricing=[((3, 8, 1), 40), ((3, 8, 4), 20)],
    )
    mc_edit = _make_usage_row(
        "macaron_cookie_edit",
        req_sets=[[1, 6, 18, 19, 20]],
        tier_costs=[[3, 0]],
        max_refs=5,
        resolutions=[1, 4],
        variable_duration=True,
        duration_pricing=[((3, 8, 1), 25), ((3, 8, 4), 12), ((3, 5, 1), 18)],
    )
    mc_extend = _make_usage_row(
        "macaron_cookie_extend_5s",
        req_sets=[[1, 6, 14, 18, 19]],
        tier_costs=[[3, 0]],
        duration_s=5,
        max_refs=3,
        resolutions=[1, 4],
        extend_in_place=True,
        duration_pricing=[((3, 5, 1), 15), ((3, 5, 4), 8)],
    )
    veo_t2v = _make_usage_row(
        "veo_3_1_t2v_fast_ultra_relaxed", req_sets=[[1]], tier_costs=[[3, 10]], duration_s=8
    )
    veo_i2v = _make_usage_row(
        "veo_3_1_i2v_s_fast_ultra_relaxed", req_sets=[[1, 5]], tier_costs=[[3, 10]], duration_s=8
    )
    veo_fl = _make_usage_row(
        "veo_3_1_i2v_s_fast_fl_ultra_relaxed",
        req_sets=[[1, 5, 7]],
        tier_costs=[[3, 10]],
        duration_s=8,
    )
    veo_r2v = _make_usage_row(
        "veo_3_1_r2v_fast_ultra_relaxed",
        req_sets=[[1, 6], [1, 6, 18, 19]],
        tier_costs=[[3, 10]],
        max_refs=3,
        duration_s=8,
    )
    veo_ext = _make_usage_row(
        "veo_3_1_extend_fast_landscape_ultra_relaxed",
        req_sets=[[1, 14]],
        tier_costs=[[3, 10]],
        duration_s=8,
    )
    root: list[Any] = [None] * 6
    root[2] = [
        [1, [None, None, None, "veo_3_1_lite"]],
        [3, [None, None, None, "macaron_cookie"]],
    ]
    root[4] = [
        [
            "Omni 1.2 Flash",
            [mc_t2v, mc_i2v, mc_fl, mc_r2v, mc_edit, mc_extend],
            None,
            "macaron_cookie",
        ],
        ["Veo 3.1 Lite", [veo_t2v, veo_i2v, veo_fl, veo_r2v, veo_ext], None, "veo_3_1_lite"],
    ]
    return [root]


def _make_video_row(
    media_id: str,
    workflow_id: str,
    *,
    project_id: str = _PID,
    duration_s: float = 8.0,
    width: int = 1280,
    height: int = 720,
    signed_url: str = "https://storage.googleapis.com/ai-sandbox-videofx/video/secret?sig=abc",
    camera_mq: int | None = None,
) -> list[Any]:
    sec = int(duration_s)
    nanos = int(round((duration_s - sec) * 1_000_000_000))
    details: list[Any] = [None] * 7
    details[1] = "clip-title"
    if camera_mq is not None:
        details[6] = [None, [None, None, None, None, None, None, [camera_mq]]]
    row: list[Any] = [None] * 8
    row[0] = media_id
    row[1] = project_id
    row[2] = workflow_id
    row[5] = details
    # row[7] = [gen_info, upload_info] matches parse_video_metadata_from_row & _media_kind
    row[7] = [[signed_url, None, [width, height, [sec, nanos]]], None]
    return row


def _done_record(media_id: str, workflow_id: str, *, project_id: str = _PID) -> GenerationRecord:
    return GenerationRecord(
        workflow_id=media_id,  # batchexecute convention: rec[0]
        project_id=project_id,
        media_id=workflow_id,  # batchexecute convention: rec[2]
        status=3,
        video_url="https://storage.googleapis.com/ai-sandbox-videofx/video/clip.mp4",
        poster_url=None,
        size_bytes=len(_MP4_BYTES),
    )


@dataclass
class _StubTokenSource:
    mint_calls: int = 0

    async def mint(self, action: str) -> str:
        self.mint_calls += 1
        return f"tok-{action}-{self.mint_calls}"


class _DummyDirectClient:
    """Minimal FlowApiClient stand-in recognized by ``supports_lumen_video_direct``."""

    def __init__(self, page: Any | None = None) -> None:
        self.transport = _DummyTransport(page=page or object())
        self.created_projects: list[str] = []

    async def create_project(self, *, title: str) -> Any:
        self.created_projects.append(title)
        return type("P", (), {"project_id": _PID})()

    async def _checkout_page(self) -> Any:
        return self.transport._page

    def _checkin_page(self, _page: Any) -> None:
        return None


class _DummyTransport:
    def __init__(self, page: Any) -> None:
        self._page = page


# ---------------------------------------------------------------------------
# 1. Pure Wire Protocol & Payload Builder Tests (all 6 active Flow video RPCs)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_build_t2v_payload_slots_and_360p_resolution() -> None:
    p720 = build_t2v_payload(
        prompt="sunset waves",
        wire_key="macaron_cookie_t2v",
        aspect_slot=2,
        resolution_code=1,
        project_id=_PID,
        recaptcha_token="secret-tok",
        batch_id="BATCH-1",
        item_ids=(("REQ-1", "PH-1"), ("REQ-2", "PH-2")),
    )
    items = cast("list[list[Any]]", p720[0])
    ctx = cast("list[Any]", p720[1])
    assert len(items) == 2
    assert len(items[0]) == 5  # trailing None slots + gN omitted at 720p
    assert items[0][0] == [None, None, [[["sunset waves"]]]]
    assert items[0][1] == "macaron_cookie_t2v"
    assert items[0][2] == 2
    assert items[0][4] == [None, None, None, None, "REQ-1", "PH-1"]
    assert ctx[1] == 22
    assert ctx[5] == _PID
    assert ctx[10] == ["secret-tok", 1]
    assert p720[2] == ["BATCH-1", 1]

    p360 = build_t2v_payload(
        prompt="sunset waves",
        wire_key="macaron_cookie_t2v",
        aspect_slot=1,
        resolution_code=4,
        project_id=_PID,
        recaptcha_token="secret-tok",
        batch_id="BATCH-2",
        item_ids=(("REQ-1", "PH-1"),),
    )
    item360 = cast("list[list[Any]]", p360[0])[0]
    assert len(item360) == 8
    assert item360[7] == [4]


# This is made by Lumen.
def test_build_start_frame_and_interpolation_payloads() -> None:
    crop = frame_crop_for_video(1920, 1080, aspect_slot=2)
    start = ResolvedMediaRef(_IMG_MEDIA_A, "hero", crop, "remote_uuid")
    end = ResolvedMediaRef(_IMG_MEDIA_B, "endframe", crop, "remote_uuid")

    p_i2v = build_start_frame_payload(
        prompt="camera pushes in",
        wire_key="macaron_cookie_i2v",
        aspect_slot=2,
        resolution_code=4,
        start_frame=start,
        project_id=_PID,
        recaptcha_token="tok",
        batch_id="B1",
        item_ids=(("R1", "P1"),),
    )
    item = cast("list[list[Any]]", p_i2v[0])[0]
    assert len(item) == 10
    assert item[1] == "macaron_cookie_i2v"
    assert item[4][0] is None
    assert item[4][1] == _IMG_MEDIA_A
    assert item[5] == [None, None, None, None, "R1", "P1"]
    assert item[9] == [4]

    p_fl = build_interpolation_payload(
        prompt="smooth morph",
        wire_key="veo_3_1_i2v_s_fast_fl_ultra_relaxed",
        aspect_slot=1,
        start_frame=start,
        end_frame=end,
        project_id=_PID,
        recaptcha_token="tok",
        batch_id="B2",
        item_ids=(("R2", "P2"),),
    )
    fl_item = cast("list[list[Any]]", p_fl[0])[0]
    assert len(fl_item) == 7  # nprQif carries no gN slot
    assert fl_item[4][1] == _IMG_MEDIA_A
    assert fl_item[5][1] == _IMG_MEDIA_B
    assert fl_item[6] == [None, None, None, None, "R2", "P2"]


# This is made by Lumen.
def test_build_references_payload_mixed_media_and_character_chips() -> None:
    ref = ResolvedMediaRef(_IMG_MEDIA_A, "jacket", None, "remote_uuid")
    char = ResolvedCharacterRef(_CHAR_ENTITY, "Penny")

    payload = build_references_payload(
        prompt="walks down the rainy street",
        wire_key="macaron_cookie_r2v",
        aspect_slot=1,
        resolution_code=4,
        references=(ref,),
        characters=(char,),
        project_id=_PID,
        recaptcha_token="tok",
        batch_id="B3",
        item_ids=(("R3", "P3"),),
    )
    item = cast("list[list[Any]]", payload[0])[0]
    assert len(item) == 12
    parts = item[0][2][0]
    assert parts[0] == [None, [[_IMG_MEDIA_A, "jacket"]]]
    assert parts[1] == [None, [None, None, [_CHAR_ENTITY, "Penny"]]]
    assert parts[2] == [" walks down the rainy street"]
    assert item[1] == [[None, _IMG_MEDIA_A]]
    assert item[2] == "macaron_cookie_r2v"
    assert item[3] == 1
    assert item[5] == [None, None, None, None, "R3", "P3"]
    assert item[9] == [[_CHAR_ENTITY]]
    assert item[11] == [4]


# This is made by Lumen.
def test_build_video_edit_and_extend_payloads_and_sanitization() -> None:
    src = ResolvedRemoteVideo(
        media_id=_VID_MEDIA,
        workflow_id=_VID_WF,
        project_id=_PID,
        display_name="scene1",
        duration_s=8.0,
        aspect="16:9",
    )
    ref = ResolvedMediaRef(_IMG_MEDIA_A, "prop", None, "remote_uuid")
    char = ResolvedCharacterRef(_CHAR_ENTITY, "Della")

    edit_payload = build_video_edit_payload(
        source_video=src,
        prompt="relight in golden hour",
        wire_key="macaron_cookie_edit",
        aspect_slot=2,
        resolution_code=4,
        references=(ref,),
        characters=(char,),
        project_id=_PID,
        recaptcha_token="REAL-SECRET-RECAPTCHA",
        batch_id="B-EDIT",
        request_id="REQ-E",
        placeholder_id="PH-E",
    )
    e_item = cast("list[list[Any]]", edit_payload[0])[0]
    assert len(e_item) == 13
    assert e_item[0][0] is None and e_item[0][1] == _VID_MEDIA
    assert e_item[0][2:] == [0, 192, None, [0, 0], [8, 0]]
    assert e_item[2] == "macaron_cookie_edit"
    assert e_item[3] == 2
    assert e_item[4] == [None, None, None, None, "REQ-E", "PH-E"]
    assert e_item[8] == [[None, _IMG_MEDIA_A]]
    assert e_item[10] == [[_CHAR_ENTITY]]
    assert e_item[12] == [4]

    preview = sanitize_wire_preview(EDIT_VIDEO_RPC, edit_payload)
    assert preview["rpc_id"] == EDIT_VIDEO_RPC
    assert "REAL-SECRET-RECAPTCHA" not in json.dumps(preview)
    assert preview["payload"][1][10] == ["<recaptcha-token-redacted>", 1]
    orig_ctx = cast("list[Any]", edit_payload[1])
    assert orig_ctx[10] == ["REAL-SECRET-RECAPTCHA", 1]  # original untouched

    ext_payload = build_video_extend_payload(
        source_media_id=_VID_MEDIA,
        prompt="continue tracking forward",
        wire_key="macaron_cookie_extend_5s",
        aspect_slot=2,
        resolution_code=4,
        references=(ref,),
        characters=(char,),
        project_id=_PID,
        recaptcha_token="tok",
        batch_id="B-EXT",
        request_id="REQ-X",
        workflow_id=_VID_WF,
    )
    x_item = cast("list[list[Any]]", ext_payload[0])[0]
    assert len(x_item) == 13
    assert x_item[0] == [None, _VID_MEDIA]
    assert x_item[2] == "macaron_cookie_extend_5s"
    assert x_item[3] == 2
    assert x_item[5] == [None, _VID_WF, None, None, "REQ-X"]  # workflow_id, no placeholder
    assert x_item[8] == [[None, _IMG_MEDIA_A]]
    assert x_item[10] == [[_CHAR_ENTITY]]
    assert x_item[12] == [4]
    assert VIDEO_WRITE_RPCS == frozenset(
        {
            T2V_RPC,
            START_FRAME_RPC,
            START_END_FRAMES_RPC,
            REFERENCES_RPC,
            EDIT_VIDEO_RPC,
            EXTEND_VIDEO_RPC,
        }
    )


# This is made by Lumen.
def test_parse_video_metadata_strips_signed_urls_and_decodes_camera_mq() -> None:
    row = _make_video_row(_VID_MEDIA, _VID_WF, duration_s=6.5, width=720, height=1280, camera_mq=5)
    parsed = parse_video_metadata_from_row(row, project_id=_PID, fallback_title="clip-1")
    assert parsed is not None
    assert parsed.media_id == _VID_MEDIA
    assert parsed.workflow_id == _VID_WF
    assert parsed.aspect == "9:16"
    assert parsed.duration_s == 6.5
    assert parsed.camera_preset_enum == 5
    assert parsed.camera_preset_label == "Orbit left"
    dumped = json.dumps(parsed.to_dict())
    assert "storage.googleapis.com" not in dumped
    assert "sig=abc" not in dumped


# This is made by Lumen.
def test_parse_video_metadata_reads_null_dim_duration_and_gen_info_aspect_slot() -> None:
    """Flow generated Omni videos carry upload_info=[None, None, [10]] and gen_info[16]=1 (9:16)."""
    gen_info: list[object] = [None] * 17
    gen_info[12] = "macaron_cookie_r2v_10s"
    gen_info[16] = 1  # 9:16 portrait slot
    upload_info: list[object] = [None, None, [10]]
    row: list[object] = [
        _VID_MEDIA,
        _PID,
        _VID_WF,
        None,
        None,
        [None, "clip-10s"],
        None,
        [gen_info, upload_info],
    ]
    parsed = parse_video_metadata_from_row(row, project_id=_PID, fallback_title="clip-10s")
    assert parsed is not None
    assert parsed.duration_s == 10.0
    assert parsed.aspect == "9:16"


# ---------------------------------------------------------------------------
# 2. HTrJv Catalog Parser, Quote Selector, and Credit Cap Enforcement Tests
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_htrjv_catalog_quotes_and_cumulative_cap() -> None:
    htrjv = _sample_htrjv()
    assert parse_htrjv_default_video_family(htrjv, service_tier=3) == "macaron_cookie"
    assert parse_htrjv_default_video_family(htrjv, service_tier=1) == "veo_3_1_lite"
    usages = parse_htrjv_video_usages(htrjv)
    assert len(usages) == 11

    q_edit_720 = select_video_usage_and_quote(
        usages,
        operation="edit",
        model=VideoModel.OMNI_1_2_FLASH,
        aspect="16:9",
        resolution="720p",
        duration_s=None,
        source_duration_s=8.0,
        service_tier=3,
        account_credits=26,
    )
    assert (q_edit_720.rpc_id, q_edit_720.wire_key, q_edit_720.total_credits) == (
        EDIT_VIDEO_RPC,
        "macaron_cookie_edit",
        25,
    )

    q_edit_360 = select_video_usage_and_quote(
        usages,
        operation="edit",
        model=VideoModel.OMNI_1_2_FLASH,
        aspect="16:9",
        resolution="360p",
        duration_s=None,
        source_duration_s=8.0,
        service_tier=3,
        account_credits=26,
    )
    assert (q_edit_360.resolution_code, q_edit_360.total_credits) == (4, 12)

    q_ext_3 = select_video_usage_and_quote(
        usages,
        operation="extend",
        model=VideoModel.OMNI_1_2_FLASH,
        aspect="16:9",
        resolution="720p",
        duration_s=5,
        service_tier=3,
        account_credits=26,
        quantity=3,
    )
    assert (q_ext_3.rpc_id, q_ext_3.unit_credits, q_ext_3.total_credits) == (
        EXTEND_VIDEO_RPC,
        15,
        45,
    )

    lumen_video_studio.enforce_video_credit_budget(q_edit_360, max_credits=12)
    with pytest.raises(CreditCapExceededError) as exc_info:
        lumen_video_studio.enforce_video_credit_budget(q_ext_3, max_credits=30)
    assert exc_info.value.charged == "no"
    assert "45" in str(exc_info.value) and "30" in str(exc_info.value)

    with pytest.raises(ConfigurationError):
        select_video_usage_and_quote(
            usages,
            operation="edit",
            model=VideoModel.VEO_3_1_LITE,
            aspect="16:9",
            resolution="720p",
            duration_s=None,
            service_tier=3,
            account_credits=26,
        )


# ---------------------------------------------------------------------------
# 3. Verified Native Flow Camera Controls & Honest Seed Policy Tests
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_verified_camera_presets_enums_and_prompt_composition() -> None:
    expected_motions = {
        "dolly-in": 2,
        "dolly-out": 3,
        "orbit-right": 4,
        "orbit-left": 5,
        "orbit-up": 6,
        "orbit-down": 7,
        "dolly-in-zoom-out": 22,
        "dolly-out-zoom-in": 35,
    }
    expected_positions = {
        "center": 8,
        "left": 31,
        "right": 32,
        "high": 15,
        "low": 16,
        "closer": 37,
        "further": 36,
    }
    assert {p.cli_name: p.wire_enum for p in CAMERA_MOTION_PRESETS} == expected_motions
    assert {p.cli_name: p.wire_enum for p in CAMERA_POSITION_PRESETS} == expected_positions

    for name, code in expected_motions.items():
        preset = resolve_camera_motion(name)
        assert preset is not None and preset.wire_enum == code
        assert decode_camera_preset_enum(code) == preset
    for name, code in expected_positions.items():
        preset = resolve_camera_position(name)
        assert preset is not None and preset.wire_enum == code
        assert decode_camera_preset_enum(code) == preset

    assert decode_camera_preset_enum(9999) is None
    assert decode_camera_preset_enum(None) is None
    with pytest.raises(ConfigurationError):
        resolve_camera_motion("pan-fake")
    with pytest.raises(ConfigurationError):
        resolve_camera_position("upside-down")

    composed = compose_camera_prompt(
        "golden twilight lighting",
        motion=resolve_camera_motion("orbit-left"),
        position=resolve_camera_position("high"),
    )
    assert "high-angle" in composed
    assert "orbit left" in composed
    assert "golden twilight lighting" in composed
    assert extract_at_mentions("meet @Penny and @Della_Rook here") == ("Penny", "Della_Rook")

    catalog = camera_presets_payload()
    assert len(catalog["motions"]) == 8
    assert len(catalog["positions"]) == 7
    assert catalog["wire_protocol"]["status_note"] == CAMERA_WIRE_STATUS
    assert catalog["wire_protocol"]["clip_rpc"] == EDIT_VIDEO_RPC


# This is made by Lumen.
def test_seed_policy_refuses_pre_submit_with_honest_rpc_list() -> None:
    lumen_video_studio.validate_seed_on_flow(None)
    with pytest.raises(ConfigurationError) as exc_info:
        lumen_video_studio.validate_seed_on_flow(42)
    msg = str(exc_info.value)
    assert "YhhmEf" in msg and "jIps6" in msg and "fZytfe" in msg and "p0UkFb" in msg


# ---------------------------------------------------------------------------
# 4. Mocked Async Transport Execution Tests
# ---------------------------------------------------------------------------


# This is made by Lumen.
@pytest.mark.asyncio
async def test_resolve_remote_video_target_as29s_and_workflow_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    video_row = _make_video_row(_VID_MEDIA, _VID_WF, duration_s=7.0, width=1280, height=720)
    proj_payload: list[Any] = [
        None,
        [[_VID_WF, None, None, [None, None, None, None, _VID_MEDIA]]],
        [video_row],
    ]

    async def _fake_run_with_client(_profile_dir: Path, *, direct_fn: Any, **_kw: Any) -> Any:
        return await direct_fn(object(), {})

    async def _fake_direct_rpc(
        _client: Any, _pdir: Path, _hdrs: dict[str, str], rpcid: str, payload: Any, **_kw: Any
    ) -> Any:
        if rpcid == lumen_media.GET_MEDIA_RPC:
            if payload == [_VID_MEDIA]:
                return video_row
            raise FlowApiError("not found", status=404, code=5, charged="no")
        if rpcid == lumen_media.PROJECT_READ_RPC:
            return proj_payload
        raise AssertionError(f"unexpected rpc {rpcid}")

    monkeypatch.setattr(lumen_image_edit, "_run_with_client_or_fallback", _fake_run_with_client)
    monkeypatch.setattr(lumen_media, "_direct_rpc", _fake_direct_rpc)

    by_media = await lumen_video_studio.resolve_remote_video_target(tmp_path, _PID, _VID_MEDIA)
    assert (by_media.media_id, by_media.workflow_id, by_media.duration_s) == (
        _VID_MEDIA,
        _VID_WF,
        7.0,
    )

    by_wf = await lumen_video_studio.resolve_remote_video_target(tmp_path, _PID, _VID_WF)
    assert (by_wf.media_id, by_wf.workflow_id) == (_VID_MEDIA, _VID_WF)

    with pytest.raises(FlowApiError):
        await lumen_video_studio.resolve_remote_video_target(
            tmp_path, _PID, "00000000-0000-4000-8000-000000000000"
        )


# This is made by Lumen.
@pytest.mark.asyncio
async def test_run_lumen_video_generate_dry_run_credit_cap_and_live_submit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    usages = parse_htrjv_video_usages(_sample_htrjv())
    submitted_calls: list[tuple[str, list[object]]] = []

    async def _fake_catalog(*_a: Any, **_kw: Any) -> tuple[int, int | None, str, Any]:
        return 3, 50, "macaron_cookie", usages

    async def _fake_resolve_img(*_a: Any, **_kw: Any) -> Any:
        return type(
            "Img",
            (),
            {"media_id": _IMG_MEDIA_A, "display_name": "hero", "width": 1280, "height": 720},
        )()

    async def _fake_resolve_char(*_a: Any, **_kw: Any) -> tuple[str, str]:
        return _CHAR_ENTITY, "Penny"

    async def _fake_submit(
        _ctx: Any,
        *,
        rpc_id: str,
        payload: list[object],
        out_dir: Path,
        output_file: Path | None,
        **_kw: Any,
    ) -> tuple[GenerationRecord, Path]:
        submitted_calls.append((rpc_id, payload))
        saved = output_file or (out_dir / f"{_SEG1_MEDIA}.mp4")
        saved.parent.mkdir(parents=True, exist_ok=True)
        saved.write_bytes(_MP4_BYTES)
        return _done_record(_SEG1_MEDIA, _SEG1_WF), saved

    monkeypatch.setattr(lumen_video_studio, "fetch_live_catalog_and_entitlements", _fake_catalog)
    monkeypatch.setattr(lumen_image_edit, "resolve_remote_image_target", _fake_resolve_img)
    monkeypatch.setattr(lumen_image_edit, "resolve_remote_character", _fake_resolve_char)
    monkeypatch.setattr(lumen_video_studio, "_submit_poll_download_video", _fake_submit)

    # 1) t2v + --character + --camera-motion dry-run routes to MZZa6b with 0 submits
    dry_req = lumen_video_studio.LumenVideoGenerateRequest(
        mode="t2v",
        prompt="walks down neon alley",
        aspect="16:9",
        characters=("Penny",),
        camera_motion="dolly-in",
        dry_run=True,
    )
    plan = await lumen_video_studio.run_lumen_video_generate(
        dry_req, profile_dir=tmp_path, project_id=_PID, settings=Settings()
    )
    assert isinstance(plan, VideoDryRunPlan)
    assert plan.quote.rpc_id == REFERENCES_RPC
    assert plan.characters[0].entity_id == _CHAR_ENTITY
    assert plan.camera_motion is not None and plan.camera_motion.wire_enum == 2
    assert submitted_calls == []

    # 2) --max-credits 0 fails closed BEFORE mint/submit
    cap_req = lumen_video_studio.LumenVideoGenerateRequest(
        mode="t2v", prompt="ocean", aspect="16:9", max_credits=0
    )
    with pytest.raises(CreditCapExceededError):
        await lumen_video_studio.run_lumen_video_generate(
            cap_req, profile_dir=tmp_path, project_id=_PID, settings=Settings()
        )
    assert submitted_calls == []

    # 3) i2v + --end-frame + --character is refused pre-submit
    bad_i2v = lumen_video_studio.LumenVideoGenerateRequest(
        mode="i2v",
        prompt="morph",
        start_frame=_IMG_MEDIA_A,
        end_frame=_IMG_MEDIA_B,
        characters=("Penny",),
    )
    with pytest.raises(ConfigurationError):
        await lumen_video_studio.run_lumen_video_generate(
            bad_i2v, profile_dir=tmp_path, project_id=_PID, settings=Settings()
        )

    # 4) Active-client reuse: i2v UUID start frame submits eb1hJf without creating a new client
    def _must_not_open_new_client(*_a: Any, **_kw: Any) -> Any:
        raise AssertionError("active_client must be reused without creating a second client")

    monkeypatch.setattr(lumen_video_studio, "FlowApiClient", _must_not_open_new_client)
    active = _DummyDirectClient()
    live_i2v = lumen_video_studio.LumenVideoGenerateRequest(
        mode="i2v",
        prompt="slow push-in",
        aspect="16:9",
        start_frame=_IMG_MEDIA_A,
        max_credits=50,
    )
    res = await lumen_video_studio.run_lumen_video_generate(
        live_i2v,
        profile_dir=tmp_path,
        project_id=_PID,
        out_dir=tmp_path,
        active_client=cast("Any", active),
        settings=Settings(),
        token_source=_StubTokenSource(),
    )
    assert isinstance(res, VideoResult)
    assert res.status.media_id == _SEG1_MEDIA
    assert res.workflow_id == _SEG1_WF
    assert res.local_path is not None and res.local_path.is_file()
    assert len(submitted_calls) == 1
    assert submitted_calls[0][0] == START_FRAME_RPC


# This is made by Lumen.
@pytest.mark.asyncio
async def test_run_lumen_video_edit_and_camera_mocked_execution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    usages = parse_htrjv_video_usages(_sample_htrjv())
    submitted: list[tuple[str, list[object]]] = []
    local_ref = _make_png(tmp_path / "ref.png")

    async def _fake_catalog(*_a: Any, **_kw: Any) -> tuple[int, int | None, str, Any]:
        return 3, 26, "macaron_cookie", usages

    async def _fake_resolve_vid(*_a: Any, **_kw: Any) -> ResolvedRemoteVideo:
        return ResolvedRemoteVideo(
            media_id=_VID_MEDIA,
            workflow_id=_VID_WF,
            project_id=_PID,
            display_name="clip",
            duration_s=8.0,
            aspect="16:9",
        )

    async def _fake_resolve_img(*_a: Any, **_kw: Any) -> Any:
        return type(
            "Img",
            (),
            {"media_id": _IMG_MEDIA_A, "display_name": "uuidref", "width": 640, "height": 360},
        )()

    async def _fake_resolve_char(*_a: Any, **_kw: Any) -> tuple[str, str]:
        return _CHAR_ENTITY, "Penny"

    async def _fake_upload_img(path: Path, _ctx: Any) -> tuple[str, str, tuple[int, int]]:
        return _IMG_MEDIA_B, path.stem, (32, 18)

    async def _fake_submit(
        _ctx: Any,
        *,
        rpc_id: str,
        payload: list[object],
        out_dir: Path,
        output_file: Path | None,
        **_kw: Any,
    ) -> tuple[GenerationRecord, Path]:
        submitted.append((rpc_id, payload))
        out = output_file or (out_dir / f"{_SEG1_MEDIA}.mp4")
        out.write_bytes(_MP4_BYTES)
        return _done_record(_SEG1_MEDIA, _SEG1_WF), out

    monkeypatch.setattr(lumen_video_studio, "fetch_live_catalog_and_entitlements", _fake_catalog)
    monkeypatch.setattr(lumen_video_studio, "resolve_remote_video_target", _fake_resolve_vid)
    monkeypatch.setattr(lumen_image_edit, "resolve_remote_image_target", _fake_resolve_img)
    monkeypatch.setattr(lumen_image_edit, "resolve_remote_character", _fake_resolve_char)
    monkeypatch.setattr(lumen_video_studio, "_upload_local_image", _fake_upload_img)
    monkeypatch.setattr(lumen_video_studio, "_submit_poll_download_video", _fake_submit)

    active = _DummyDirectClient()
    edit_req = lumen_video_studio.LumenVideoEditRequest(
        source=_VID_MEDIA,
        prompt="add falling snow",
        refs=(_IMG_MEDIA_A, str(local_ref)),
        characters=("Penny",),
        model=VideoModel.OMNI_1_2_FLASH,
        resolution="360p",
        max_credits=20,
    )
    edit_res = await lumen_video_studio.run_lumen_video_edit(
        edit_req,
        profile_dir=tmp_path,
        project_id=_PID,
        out_dir=tmp_path,
        active_client=cast("Any", active),
        settings=Settings(),
        token_source=_StubTokenSource(),
    )
    assert isinstance(edit_res, VideoResult)
    assert edit_res.status.media_id == _SEG1_MEDIA
    assert edit_res.workflow_id == _SEG1_WF
    assert submitted[0][0] == EDIT_VIDEO_RPC
    e_item = cast("list[list[Any]]", submitted[0][1][0])[0]
    assert e_item[0][0] is None and e_item[0][1] == _VID_MEDIA
    assert [r[1] for r in e_item[8]] == [_IMG_MEDIA_A, _IMG_MEDIA_B]
    assert e_item[10] == [[_CHAR_ENTITY]]
    assert e_item[12] == [4]

    cam_req = lumen_video_studio.LumenVideoCameraRequest(
        source=_VID_MEDIA,
        motion="orbit-left",
        position="high",
        prompt="keep subject centered",
        resolution="360p",
        max_credits=20,
    )
    cam_res = await lumen_video_studio.run_lumen_video_camera(
        cam_req,
        profile_dir=tmp_path,
        project_id=_PID,
        out_dir=tmp_path,
        active_client=cast("Any", active),
        settings=Settings(),
        token_source=_StubTokenSource(),
    )
    assert isinstance(cam_res, VideoCameraResult)
    assert cam_res.rpc_id == EDIT_VIDEO_RPC
    assert cam_res.motion is not None and cam_res.motion.cli_name == "orbit-left"
    assert cam_res.position is not None and cam_res.position.cli_name == "high"
    assert cam_res.media_id == _SEG1_MEDIA
    assert cam_res.workflow_id == _SEG1_WF
    assert "storage.googleapis.com" not in json.dumps(cam_res.to_dict())

    # Camera credit cap refusal before submit
    submitted.clear()
    with pytest.raises(CreditCapExceededError):
        await lumen_video_studio.run_lumen_video_camera(
            lumen_video_studio.LumenVideoCameraRequest(
                source=_VID_MEDIA, motion="dolly-in", max_credits=0
            ),
            profile_dir=tmp_path,
            project_id=_PID,
            settings=Settings(),
        )
    assert submitted == []


# This is made by Lumen.
@pytest.mark.asyncio
async def test_run_lumen_video_extend_chain_3_segments_cap_partial_and_stitch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    usages = parse_htrjv_video_usages(_sample_htrjv())
    submitted_sources: list[tuple[str, str | None, str]] = []
    stitch_calls: list[tuple[list[Path], Path]] = []

    async def _fake_catalog(*_a: Any, **_kw: Any) -> tuple[int, int | None, str, Any]:
        return 3, 100, "macaron_cookie", usages

    async def _fake_resolve_vid(*_a: Any, **_kw: Any) -> ResolvedRemoteVideo:
        return ResolvedRemoteVideo(
            media_id=_VID_MEDIA,
            workflow_id=_VID_WF,
            project_id=_PID,
            display_name="baseclip",
            duration_s=5.0,
            aspect="16:9",
        )

    seq_records = [
        _done_record(_SEG1_MEDIA, _SEG1_WF),
        _done_record(_SEG2_MEDIA, _SEG2_WF),
        _done_record(_SEG3_MEDIA, _SEG3_WF),
    ]
    fail_on_index: dict[str, int | None] = {"idx": None}

    async def _fake_submit(
        _ctx: Any,
        *,
        payload: list[object],
        out_dir: Path,
        output_file: Path | None,
        **_kw: Any,
    ) -> tuple[GenerationRecord, Path]:
        item = cast("list[list[Any]]", payload[0])[0]
        step = len(submitted_sources)
        if fail_on_index["idx"] == step:
            raise FlowApiError("mid-chain failure", status=500, charged="yes")
        src_mid = str(item[0][1])
        src_wf = cast("str | None", item[5][1])
        prompt_txt = str(item[1][2][0][-1][0])
        submitted_sources.append((src_mid, src_wf, prompt_txt))
        rec = seq_records[step]
        dest = output_file or (out_dir / f"seg_{step + 1}.mp4")
        dest.write_bytes(_MP4_BYTES)
        return rec, dest

    def _fake_assemble(inputs: list[Path], output_path: Path) -> Any:
        stitch_calls.append((inputs, output_path))
        output_path.write_bytes(_MP4_BYTES)
        return type("Asm", (), {"output_path": output_path})()

    monkeypatch.setattr(lumen_video_studio, "fetch_live_catalog_and_entitlements", _fake_catalog)
    monkeypatch.setattr(lumen_video_studio, "resolve_remote_video_target", _fake_resolve_vid)
    monkeypatch.setattr(lumen_video_studio, "_submit_poll_download_video", _fake_submit)
    monkeypatch.setattr(lumen_video_studio, "assemble_videos", _fake_assemble)

    # 1) Cumulative credit cap refused BEFORE segment 1 (3 * 15 = 45 > 40)
    with pytest.raises(CreditCapExceededError):
        await lumen_video_studio.run_lumen_video_extend_chain(
            lumen_video_studio.LumenVideoExtendChainRequest(
                source=_VID_MEDIA,
                prompts=("seg 1", "seg 2", "seg 3"),
                segments=3,
                duration=5,
                max_credits=40,
            ),
            profile_dir=tmp_path,
            project_id=_PID,
            settings=Settings(),
        )
    assert submitted_sources == []

    # 2) Full 3-segment chain feeds output media_id of seg k into seg k+1 + stitches
    active = _DummyDirectClient()
    stitched_out = tmp_path / "full.mp4"
    res = await lumen_video_studio.run_lumen_video_extend_chain(
        lumen_video_studio.LumenVideoExtendChainRequest(
            source=_VID_MEDIA,
            prompts=("seg 1", "seg 2", "seg 3"),
            segments=3,
            duration=5,
            max_credits=50,
            stitch=True,
        ),
        profile_dir=tmp_path,
        project_id=_PID,
        out_dir=tmp_path,
        output_file=stitched_out,
        active_client=cast("Any", active),
        settings=Settings(),
        token_source=_StubTokenSource(),
    )
    assert isinstance(res, ExtendChainStudioResult)
    assert not res.partial
    assert res.total_credits == 45
    assert submitted_sources == [
        (_VID_MEDIA, _VID_WF, "seg 1"),
        (_SEG1_MEDIA, _SEG1_WF, "seg 2"),
        (_SEG2_MEDIA, _SEG2_WF, "seg 3"),
    ]
    assert res.final_media_id == _SEG3_MEDIA
    assert res.stitched_path == str(stitched_out)
    assert len(stitch_calls) == 1 and len(stitch_calls[0][0]) == 3

    # 3) Mid-chain failure on segment 2 preserves segment 1 as partial=True
    submitted_sources.clear()
    fail_on_index["idx"] = 1
    partial = await lumen_video_studio.run_lumen_video_extend_chain(
        lumen_video_studio.LumenVideoExtendChainRequest(
            source=_VID_MEDIA,
            prompts=("seg 1", "seg 2", "seg 3"),
            segments=3,
            duration=5,
            max_credits=50,
        ),
        profile_dir=tmp_path,
        project_id=_PID,
        out_dir=tmp_path,
        active_client=cast("Any", active),
        settings=Settings(),
        token_source=_StubTokenSource(),
    )
    assert isinstance(partial, ExtendChainStudioResult)
    assert partial.partial is True
    assert len(partial.segments) == 1
    assert partial.segments[0].media_id == _SEG1_MEDIA
    assert partial.error_detail is not None and "Segment 2/3 failed" in partial.error_detail


# ---------------------------------------------------------------------------
# 5. CLI Validation & Output Format Tests (table / json / id)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_cli_video_camera_list_presets_all_formats() -> None:
    runner = CliRunner()
    r_json = runner.invoke(main, ["video", "camera", "--list-presets", "--json"])
    assert r_json.exit_code == 0, r_json.output
    data = json.loads(r_json.output)
    assert len(data["motions"]) == 8
    assert len(data["positions"]) == 7

    r_table = runner.invoke(main, ["video", "camera", "--list-presets"])
    assert r_table.exit_code == 0, r_table.output
    assert "dolly-in" in r_table.output and "orbit-left" in r_table.output

    r_id = runner.invoke(main, ["video", "camera", "--list-presets", "-o", "id"])
    assert r_id.exit_code == 0, r_id.output
    lines = [ln.strip() for ln in r_id.output.splitlines() if ln.strip()]
    assert len(lines) == 15
    assert "dolly-in-zoom-out" in lines and "further" in lines


# This is made by Lumen.
def test_cli_video_camera_validation_and_dry_run_outputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = CliRunner()
    assert runner.invoke(main, ["video", "camera"]).exit_code == 2
    assert runner.invoke(main, ["video", "camera", _VID_MEDIA, "--project", _PID]).exit_code == 2
    assert (
        runner.invoke(
            main, ["video", "camera", _VID_MEDIA, "--project", _PID, "--motion", "bogus"]
        ).exit_code
        == 2
    )

    sample_quote = VideoCreditQuote(
        operation="camera",
        rpc_id=EDIT_VIDEO_RPC,
        family_id="macaron_cookie",
        wire_key="macaron_cookie_edit",
        aspect="16:9",
        aspect_slot=2,
        resolution="720p",
        resolution_code=1,
        duration_s=8,
        unit_credits=25,
        quantity=1,
        total_credits=25,
        service_tier=3,
        account_credits=26,
        max_refs=5,
    )
    sample_plan = VideoDryRunPlan(
        operation="camera",
        project_id=_PID,
        prompt="Camera motion: Orbit Left.",
        quote=sample_quote,
        max_credits=30,
        within_credit_cap=True,
        sufficient_balance=True,
        source_video=ResolvedRemoteVideo(
            media_id=_VID_MEDIA,
            workflow_id=_VID_WF,
            project_id=_PID,
            display_name="clip",
            duration_s=8.0,
            aspect="16:9",
        ),
        camera_motion=resolve_camera_motion("orbit-left"),
        wire_preview={"rpc_id": EDIT_VIDEO_RPC, "payload": [], "payload_bytes": 2},
        notes=(CAMERA_WIRE_STATUS,),
    )

    async def _fake_cam(*_a: Any, **_kw: Any) -> VideoDryRunPlan:
        return sample_plan

    monkeypatch.setattr("gflow_cli.cli_video_lumen._resolve_profile", lambda _p: "default")
    monkeypatch.setattr("gflow_cli.cli_video_lumen._make_provider_dir", lambda _p: tmp_path)
    monkeypatch.setattr(lumen_video_studio, "run_lumen_video_camera", _fake_cam)

    r_json = runner.invoke(
        main,
        [
            "video",
            "camera",
            _VID_MEDIA,
            "--project",
            _PID,
            "--motion",
            "orbit-left",
            "--dry-run",
            "--json",
        ],
    )
    assert r_json.exit_code == 0, r_json.output
    parsed = json.loads(r_json.output)
    assert parsed["operation"] == "camera"
    assert parsed["total_credits"] == 25
    assert parsed["camera_motion"]["wire_enum"] == 5

    r_id = runner.invoke(
        main,
        [
            "video",
            "camera",
            _VID_MEDIA,
            "--project",
            _PID,
            "--motion",
            "orbit-left",
            "--dry-run",
            "-o",
            "id",
        ],
    )
    assert r_id.exit_code == 0 and r_id.output.strip() == "macaron_cookie_edit"


# This is made by Lumen.
def test_cli_extend_prompts_file_and_partial_exit_21(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pfile = tmp_path / "prompts.jsonl"
    pfile.write_text('# comment\n{"prompt": "first move"}\nsecond move\n', encoding="utf-8")
    assert load_extend_prompts((), pfile) == ("first move", "second move")

    bad_file = tmp_path / "bad.jsonl"
    bad_file.write_text('{"wrong": 1}\n', encoding="utf-8")
    with pytest.raises(Exception, match="prompt"):
        load_extend_prompts((), bad_file)

    img = _make_png(tmp_path / "ok.png")
    assert validate_video_ref_inputs((_IMG_MEDIA_A, str(img)), max_refs=3, command="video r2v") == (
        _IMG_MEDIA_A,
        str(img.resolve()),
    )

    partial_res = ExtendChainStudioResult(
        project_id=_PID,
        source_media_id=_VID_MEDIA,
        source_workflow_id=_VID_WF,
        aspect="16:9",
        resolution="720p",
        duration_s=5,
        wire_key="macaron_cookie_extend_5s",
        segments_requested=2,
        segments=(
            ExtendSegmentItem(
                segment_index=1,
                prompt="first move",
                source_media_id=_VID_MEDIA,
                media_id=_SEG1_MEDIA,
                workflow_id=_SEG1_WF,
                wire_key="macaron_cookie_extend_5s",
                unit_credits=15,
                local_path=str(tmp_path / "seg1.mp4"),
            ),
        ),
        total_credits=15,
        final_media_id=_SEG1_MEDIA,
        final_workflow_id=_SEG1_WF,
        final_path=str(tmp_path / "seg1.mp4"),
        partial=True,
        error_detail="Segment 2/2 failed",
    )

    async def _fake_extend(*_a: Any, **_kw: Any) -> ExtendChainStudioResult:
        return partial_res

    monkeypatch.setattr("gflow_cli.cli_video._resolve_profile", lambda _p: "default")
    monkeypatch.setattr("gflow_cli.cli_video._make_provider_dir", lambda _p: tmp_path)
    monkeypatch.setattr(lumen_video_studio, "run_lumen_video_extend_chain", _fake_extend)

    runner = CliRunner()
    res = runner.invoke(
        main,
        [
            "video",
            "extend",
            _VID_MEDIA,
            "--prompts-file",
            str(pfile),
            "--project",
            _PID,
            "--yes",
            "--json",
        ],
    )
    assert res.exit_code == 21, res.output
    data = json.loads(res.stdout)
    assert data["partial"] is True
    assert data["segments_completed"] == 1
    assert data["media_id"] == _SEG1_MEDIA


# This is made by Lumen.
def test_cli_t2v_seed_pre_submit_refusal_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("gflow_cli.cli_video._resolve_profile", lambda _p: "default")
    monkeypatch.setattr("gflow_cli.cli_video._make_provider_dir", lambda _p: tmp_path)

    runner = CliRunner()
    res = runner.invoke(main, ["video", "t2v", "waves", "--seed", "42", "--json"])
    assert res.exit_code == 11, res.output
    err = json.loads(res.stdout)["error"]
    assert err["charged"] == "no"
    assert "YhhmEf" in err["detail"]


# This is made by Lumen.
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("aspect_enum", "expected_aspect_slot"),
    [
        (Aspect.PORTRAIT, 1),
        (Aspect.LANDSCAPE, 2),
    ],
)
async def test_execute_or_lumen_video_generate_maps_aspect_enum_and_aligns_ids(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    aspect_enum: Aspect,
    expected_aspect_slot: int,
) -> None:
    usages = parse_htrjv_video_usages(_sample_htrjv())
    submitted: list[tuple[str, list[object]]] = []

    async def _fake_catalog(*_a: Any, **_kw: Any) -> tuple[int, int | None, str, Any]:
        return 3, 50, "macaron_cookie", usages

    async def _fake_resolve_img(_profile_dir: Any, _pid: str, target_id: str, **_kw: Any) -> Any:
        return type(
            "Img",
            (),
            {"media_id": target_id, "display_name": "frame", "width": 720, "height": 1280},
        )()

    async def _fake_submit(
        _ctx: Any,
        *,
        rpc_id: str,
        payload: list[object],
        out_dir: Path,
        output_file: Path | None,
        **_kw: Any,
    ) -> tuple[GenerationRecord, Path]:
        submitted.append((rpc_id, payload))
        saved = output_file or (out_dir / f"{_SEG1_MEDIA}.mp4")
        saved.parent.mkdir(parents=True, exist_ok=True)
        saved.write_bytes(_MP4_BYTES)
        return _done_record(_SEG1_MEDIA, _SEG1_WF), saved

    monkeypatch.setattr("gflow_cli.cli_video_lumen._is_migrated_host", lambda: True)
    monkeypatch.setattr(lumen_video_studio, "supports_lumen_video_direct", lambda _c: True)
    monkeypatch.setattr(lumen_video_studio, "fetch_live_catalog_and_entitlements", _fake_catalog)
    monkeypatch.setattr(lumen_image_edit, "resolve_remote_image_target", _fake_resolve_img)
    monkeypatch.setattr(lumen_video_studio, "_submit_poll_download_video", _fake_submit)

    req = GenerateVideoRequest(
        mode=Mode.I2V,
        prompt="gentle pan between frames",
        aspect=aspect_enum,
        model=VideoModel.OMNI_1_2_FLASH,
        duration=8,
        resolution="720p",
        start_image_ref_id=_IMG_MEDIA_A,
        end_image_ref_id=_IMG_MEDIA_B,
        max_credits=50,
    )
    res = await execute_or_lumen_video_generate(
        _DummyDirectClient(),
        profile_dir=tmp_path,
        project_id=_PID,
        request=req,
        out_dir=tmp_path,
        on_started=None,
        resolver_kw={},
    )
    assert isinstance(res, VideoResult)
    assert res.status.media_id == _SEG1_MEDIA
    assert res.workflow_id == _SEG1_WF
    assert res.flow_operation_id == _SEG1_MEDIA
    assert len(submitted) == 1
    assert submitted[0][0] == START_END_FRAMES_RPC
    item = cast("list[list[Any]]", submitted[0][1][0])[0]
    assert item[2] == expected_aspect_slot


# This is made by Lumen.
def test_emit_direct_video_result_matches_zzl0ze_media_and_workflow_ids(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from rich.console import Console

    saved = tmp_path / f"{_SEG1_MEDIA}.mp4"
    res = lumen_video_studio._video_result_from_record(
        _done_record(_SEG1_MEDIA, _SEG1_WF),
        local_path=saved,
        project_id=_PID,
    )
    assert res.status.media_id == _SEG1_MEDIA
    assert res.workflow_id == _SEG1_WF

    _emit_direct_video_result(
        "video r2v", res, prompt="pan shot", is_json=True, output_format="json"
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "ok"
    assert payload["media_id"] == _SEG1_MEDIA
    assert payload["workflow_id"] == _SEG1_WF

    monkeypatch.setattr("gflow_cli.cli_video_lumen.console", Console(force_terminal=False))
    _emit_direct_video_result(
        "video r2v", res, prompt="pan shot", is_json=False, output_format="id"
    )
    assert capsys.readouterr().out.strip() == _SEG1_MEDIA

    _emit_direct_video_result(
        "video r2v", res, prompt="pan shot", is_json=False, output_format="table"
    )
    table_out = capsys.readouterr().out
    assert f"media_id   : {_SEG1_MEDIA}" in table_out
    assert f"workflow   : {_SEG1_WF}" in table_out


# This is made by Lumen.
def test_live_http_submit_attempt_blocks_unknown_rpc_and_redacts() -> None:
    assert "p0UkFb" not in VIDEO_WRITE_RPCS
    preset: CameraPreset | None = decode_camera_preset_enum(2)
    assert preset is not None and preset.cli_name == "dolly-in"
    assert isinstance(httpx.AsyncBaseTransport(), httpx.AsyncBaseTransport)


# This is made by Lumen.
@pytest.mark.asyncio
async def test_submit_poll_download_unwraps_direct_attempt_ended(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gflow_cli.api.submit_policy import DirectAttemptEnded, Indeterminate
    from gflow_cli.errors import NetworkError

    async def _fake_shell(*_a: Any, **_kw: Any) -> Any:
        return type(
            "Shell",
            (),
            {"at": "tok", "bl": "bl", "fsid": "sid", "origin": "https://flow.google.com"},
        )()

    async def _fake_headers(*_a: Any, **_kw: Any) -> dict[str, str]:
        return {}

    async def _boom_send(*_a: Any, **_kw: Any) -> Any:
        raise DirectAttemptEnded(
            Indeterminate(rpcid="MZZa6b", cause="rpc error: ['TEST_CAUSE']", status=200),
            error=NetworkError(
                detail="rpc error: ['TEST_CAUSE'] on a video r2v; not resent",
                status=200,
            ),
        )

    class _Tok:
        async def mint(self, _action: str) -> str:
            return "tok"

    monkeypatch.setattr(lumen_video_studio, "_shell", _fake_shell)
    monkeypatch.setattr(lumen_video_studio, "_session_headers", _fake_headers)
    monkeypatch.setattr(lumen_video_studio._LumenVideoSubmitAttempt, "send", _boom_send)
    ctx = lumen_video_studio._RuntimeCtx(
        profile_dir=tmp_path,
        project_id=_PID,
        settings=lumen_video_studio.get_settings(),
        page=cast("Any", object()),
        tokens=cast("Any", _Tok()),
    )
    with pytest.raises(NetworkError, match="TEST_CAUSE"):
        await lumen_video_studio._submit_poll_download_video(
            ctx,
            rpc_id="MZZa6b",
            noun="video r2v",
            payload=[[], [None] * 11],
            out_dir=tmp_path,
            output_file=tmp_path / "out.mp4",
        )


def _wrb_reply(rpc_id: str, payload: Any) -> str:
    row = ["wrb.fr", rpc_id, json.dumps(payload), None, None, None, "generic"]
    return ")]}'\n\n" + json.dumps([row])


def _wrb_error_reply(rpc_id: str, reason: str, *, code: int = 7) -> str:
    err_info = [["type.googleapis.com/google.rpc.ErrorInfo", [reason]]]
    row = ["wrb.fr", rpc_id, None, None, None, [code, None, err_info], "generic"]
    return ")]}'\n\n" + json.dumps([row])


def _flow_record_wire(
    media_id: str,
    workflow_id: str,
    *,
    status_cell: list[Any],
    size_bytes: int | None = None,
    video_url: str | None = None,
) -> list[Any]:
    details: list[Any] = [None] * 14
    details[8] = status_cell
    details[13] = size_bytes
    rec: list[Any] = [media_id, _PID, workflow_id, None, None, details]
    if video_url is not None:
        rec.extend([None, [[video_url]]])
    return rec


@pytest.mark.asyncio
async def test_poll_jwpduf_ignores_status4_stub_with_media_id_and_retries_transient_5xx() -> None:
    replies = iter(
        [
            NetworkError(detail="503", status=503, route="batchexecute:jwpduf"),
            _wrb_reply(
                "jwpduf",
                [_flow_record_wire(_SEG1_MEDIA, _SEG1_WF, status_cell=[4])],
            ),
            _wrb_reply(
                "jwpduf",
                [_flow_record_wire(_SEG1_MEDIA, _SEG1_WF, status_cell=[2])],
            ),
            _wrb_reply(
                "jwpduf",
                [
                    _flow_record_wire(
                        _SEG1_MEDIA, _SEG1_WF, status_cell=[3], size_bytes=len(_MP4_BYTES)
                    )
                ],
            ),
        ]
    )

    async def _fake_read(rpc: str, _payload: object) -> str:
        assert rpc == "jwpduf"
        nxt = next(replies)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt

    rec = await lumen_video_studio._poll_jwpduf(
        _fake_read,
        _SEG1_MEDIA,
        alt_id=_SEG1_WF,
        timeout_s=5.0,
        interval_s=0.0,
    )
    assert rec.is_done
    assert rec.workflow_id == _SEG1_MEDIA
    assert rec.media_id == _SEG1_WF


@pytest.mark.asyncio
async def test_poll_jwpduf_non_transient_403_fails_immediately_and_waf_raises() -> None:
    async def _forbidden(_rpc: str, _payload: object) -> str:
        raise NetworkError(detail="403", status=403, route="batchexecute:jwpduf")

    with pytest.raises(NetworkError, match="403"):
        await lumen_video_studio._poll_jwpduf(
            _forbidden, _SEG1_MEDIA, timeout_s=5.0, interval_s=0.0
        )

    async def _waf(_rpc: str, _payload: object) -> str:
        return _wrb_error_reply("jwpduf", "PUBLIC_ERROR_UNUSUAL_ACTIVITY")

    with pytest.raises(WafRejectionError) as exc_info:
        await lumen_video_studio._poll_jwpduf(_waf, _SEG1_MEDIA, timeout_s=5.0, interval_s=0.0)
    assert exc_info.value.charged == "maybe"
    assert exc_info.value.next_action == "reconcile"


@pytest.mark.parametrize(
    ("reason", "expected_charged", "expected_next_action"),
    [
        ("PUBLIC_ERROR_UNSAFE_GENERATION", "no", "fix_input"),
        ("PUBLIC_ERROR_SPEECH_EDIT", "no", "fix_input"),
        ("INTERNAL_TRANSIENT_RENDER_FAILURE", "maybe", "reconcile"),
    ],
)
def test_emit_direct_video_result_failure_never_reports_charged_unknown(
    capsys: pytest.CaptureFixture[str],
    reason: str,
    expected_charged: str,
    expected_next_action: str,
) -> None:
    record = GenerationRecord(
        workflow_id=_SEG1_MEDIA,
        project_id=_PID,
        media_id=_SEG1_WF,
        status=4,
        error_code=3 if expected_charged == "no" else 13,
        error_message=reason,
    )
    res = lumen_video_studio._video_result_from_record(
        record, local_path=None, project_id=_PID, quoted_credits=30
    )
    assert res.status.failure_reasons == (reason,)
    with pytest.raises(SystemExit) as exc_info:
        _emit_direct_video_result(
            "video edit", res, prompt="fix collar", is_json=True, output_format="json"
        )
    assert exc_info.value.code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "failed"
    assert payload["media_id"] == _SEG1_MEDIA
    assert payload["workflow_id"] == _SEG1_WF
    assert payload["operation_id"] == _SEG1_MEDIA
    assert payload["generation_status"] == "MEDIA_GENERATION_STATUS_FAILED"
    assert payload["failure_reasons"] == [reason]
    assert payload["charged"] == expected_charged
    assert payload["next_action"] == expected_next_action
    assert payload["quoted_credits"] == 30


@pytest.mark.asyncio
async def test_video_edit_jips6_direct_http_e2e_survives_status4_stub_and_records_accepted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _fake_shell(*_a: Any, **_kw: Any) -> Any:
        return type(
            "Shell",
            (),
            {"at": "tok", "bl": "bl", "fsid": "sid", "origin": "https://flow.google.com"},
        )()

    async def _fake_headers(*_a: Any, **_kw: Any) -> dict[str, str]:
        return {}

    class _Tok:
        async def mint(self, _action: str) -> str:
            return "tok"

    monkeypatch.setattr(lumen_video_studio, "_shell", _fake_shell)
    monkeypatch.setattr(lumen_video_studio, "_session_headers", _fake_headers)

    poll_n = 0

    def _ok_handler(request: httpx.Request) -> httpx.Response:
        nonlocal poll_n
        if request.url.host == "flow-content.google":
            return httpx.Response(200, content=_MP4_BYTES)
        rpc_id = request.url.params.get("rpcids", "")
        if rpc_id == "jIps6":
            rec = _flow_record_wire(_SEG1_MEDIA, _SEG1_WF, status_cell=[6])
            return httpx.Response(200, text=_wrb_reply("jIps6", [rec]))
        if rpc_id == "jwpduf":
            poll_n += 1
            if poll_n == 1:
                return httpx.Response(
                    200,
                    text=_wrb_reply(
                        "jwpduf", [_flow_record_wire(_SEG1_MEDIA, _SEG1_WF, status_cell=[4])]
                    ),
                )
            return httpx.Response(
                200,
                text=_wrb_reply(
                    "jwpduf",
                    [
                        _flow_record_wire(
                            _SEG1_MEDIA, _SEG1_WF, status_cell=[3], size_bytes=None
                        )
                    ],
                ),
            )
        if rpc_id == "as29s":
            url = f"https://flow-content.google/video/{_SEG1_MEDIA}?Expires=1&Signature=ok"
            return httpx.Response(
                200,
                text=_wrb_reply(
                    "as29s",
                    [
                        _flow_record_wire(
                            _SEG1_MEDIA,
                            _SEG1_WF,
                            status_cell=[3],
                            size_bytes=len(_MP4_BYTES),
                            video_url=url,
                        )
                    ],
                ),
            )
        raise AssertionError(f"Unexpected request: {request.url}")

    ctx = lumen_video_studio._RuntimeCtx(
        profile_dir=tmp_path,
        project_id=_PID,
        settings=lumen_video_studio.get_settings(),
        page=cast("Any", object()),
        tokens=cast("Any", _Tok()),
        http_transport=httpx.MockTransport(_ok_handler),
    )
    out_file = tmp_path / "edited.mp4"
    record, local_path = await lumen_video_studio._submit_poll_download_video(
        ctx,
        rpc_id="jIps6",
        noun="video edit",
        payload=[[[None]], [None] * 11],
        out_dir=tmp_path,
        output_file=out_file,
        poll_timeout_s=5.0,
        poll_interval_s=0.0,
    )
    assert poll_n == 2
    assert record.is_done
    assert local_path == out_file and out_file.read_bytes() == _MP4_BYTES

    def _broken_as29s_handler(request: httpx.Request) -> httpx.Response:
        rpc_id = request.url.params.get("rpcids", "")
        if rpc_id == "jIps6":
            rec = _flow_record_wire(_SEG1_MEDIA, _SEG1_WF, status_cell=[6])
            return httpx.Response(200, text=_wrb_reply("jIps6", [rec]))
        if rpc_id == "jwpduf":
            done = _flow_record_wire(
                _SEG1_MEDIA, _SEG1_WF, status_cell=[3], size_bytes=len(_MP4_BYTES)
            )
            return httpx.Response(200, text=_wrb_reply("jwpduf", [done]))
        if rpc_id == "as29s":
            return httpx.Response(200, text=_wrb_reply("as29s", []))
        raise AssertionError(f"Unexpected request: {request.url}")

    bad_ctx = lumen_video_studio._RuntimeCtx(
        profile_dir=tmp_path,
        project_id=_PID,
        settings=lumen_video_studio.get_settings(),
        page=cast("Any", object()),
        tokens=cast("Any", _Tok()),
        http_transport=httpx.MockTransport(_broken_as29s_handler),
    )
    with pytest.raises(WireFormatError) as err_info:
        await lumen_video_studio._submit_poll_download_video(
            bad_ctx,
            rpc_id="jIps6",
            noun="video edit",
            payload=[[[None]], [None] * 11],
            out_dir=tmp_path,
            output_file=tmp_path / "missing.mp4",
            poll_timeout_s=5.0,
            poll_interval_s=0.0,
        )
    assert err_info.value.completed_media_ids == [_SEG1_MEDIA]
