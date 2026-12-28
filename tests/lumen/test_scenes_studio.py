"""Tier 1 unit, wire-protocol, transport, and CLI tests for Slice 3.3 SceneBuilder CRUD & Export.

# This is made by Lumen.
"""

# This is made by Lumen.
from __future__ import annotations

import base64
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from gflow_cli import cli_scene, cli_scene_lumen
from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.flow_wire import WireFallbackReason, WireReadUnavailable
from gflow_cli.api.transports import lumen_collections, lumen_scenes
from gflow_cli.api.transports._lumen_scene_wire import (
    ADD_WORKFLOWS_TO_SCENE_RPC,
    BATCH_DELETE_RPC,
    CONCAT_POLL_RPC,
    CONCAT_SUBMIT_RPC,
    COPY_SCENE_RPC,
    CREATE_SCENE_RPC,
    GET_MEDIA_RPC,
    GET_SCENE_WORKFLOWS_RPC,
    MAX_CONCAT_B64_LEN,
    UPDATE_SCENE_RPC,
    UPDATE_SCENE_WORKFLOWS_RPC,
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
    decode_proto_duration,
    encode_proto_duration,
    parse_add_workflows_response,
    parse_concat_poll_response,
    parse_concat_submit_response,
    parse_create_scene_response,
    parse_delete_scene_response,
    parse_get_scene_workflows_response,
    parse_project_scenes,
    parse_split_spec,
    parse_trim_spec,
    parse_update_scene_response,
    parse_update_scene_workflows_response,
    resolve_clip_selector,
    resolve_scene_ref,
    scene_aspect_to_wire,
)
from gflow_cli.api.transports.lumen_scenes import SceneEditRequest
from gflow_cli.cli import main
from gflow_cli.config import Settings
from gflow_cli.errors import (
    ConfigurationError,
    CreditCapExceededError,
    FlowApiError,
    InsufficientCreditsError,
    SceneConcatError,
    WireFormatError,
)

# This is made by Lumen.
_PID = "11111111-1111-4111-8111-111111111111"
_PID_B = "99999999-9999-4999-8999-999999999999"
_SID_1 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
_SID_2 = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
_SID_ARCH = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
_WF_SRC_1 = "22222222-2222-4222-8222-222222222221"
_WF_SRC_2 = "22222222-2222-4222-8222-222222222222"
_WF_IMG = "22222222-2222-4222-8222-222222222229"
_MEDIA_1 = "33333333-3333-4333-8333-333333333331"
_MEDIA_2 = "33333333-3333-4333-8333-333333333332"
_MEDIA_IMG = "33333333-3333-4333-8333-333333333339"
_SWF_1 = "44444444-4444-4444-8444-444444444441"
_SWF_2 = "44444444-4444-4444-8444-444444444442"
_SWF_3 = "44444444-4444-4444-8444-444444444443"
_COL_1 = "55555555-5555-4555-8555-555555555555"

_MP4_BYTES = b"\x00\x00\x00\x18ftypisom\x00\x00\x02\x00isomiso2" + b"\x00" * 512
_MP4_B64 = base64.b64encode(_MP4_BYTES).decode("ascii")
_SIGNED_URL = (
    "https://storage.googleapis.com/ai-sandbox-videofx/video/abc.mp4?X-Goog-Signature=deadbeef12345"
)


# ---------------------------------------------------------------------------
# Wire fixture builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _raw_scene_hm(
    scene_id: str,
    title: str,
    *,
    aspect_code: int = 2,
    is_archived: bool = False,
    is_favorited: bool = False,
    parent_col: str | None = None,
    created_s: int = 1_760_000_000,
    updated_s: int = 1_760_000_100,
    thumb_key: str | None = "thumb-key-1",
) -> list[Any]:
    return [
        scene_id,
        title,
        thumb_key,
        [created_s, 0],
        [updated_s, 0],
        aspect_code,
        parent_col,
        [is_archived, is_favorited, []],
    ]


# This is made by Lumen.
def _raw_scene_wf(
    wf_id: str,
    scene_id: str,
    *,
    media_id: str | None,
    title: str = "Clip",
    position: int | None = 0,
    total_dur: list[Any] | None = None,
    start_dur: list[Any] | None = None,
    end_dur: list[Any] | None = None,
    version_tag: int | None = 7,
    project_id: str = _PID,
) -> list[Any]:
    meta: list[Any] = [
        title,
        [1_760_000_000, 0],
        False,
        False,
        media_id,
        None,
        [1_760_000_050, 0],
    ]
    wf_inner: list[Any] = [wf_id, None, None, meta, project_id, None, version_tag]
    pos_block: list[Any] = [
        position,
        total_dur if total_dur is not None else [6],
        start_dur if start_dur is not None else [],
        end_dur if end_dur is not None else [6],
    ]
    return [wf_inner, scene_id, pos_block]


# This is made by Lumen.
def _raw_video_media_row(
    media_id: str,
    wf_id: str,
    *,
    title: str = "Video Clip",
    signed_url: str = _SIGNED_URL,
) -> list[Any]:
    return [
        media_id,
        None,
        wf_id,
        None,
        None,
        [[1_760_000_000, 0], title],
        None,
        [signed_url, "video/mp4", None, None, None, 1280, 720, 6.0],
    ]


# This is made by Lumen.
def _raw_image_media_row(media_id: str, wf_id: str) -> list[Any]:
    return [
        media_id,
        None,
        wf_id,
        None,
        None,
        [[1_760_000_000, 0], "Still Img"],
        [f"https://lh3.googleusercontent.com/{media_id}", "image/png"],
    ]


# This is made by Lumen.
def _sample_zzl0ze() -> list[Any]:
    """Minimal Zzl0ze payload with slots 0..6 matching live boq-labs-ai-sandbox."""
    scenes = [
        _raw_scene_hm(_SID_1, "Older Scene", aspect_code=1, updated_s=1_760_000_100),
        _raw_scene_hm(
            _SID_2,
            "Hero Scene",
            aspect_code=2,
            is_favorited=True,
            parent_col=_COL_1,
            updated_s=1_760_000_500,
        ),
        _raw_scene_hm(_SID_ARCH, "Trashed Scene", is_archived=True, updated_s=1_760_000_900),
    ]
    # Deliberately unsorted + position=None for index 0 (matches real Flow responses!)
    scene_wfs = [
        _raw_scene_wf(
            _SWF_2,
            _SID_2,
            media_id=_MEDIA_2,
            title="Second Shot",
            position=1,
            total_dur=[8],
            start_dur=[1, 500_000_000],
            end_dur=[5, 500_000_000],
            version_tag=9,
        ),
        _raw_scene_wf(
            _SWF_1,
            _SID_2,
            media_id=_MEDIA_1,
            title="Opening Shot",
            position=None,
            total_dur=[6],
            start_dur=[],
            end_dur=[6],
            version_tag=7,
        ),
        _raw_scene_wf(
            _SWF_3,
            _SID_1,
            media_id=_MEDIA_1,
            title="Solo Shot",
            position=None,
            total_dur=[6],
            start_dur=[],
            end_dur=[6],
        ),
    ]
    media_rows = [
        _raw_video_media_row(_MEDIA_1, _WF_SRC_1, title="Source 1"),
        _raw_video_media_row(_MEDIA_2, _WF_SRC_2, title="Source 2"),
        _raw_image_media_row(_MEDIA_IMG, _WF_IMG),
    ]
    wf_rows = [
        [_WF_SRC_1, None, None, ["Source 1", [1_760_000_000, 0], False, False, _MEDIA_1]],
        [_WF_SRC_2, None, None, ["Source 2", [1_760_000_000, 0], False, False, _MEDIA_2]],
        [_WF_IMG, None, None, ["Still Img", [1_760_000_000, 0], False, False, _MEDIA_IMG]],
    ]
    return [
        [_PID, "Test Project"],  # slot 0
        wf_rows,  # slot 1
        media_rows,  # slot 2
        [],  # slot 3
        scenes,  # slot 4
        [],  # slot 5
        scene_wfs,  # slot 6
    ]


# This is made by Lumen.
def _sample_htrjv_upsampler(cost_1080p: int = 0, cost_4k: int = 50) -> list[Any]:
    row_1080 = [
        "veo_3_1_upsampler_1080p",
        None,
        None,
        None,
        [[3, [[None, cost_1080p]]]],
    ]
    row_4k = [
        "veo_3_1_upsampler_4k",
        None,
        None,
        None,
        [[3, [[None, cost_4k]]]],
    ]
    return [[None, None, None, None, [["UPSAMPLER", [row_1080, row_4k]]]]]


# This is made by Lumen.
def _assert_no_signed_urls(payload: Any) -> None:
    dumped = json.dumps(payload)
    for forbidden in (
        "X-Goog-Signature",
        "X-Goog-Algorithm",
        "storage.googleapis.com",
        "googleusercontent.com",
        _SIGNED_URL,
    ):
        assert forbidden not in dumped, f"Leaked signed URL token {forbidden!r} in {dumped}"


# ---------------------------------------------------------------------------
# 1. Pure Duration, Aspect, and Zzl0ze Parsing Tests
# ---------------------------------------------------------------------------


# This is made by Lumen.
@pytest.mark.parametrize(
    ("seconds", "expected"),
    [
        (0.0, [0, 0]),
        (6.0, [6, 0]),
        (0.5, [0, 500_000_000]),
        (2.5, [2, 500_000_000]),
        (1.9999999999, [2, 0]),
    ],
)
def test_encode_proto_duration(seconds: float, expected: list[int]) -> None:
    assert encode_proto_duration(seconds) == expected


# This is made by Lumen.
@pytest.mark.parametrize("bad", [-0.1, float("nan"), float("inf")])
def test_encode_proto_duration_rejects_invalid(bad: float) -> None:
    with pytest.raises(ValueError, match="finite and non-negative"):
        encode_proto_duration(bad)


# This is made by Lumen.
@pytest.mark.parametrize(
    ("raw", "default", "expected"),
    [
        (None, 4.0, 4.0),
        ([], 9.0, 0.0),
        ([6], 0.0, 6.0),
        ([None, 500_000_000], 0.0, 0.5),
        ([2, 500_000_000], 0.0, 2.5),
        ([True, False], 0.0, 0.0),
    ],
)
def test_decode_proto_duration(raw: object, default: float, expected: float) -> None:
    assert decode_proto_duration(raw, default=default) == expected


# This is made by Lumen.
def test_scene_aspect_to_wire() -> None:
    assert scene_aspect_to_wire(None) is None
    assert scene_aspect_to_wire("16:9") == 2
    assert scene_aspect_to_wire("9:16") == 1
    with pytest.raises(ConfigurationError, match="Unsupported scene aspect"):
        scene_aspect_to_wire("1:1")


# This is made by Lumen.
def test_parse_project_scenes_sorts_clips_and_excludes_archived() -> None:
    scenes = parse_project_scenes(_PID, _sample_zzl0ze())
    assert [s.scene_id for s in scenes] == [_SID_2, _SID_1]

    hero = scenes[0]
    assert hero.title == "Hero Scene"
    assert hero.aspect_ratio == "16:9"
    assert hero.is_favorited is True
    assert hero.parent_collection_id == _COL_1
    assert hero.clip_count == 2
    assert [c.position for c in hero.clips] == [0, 1]
    assert [c.workflow_id for c in hero.clips] == [_SWF_1, _SWF_2]
    assert hero.clips[0].is_trimmed is False
    assert hero.clips[1].is_trimmed is True
    assert hero.clips[1].start_time == 1.5
    assert hero.clips[1].end_time == 5.5
    assert hero.clips[1].version_tag == 9
    assert hero.composed_duration_s == 10.0

    _assert_no_signed_urls([s.to_dict() for s in scenes])

    all_scenes = parse_project_scenes(_PID, _sample_zzl0ze(), include_archived=True)
    assert [s.scene_id for s in all_scenes] == [_SID_ARCH, _SID_2, _SID_1]
    assert all_scenes[0].is_archived is True


# ---------------------------------------------------------------------------
# 2. SceneBuilder RPC Payload Builders & Response Parsers
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_create_scene_payload_and_response() -> None:
    empty_payload = build_create_scene_payload(_PID, title="Draft", aspect_ratio="16:9")
    assert empty_payload == [f"projects/{_PID}", None, None, "Draft", 2]

    populated = build_create_scene_payload(
        _PID,
        workflow_ids=[_WF_SRC_1, _WF_SRC_2],
        collection_id=_COL_1,
        title="Cut 1",
        aspect_ratio="9:16",
    )
    assert populated == [f"projects/{_PID}", [_WF_SRC_1, _WF_SRC_2], _COL_1, "Cut 1", 1]

    raw_resp = [
        _raw_scene_hm(_SID_1, "Cut 1", aspect_code=1),
        [_raw_scene_wf(_SWF_1, _SID_1, media_id=_MEDIA_1, position=None)],
    ]
    parsed = parse_create_scene_response(raw_resp, project_id=_PID)
    assert parsed.scene_id == _SID_1
    assert parsed.title == "Cut 1"
    assert parsed.aspect_ratio == "9:16"
    assert len(parsed.clips) == 1
    assert parsed.clips[0].position == 0

    with pytest.raises(WireFormatError):
        parse_create_scene_response([], project_id=_PID)


# This is made by Lumen.
def test_get_scene_workflows_payload_and_response() -> None:
    assert build_get_scene_workflows_payload(_SID_2, _PID) == [_SID_2, _PID]
    assert parse_get_scene_workflows_response([], scene_id=_SID_2, project_id=_PID) == ()

    raw = [
        [
            _raw_scene_wf(_SWF_2, _SID_2, media_id=_MEDIA_2, position=1),
            _raw_scene_wf(_SWF_1, _SID_2, media_id=_MEDIA_1, position=None),
        ]
    ]
    clips = parse_get_scene_workflows_response(raw, scene_id=_SID_2, project_id=_PID)
    assert [c.workflow_id for c in clips] == [_SWF_1, _SWF_2]
    assert [c.position for c in clips] == [0, 1]


# This is made by Lumen.
def test_update_scene_payload_masks_and_response() -> None:
    assert build_update_scene_title_payload(_PID, _SID_1, "New Title") == [
        _PID,
        _SID_1,
        [None, "New Title"],
        [["display_name"]],
    ]
    assert build_update_scene_aspect_payload(_PID, _SID_1, "9:16") == [
        _PID,
        _SID_1,
        [_SID_1, None, None, None, None, 1],
        [["aspect_ratio"]],
    ]
    assert build_update_scene_favorite_payload(_PID, _SID_1, favorited=True) == [
        _PID,
        _SID_1,
        [None, None, None, None, None, None, None, [None, True]],
        [["scene_metadata.is_favorited"]],
    ]
    assert build_update_scene_archived_payload(
        _PID, _SID_1, archived=True, parent_collection_id=_COL_1
    ) == [
        _PID,
        _SID_1,
        [_SID_1, None, None, None, None, None, _COL_1, [True]],
        [["scene_metadata.is_archived", "parent_collection_id"]],
    ]

    parsed = parse_update_scene_response(
        [_raw_scene_hm(_SID_1, "New Title", is_favorited=True)],
        expected_scene_id=_SID_1,
        project_id=_PID,
    )
    assert parsed.title == "New Title"
    assert parsed.is_favorited is True

    with pytest.raises(WireFormatError, match="mismatch"):
        parse_update_scene_response(
            [_raw_scene_hm(_SID_2, "Other")],
            expected_scene_id=_SID_1,
            project_id=_PID,
        )


# This is made by Lumen.
def test_add_workflows_payload_and_response() -> None:
    assert build_add_workflows_payload(_PID, _SID_1, [_WF_SRC_1]) == [
        _PID,
        _SID_1,
        [_WF_SRC_1],
    ]
    inserted = build_add_workflows_payload(
        _PID, _SID_1, [_WF_SRC_1], position=0, start_time=0.5, end_time=2.5
    )
    assert inserted == [
        _PID,
        _SID_1,
        [_WF_SRC_1],
        0,
        [0, 500_000_000],
        [2, 500_000_000],
    ]
    with pytest.raises(ValueError, match="at least one"):
        build_add_workflows_payload(_PID, _SID_1, [])

    added = parse_add_workflows_response(
        [[_raw_scene_wf(_SWF_1, _SID_1, media_id=_MEDIA_1, position=0)]],
        scene_id=_SID_1,
        project_id=_PID,
    )
    assert len(added) == 1
    assert added[0].workflow_id == _SWF_1


# This is made by Lumen.
def test_update_scene_workflows_payload_preserves_media_id_and_version_tag() -> None:
    clips = [
        RemoteSceneClip(
            workflow_id=_SWF_1,
            scene_id=_SID_2,
            media_id=_MEDIA_1,
            title="Shot 1",
            position=5,  # renumbered sequentially to 0
            start_time=0.5,
            end_time=3.0,
            total_duration=6.0,
            version_tag=11,
            project_id=_PID,
        )
    ]
    payload = build_update_scene_workflows_payload(_PID, _SID_2, clips)
    assert payload == [
        _PID,
        _SID_2,
        [
            [
                [_SWF_1, None, None, [None, None, None, None, _MEDIA_1], None, None, 11],
                _SID_2,
                [0, [6, 0], [0, 500_000_000], [3, 0]],
            ]
        ],
    ]
    assert build_update_scene_workflows_payload(_PID, _SID_2, []) == [_PID, _SID_2, []]

    parsed = parse_update_scene_workflows_response(
        [[_raw_scene_wf(_SWF_1, _SID_2, media_id=_MEDIA_1, position=0, end_dur=[3])]],
        scene_id=_SID_2,
        project_id=_PID,
    )
    assert len(parsed) == 1
    assert parsed[0].end_time == 3.0


# This is made by Lumen.
def test_copy_and_delete_scene_payloads() -> None:
    assert build_copy_scene_payload(_PID, _SID_1, target_project_id=_PID_B) == [
        _PID,
        _SID_1,
        None,
        _PID_B,
    ]
    assert build_copy_scene_payload(_PID, _SID_1, target_collection_id=_COL_1) == [
        _PID,
        _SID_1,
        _COL_1,
        _PID,
    ]
    copied = parse_create_scene_response(
        [
            _raw_scene_hm(_SID_2, "Copy"),
            [_raw_scene_wf(_SWF_1, _SID_2, media_id=_MEDIA_1, position=0)],
        ],
        project_id=_PID_B,
    )
    assert copied.scene_id == _SID_2
    assert copied.project_id == _PID_B
    assert len(copied.clips) == 1

    assert build_delete_scenes_payload(_PID, [_SID_1, _SID_2]) == [
        None,
        None,
        _PID,
        None,
        [_SID_1, _SID_2],
    ]
    assert parse_delete_scene_response([]) is True
    with pytest.raises(ValueError, match="at least one"):
        build_delete_scenes_payload(_PID, [])
    with pytest.raises(WireFormatError):
        parse_delete_scene_response({"not": "a list"})


# This is made by Lumen.
def test_concat_submit_poll_and_decode_mp4() -> None:
    c1 = RemoteSceneClip(_SWF_1, _SID_2, _MEDIA_1, "A", 0, 0.0, 2.0, 6.0)
    c2 = RemoteSceneClip(_SWF_2, _SID_2, _MEDIA_2, "B", 1, 1.5, 4.0, 8.0)
    assert build_concat_submit_payload([c1, c2]) == [
        [
            [_MEDIA_1, None, [0, 0], [2, 0]],
            [_MEDIA_2, None, [1, 500_000_000], [4, 0]],
        ]
    ]
    with pytest.raises(ConfigurationError, match="empty scene"):
        build_concat_submit_payload([])
    with pytest.raises(WireFormatError, match="no media_id"):
        build_concat_submit_payload([replace(c1, media_id=None)])

    op_token = [["projects/p/jobs/job-123"]]
    assert parse_concat_submit_response([None, op_token]) == op_token
    assert build_concat_poll_payload(op_token) == [op_token]
    with pytest.raises(SceneConcatError):
        parse_concat_submit_response([None, None])

    assert parse_concat_poll_response([2]) == (2, None)
    status_code, encoded = parse_concat_poll_response([3, None, None, None, _MP4_B64])
    assert status_code == 3
    assert decode_concat_mp4(encoded) == _MP4_BYTES

    bad_magic = base64.b64encode(b"<html>not mp4</html>").decode("ascii")
    with pytest.raises(SceneConcatError, match="valid MP4"):
        decode_concat_mp4(bad_magic)

    with pytest.raises(SceneConcatError, match="no encoded video"):
        decode_concat_mp4(None)

    huge_b64 = "A" * (MAX_CONCAT_B64_LEN + 16)
    with pytest.raises(SceneConcatError, match="exceeds"):
        decode_concat_mp4(huge_b64)


# ---------------------------------------------------------------------------
# 3. Pure Timeline Selection & Mutation Helpers
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_resolve_scene_ref_by_id_title_ambiguous_and_missing() -> None:
    s1 = RemoteScene(_SID_1, _PID, "Intro")
    s2 = RemoteScene(_SID_2, _PID, "Outro")
    assert resolve_scene_ref([s1, s2], _SID_1, project_id=_PID) == s1
    assert resolve_scene_ref([s1, s2], "outro", project_id=_PID) == s2

    dup = RemoteScene("dddddddd-dddd-4ddd-8ddd-dddddddddddd", _PID, "Intro")
    with pytest.raises(FlowApiError, match="Ambiguous"):
        resolve_scene_ref([s1, dup], "Intro", project_id=_PID)

    with pytest.raises(FlowApiError) as exc_info:
        resolve_scene_ref([s1, s2], "Missing", project_id=_PID)
    assert exc_info.value.status == 404


# This is made by Lumen.
def test_clip_selector_trim_split_remove_and_reorder_helpers() -> None:
    c0 = RemoteSceneClip(_SWF_1, _SID_2, _MEDIA_1, "A", 0, 0.0, 6.0, 6.0)
    c1 = RemoteSceneClip(_SWF_2, _SID_2, _MEDIA_2, "B", 1, 0.0, 8.0, 8.0)
    clips = (c0, c1)

    assert resolve_clip_selector(clips, "0") == 0
    assert resolve_clip_selector(clips, _SWF_2) == 1
    assert resolve_clip_selector(clips, _MEDIA_1) == 0
    with pytest.raises(ConfigurationError, match="out of range"):
        resolve_clip_selector(clips, "5")
    with pytest.raises(ConfigurationError, match="not found"):
        resolve_clip_selector(clips, "nope")

    dup_clips = (c0, replace(c1, media_id=_MEDIA_1))
    with pytest.raises(ConfigurationError, match="Ambiguous media ID"):
        resolve_clip_selector(dup_clips, _MEDIA_1)

    assert parse_trim_spec("0:0.5:3.5") == ("0", 0.5, 3.5)
    assert parse_trim_spec(f"{_SWF_1}:1-4.5") == (_SWF_1, 1.0, 4.5)
    with pytest.raises(ValueError, match="start < end"):
        parse_trim_spec("0:4:2")
    with pytest.raises(ValueError, match="expected"):
        parse_trim_spec("bad")

    assert parse_split_spec("0:2.5") == ("0", 2.5)
    with pytest.raises(ValueError, match="> 0"):
        parse_split_spec("0:0")

    trimmed = apply_clip_trims(clips, [("0", 1.0, 4.0), (_SWF_2, 0.5, 5.5)])
    assert (trimmed[0].start_time, trimmed[0].end_time) == (1.0, 4.0)
    assert (trimmed[1].start_time, trimmed[1].end_time) == (0.5, 5.5)
    with pytest.raises(ConfigurationError, match="out of range"):
        apply_clip_trims(clips, [("0", 0.0, 9.0)])

    reordered = apply_clip_reorder(clips, ["1", "0"])
    assert [c.workflow_id for c in reordered] == [_SWF_2, _SWF_1]
    assert [c.position for c in reordered] == [0, 1]
    with pytest.raises(ConfigurationError, match="all 2 clip"):
        apply_clip_reorder(clips, ["0"])

    remaining = apply_clip_removals(clips, ["0"])
    assert len(remaining) == 1
    assert remaining[0].workflow_id == _SWF_2
    assert remaining[0].position == 0


# ---------------------------------------------------------------------------
# 4. Transport Layer Tests (Direct HTTP, Playwright Fallback, Export Guards)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _patch_direct_rpc(
    monkeypatch: pytest.MonkeyPatch,
    handler: Any,
    *,
    calls: list[tuple[str, Any, str]],
) -> None:
    """Stub direct HTTP headers + RPC caller so zero real network calls occur."""

    async def fake_headers(_pdir: Path, *, settings: Any = None) -> dict[str, str]:
        return {"user-agent": "test-ua", "cookie": "SID=1"}

    async def fake_direct_rpc(
        _client: Any,
        _pdir: Path,
        _headers: dict[str, str],
        rpcid: str,
        payload_obj: list[Any],
        *,
        source_path: str,
        target_label: str | None = None,
    ) -> Any:
        calls.append((rpcid, payload_obj, source_path))
        return handler(rpcid, payload_obj, source_path)

    monkeypatch.setattr(lumen_collections, "_direct_headers", fake_headers)
    monkeypatch.setattr(lumen_scenes, "_direct_rpc", fake_direct_rpc)


# This is made by Lumen.
@pytest.mark.asyncio
async def test_list_and_show_direct_http_and_zzl0ze_lag_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[str, Any, str]] = []
    zzl0ze = _sample_zzl0ze()

    def handler(rpcid: str, payload: Any, _path: str) -> Any:
        if rpcid == "Zzl0ze":
            return zzl0ze
        if rpcid == GET_SCENE_WORKFLOWS_RPC:
            sid = payload[0]
            if sid == _SID_2:
                return [
                    [
                        _raw_scene_wf(_SWF_1, _SID_2, media_id=_MEDIA_1, position=0),
                        _raw_scene_wf(_SWF_2, _SID_2, media_id=_MEDIA_2, position=1),
                    ]
                ]
            if sid == "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee":
                return [[_raw_scene_wf(_SWF_3, sid, media_id=_MEDIA_1, position=0)]]
            return []
        raise AssertionError(f"Unexpected RPC {rpcid}")

    _patch_direct_rpc(monkeypatch, handler, calls=calls)

    scenes = await lumen_scenes.list_remote_scenes(tmp_path, _PID)
    assert [s.scene_id for s in scenes] == [_SID_2, _SID_1]

    shown = await lumen_scenes.show_remote_scene(tmp_path, "Hero Scene", _PID)
    assert shown.scene_id == _SID_2
    assert len(shown.clips) == 2

    # Brand-new scene not yet indexed by Zzl0ze still resolves via authoritative uwAyfb!
    fresh_id = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
    fresh = await lumen_scenes.show_remote_scene(tmp_path, fresh_id, _PID)
    assert fresh.scene_id == fresh_id
    assert len(fresh.clips) == 1

    # Missing scene in BOTH Zzl0ze and uwAyfb raises 404
    with pytest.raises(FlowApiError) as exc_info:
        await lumen_scenes.show_remote_scene(tmp_path, "missing-id", _PID)
    assert exc_info.value.status == 404


# This is made by Lumen.
@pytest.mark.asyncio
async def test_playwright_fallback_triggers_on_wire_read_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail_headers(_pdir: Path, *, settings: Any = None) -> dict[str, str]:
        raise WireReadUnavailable(WireFallbackReason.STORE_UNREADABLE)

    monkeypatch.setattr(lumen_collections, "_direct_headers", fail_headers)
    seen_rpcs: list[str] = []

    class _FakeBrowserClient:
        def __init__(self, **_kw: Any) -> None:
            pass

        async def __aenter__(self) -> _FakeBrowserClient:
            return self

        async def __aexit__(self, *_a: Any) -> bool:
            return False

        async def _checkout_page(self) -> object:
            return object()

        def _checkin_page(self, _page: object) -> None:
            pass

    async def fake_page_rpc(
        _page: Any,
        rpcid: str,
        _payload: list[Any],
        *,
        source_path: str,
        target_label: str | None = None,
    ) -> Any:
        seen_rpcs.append(rpcid)
        if rpcid == "Zzl0ze":
            return _sample_zzl0ze()
        raise AssertionError(rpcid)

    monkeypatch.setattr(lumen_scenes, "FlowApiClient", _FakeBrowserClient)
    monkeypatch.setattr(lumen_scenes, "_page_rpc", fake_page_rpc)

    scenes = await lumen_scenes.list_remote_scenes(tmp_path, _PID)
    assert len(scenes) == 2
    assert seen_rpcs == ["Zzl0ze"]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_create_edit_copy_and_delete_scene_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[str, Any, str]] = []
    zzl0ze = _sample_zzl0ze()
    scene2_clips = [
        _raw_scene_wf(_SWF_1, _SID_2, media_id=_MEDIA_1, position=0, total_dur=[6], end_dur=[6]),
        _raw_scene_wf(_SWF_2, _SID_2, media_id=_MEDIA_2, position=1, total_dur=[8], end_dur=[8]),
    ]

    def handler(rpcid: str, payload: Any, _path: str) -> Any:
        if rpcid == "Zzl0ze":
            return zzl0ze
        if rpcid == CREATE_SCENE_RPC:
            return [
                _raw_scene_hm(_SID_1, payload[3] or "Untitled", aspect_code=payload[4] or 2),
                [_raw_scene_wf(_SWF_1, _SID_1, media_id=_MEDIA_1, position=0)],
            ]
        if rpcid == GET_SCENE_WORKFLOWS_RPC:
            if payload[0] == _SID_1:
                return [[_raw_scene_wf(_SWF_1, _SID_1, media_id=_MEDIA_1, position=0)]]
            return [scene2_clips]
        if rpcid == UPDATE_SCENE_RPC:
            return [_raw_scene_hm(_SID_2, "Renamed", aspect_code=1, is_favorited=True)]
        if rpcid == ADD_WORKFLOWS_TO_SCENE_RPC:
            new_row = _raw_scene_wf(
                _SWF_3, _SID_2, media_id=_MEDIA_1, position=payload[3] if len(payload) > 3 else 0
            )
            idx = payload[3] if len(payload) > 3 and isinstance(payload[3], int) else 0
            scene2_clips.insert(idx, new_row)
            return [[new_row]]
        if rpcid == UPDATE_SCENE_WORKFLOWS_RPC:
            return [payload[2]]
        if rpcid == COPY_SCENE_RPC:
            return [_raw_scene_hm(_SID_1, "Hero Copy"), scene2_clips]
        if rpcid == BATCH_DELETE_RPC:
            return []
        raise AssertionError(f"Unexpected RPC {rpcid}")

    _patch_direct_rpc(monkeypatch, handler, calls=calls)

    # Create with media UUID (resolved to _WF_SRC_1!) + initial trim
    created = await lumen_scenes.create_remote_scene(
        tmp_path,
        _PID,
        title="Created Scene",
        clip_ids=[_MEDIA_1],
        initial_trims=[(0.5, 3.0)],
        aspect_ratio="16:9",
    )
    assert created.scene_id == _SID_1
    create_call = next(c for c in calls if c[0] == CREATE_SCENE_RPC)
    assert create_call[1][1] == [_WF_SRC_1]
    assert any(c[0] == UPDATE_SCENE_WORKFLOWS_RPC for c in calls)

    # Reject image media UUID when creating a scene
    with pytest.raises(ConfigurationError, match="expected a video"):
        await lumen_scenes.create_remote_scene(tmp_path, _PID, clip_ids=[_MEDIA_IMG])

    # Edit: rename + aspect + favorite + add-clip at 0 + split + trim + remove
    req = SceneEditRequest(
        title="Renamed",
        aspect_ratio="9:16",
        favorite=True,
        add_clips=(_MEDIA_1,),
        insert_at=0,
        split_spec=("0", 2.0),
        trims=(("0", 0.5, 1.5),),
        rm_clips=("2",),
    )
    edited = await lumen_scenes.edit_remote_scene(tmp_path, _SID_2, _PID, req)
    assert edited.title == "Renamed"
    assert edited.is_favorited is True
    rpc_names = [c[0] for c in calls]
    assert UPDATE_SCENE_RPC in rpc_names
    assert ADD_WORKFLOWS_TO_SCENE_RPC in rpc_names
    assert UPDATE_SCENE_WORKFLOWS_RPC in rpc_names

    # Copy
    copied = await lumen_scenes.copy_remote_scene(tmp_path, _SID_2, _PID)
    assert copied.title == "Hero Copy"

    # Soft-trash
    trashed = await lumen_scenes.delete_remote_scene(tmp_path, _SID_2, _PID, archive=True)
    assert trashed.archived is True
    assert trashed.deleted is False
    assert trashed.permanent is False

    # Permanent delete via cz8Z4b slot 4
    removed = await lumen_scenes.delete_remote_scene(tmp_path, _SID_2, _PID, archive=False)
    assert removed.permanent is True
    assert removed.deleted is True
    del_call = next(c for c in calls if c[0] == BATCH_DELETE_RPC)
    assert del_call[1] == [None, None, _PID, None, [_SID_2]]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_export_remote_scene_720p_direct_and_concat_and_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[str, Any, str]] = []
    poll_count = 0
    zzl0ze = _sample_zzl0ze()

    def handler(rpcid: str, payload: Any, _path: str) -> Any:
        nonlocal poll_count
        if rpcid == "Zzl0ze":
            return zzl0ze
        if rpcid == GET_SCENE_WORKFLOWS_RPC:
            if payload[0] == _SID_1:
                return [[_raw_scene_wf(_SWF_3, _SID_1, media_id=_MEDIA_1, position=0)]]
            return [
                [
                    _raw_scene_wf(_SWF_1, _SID_2, media_id=_MEDIA_1, position=0),
                    _raw_scene_wf(_SWF_2, _SID_2, media_id=_MEDIA_2, position=1),
                ]
            ]
        if rpcid == GET_MEDIA_RPC:
            return [_raw_video_media_row(_MEDIA_1, _WF_SRC_1)]
        if rpcid == CONCAT_SUBMIT_RPC:
            return [None, [["projects/p/jobs/concat-1"]]]
        if rpcid == CONCAT_POLL_RPC:
            poll_count += 1
            if poll_count == 1:
                return [2]
            return [3, None, None, None, _MP4_B64]
        raise AssertionError(f"Unexpected RPC {rpcid}")

    _patch_direct_rpc(monkeypatch, handler, calls=calls)

    async def fake_download_single(
        _client: Any,
        _headers: dict[str, str],
        _caller: Any,
        _clip: RemoteSceneClip,
        _pid: str,
    ) -> bytes:
        return _MP4_BYTES

    monkeypatch.setattr(lumen_scenes, "_download_single_clip_direct", fake_download_single)

    # 1. Single untrimmed clip at 720p -> direct_as29s (0 credits)
    out1 = tmp_path / "solo.mp4"
    res1 = await lumen_scenes.export_remote_scene(
        tmp_path, _SID_1, _PID, resolution="720p", out_file=out1, poll_interval=0.0
    )
    assert isinstance(res1, SceneExportResult)
    assert res1.method == "direct_as29s"
    assert res1.credits_spent == 0
    assert out1.read_bytes() == _MP4_BYTES
    _assert_no_signed_urls(res1.to_dict())

    # 2. Multi-clip at 720p -> concat_gjqltd (0 credits, polls active -> success)
    out2 = tmp_path / "hero.mp4"
    res2 = await lumen_scenes.export_remote_scene(
        tmp_path, _SID_2, _PID, resolution="720p", out_file=out2, poll_interval=0.0
    )
    assert isinstance(res2, SceneExportResult)
    assert res2.method == "concat_gjqltd"
    assert res2.credits_spent == 0
    assert poll_count == 2
    assert out2.read_bytes() == _MP4_BYTES
    _assert_no_signed_urls(res2.to_dict())

    # 3. Single clip 4k dry-run & fail-closed --max-credits 0
    async def fake_upsample_quote(_caller: Any, resolution: str) -> tuple[int, int | None]:
        return (50 if resolution == "4k" else 0), 26

    monkeypatch.setattr(lumen_scenes, "_fetch_upsample_quote", fake_upsample_quote)

    # Multi-clip at 4k -> honest ConfigurationError
    with pytest.raises(ConfigurationError, match="multi-clip scenes"):
        await lumen_scenes.export_remote_scene(
            tmp_path, _SID_2, _PID, resolution="4k", dry_run=True
        )

    plan_4k = await lumen_scenes.export_remote_scene(
        tmp_path, _SID_1, _PID, resolution="4k", max_credits=0, dry_run=True
    )
    assert isinstance(plan_4k, SceneExportPlan)
    assert plan_4k.quoted_credits == 50
    assert plan_4k.within_credit_cap is False
    assert plan_4k.account_credits == 26
    _assert_no_signed_urls(plan_4k.to_dict())

    # Fail-closed before any FlowApiClient launch when max_credits=0!
    monkeypatch.setattr(
        lumen_scenes,
        "FlowApiClient",
        lambda **_kw: (_ for _ in ()).throw(AssertionError("FlowApiClient must NOT launch!")),
    )
    with pytest.raises(CreditCapExceededError):
        await lumen_scenes.export_remote_scene(
            tmp_path, _SID_1, _PID, resolution="4k", max_credits=0, dry_run=False
        )

    # Insufficient balance guard (balance 26 < 50) also blocks BEFORE FlowApiClient launch!
    with pytest.raises(InsufficientCreditsError, match="Insufficient credits"):
        await lumen_scenes.export_remote_scene(
            tmp_path, _SID_1, _PID, resolution="4k", max_credits=100, dry_run=False
        )


# This is made by Lumen.
def test_quote_upsample_credits_and_export_path_resolution(tmp_path: Path) -> None:
    htrjv = _sample_htrjv_upsampler(cost_1080p=0, cost_4k=50)
    assert lumen_scenes._quote_upsample_credits(htrjv, resolution="1080p", service_tier=3) == (
        "veo_3_1_upsampler_1080p",
        0,
    )
    assert lumen_scenes._quote_upsample_credits(htrjv, resolution="4k", service_tier=3) == (
        "veo_3_1_upsampler_4k",
        50,
    )

    assert lumen_scenes.resolve_scene_export_path(
        scene_id=_SID_1, out_file=tmp_path / "cut", out_dir=None, output_dir=tmp_path
    ) == (tmp_path / "cut.mp4")
    assert lumen_scenes.resolve_scene_export_path(
        scene_id=_SID_1, out_file=None, out_dir=tmp_path / "dir", output_dir=tmp_path
    ) == (tmp_path / "dir" / f"{_SID_1}.mp4")
    assert lumen_scenes.resolve_scene_export_path(
        scene_id=_SID_1, out_file=None, out_dir=None, output_dir=tmp_path
    ) == (tmp_path / "scenes" / f"{_SID_1}.mp4")


# ---------------------------------------------------------------------------
# 5. CLI Subcommands & Windows Non-Interactive --yes Guard
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _setup_cli_profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    pdir = tmp_path / "profile"
    pdir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(cli_scene_lumen, "_resolve_profile", lambda _p=None: "test-prof")
    monkeypatch.setattr(cli_scene_lumen, "_make_provider_dir", lambda _n: pdir)
    monkeypatch.setattr(cli_scene, "_resolve_profile", lambda _p=None: "test-prof")
    monkeypatch.setattr(cli_scene, "_make_provider_dir", lambda _n: pdir)
    return pdir


# This is made by Lumen.
def _sample_remote_scene() -> RemoteScene:
    return RemoteScene(
        scene_id=_SID_2,
        project_id=_PID,
        title="Hero Scene",
        aspect_ratio="16:9",
        aspect_code=2,
        is_favorited=True,
        clips=(
            RemoteSceneClip(_SWF_1, _SID_2, _MEDIA_1, "Opening", 0, 0.0, 6.0, 6.0),
            RemoteSceneClip(_SWF_2, _SID_2, _MEDIA_2, "Closing", 1, 1.5, 5.5, 8.0),
        ),
    )


# This is made by Lumen.
def test_should_use_flow_scenes_respects_host_and_monkeypatch() -> None:
    auto_settings = Settings(flow_host="auto")
    labs_settings = Settings(flow_host="labs.google")
    assert cli_scene_lumen.should_use_flow_scenes(
        flow_client_cls=FlowApiClient,
        real_flow_client_cls=FlowApiClient,
        settings=auto_settings,
    )
    assert not cli_scene_lumen.should_use_flow_scenes(
        flow_client_cls=FlowApiClient,
        real_flow_client_cls=FlowApiClient,
        settings=labs_settings,
    )
    assert cli_scene_lumen.should_use_flow_scenes(
        flow_client_cls=FlowApiClient,
        real_flow_client_cls=FlowApiClient,
        settings=labs_settings,
        force_remote=True,
    )
    assert not cli_scene_lumen.should_use_flow_scenes(
        flow_client_cls=object,
        real_flow_client_cls=FlowApiClient,
        settings=auto_settings,
    )


# This is made by Lumen.
def test_cli_scene_list_and_show(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_cli_profile(tmp_path, monkeypatch)
    sample = _sample_remote_scene()

    async def fake_list(_pdir: Path, _pid: str, *, include_archived: bool = False) -> list[Any]:
        assert include_archived is False
        return [sample]

    async def fake_show(_pdir: Path, ref: str, _pid: str) -> RemoteScene:
        assert ref == _SID_2
        return sample

    monkeypatch.setattr(lumen_scenes, "list_remote_scenes", fake_list)
    monkeypatch.setattr(lumen_scenes, "show_remote_scene", fake_show)

    runner = CliRunner()
    res_list = runner.invoke(main, ["scene", "list", "--project", _PID, "--json"])
    assert res_list.exit_code == 0, res_list.output
    list_doc = json.loads(res_list.output)
    assert list_doc["total"] == 1
    assert list_doc["scenes"][0]["scene_id"] == _SID_2
    _assert_no_signed_urls(list_doc)

    res_id = runner.invoke(main, ["scene", "list", "--project", _PID, "-o", "id"])
    assert res_id.exit_code == 0
    assert res_id.output.strip() == _SID_2

    res_show = runner.invoke(main, ["scene", "show", _SID_2, "--project", _PID, "--json"])
    assert res_show.exit_code == 0, res_show.output
    show_doc = json.loads(res_show.output)
    assert show_doc["scene_id"] == _SID_2
    assert show_doc["clip_count"] == 2
    assert len(show_doc["workflows"]) == 2
    _assert_no_signed_urls(show_doc)

    # Legacy --scene option also works
    res_legacy_opt = runner.invoke(
        main, ["scene", "show", "--scene", _SID_2, "--project", _PID, "-o", "id"]
    )
    assert res_legacy_opt.exit_code == 0
    assert res_legacy_opt.output.strip() == _SID_2

    # Missing scene id or conflicting positional + --scene exits 2
    assert runner.invoke(main, ["scene", "show", "--project", _PID]).exit_code == 2
    assert (
        runner.invoke(
            main, ["scene", "show", _SID_1, "--scene", _SID_2, "--project", _PID]
        ).exit_code
        == 2
    )


# This is made by Lumen.
def test_cli_scene_create_migrated_empty_and_with_clips(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_cli_profile(tmp_path, monkeypatch)
    captured: dict[str, Any] = {}

    async def fake_create(
        _pdir: Path,
        project_id: str,
        *,
        title: str | None = None,
        clip_ids: Any = (),
        initial_trims: Any = (),
        aspect_ratio: str | None = None,
        **_kw: Any,
    ) -> RemoteScene:
        captured["project_id"] = project_id
        captured["title"] = title
        captured["clip_ids"] = list(clip_ids)
        captured["initial_trims"] = list(initial_trims)
        captured["aspect_ratio"] = aspect_ratio
        return _sample_remote_scene()

    class _NoopRec:
        def record_scene(self, **_kw: Any) -> str:
            return "r1"

        def close(self) -> None:
            pass

    monkeypatch.setattr(lumen_scenes, "create_remote_scene", fake_create)
    monkeypatch.setattr(
        cli_scene_lumen.OperationRecorder,
        "open",
        classmethod(lambda cls, _s: _NoopRec()),
    )

    runner = CliRunner()
    res = runner.invoke(
        main,
        [
            "scene",
            "create",
            "--project",
            _PID,
            "--title",
            "My Scene",
            "--aspect",
            "16:9",
            "--clip",
            f"{_MEDIA_1}:0.5-3.0",
            "--json",
        ],
    )
    assert res.exit_code == 0, res.output
    doc = json.loads(res.output)
    assert doc["scene_id"] == _SID_2
    assert captured["title"] == "My Scene"
    assert captured["clip_ids"] == [_MEDIA_1]
    assert captured["initial_trims"] == [(0.5, 3.0)]
    assert captured["aspect_ratio"] == "16:9"
    _assert_no_signed_urls(doc)


# This is made by Lumen.
def test_cli_scene_edit_validation_and_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_cli_profile(tmp_path, monkeypatch)
    seen: dict[str, Any] = {}

    async def fake_edit(
        _pdir: Path, scene_ref: str, project_id: str, req: SceneEditRequest
    ) -> RemoteScene:
        seen["scene_ref"] = scene_ref
        seen["project_id"] = project_id
        seen["req"] = req
        return _sample_remote_scene()

    monkeypatch.setattr(lumen_scenes, "edit_remote_scene", fake_edit)
    runner = CliRunner()

    # Error paths (exit 2 before network)
    assert runner.invoke(main, ["scene", "edit", _SID_2, "--project", _PID]).exit_code == 2
    assert (
        runner.invoke(
            main, ["scene", "edit", _SID_2, "--project", _PID, "--title", "X", "--at", "0"]
        ).exit_code
        == 2
    )
    assert (
        runner.invoke(
            main, ["scene", "edit", _SID_2, "--project", _PID, "--trim", "0:5:2"]
        ).exit_code
        == 2
    )
    assert (
        runner.invoke(
            main, ["scene", "edit", _SID_2, "--project", _PID, "--split", "0:-1"]
        ).exit_code
        == 2
    )

    # Happy path with all flags
    res = runner.invoke(
        main,
        [
            "scene",
            "edit",
            _SID_2,
            "--project",
            _PID,
            "--title",
            "Final Cut",
            "--aspect",
            "9:16",
            "--favorite",
            "--add-clip",
            _MEDIA_1,
            "--at",
            "0",
            "--split",
            "0:2.5",
            "--trim",
            "0:0.5:2.0",
            "--reorder",
            "1,0",
            "--rm-clip",
            "2",
            "--json",
        ],
    )
    assert res.exit_code == 0, res.output
    doc = json.loads(res.output)
    assert doc["scene_id"] == _SID_2
    req = seen["req"]
    assert isinstance(req, SceneEditRequest)
    assert req.title == "Final Cut"
    assert req.aspect_ratio == "9:16"
    assert req.favorite is True
    assert req.add_clips == (_MEDIA_1,)
    assert req.insert_at == 0
    assert req.split_spec == ("0", 2.5)
    assert req.trims == (("0", 0.5, 2.0),)
    assert req.reorder == ("1", "0")
    assert req.rm_clips == ("2",)


# This is made by Lumen.
def test_cli_scene_rm_windows_yes_guard_and_modes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_cli_profile(tmp_path, monkeypatch)
    deleted_calls: list[tuple[str, bool]] = []

    async def fake_delete(
        _pdir: Path, scene_ref: str, project_id: str, *, archive: bool = False
    ) -> SceneDeleteResult:
        deleted_calls.append((scene_ref, archive))
        return SceneDeleteResult(
            scene_id=_SID_2,
            project_id=project_id,
            title="Hero Scene",
            deleted=not archive,
            permanent=not archive,
            archived=archive,
        )

    monkeypatch.setattr(lumen_scenes, "delete_remote_scene", fake_delete)
    monkeypatch.setattr(cli_scene_lumen, "_is_interactive", lambda: False)
    runner = CliRunner()

    # Non-interactive without --yes MUST exit 2 and emit RFC 9457 ProblemDetails in JSON mode
    res_block = runner.invoke(main, ["scene", "rm", _SID_2, "--project", _PID])
    assert res_block.exit_code == 2
    assert "--yes" in res_block.output
    assert deleted_calls == []

    res_block_json = runner.invoke(main, ["scene", "rm", _SID_2, "--project", _PID, "--json"])
    assert res_block_json.exit_code == 2
    problem = json.loads(res_block_json.output)
    assert problem["status"] == 400
    assert problem["title"] == "Confirmation required"
    assert deleted_calls == []

    # Interactive prompt declined -> exit 0, no delete
    monkeypatch.setattr(cli_scene_lumen, "_is_interactive", lambda: True)
    res_decline = runner.invoke(main, ["scene", "rm", _SID_2, "--project", _PID], input="n\n")
    assert res_decline.exit_code == 0
    assert "Aborted" in res_decline.output
    assert deleted_calls == []

    # --yes permanent delete
    res_perm = runner.invoke(main, ["scene", "rm", _SID_2, "--project", _PID, "--yes", "--json"])
    assert res_perm.exit_code == 0, res_perm.output
    perm_doc = json.loads(res_perm.output)
    assert perm_doc["permanent"] is True
    assert perm_doc["deleted"] is True

    # --trash --yes soft archive
    res_trash = runner.invoke(
        main, ["scene", "rm", _SID_2, "--project", _PID, "--trash", "--yes", "--json"]
    )
    assert res_trash.exit_code == 0, res_trash.output
    trash_doc = json.loads(res_trash.output)
    assert trash_doc["archived"] is True
    assert deleted_calls == [(_SID_2, False), (_SID_2, True)]


# This is made by Lumen.
def test_cli_scene_export_dry_run_live_and_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_cli_profile(tmp_path, monkeypatch)
    out_mp4 = tmp_path / "exported.mp4"

    async def fake_export(
        _pdir: Path,
        scene_ref: str,
        project_id: str,
        *,
        resolution: str = "720p",
        out_file: Path | None = None,
        out_dir: Path | None = None,
        max_credits: int | None = None,
        dry_run: bool = False,
    ) -> SceneExportPlan | SceneExportResult:
        target = out_file or ((out_dir or tmp_path) / f"{scene_ref}.mp4")
        if dry_run:
            return SceneExportPlan(
                scene_id=_SID_2,
                project_id=project_id,
                title="Hero Scene",
                resolution="720p",
                method="concat_gjqltd",
                rpc_ids=(CONCAT_SUBMIT_RPC, CONCAT_POLL_RPC),
                clip_count=2,
                composed_duration_s=10.0,
                quoted_credits=0,
                max_credits=max_credits,
                within_credit_cap=True,
                account_credits=26,
                output_path=str(target),
            )
        target.write_bytes(_MP4_BYTES)
        return SceneExportResult(
            scene_id=_SID_2,
            project_id=project_id,
            title="Hero Scene",
            resolution="720p",
            method="concat_gjqltd",
            rpc_ids=(CONCAT_SUBMIT_RPC, CONCAT_POLL_RPC),
            path=target,
            size_bytes=len(_MP4_BYTES),
            clip_count=2,
            composed_duration_s=10.0,
            credits_spent=0,
            transport="direct_http",
        )

    monkeypatch.setattr(lumen_scenes, "export_remote_scene", fake_export)
    runner = CliRunner()

    # --out-file + --out mutual exclusion exits 2
    assert (
        runner.invoke(
            main,
            [
                "scene",
                "export",
                _SID_2,
                "--project",
                _PID,
                "--out-file",
                str(out_mp4),
                "--out",
                str(tmp_path),
            ],
        ).exit_code
        == 2
    )

    # Negative --max-credits exits 2
    assert (
        runner.invoke(
            main,
            ["scene", "export", _SID_2, "--project", _PID, "--max-credits", "-1"],
        ).exit_code
        == 2
    )

    # Dry-run JSON
    res_dry = runner.invoke(
        main,
        ["scene", "export", _SID_2, "--project", _PID, "--dry-run", "--json"],
    )
    assert res_dry.exit_code == 0, res_dry.output
    dry_doc = json.loads(res_dry.output)
    assert dry_doc["dry_run"] is True
    assert dry_doc["quoted_credits"] == 0
    _assert_no_signed_urls(dry_doc)

    # Live export writes file
    res_exp = runner.invoke(
        main,
        [
            "scene",
            "export",
            _SID_2,
            "--project",
            _PID,
            "--out-file",
            str(out_mp4),
            "--json",
        ],
    )
    assert res_exp.exit_code == 0, res_exp.output
    exp_doc = json.loads(res_exp.output)
    assert exp_doc["credits_spent"] == 0
    assert exp_doc["size_bytes"] == len(_MP4_BYTES)
    assert out_mp4.exists()
    _assert_no_signed_urls(exp_doc)

    # Overwrite guard blocks without --force, succeeds with --force
    assert (
        runner.invoke(
            main,
            ["scene", "export", _SID_2, "--project", _PID, "--out-file", str(out_mp4)],
        ).exit_code
        == 2
    )
    res_force = runner.invoke(
        main,
        [
            "scene",
            "export",
            _SID_2,
            "--project",
            _PID,
            "--out-file",
            str(out_mp4),
            "--force",
            "-o",
            "id",
        ],
    )
    assert res_force.exit_code == 0
    assert res_force.output.strip() == str(out_mp4)
