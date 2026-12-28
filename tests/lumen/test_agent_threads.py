"""Tier 1 unit & wire tests for Epic 2, Slice 2.1: Flow Agent Threads CRUD.

# This is made by Lumen.

Covers:
1. Pure wire payload builders (`mrlkwd`, `GN0Bre`, `TunYMc`, `Dcn2Le`).
2. Anonymized captured response fixtures (`mrlkwd` single-page & paginated, `GN0Bre`
   text-only, image generation with `@media` refs, video generation with `@Character`
   refs & credit-permission gate, workspace side-effect actions, legacy `turn[1]` fallback).
3. Zero signed URL leakage across DTO serialization and CLI `--json` output.
4. Direct HTTP execution, pagination + `--limit`, cross-project 404 ownership checks,
   HTTP 429/503/gRPC errors, and transparent Playwright `EVAL_FETCH_JS` fallback.
5. CLI subcommands (`agent thread list|show|rename|rm`) in `table`, `json`, and `id`
   modes, Windows cp1252-safe console rendering, and Windows `GetConsoleMode`
   non-interactive `--yes` guard (exit `2`).
"""

# This is made by Lumen.
from __future__ import annotations

import json
import sys
import types
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from click.testing import CliRunner

from gflow_cli import _cli_lumen_helpers, cli_agent
from gflow_cli.api import flow_wire
from gflow_cli.api.flow_wire import Tokens, WireFallbackReason, WireReadUnavailable
from gflow_cli.api.transports import _lumen_wire, lumen_agent_threads
from gflow_cli.cli import main
from gflow_cli.config import Settings
from gflow_cli.errors import FlowApiError, NetworkError, RateLimitError, WireFormatError

_PID = "11111111-1111-4111-8111-111111111111"
_TID_1 = "aaaaaaaa-1111-4111-8111-111111111111"
_TID_2 = "aaaaaaaa-2222-4222-8222-222222222222"
_TID_3 = "aaaaaaaa-3333-4333-8333-333333333333"
_TID_MISSING = "99999999-9999-4999-8999-999999999999"

_MID_REF = "bbbbbbbb-0000-4000-8000-000000000001"
_MID_OUT_1 = "bbbbbbbb-1111-4111-8111-111111111111"
_MID_OUT_2 = "bbbbbbbb-2222-4222-8222-222222222222"
_MID_VID_1 = "bbbbbbbb-3333-4333-8333-333333333333"
_WF_1 = "cccccccc-1111-4111-8111-111111111111"
_WF_2 = "cccccccc-2222-4222-8222-222222222222"
_WF_VID = "cccccccc-3333-4333-8333-333333333333"
_CHAR_1 = "dddddddd-1111-4111-8111-111111111111"

_SIGNED_SECRET_URL = (
    "https://flow-content.google/image/bbbbbbbb-1111-4111-8111-111111111111"
    "?Expires=1795912907&KeyName=labs-flow-prod-cdn-key&Signature=super-secret-sig"
)


# This is made by Lumen.
def _pb_str(val: str) -> list[Any]:
    return [None, None, val]


# This is made by Lumen.
def _pb_struct(mapping: dict[str, Any]) -> list[Any]:
    return [[[k, _pb_val(v)] for k, v in mapping.items()]]


# This is made by Lumen.
def _pb_val(val: Any) -> list[Any]:
    if val is None:
        return [0]
    if isinstance(val, bool):
        return [None, None, None, val]
    if isinstance(val, int | float):
        return [None, val]
    if isinstance(val, str):
        return _pb_str(val)
    if isinstance(val, dict):
        return [None, None, None, None, _pb_struct(val)]
    if isinstance(val, list):
        return [None, None, None, None, None, [[_pb_val(item) for item in val]]]
    raise TypeError(type(val))


# This is made by Lumen.
def _a2ui_text_struct(text: str) -> list[Any]:
    return _pb_struct(
        {
            "surfaceUpdate": {
                "surfaceId": "main",
                "components": [
                    {
                        "id": "text-1",
                        "component": {"Text": {"text": {"literalString": text}}},
                    }
                ],
            }
        }
    )


# This is made by Lumen.
def _a2ui_gallery_struct(media_id: str, kind: str, label: str, aspect: str) -> list[Any]:
    return _pb_struct(
        {
            "surfaceUpdate": {
                "surfaceId": "main",
                "components": [
                    {
                        "id": "gallery-options",
                        "component": {
                            "MultipleChoice": {
                                "options": [
                                    {
                                        "label": {"literalString": label},
                                        kind: {"literalString": media_id},
                                        "description": {"literalString": label},
                                        "aspectRatio": {"literalString": aspect},
                                    }
                                ]
                            }
                        },
                    }
                ],
            }
        }
    )


# This is made by Lumen.
def _make_event(event_id: str, epoch_s: int, field_num: int, payload: Any) -> list[Any]:
    row: list[Any] = [None] * max(field_num, 2)
    row[0] = event_id
    row[1] = [epoch_s, 0]
    row[field_num - 1] = payload
    return row


# This is made by Lumen.
def _wrap_wrb(rpcid: str, payload: Any) -> str:
    inner = json.dumps(payload, separators=(",", ":"))
    frame = json.dumps([["wrb.fr", rpcid, inner, None, None, None, "generic"]])
    return f")]}}'\n\n{len(frame)}\n{frame}\n"


# This is made by Lumen.
def _wrap_grpc_error(rpcid: str, code: int) -> str:
    frame = json.dumps([["wrb.fr", rpcid, None, None, None, [code], "generic"]])
    return f")]}}'\n\n{len(frame)}\n{frame}\n"


# Anonymized captured fixtures matching flow.google.com wire schemas.
_MRLKWD_PAGE_1: list[Any] = [
    [
        [_TID_1, ["Sunlit Lemon Concepts", [1795883943, 0], [1795883972, 0], None, 1]],
        [_TID_2, ["Video Character Swap", [1795891135, 0], [1795891164, 0], None, 1]],
    ],
    "next-token-page-2",
]

_MRLKWD_PAGE_2: list[Any] = [
    [
        [_TID_3, ["Asset Renaming Session", [1795884025, 0], [1795884033, 0], None, 1]],
    ]
]

_GN0BRE_RICH_FIXTURE: list[Any] = [
    [_TID_1, ["Sunlit Lemon Concepts", [1795883943, 0], [1795883972, 0], None, 1]],
    [
        # Turn 1: image generation with @media mention, two Jsc status updates, and signed URL trap
        [
            [
                [
                    [
                        ["Make 2 stills from "],
                        [None, [[_MID_REF, "Yellow lemon plate"]]],
                        [f" ignoring {_SIGNED_SECRET_URL}"],
                    ]
                ],
                [[_MID_REF, "Yellow lemon plate"]],
            ],
            [],
            [
                _make_event(
                    "ev-1",
                    1795883947,
                    19,
                    [
                        [
                            _a2ui_text_struct(
                                f"Generating 2 images now. Preview: {_SIGNED_SECRET_URL}"
                            )
                        ]
                    ],
                ),
                _make_event(
                    "ev-2",
                    1795883948,
                    20,
                    [
                        _MID_OUT_1,
                        1,
                        1,
                        "3:4",
                        "\N{BANANA} Nano Banana 2.1",
                        None,
                        None,
                        None,
                        _WF_1,
                        None,
                        [_MID_REF],
                        None,
                        None,
                        "Lemon beside herb",
                    ],
                ),
                _make_event(
                    "ev-3",
                    1795883968,
                    20,
                    [
                        _MID_OUT_1,
                        3,
                        1,
                        "3:4",
                        "\N{BANANA} Nano Banana 2.1",
                        None,
                        None,
                        None,
                        _WF_1,
                        None,
                        [_MID_REF],
                        None,
                        None,
                        "Lemon beside herb",
                        "BELUGA",
                    ],
                ),
                _make_event(
                    "ev-4",
                    1795883969,
                    19,
                    [
                        [
                            _a2ui_gallery_struct(_MID_OUT_1, "image", "Lemon beside herb", "3:4"),
                            _a2ui_gallery_struct(_MID_OUT_2, "image", "Lemon beside glass", "3:4"),
                        ]
                    ],
                ),
                _make_event(
                    "ev-5",
                    1795883971,
                    19,
                    [[_a2ui_text_struct("Generated 2 images as requested.")]],
                ),
            ],
            None,
            2,
            "turn-uuid-1",
        ],
        # Turn 2: video with @Character mention, credit gate + approval, and rename action
        [
            [
                [
                    [
                        ["Replace her with "],
                        [None, [None, None, [_CHAR_1, "Penny"]]],
                        [" and rename it."],
                    ]
                ],
                [[_MID_REF]],
                None,
                [[_CHAR_1, "Penny"]],
            ],
            [],
            [
                _make_event("ev-think", 1795891140, 10, ["Internal reasoning", False, 2]),
                _make_event("ev-txt-part", 1795891140, 10, ["Working...", True, 1]),
                _make_event(
                    "ev-txt-final", 1795891141, 10, ["Requesting video permission.", False, 1]
                ),
                _make_event(
                    "ev-perm",
                    1795891141,
                    15,
                    [
                        "credit_perm_1",
                        "This will generate 1 video, costing 18 credits. Do you want to proceed?",
                        18,
                        ["VIDEO_GENERATION"],
                        None,
                        1,
                        [1795891431, 0],
                    ],
                ),
                _make_event(
                    "ev-vid",
                    1795891155,
                    20,
                    [
                        _MID_VID_1,
                        6,
                        2,
                        "9:16",
                        "Omni 1.2 Flash",
                        None,
                        None,
                        None,
                        _WF_VID,
                        None,
                        None,
                        [_CHAR_1],
                        None,
                        "Penny waves at camera",
                        "macaron_cookie_r2v_6s",
                    ],
                ),
                _make_event("ev-rename", 1795891160, 16, [_WF_1, "Hero Lemon"]),
                _make_event("ev-col", 1795891161, 17, ["col-1", "Favorites", 1]),
                _make_event("ev-brief", 1795891162, 23, [[]]),
            ],
            [["credit_perm_1", True, 1]],
            2,
            "turn-uuid-2",
        ],
    ],
]

_GN0BRE_LEGACY_TURN_FIXTURE: list[Any] = [
    [_TID_3, ["Legacy Turn Thread", [1795884000, 0], [1795884010, 0], None, 1]],
    [
        [
            [[[["Say OK"]]]],
            [
                [
                    _pb_struct(
                        {
                            "a2ui": [
                                {
                                    "surfaceUpdate": {
                                        "surfaceId": "main",
                                        "components": [
                                            {
                                                "id": "t1",
                                                "component": {
                                                    "Text": {"text": {"literalString": "OK"}}
                                                },
                                            }
                                        ],
                                    }
                                }
                            ]
                        }
                    )
                ]
            ],
            [],
            None,
            2,
            "legacy-turn-1",
        ]
    ],
]


# ---------------------------------------------------------------------------
# 1. Payload builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_payload_builders() -> None:
    assert lumen_agent_threads.build_list_threads_payload(_PID) == [_PID]
    assert lumen_agent_threads.build_list_threads_payload(_PID, page_size=20) == [_PID, 20]
    assert lumen_agent_threads.build_list_threads_payload(
        _PID, page_size=20, page_token="tok-1"
    ) == [_PID, 20, "tok-1"]
    assert lumen_agent_threads.build_get_thread_payload(_TID_1) == [_TID_1]
    assert lumen_agent_threads.build_rename_thread_payload(_TID_1, "New Title", _PID) == [
        _TID_1,
        "New Title",
        _PID,
    ]
    assert lumen_agent_threads.build_delete_thread_payload(_TID_1) == [_TID_1]


# ---------------------------------------------------------------------------
# 2. Pure parsers & zero signed URL leakage
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_parse_list_threads_page_empty_and_paginated() -> None:
    empty_rows, empty_tok = lumen_agent_threads.parse_list_threads_page(_PID, [])
    assert empty_rows == []
    assert empty_tok is None

    rows, token = lumen_agent_threads.parse_list_threads_page(_PID, _MRLKWD_PAGE_1)
    assert len(rows) == 2
    assert token == "next-token-page-2"
    assert rows[0].thread_id == _TID_1
    assert rows[0].project_id == _PID
    assert rows[0].title == "Sunlit Lemon Concepts"
    assert rows[0].state == "active"
    assert rows[0].created_at is not None and rows[0].created_at.endswith("Z")
    assert rows[0].updated_at is not None and rows[0].updated_at.endswith("Z")

    with pytest.raises(WireFormatError):
        lumen_agent_threads.parse_list_threads_page(_PID, "not-a-list")


# This is made by Lumen.
def test_parse_thread_detail_turns_outputs_permissions_actions_and_no_signed_urls() -> None:
    detail = lumen_agent_threads.parse_thread_detail(_PID, _GN0BRE_RICH_FIXTURE)
    assert detail.thread.thread_id == _TID_1
    assert detail.thread.title == "Sunlit Lemon Concepts"
    assert len(detail.turns) == 2
    assert detail.output_media_ids == (_MID_OUT_1, _MID_OUT_2, _MID_VID_1)
    assert detail.output_workflow_ids == (_WF_1, _WF_VID)

    t1 = detail.turns[0]
    assert t1.turn_index == 1
    assert t1.turn_id == "turn-uuid-1"
    assert t1.state == "completed"
    assert "@Yellow lemon plate" in t1.user_text
    assert "Generating 2 images now." in t1.assistant_text
    assert "Generated 2 images as requested." in t1.assistant_text
    assert len(t1.references) == 1
    assert t1.references[0].kind == "media"
    assert t1.references[0].id == _MID_REF
    assert len(t1.outputs) == 2
    assert t1.outputs[0].media_id == _MID_OUT_1
    assert t1.outputs[0].workflow_id == _WF_1
    assert t1.outputs[0].status == "success"
    assert t1.outputs[0].model_key == "BELUGA"
    assert t1.outputs[0].reference_media_ids == (_MID_REF,)
    assert t1.outputs[1].media_id == _MID_OUT_2
    assert t1.outputs[1].media_type == "image"

    t2 = detail.turns[1]
    assert t2.turn_index == 2
    assert "@Penny" in t2.user_text
    # Thinking text (type=2) excluded; assistant text kept
    assert "Internal reasoning" not in t2.assistant_text
    assert "Requesting video permission." in t2.assistant_text
    assert {r.kind for r in t2.references} == {"media", "character"}
    assert len(t2.permissions) == 1
    perm = t2.permissions[0]
    assert perm.permission_id == "credit_perm_1"
    assert perm.credits == 18
    assert perm.video_count == 1
    assert perm.approved is True
    assert perm.approval_scope == "once"
    assert len(t2.outputs) == 1
    assert t2.outputs[0].media_id == _MID_VID_1
    assert t2.outputs[0].media_type == "video"
    assert t2.outputs[0].status == "scheduled"
    assert t2.outputs[0].reference_character_ids == (_CHAR_1,)
    assert [a.kind for a in t2.actions] == [
        "rename_workflow",
        "collection_add",
        "update_instructions",
    ]

    dumped = json.dumps(detail.to_dict())
    assert "flow-content.google" not in dumped
    assert "Signature=" not in dumped
    assert "super-secret-sig" not in dumped


# This is made by Lumen.
def test_parse_thread_detail_legacy_turn_fallback_and_errors() -> None:
    detail = lumen_agent_threads.parse_thread_detail(_PID, _GN0BRE_LEGACY_TURN_FIXTURE)
    assert len(detail.turns) == 1
    assert detail.turns[0].user_text == "Say OK"
    assert detail.turns[0].assistant_text == "OK"

    with pytest.raises(WireFormatError):
        lumen_agent_threads.parse_thread_detail(_PID, [])


# This is made by Lumen.
def test_parse_rename_and_delete_responses() -> None:
    renamed_payload = [[_TID_1, ["Updated Title", [1795883943, 0], [1795904105, 0], None, 1]]]
    summary = lumen_agent_threads.parse_rename_thread_response(
        renamed_payload, expected_thread_id=_TID_1, project_id=_PID
    )
    assert summary.thread_id == _TID_1
    assert summary.title == "Updated Title"

    with pytest.raises(WireFormatError, match="mismatch"):
        lumen_agent_threads.parse_rename_thread_response(
            renamed_payload, expected_thread_id=_TID_2, project_id=_PID
        )

    assert lumen_agent_threads.parse_delete_thread_response([]) is True
    with pytest.raises(WireFormatError):
        lumen_agent_threads.parse_delete_thread_response({"bad": True})


# ---------------------------------------------------------------------------
# 3. Direct HTTP & Playwright fallback transport tests
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _mock_direct_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    profile_dir = tmp_path / "profile_test"
    profile_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(_lumen_wire, "require_in_home", lambda _p: None)
    monkeypatch.setattr(flow_wire, "proxy_configured", lambda: False)
    monkeypatch.setattr(flow_wire, "user_agent", lambda _p: "Chrome/132")
    monkeypatch.setattr(
        flow_wire, "_read_cookies", AsyncMock(return_value=[("SID", "fake-cookie")])
    )
    monkeypatch.setattr(
        flow_wire,
        "shell_tokens",
        AsyncMock(return_value=Tokens(at="fake-at", fsid="12345", bl="boq_test")),
    )
    return profile_dir


# This is made by Lumen.
@pytest.mark.asyncio
async def test_direct_http_list_paginates_and_respects_limit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    profile_dir = _mock_direct_env(monkeypatch, tmp_path)
    calls: list[list[Any]] = []

    async def fake_post(self: Any, url: str, *, content: str, headers: dict[str, str]) -> Any:
        from urllib.parse import parse_qs

        req_json = json.loads(parse_qs(content)["f.req"][0])
        rpcid, inner = req_json[0][0][0], json.loads(req_json[0][0][1])
        assert rpcid == "mrlkwd"
        calls.append(inner)
        if len(calls) == 1:
            return httpx.Response(200, text=_wrap_wrb("mrlkwd", _MRLKWD_PAGE_1))
        return httpx.Response(200, text=_wrap_wrb("mrlkwd", _MRLKWD_PAGE_2))

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)

    rows = await lumen_agent_threads.list_agent_threads(
        profile_dir, _PID, settings=Settings(wire_reads=True)
    )
    assert [r.thread_id for r in rows] == [_TID_1, _TID_2, _TID_3]
    assert len(calls) == 2
    assert calls[1][2] == "next-token-page-2"

    calls.clear()
    limited = await lumen_agent_threads.list_agent_threads(
        profile_dir, _PID, limit=2, settings=Settings(wire_reads=True)
    )
    assert [r.thread_id for r in limited] == [_TID_1, _TID_2]
    assert len(calls) == 1


# This is made by Lumen.
@pytest.mark.asyncio
async def test_direct_http_show_rename_delete_and_not_found(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    profile_dir = _mock_direct_env(monkeypatch, tmp_path)
    seen_rpcs: list[str] = []

    async def fake_post(self: Any, url: str, *, content: str, headers: dict[str, str]) -> Any:
        from urllib.parse import parse_qs

        req_json = json.loads(parse_qs(content)["f.req"][0])
        rpcid = req_json[0][0][0]
        seen_rpcs.append(rpcid)
        if rpcid == "mrlkwd":
            return httpx.Response(200, text=_wrap_wrb("mrlkwd", _MRLKWD_PAGE_2))
        if rpcid == "GN0Bre":
            return httpx.Response(200, text=_wrap_wrb("GN0Bre", _GN0BRE_LEGACY_TURN_FIXTURE))
        if rpcid == "TunYMc":
            return httpx.Response(
                200,
                text=_wrap_wrb(
                    "TunYMc",
                    [[_TID_3, ["Renamed Session", [1795884025, 0], [1795904105, 0], None, 1]]],
                ),
            )
        if rpcid == "Dcn2Le":
            return httpx.Response(200, text=_wrap_wrb("Dcn2Le", []))
        raise AssertionError(f"unexpected rpcid {rpcid}")

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    cfg = Settings(wire_reads=True)

    detail = await lumen_agent_threads.get_agent_thread(profile_dir, _PID, _TID_3, settings=cfg)
    assert detail.thread.thread_id == _TID_3
    assert detail.turns[0].assistant_text == "OK"

    renamed = await lumen_agent_threads.rename_agent_thread(
        profile_dir, _PID, _TID_3, "Renamed Session", settings=cfg
    )
    assert renamed.title == "Renamed Session"

    deleted = await lumen_agent_threads.delete_agent_thread(profile_dir, _PID, _TID_3, settings=cfg)
    assert deleted.deleted is True
    assert deleted.thread_id == _TID_3

    with pytest.raises(FlowApiError) as exc_info:
        await lumen_agent_threads.delete_agent_thread(profile_dir, _PID, _TID_MISSING, settings=cfg)
    assert exc_info.value.status == 404
    assert exc_info.value.code == 5
    assert seen_rpcs == ["mrlkwd", "GN0Bre", "mrlkwd", "TunYMc", "mrlkwd", "Dcn2Le", "mrlkwd"]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_direct_http_rate_limit_and_network_errors(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    profile_dir = _mock_direct_env(monkeypatch, tmp_path)
    cfg = Settings(wire_reads=True)

    monkeypatch.setattr(
        httpx.AsyncClient, "post", AsyncMock(return_value=httpx.Response(429, text="throttled"))
    )
    with pytest.raises(RateLimitError):
        await lumen_agent_threads.list_agent_threads(profile_dir, _PID, settings=cfg)

    monkeypatch.setattr(
        httpx.AsyncClient, "post", AsyncMock(return_value=httpx.Response(503, text="unavailable"))
    )
    with pytest.raises(NetworkError):
        await lumen_agent_threads.list_agent_threads(profile_dir, _PID, settings=cfg)


# This is made by Lumen.
@pytest.mark.asyncio
async def test_playwright_fallback_when_wire_reads_disabled(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    profile_dir = tmp_path / "profile_pw"
    profile_dir.mkdir(parents=True, exist_ok=True)

    fake_page = MagicMock()
    fake_page.url = f"https://flow.google.com/project/{_PID}"

    async def fake_eval(script: str, arg: Any = None) -> Any:
        if arg is None:
            return {"at": "pw-at", "fsid": "999", "bl": "boq_pw"}
        return {"status": 200, "text": _wrap_wrb("mrlkwd", _MRLKWD_PAGE_2)}

    fake_page.evaluate = AsyncMock(side_effect=fake_eval)

    fake_client = MagicMock()
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=None)
    fake_client._checkout_page = AsyncMock(return_value=fake_page)
    fake_client._checkin_page = MagicMock()

    monkeypatch.setattr(lumen_agent_threads, "FlowApiClient", lambda **_kw: fake_client)

    rows = await lumen_agent_threads.list_agent_threads(
        profile_dir, _PID, settings=Settings(wire_reads=False)
    )
    assert [r.thread_id for r in rows] == [_TID_3]
    fake_client._checkin_page.assert_called_once_with(fake_page)


# This is made by Lumen.
@pytest.mark.asyncio
async def test_playwright_fallback_on_direct_http_401(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    profile_dir = _mock_direct_env(monkeypatch, tmp_path)
    monkeypatch.setattr(
        httpx.AsyncClient,
        "post",
        AsyncMock(side_effect=WireReadUnavailable(WireFallbackReason.HTTP_401)),
    )
    fake_page = MagicMock()
    fake_page.url = f"https://flow.google.com/project/{_PID}"
    fake_page.evaluate = AsyncMock(
        side_effect=[
            {"at": "pw-at", "fsid": "999", "bl": "boq_pw"},
            {"status": 200, "text": _wrap_wrb("mrlkwd", _MRLKWD_PAGE_2)},
        ]
    )
    fake_client = MagicMock()
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=None)
    fake_client._checkout_page = AsyncMock(return_value=fake_page)
    fake_client._checkin_page = MagicMock()
    monkeypatch.setattr(lumen_agent_threads, "FlowApiClient", lambda **_kw: fake_client)

    rows = await lumen_agent_threads.list_agent_threads(
        profile_dir, _PID, settings=Settings(wire_reads=True)
    )
    assert len(rows) == 1
    assert rows[0].thread_id == _TID_3


# This is made by Lumen.
@pytest.mark.asyncio
async def test_direct_grpc_not_found_raises_404(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    profile_dir = _mock_direct_env(monkeypatch, tmp_path)
    calls = 0

    async def fake_post(self: Any, url: str, *, content: str, headers: dict[str, str]) -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(200, text=_wrap_wrb("mrlkwd", _MRLKWD_PAGE_2))
        return httpx.Response(200, text=_wrap_grpc_error("GN0Bre", 5))

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    with pytest.raises(FlowApiError) as exc_info:
        await lumen_agent_threads.get_agent_thread(
            profile_dir, _PID, _TID_3, settings=Settings(wire_reads=True)
        )
    assert exc_info.value.status == 404
    assert exc_info.value.code == 5


# ---------------------------------------------------------------------------
# 4. CLI subcommands, output modes, cp1252 safety, and Windows --yes guard
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _patch_cli_profile(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from rich.console import Console

    monkeypatch.setattr(cli_agent, "_resolve_profile", lambda _p: "testprof")
    monkeypatch.setattr(cli_agent, "_make_provider_dir", lambda _p: tmp_path / "profile_testprof")
    monkeypatch.setattr(cli_agent, "console", Console(width=180))


# This is made by Lumen.
def test_cli_agent_thread_list_json_id_and_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_cli_profile(monkeypatch, tmp_path)
    summaries = [
        lumen_agent_threads.AgentThreadSummary(
            thread_id=_TID_1,
            project_id=_PID,
            title="\N{BANANA} Lemon Thread",
            state="active",
            created_at="2026-11-28T10:00:00Z",
            updated_at="2026-11-28T10:05:00Z",
        ),
        lumen_agent_threads.AgentThreadSummary(
            thread_id=_TID_2,
            project_id=_PID,
            title="Second Thread",
            state="active",
            created_at="2026-11-28T11:00:00Z",
            updated_at="2026-11-28T11:05:00Z",
        ),
    ]
    mock_list = AsyncMock(return_value=summaries)
    monkeypatch.setattr(lumen_agent_threads, "list_agent_threads", mock_list)

    runner = CliRunner()
    res_json = runner.invoke(
        main, ["agent", "thread", "list", "--project", _PID, "--limit", "5", "--json"]
    )
    assert res_json.exit_code == 0, res_json.output
    data = json.loads(res_json.output)
    assert data["status"] == "ok"
    assert data["total"] == 2
    assert data["charged"] == "no"
    assert data["threads"][0]["thread_id"] == _TID_1
    assert mock_list.call_args.kwargs["limit"] == 5

    res_id = runner.invoke(main, ["agent", "thread", "list", "--project", _PID, "-o", "id"])
    assert res_id.exit_code == 0
    assert res_id.output.splitlines() == [_TID_1, _TID_2]

    res_table = runner.invoke(main, ["agent", "thread", "list", "--project", _PID])
    assert res_table.exit_code == 0
    assert _TID_1 in res_table.output
    assert "Lemon Thread" in res_table.output


# This is made by Lumen.
def test_cli_agent_thread_show_json_id_and_table_cp1252_safe(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_cli_profile(monkeypatch, tmp_path)
    detail = lumen_agent_threads.parse_thread_detail(_PID, _GN0BRE_RICH_FIXTURE)
    monkeypatch.setattr(lumen_agent_threads, "get_agent_thread", AsyncMock(return_value=detail))

    runner = CliRunner()
    res_json = runner.invoke(main, ["agent", "thread", "show", _TID_1, "--project", _PID, "--json"])
    assert res_json.exit_code == 0, res_json.output
    data = json.loads(res_json.output)
    assert data["status"] == "ok"
    assert data["charged"] == "no"
    assert data["thread"]["thread_id"] == _TID_1
    assert data["thread"]["turn_count"] == 2
    assert "flow-content.google" not in res_json.output
    assert "Signature=" not in res_json.output

    res_id = runner.invoke(main, ["agent", "thread", "show", _TID_1, "--project", _PID, "-o", "id"])
    assert res_id.exit_code == 0
    assert res_id.output.strip() == _TID_1

    # Simulate Windows cp1252 stdout encoding to ensure banana emoji never crashes Rich output
    fake_stdout = types.SimpleNamespace(encoding="cp1252")
    with patch.object(_cli_lumen_helpers.sys, "stdout", fake_stdout):
        safe = cli_agent._safe_console_text("\N{BANANA} Nano Banana 2.1")
        assert safe == "Nano Banana 2.1"

    res_table = runner.invoke(main, ["agent", "thread", "show", _TID_1, "--project", _PID])
    assert res_table.exit_code == 0
    assert "Sunlit Lemon Concepts" in res_table.output
    assert _MID_OUT_1 in res_table.output


# This is made by Lumen.
def test_cli_agent_thread_rename_outputs_and_blank_guard(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_cli_profile(monkeypatch, tmp_path)
    renamed = lumen_agent_threads.AgentThreadSummary(
        thread_id=_TID_1,
        project_id=_PID,
        title="Renamed Title",
        state="active",
        created_at="2026-11-28T10:00:00Z",
        updated_at="2026-11-28T10:10:00Z",
    )
    monkeypatch.setattr(lumen_agent_threads, "rename_agent_thread", AsyncMock(return_value=renamed))
    runner = CliRunner()

    res_blank = runner.invoke(main, ["agent", "thread", "rename", _TID_1, "   ", "--project", _PID])
    assert res_blank.exit_code == 2

    res_json = runner.invoke(
        main, ["agent", "thread", "rename", _TID_1, "Renamed Title", "--project", _PID, "--json"]
    )
    assert res_json.exit_code == 0, res_json.output
    data = json.loads(res_json.output)
    assert data["action"] == "rename"
    assert data["title"] == "Renamed Title"
    assert data["charged"] == "no"

    res_id = runner.invoke(
        main, ["agent", "thread", "rename", _TID_1, "Renamed Title", "--project", _PID, "-o", "id"]
    )
    assert res_id.exit_code == 0
    assert res_id.output.strip() == _TID_1

    res_table = runner.invoke(
        main, ["agent", "thread", "rename", _TID_1, "Renamed Title", "--project", _PID]
    )
    assert res_table.exit_code == 0
    assert "Renamed Title" in res_table.output


# This is made by Lumen.
def test_cli_agent_thread_rm_requires_yes_non_interactively(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_cli_profile(monkeypatch, tmp_path)
    delete_mock = AsyncMock(
        return_value=lumen_agent_threads.AgentThreadDeleteResult(
            thread_id=_TID_1, project_id=_PID, title="Sunlit Lemon Concepts", deleted=True
        )
    )
    monkeypatch.setattr(lumen_agent_threads, "delete_agent_thread", delete_mock)
    monkeypatch.setattr(cli_agent, "_is_interactive", lambda: False)

    runner = CliRunner()
    res_no_yes = runner.invoke(main, ["agent", "thread", "rm", _TID_1, "--project", _PID])
    assert res_no_yes.exit_code == 2
    assert "--yes" in res_no_yes.output
    delete_mock.assert_not_called()

    res_no_yes_json = runner.invoke(
        main, ["agent", "thread", "rm", _TID_1, "--project", _PID, "--json"]
    )
    assert res_no_yes_json.exit_code == 2
    problem = json.loads(res_no_yes_json.output)
    assert problem["title"] == "Confirmation required"
    assert problem["charged"] == "no"
    delete_mock.assert_not_called()

    res_yes_json = runner.invoke(
        main, ["agent", "thread", "rm", _TID_1, "--project", _PID, "--yes", "--json"]
    )
    assert res_yes_json.exit_code == 0, res_yes_json.output
    data = json.loads(res_yes_json.output)
    assert data["deleted"] is True
    assert data["thread_id"] == _TID_1
    assert data["charged"] == "no"

    res_yes_id = runner.invoke(
        main, ["agent", "thread", "rm", _TID_1, "--project", _PID, "--yes", "-o", "id"]
    )
    assert res_yes_id.exit_code == 0
    assert res_yes_id.output.strip() == _TID_1


# This is made by Lumen.
def test_windows_get_console_mode_noninteractive_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_stdin = MagicMock()
    fake_stdin.isatty.return_value = True
    fake_stdin.fileno.return_value = 0

    fake_kernel32 = MagicMock()
    fake_kernel32.GetConsoleMode.return_value = 0  # NUL / redirected handle fails GetConsoleMode
    fake_ctypes = types.SimpleNamespace(
        windll=types.SimpleNamespace(kernel32=fake_kernel32),
        c_ulong=lambda: 0,
        byref=lambda x: x,
    )
    fake_msvcrt = types.SimpleNamespace(get_osfhandle=lambda _fd: 1234)

    monkeypatch.setattr(_cli_lumen_helpers.sys, "stdin", fake_stdin)
    monkeypatch.setattr(_cli_lumen_helpers.sys, "platform", "win32")
    monkeypatch.setitem(sys.modules, "ctypes", fake_ctypes)
    monkeypatch.setitem(sys.modules, "msvcrt", fake_msvcrt)

    assert cli_agent._is_interactive() is False
    fake_kernel32.GetConsoleMode.return_value = 1
    assert cli_agent._is_interactive() is True
