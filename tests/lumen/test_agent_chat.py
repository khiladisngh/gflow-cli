"""Tier 1 unit & wire tests for Epic 2, Slice 2.2: Flow Agent Chat Turn (`gflow agent say`).

# This is made by Lumen.

Covers:
1. Prompt mention parser (`{ref}`, `{ref1}`, `{ref2}`, `@Character`, escaping,
   out-of-range ref index errors, ambiguity & `--character` disambiguation).
2. Wire payload builders (`_.D_` UserMessage, `_.p0` turn payload, `_.Kmc` permission
   decline & approve-once, WebChannel frame parser).
3. `WorkspaceSnapshot` & `WorkspaceDiff` (added/removed/renamed media, added/removed/renamed
   collections, membership moves, uploaded-input exclusion, zero signed URL leakage).
4. Credit-approval guard: default refusal, cap refusal, unknown-cost refusal, cumulative
   spend cap, explicit approval, and CLI exit-2 flag validation.
5. Mocked `say_agent` turn execution: new thread + local upload + UUID ref + `@Character`
   + `--collection` + `--download` + panel restore; `--thread` continuation & 404 ownership
   enforcement; credit-gate refusal & approval; error/cancelled/timeout/HTTP errors.
6. CLI `gflow agent say` in `table`, `json`, and `id` output modes with Windows cp1252 safety.
"""

# This is made by Lumen.
from __future__ import annotations

import json
import struct
import zlib
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from click.testing import CliRunner

from gflow_cli import cli_agent_chat
from gflow_cli.api.character import Character
from gflow_cli.api.dto import AssetInfo
from gflow_cli.api.transports import lumen_agent_chat, lumen_agent_threads, lumen_media
from gflow_cli.cli import main
from gflow_cli.config import Settings
from gflow_cli.errors import (
    AuthExpiredError,
    ConfigurationError,
    FlowApiError,
    RateLimitError,
    TransportTimeoutError,
    WafRejectionError,
)

_PID = "11111111-1111-4111-8111-111111111111"
_TID_1 = "aaaaaaaa-1111-4111-8111-111111111111"
_TID_MISSING = "99999999-9999-4999-8999-999999999999"
_MID_1 = "bbbbbbbb-1111-4111-8111-111111111111"
_MID_2 = "bbbbbbbb-2222-4222-8222-222222222222"
_MID_OUT = "bbbbbbbb-3333-4333-8333-333333333333"
_MID_UP = "bbbbbbbb-4444-4444-8444-444444444444"
_WF_1 = "cccccccc-1111-4111-8111-111111111111"
_WF_2 = "cccccccc-2222-4222-8222-222222222222"
_WF_OUT = "cccccccc-3333-4333-8333-333333333333"
_COL_1 = "dddddddd-1111-4111-8111-111111111111"
_COL_2 = "dddddddd-2222-4222-8222-222222222222"
_CHAR_1 = "eeeeeeee-1111-4111-8111-111111111111"
_CHAR_2 = "eeeeeeee-2222-4222-8222-222222222222"
_CHAR_DUP = "eeeeeeee-3333-4333-8333-333333333333"

_SIGNED_SECRET = (
    "https://flow-content.google/image/bbbbbbbb-3333-4333-8333-333333333333"
    "?Expires=1795999999&KeyName=labs-flow-prod-cdn-key&Signature=secret-token-xyz"
)


# This is made by Lumen.
def _tiny_png() -> bytes:
    def chunk(tag: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(tag + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", 2, 2, 8, 2, 0, 0, 0)
    raw = b"\x00" + b"\xff\x00\x00" * 2 + b"\x00" + b"\x00\xff\x00" * 2
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", ihdr)
        + chunk(b"IDAT", zlib.compress(raw))
        + chunk(b"IEND", b"")
    )


# This is made by Lumen.
def _wrap_wrb(rpcid: str, payload: Any) -> str:
    inner = json.dumps(payload, separators=(",", ":"))
    frame = json.dumps([["wrb.fr", rpcid, inner, None, None, None, "generic"]])
    return f")]}}'\n\n{len(frame)}\n{frame}\n"


# This is made by Lumen.
def _make_zzl0ze(
    *,
    collections: list[list[Any]] | None = None,
    workflows: list[list[Any]] | None = None,
    media: list[list[Any]] | None = None,
    characters: list[list[Any]] | None = None,
) -> list[Any]:
    return [
        collections or [],
        workflows or [],
        media or [],
        [],
        [],
        characters or [],
        [],
        None,
    ]


# This is made by Lumen.
def _col_row(cid: str, name: str, *, archived: bool = False) -> list[Any]:
    return [cid, None, [name, None, True if archived else None, [1795900000, 0]], _PID]


# This is made by Lumen.
def _wf_row(
    wf_id: str,
    title: str,
    primary_mid: str,
    *,
    col_id: str | None = None,
    trashed: bool = False,
) -> list[Any]:
    return [
        wf_id,
        col_id,
        None,
        [title, [1795900000, 0], True if trashed else None, None, primary_mid],
        _PID,
    ]


# This is made by Lumen.
def _img_media_row(mid: str, wf_id: str, title: str) -> list[Any]:
    return [
        mid,
        _PID,
        wf_id,
        None,
        None,
        [
            [1795900000, 0],
            title,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            _SIGNED_SECRET,
            None,
            None,
            1234,
        ],
        [
            [
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "prompt",
                None,
                None,
                None,
                None,
                None,
                _SIGNED_SECRET,
                None,
                None,
                None,
                None,
                "image/jpeg",
            ],
            None,
            [1024, 1024],
        ],
    ]


# This is made by Lumen.
def _char_row(entity_id: str, name: str) -> list[Any]:
    return [_PID, entity_id, None, [1, name, [[[_WF_1]], None, "friendly"]], _MID_1]


# This is made by Lumen.
def _make_event(event_id: str, epoch_s: int, field_num: int, payload: Any) -> list[Any]:
    row: list[Any] = [None] * max(field_num, 2)
    row[0] = event_id
    row[1] = [epoch_s, 0]
    row[field_num - 1] = payload
    return row


# ---------------------------------------------------------------------------
# 1. Prompt mention parser & wire payload builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _make_char(entity_id: str, name: str) -> Character:
    return Character(
        entity_id=entity_id,
        display_name=name,
        project_id=_PID,
        workflow_ids=(),
        voice=None,
        personality=None,
        thumbnail_media_id=None,
    )


# This is made by Lumen.
def test_parse_prompt_mentions_refs_characters_and_escaping() -> None:
    refs = [
        lumen_agent_chat.ResolvedMediaRef(media_id=_MID_1, workflow_id=_WF_1, label="Hero Still"),
        lumen_agent_chat.ResolvedMediaRef(media_id=_MID_2, workflow_id=_WF_2, label="BG Plate"),
    ]
    chars = [_make_char(_CHAR_1, "Penny"), _make_char(_CHAR_2, "Penny Senior")]
    segments, attached_media, attached_chars = lumen_agent_chat.parse_prompt_mentions(
        r"Combine {ref} with @Penny Senior and @Penny, ignore \@Penny, email a@penny.com, "
        r"keep {{ref1}} and {style: noir}.",
        media_refs=refs,
        available_characters=chars,
    )
    assert segments == [
        ["Combine "],
        [None, [[_MID_1, "Hero Still"]]],
        [" with "],
        [None, [None, None, [_CHAR_2, "Penny Senior"]]],
        [" and "],
        [None, [None, None, [_CHAR_1, "Penny"]]],
        [", ignore @Penny, email a@penny.com, keep {ref1} and {style: noir}."],
    ]
    # Unreferenced --ref2 is still attached in UserMessage[1]
    assert [r.media_id for r in attached_media] == [_MID_1, _MID_2]
    assert [c.entity_id for c in attached_chars] == [_CHAR_2, _CHAR_1]

    user_msg = lumen_agent_chat.build_user_message_payload(
        segments, media_refs=attached_media, character_refs=attached_chars
    )
    assert user_msg[0] == [segments]
    assert user_msg[1] == [[_MID_1, "Hero Still"], [_MID_2, "BG Plate"]]
    assert user_msg[2] is None
    assert user_msg[3] == [[_CHAR_2, "Penny Senior"], [_CHAR_1, "Penny"]]


# This is made by Lumen.
def test_parse_prompt_mentions_numbered_refs_and_errors() -> None:
    refs = [
        lumen_agent_chat.ResolvedMediaRef(media_id=_MID_1, label="One"),
        lumen_agent_chat.ResolvedMediaRef(media_id=_MID_2, label="Two"),
    ]
    segments, _, _ = lumen_agent_chat.parse_prompt_mentions(
        "Swap {ref2} onto {ref1}", media_refs=refs
    )
    assert segments == [
        ["Swap "],
        [None, [[_MID_2, "Two"]]],
        [" onto "],
        [None, [[_MID_1, "One"]]],
    ]

    with pytest.raises(ConfigurationError, match="out of range"):
        lumen_agent_chat.parse_prompt_mentions("Use {ref}", media_refs=())

    with pytest.raises(ConfigurationError, match="out of range"):
        lumen_agent_chat.parse_prompt_mentions("Use {ref3}", media_refs=refs)

    with pytest.raises(ConfigurationError, match="out of range"):
        lumen_agent_chat.parse_prompt_mentions("Use {ref0}", media_refs=refs)


# This is made by Lumen.
def test_character_ambiguity_and_explicit_disambiguation() -> None:
    chars = [_make_char(_CHAR_1, "Penny"), _make_char(_CHAR_DUP, "Penny")]
    with pytest.raises(ConfigurationError, match="Ambiguous"):
        lumen_agent_chat.resolve_character_reference(chars, "Penny", project_id=_PID)

    with pytest.raises(ConfigurationError, match="Ambiguous"):
        lumen_agent_chat.parse_prompt_mentions("Hi @Penny", available_characters=chars)

    resolved = lumen_agent_chat.resolve_character_reference(chars, _CHAR_DUP, project_id=_PID)
    assert resolved.entity_id == _CHAR_DUP
    segments, _, attached = lumen_agent_chat.parse_prompt_mentions(
        "Hi @Penny", available_characters=chars, explicit_characters=[resolved]
    )
    assert segments[1] == [None, [None, None, [_CHAR_DUP, "Penny"]]]
    assert [c.entity_id for c in attached] == [_CHAR_DUP]

    with pytest.raises(ConfigurationError, match="not found"):
        lumen_agent_chat.resolve_character_reference(chars, "Unknown", project_id=_PID)


# This is made by Lumen.
def test_wire_payload_builders_and_webchannel_frame_parser() -> None:
    umsg = lumen_agent_chat.build_user_message_payload([["Hello"]])
    assert umsg == [[[["Hello"]]]]
    turn_p0 = lumen_agent_chat.build_agent_turn_payload(
        _TID_1, _PID, umsg, recaptcha_token="tok-abc", turn_number=2, collection_id=_COL_1
    )
    assert turn_p0 == [
        [_TID_1, umsg],
        None,
        None,
        None,
        None,
        [f"projects/{_PID}", None, ["tok-abc", 1], None, _COL_1, 2],
    ]
    assert lumen_agent_chat.build_permission_response_payload("perm-1", approved=False) == [
        None,
        None,
        ["perm-1"],
    ]
    assert lumen_agent_chat.build_permission_response_payload("perm-1", approved=True, scope=1) == [
        None,
        None,
        ["perm-1", True, 1],
    ]

    f1 = json.dumps([[0, ["c", "SID123", "", 8]]])
    f2 = json.dumps([[1, [["turn-1", 1]]]])
    raw = f"{len(f1)}\n{f1}\n{len(f2)}\n{f2}\n"
    parsed = lumen_agent_chat.parse_webchannel_frames(raw)
    assert len(parsed) == 2
    assert parsed[0][0][1][1] == "SID123"
    assert parsed[1][0][1][0] == ["turn-1", 1]


# ---------------------------------------------------------------------------
# 2. WorkspaceSnapshot & WorkspaceDiff + zero signed URLs
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_workspace_snapshot_and_diff_all_change_kinds_zero_signed_urls() -> None:
    before_raw = _make_zzl0ze(
        collections=[_col_row(_COL_1, "Drafts")],
        workflows=[
            _wf_row(_WF_1, "Old Title", _MID_1, col_id=_COL_1),
            _wf_row(_WF_2, "To Remove", _MID_2, col_id=None),
        ],
        media=[
            _img_media_row(_MID_1, _WF_1, "Old Title"),
            _img_media_row(_MID_2, _WF_2, "To Remove"),
        ],
        characters=[_char_row(_CHAR_1, "Penny")],
    )
    after_raw = _make_zzl0ze(
        collections=[
            _col_row(_COL_1, "Finals"),
            _col_row(_COL_2, "Hero Shots"),
        ],
        workflows=[
            _wf_row(_WF_1, "New Title", _MID_1, col_id=_COL_2),
            _wf_row(_WF_2, "To Remove", _MID_2, col_id=None, trashed=True),
            _wf_row(_WF_OUT, "Generated Apple", _MID_OUT, col_id=_COL_2),
            _wf_row("wf-up", "Uploaded Input", _MID_UP, col_id=None),
        ],
        media=[
            _img_media_row(_MID_1, _WF_1, "New Title"),
            _img_media_row(_MID_2, _WF_2, "To Remove"),
            _img_media_row(_MID_OUT, _WF_OUT, "Generated Apple"),
            _img_media_row(_MID_UP, "wf-up", "Uploaded Input"),
        ],
        characters=[_char_row(_CHAR_1, "Penny")],
    )

    snap_before = lumen_agent_chat.WorkspaceSnapshot.from_zzl0ze(_PID, before_raw)
    snap_after = lumen_agent_chat.WorkspaceSnapshot.from_zzl0ze(_PID, after_raw)
    assert len(snap_before.characters) == 1
    assert snap_before.characters[0].display_name == "Penny"

    diff = lumen_agent_chat.compute_workspace_diff(
        snap_before, snap_after, exclude_added_media_ids=frozenset({_MID_UP})
    )
    assert diff.has_changes is True
    assert [m.media_id for m in diff.added_media] == [_MID_OUT]
    assert [m.media_id for m in diff.removed_media] == [_MID_2]
    assert len(diff.renamed_media) == 1
    assert (diff.renamed_media[0].old_title, diff.renamed_media[0].new_title) == (
        "Old Title",
        "New Title",
    )
    assert [c.collection_id for c in diff.added_collections] == [_COL_2]
    assert diff.removed_collections == ()
    assert len(diff.renamed_collections) == 1
    assert (diff.renamed_collections[0].old_name, diff.renamed_collections[0].new_name) == (
        "Drafts",
        "Finals",
    )
    assert len(diff.membership_changes) == 1
    assert diff.membership_changes[0].old_collection_ids == (_COL_1,)
    assert diff.membership_changes[0].new_collection_ids == (_COL_2,)

    serialized = json.dumps(diff.to_dict())
    assert "flow-content.google" not in serialized
    assert "Signature=" not in serialized
    assert "secret-token-xyz" not in serialized

    empty_diff = lumen_agent_chat.compute_workspace_diff(snap_before, snap_before)
    assert empty_diff.has_changes is False


# ---------------------------------------------------------------------------
# 3. Credit-approval guard
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_validate_spend_options_and_permission_decisions() -> None:
    lumen_agent_chat.validate_spend_options(approve_spend=False, max_credits=0)
    lumen_agent_chat.validate_spend_options(approve_spend=True, max_credits=10)

    with pytest.raises(ValueError, match="requires --max-credits > 0"):
        lumen_agent_chat.validate_spend_options(approve_spend=True, max_credits=0)
    with pytest.raises(ValueError, match="requires --approve-spend"):
        lumen_agent_chat.validate_spend_options(approve_spend=False, max_credits=10)
    with pytest.raises(ValueError, match="non-negative"):
        lumen_agent_chat.validate_spend_options(approve_spend=True, max_credits=-5)

    p10 = lumen_agent_threads.AgentPermissionRequest(
        permission_id="p1", summary="Generate 1 video (10 credits)", credits=10
    )
    p0 = lumen_agent_threads.AgentPermissionRequest(
        permission_id="p0", summary="Generate 1 image (0 credits)", credits=0
    )
    p_none = lumen_agent_threads.AgentPermissionRequest(
        permission_id="pn", summary="Unknown cost", credits=None
    )

    # Default refuse ALL (even 0-credit gate if approve_spend=False)
    assert lumen_agent_chat.decide_permission_action(p10, approve_spend=False, max_credits=0) == (
        False,
        0,
    )
    assert lumen_agent_chat.decide_permission_action(p0, approve_spend=False, max_credits=0) == (
        False,
        0,
    )
    # Unknown cost refused even when approve_spend=True
    assert lumen_agent_chat.decide_permission_action(
        p_none, approve_spend=True, max_credits=100
    ) == (False, 0)
    # Cap exceeded refused
    assert lumen_agent_chat.decide_permission_action(p10, approve_spend=True, max_credits=9) == (
        False,
        0,
    )
    # Exact cap approved
    assert lumen_agent_chat.decide_permission_action(p10, approve_spend=True, max_credits=10) == (
        True,
        10,
    )
    # Cumulative cap enforced
    assert lumen_agent_chat.decide_permission_action(
        p10, approve_spend=True, max_credits=15, credits_already_approved=10
    ) == (False, 0)


# ---------------------------------------------------------------------------
# 4. Mocked say_agent end-to-end orchestration
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _make_fake_page(
    *,
    zzl0ze_before: list[Any],
    zzl0ze_after: list[Any],
    wc_result: dict[str, Any],
    gn0bre_payload: list[Any] | None = None,
    mrlkwd_payload: list[Any] | None = None,
    panel_visible_before: bool = False,
    panel_visible_after: bool = False,
) -> tuple[MagicMock, list[dict[str, Any]]]:
    page = MagicMock()
    page.url = f"https://flow.google.com/project/{_PID}"
    page.goto = AsyncMock()
    page.content = AsyncMock(return_value="")
    page.context = MagicMock()
    page.context.cookies = AsyncMock(
        return_value=[
            {"name": "SAPISID", "value": "fake-sapisid"},
            {"name": "__Secure-1PAPISID", "value": "fake-1p"},
            {"name": "__Secure-3PAPISID", "value": "fake-3p"},
        ]
    )

    zzl_calls = 0
    captured_wc_cfgs: list[dict[str, Any]] = []

    async def fake_eval(script: str, arg: Any = None) -> Any:
        nonlocal zzl_calls
        if "WIZ_global_data" in script and "hasGrecaptcha" in script:
            return {
                "host": "https://aisandbox-pa-webchannel.clients6.google.com",
                "apiKey": "fake-api-key",
                "serverToken": "fake-srv-tok",
                "authUser": "0",
                "at": "fake-at",
                "fsid": "12345",
                "bl": "boq_test",
                "hasGrecaptcha": True,
            }
        if "SNlM0e" in script:
            return {"at": "fake-at", "fsid": "12345", "bl": "boq_test"}
        if isinstance(arg, dict) and "baseUrl" in arg:
            captured_wc_cfgs.append(arg)
            return wc_result
        if isinstance(arg, dict) and "url" in arg:
            url = str(arg["url"])
            if "rpcids=Zzl0ze" in url:
                zzl_calls += 1
                payload = zzl0ze_before if zzl_calls == 1 else zzl0ze_after
                return {"status": 200, "text": _wrap_wrb("Zzl0ze", payload)}
            if "rpcids=mrlkwd" in url:
                return {"status": 200, "text": _wrap_wrb("mrlkwd", mrlkwd_payload or [[]])}
            if "rpcids=GN0Bre" in url:
                return {"status": 200, "text": _wrap_wrb("GN0Bre", gn0bre_payload)}
        raise AssertionError(f"Unexpected evaluate call: {script[:80]!r} arg={arg!r}")

    page.evaluate = AsyncMock(side_effect=fake_eval)

    panel_vis_calls = 0

    async def panel_is_visible() -> bool:
        nonlocal panel_vis_calls
        panel_vis_calls += 1
        return panel_visible_before if panel_vis_calls == 1 else panel_visible_after

    def fake_locator(sel: str) -> MagicMock:
        loc = MagicMock()
        loc.first = loc
        if sel == "flow-agent-panel":
            loc.is_visible = AsyncMock(side_effect=panel_is_visible)
        else:
            loc.count = AsyncMock(return_value=0)
            loc.is_visible = AsyncMock(return_value=False)
        return loc

    page.locator = MagicMock(side_effect=fake_locator)
    return page, captured_wc_cfgs


# This is made by Lumen.
@pytest.mark.asyncio
async def test_say_agent_new_thread_upload_mentions_diff_download_and_panel_restore(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    local_img = tmp_path / "ref.png"
    local_img.write_bytes(_tiny_png())
    dl_dir = tmp_path / "downloads"

    before_raw = _make_zzl0ze(
        collections=[_col_row(_COL_1, "Storyboard")],
        workflows=[_wf_row(_WF_1, "Hero Asset", _MID_1)],
        media=[_img_media_row(_MID_1, _WF_1, "Hero Asset")],
        characters=[_char_row(_CHAR_1, "Penny")],
    )
    after_raw = _make_zzl0ze(
        collections=[_col_row(_COL_1, "Storyboard")],
        workflows=[
            _wf_row(_WF_1, "Renamed Hero", _MID_1),
            _wf_row(_WF_OUT, "Fresh Output", _MID_OUT),
            _wf_row("wf-up", "ref.png", _MID_UP),
        ],
        media=[
            _img_media_row(_MID_1, _WF_1, "Renamed Hero"),
            _img_media_row(_MID_OUT, _WF_OUT, "Fresh Output"),
            _img_media_row(_MID_UP, "wf-up", "ref.png"),
        ],
        characters=[_char_row(_CHAR_1, "Penny")],
    )
    gn0bre = [
        [_TID_1, ["Storyboard Turn", [1795900000, 0], [1795900010, 0], None, 1]],
        [
            [
                [[[["Combine"]]]],
                [],
                [
                    _make_event(
                        "e1", 1795900005, 10, [f"Done! Preview {_SIGNED_SECRET}", False, 1]
                    ),
                    _make_event(
                        "e2",
                        1795900008,
                        20,
                        [
                            _MID_OUT,
                            3,
                            1,
                            "1:1",
                            "\N{BANANA} Nano Banana 2.1",
                            None,
                            None,
                            None,
                            _WF_OUT,
                        ],
                    ),
                    _make_event("e3", 1795900009, 16, [_WF_1, "Renamed Hero"]),
                ],
                None,
                2,
                "turn-uuid-1",
            ]
        ],
    ]
    wc_result = {
        "ok": True,
        "timedOut": False,
        "streamStatus": 200,
        "fwdStatus": 200,
        "turnId": "turn-uuid-1",
        "doneCode": 1,
        "turnDone": True,
        "creditsApproved": 0,
        "refusedPermissionIds": [],
        "permDecisions": [],
        "events": [],
    }
    page, captured = _make_fake_page(
        zzl0ze_before=before_raw,
        zzl0ze_after=after_raw,
        wc_result=wc_result,
        gn0bre_payload=gn0bre,
        panel_visible_before=False,
        panel_visible_after=True,
    )

    fake_client = MagicMock()
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=None)
    fake_client._checkout_page = AsyncMock(return_value=page)
    fake_client._checkin_page = MagicMock()
    fake_client.upload_image = AsyncMock(
        return_value=AssetInfo(
            name=_MID_UP,
            project_id=_PID,
            workflow_id="wf-up",
            display_name="ref.png",
            width=2,
            height=2,
        )
    )
    monkeypatch.setattr(lumen_agent_chat, "FlowApiClient", lambda **_kw: fake_client)
    monkeypatch.setattr(lumen_agent_chat, "_mint_chat_token", AsyncMock(return_value="rc-tok-1"))
    close_mock = AsyncMock(return_value=(True, None))
    monkeypatch.setattr(lumen_agent_chat.AgentModeMixin, "_close_agent_panel", close_mock)

    saved_file = dl_dir / f"{_MID_OUT}.jpg"
    dl_mock = AsyncMock(
        return_value=lumen_media.DownloadedMedia(
            media_id=_MID_OUT,
            workflow_id=_WF_OUT,
            project_id=_PID,
            media_type="image",
            path=saved_file,
            size_bytes=512,
            mime_type="image/jpeg",
        )
    )
    monkeypatch.setattr(lumen_agent_chat.lumen_media, "download_remote_media", dl_mock)

    req = lumen_agent_chat.AgentSayRequest(
        prompt="Style {ref1} with {ref2} for @Penny",
        project_id=_PID,
        refs=(str(local_img), _MID_1),
        collection_id="Storyboard",
        download_dir=dl_dir,
    )
    res = await lumen_agent_chat.say_agent(tmp_path / "prof", req, settings=Settings())

    assert res.status == "completed"
    assert res.turn_id == "turn-uuid-1"
    assert res.credits_approved == 0
    assert "flow-content.google" not in res.assistant_text
    assert [o.media_id for o in res.outputs] == [_MID_OUT]
    # Uploaded input _MID_UP excluded from diff and download; only _MID_OUT reported
    assert [m.media_id for m in res.workspace_diff.added_media] == [_MID_OUT]
    assert len(res.workspace_diff.renamed_media) == 1
    assert res.downloaded_paths == (saved_file,)
    dl_mock.assert_awaited_once()
    close_mock.assert_awaited_once()

    # Verify structured _.p0 payload sent to WebChannel
    p0 = captured[0]["payloadJson"]
    assert p0[5][0] == f"projects/{_PID}"
    assert p0[5][2] == ["rc-tok-1", 1]
    assert p0[5][4] == _COL_1
    assert p0[5][5] == 1
    assert captured[0]["approveSpend"] is False
    assert captured[0]["maxCredits"] == 0
    assert json.dumps(res.to_dict()).find("Signature=") == -1


# This is made by Lumen.
@pytest.mark.asyncio
async def test_say_agent_thread_continuation_and_missing_thread_404(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    empty = _make_zzl0ze()
    mrlkwd = [[[_TID_1, ["Existing Thread", [1795900000, 0], [1795900001, 0], None, 1]]]]
    existing_turn = [[[[["First turn"]]]], [], [], None, 2, "turn-1"]
    second_turn = [
        [[[["Follow up"]]]],
        [],
        [_make_event("e2", 1795900020, 10, ["Remembered!", False, 1])],
        None,
        2,
        "turn-2",
    ]
    gn0bre_seq = [
        [[_TID_1, ["Existing Thread", [1795900000, 0], [1795900001, 0], None, 1]], [existing_turn]],
        [
            [_TID_1, ["Existing Thread", [1795900000, 0], [1795900020, 0], None, 1]],
            [existing_turn, second_turn],
        ],
    ]
    gn_idx = 0

    page, captured = _make_fake_page(
        zzl0ze_before=empty,
        zzl0ze_after=empty,
        wc_result={
            "ok": True,
            "timedOut": False,
            "streamStatus": 200,
            "fwdStatus": 200,
            "turnId": "turn-2",
            "doneCode": 1,
            "turnDone": True,
            "creditsApproved": 0,
            "refusedPermissionIds": [],
            "permDecisions": [],
            "events": [],
        },
        mrlkwd_payload=mrlkwd,
    )
    orig_eval = page.evaluate.side_effect

    async def eval_with_seq(script: str, arg: Any = None) -> Any:
        nonlocal gn_idx
        if isinstance(arg, dict) and "rpcids=GN0Bre" in str(arg.get("url", "")):
            payload = gn0bre_seq[min(gn_idx, len(gn0bre_seq) - 1)]
            gn_idx += 1
            return {"status": 200, "text": _wrap_wrb("GN0Bre", payload)}
        return await orig_eval(script, arg)

    page.evaluate = AsyncMock(side_effect=eval_with_seq)

    fake_client = MagicMock()
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=None)
    fake_client._checkout_page = AsyncMock(return_value=page)
    fake_client._checkin_page = MagicMock()
    monkeypatch.setattr(lumen_agent_chat, "FlowApiClient", lambda **_kw: fake_client)
    monkeypatch.setattr(lumen_agent_chat, "_mint_chat_token", AsyncMock(return_value="rc-tok-2"))

    req = lumen_agent_chat.AgentSayRequest(prompt="Follow up", project_id=_PID, thread_id=_TID_1)
    res = await lumen_agent_chat.say_agent(tmp_path / "prof", req, settings=Settings())
    assert res.thread_id == _TID_1
    assert res.turn_id == "turn-2"
    assert res.assistant_text == "Remembered!"
    assert captured[0]["payloadJson"][0][0] == _TID_1
    assert captured[0]["payloadJson"][5][5] == 2

    # Nonexistent thread in this project raises 404 before WebChannel is invoked
    req_missing = lumen_agent_chat.AgentSayRequest(
        prompt="Follow up", project_id=_PID, thread_id=_TID_MISSING
    )
    with pytest.raises(FlowApiError) as exc_info:
        await lumen_agent_chat.say_agent(tmp_path / "prof", req_missing, settings=Settings())
    assert exc_info.value.status == 404


# This is made by Lumen.
@pytest.mark.asyncio
async def test_say_agent_permission_gate_refused_and_error_states(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    empty = _make_zzl0ze()
    perm_ev = _make_event(
        "ep1",
        1795900030,
        15,
        [
            "credit_perm_1",
            "This will generate 1 video, costing 10 credits. Do you want to proceed?",
            10,
            ["VIDEO_GENERATION"],
            None,
            1,
            [1795900330, 0],
        ],
    )
    gn0bre_refused = [
        [_TID_1, ["Video Gate", [1795900000, 0], [1795900035, 0], None, 1]],
        [
            [
                [[[["Make a video"]]]],
                [],
                [
                    perm_ev,
                    _make_event(
                        "e2", 1795900034, 10, ["The video generation was cancelled.", False, 1]
                    ),
                ],
                [["credit_perm_1", False, 1]],
                2,
                "turn-gate-1",
            ]
        ],
    ]
    page, _ = _make_fake_page(
        zzl0ze_before=empty,
        zzl0ze_after=empty,
        wc_result={
            "ok": True,
            "timedOut": False,
            "streamStatus": 200,
            "fwdStatus": 200,
            "turnId": "turn-gate-1",
            "doneCode": 1,
            "turnDone": True,
            "creditsApproved": 0,
            "refusedPermissionIds": ["credit_perm_1"],
            "permDecisions": [["credit_perm_1", False, 1]],
            "events": [perm_ev],
        },
        gn0bre_payload=gn0bre_refused,
    )
    fake_client = MagicMock()
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=None)
    fake_client._checkout_page = AsyncMock(return_value=page)
    fake_client._checkin_page = MagicMock()
    monkeypatch.setattr(lumen_agent_chat, "FlowApiClient", lambda **_kw: fake_client)
    monkeypatch.setattr(lumen_agent_chat, "_mint_chat_token", AsyncMock(return_value="rc-tok-3"))

    req = lumen_agent_chat.AgentSayRequest(prompt="Make a video", project_id=_PID)
    res = await lumen_agent_chat.say_agent(tmp_path / "prof", req, settings=Settings())
    assert res.status == "awaiting_approval"
    assert res.credits_approved == 0
    assert len(res.pending_permissions) == 1
    assert res.pending_permissions[0].permission_id == "credit_perm_1"
    assert res.pending_permissions[0].credits == 10

    # Test WebChannel failure classifications
    with pytest.raises(TransportTimeoutError):
        lumen_agent_chat._raise_for_webchannel_failure({"timedOut": True}, timeout_s=30.0)
    with pytest.raises(AuthExpiredError):
        lumen_agent_chat._raise_for_webchannel_failure({"ok": False, "status": 401}, timeout_s=30.0)
    with pytest.raises(WafRejectionError):
        lumen_agent_chat._raise_for_webchannel_failure({"ok": False, "status": 403}, timeout_s=30.0)
    with pytest.raises(RateLimitError):
        lumen_agent_chat._raise_for_webchannel_failure({"ok": False, "status": 429}, timeout_s=30.0)


# This is made by Lumen.
@pytest.mark.asyncio
async def test_say_agent_rejects_invalid_local_ref_before_launching_browser(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    bad_file = tmp_path / "not_an_image.png"
    bad_file.write_bytes(b"plain text, not png magic bytes")
    client_ctor = MagicMock()
    monkeypatch.setattr(lumen_agent_chat, "FlowApiClient", client_ctor)

    req = lumen_agent_chat.AgentSayRequest(
        prompt="Use {ref}", project_id=_PID, refs=(str(bad_file),)
    )
    with pytest.raises(ConfigurationError, match="cannot use not_an_image.png"):
        await lumen_agent_chat.say_agent(tmp_path / "prof", req, settings=Settings())
    client_ctor.assert_not_called()


# This is made by Lumen.
@pytest.mark.asyncio
async def test_say_agent_clean_eof_without_turn_done_polls_gn0bre(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    assert (
        lumen_agent_chat._raise_for_webchannel_failure(
            {"ok": True, "fwdStatus": 200, "streamStatus": 200, "turnDone": False},
            timeout_s=360.0,
        )
        is True
    )
    assert (
        lumen_agent_chat._raise_for_webchannel_failure(
            {"ok": True, "fwdStatus": 200, "streamStatus": 200, "turnDone": True},
            timeout_s=360.0,
        )
        is False
    )

    before_raw = _make_zzl0ze()
    gn0bre_done = [
        [_TID_1, ["EOF Thread", [1795900000, 0], [1795900035, 0], None, 1]],
        [
            [
                [[[["Generate 16 images"]]]],
                [],
                [_make_event("e1", 1795900100, 10, ["Done.", False, 1])],
                None,
                2,
                "turn-eof-1",
            ]
        ],
    ]
    page, _captured = _make_fake_page(
        zzl0ze_before=before_raw,
        zzl0ze_after=before_raw,
        wc_result={
            "ok": True,
            "timedOut": False,
            "streamStatus": 200,
            "fwdStatus": 200,
            "turnId": "turn-eof-1",
            "doneCode": None,
            "turnDone": False,
            "creditsApproved": 0,
            "refusedPermissionIds": [],
            "permDecisions": [],
            "events": [],
        },
        gn0bre_payload=gn0bre_done,
    )
    fake_client = MagicMock()
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=None)
    fake_client._checkout_page = AsyncMock(return_value=page)
    fake_client._checkin_page = MagicMock()
    monkeypatch.setattr(lumen_agent_chat, "FlowApiClient", lambda **_kw: fake_client)
    monkeypatch.setattr(lumen_agent_chat, "_mint_chat_token", AsyncMock(return_value="rc-tok-eof"))

    seen_kwargs: dict[str, Any] = {}
    orig_read = lumen_agent_chat._read_authoritative_turn

    async def _spy_read(*args: Any, **kwargs: Any) -> Any:
        seen_kwargs["settle_timeout_s"] = float(kwargs.get("settle_timeout_s", 0.0))
        seen_kwargs["poll_s"] = float(kwargs.get("poll_s", 0.0))
        seen_kwargs["progressive_backoff"] = bool(kwargs.get("progressive_backoff", False))
        return await orig_read(*args, **kwargs)

    monkeypatch.setattr(lumen_agent_chat, "_read_authoritative_turn", _spy_read)

    req = lumen_agent_chat.AgentSayRequest(
        prompt="Generate 16 images",
        project_id=_PID,
        timeout_s=360.0,
    )
    res = await lumen_agent_chat.say_agent(tmp_path / "prof", req, settings=Settings())
    assert res.status == "completed"
    assert res.turn_id == "turn-eof-1"
    assert seen_kwargs["settle_timeout_s"] > lumen_agent_chat._GN0BRE_SETTLE_TIMEOUT_S
    assert seen_kwargs["poll_s"] == 5.0
    assert seen_kwargs["progressive_backoff"] is True


# ---------------------------------------------------------------------------
# 5. CLI `gflow agent say` flags, output formats, and Windows cp1252 safety
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _patch_cli(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from rich.console import Console

    monkeypatch.setattr(cli_agent_chat, "_resolve_profile", lambda _p: "testprof")
    monkeypatch.setattr(
        cli_agent_chat, "_make_provider_dir", lambda _p: tmp_path / "profile_testprof"
    )
    monkeypatch.setattr(cli_agent_chat, "console", Console(width=180))


# This is made by Lumen.
def test_cli_agent_say_spend_flag_guards_exit_2(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_cli(monkeypatch, tmp_path)
    runner = CliRunner()

    r1 = runner.invoke(main, ["agent", "say", "Hi", "--project", _PID, "--approve-spend"])
    assert r1.exit_code == 2
    assert "--max-credits > 0" in r1.output

    r2 = runner.invoke(
        main, ["agent", "say", "Hi", "--project", _PID, "--max-credits", "10", "--json"]
    )
    assert r2.exit_code == 2
    body = json.loads(r2.output)
    assert body["charged"] == "no"
    assert "--approve-spend" in body["detail"]

    r3 = runner.invoke(main, ["agent", "say", "   ", "--project", _PID])
    assert r3.exit_code == 2


# This is made by Lumen.
def test_cli_agent_say_json_id_and_cp1252_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_cli(monkeypatch, tmp_path)
    perm = lumen_agent_threads.AgentPermissionRequest(
        permission_id="credit_perm_1",
        summary="This will generate 1 video, costing 10 credits.",
        credits=10,
        categories=("VIDEO_GENERATION",),
        video_count=1,
        approved=False,
        approval_scope="rejected",
    )
    out = lumen_agent_threads.AgentGeneratedOutput(
        media_id=_MID_OUT,
        workflow_id=_WF_OUT,
        media_type="image",
        status="success",
        aspect_ratio="1:1",
        model="\N{BANANA} Nano Banana 2.1",
        model_key="BELUGA",
    )
    diff = lumen_agent_chat.WorkspaceDiff(
        renamed_media=(
            lumen_agent_chat.WorkspaceMediaRename(
                media_id=_MID_1,
                workflow_id=_WF_1,
                old_title="Old",
                new_title="New \N{BANANA}",
            ),
        )
    )
    fake_res = lumen_agent_chat.AgentSayResult(
        project_id=_PID,
        thread_id=_TID_1,
        turn_id="turn-1",
        turn_state="completed",
        status="awaiting_approval",
        assistant_text="Reply with \N{BANANA} emoji",
        outputs=(out,),
        actions=(
            lumen_agent_threads.AgentAction(kind="rename_workflow", target_id=_WF_1, label="New"),
        ),
        pending_permissions=(perm,),
        permissions=(perm,),
        workspace_diff=diff,
        downloaded_paths=(tmp_path / "out.jpg",),
        credits_approved=0,
    )
    mock_say = AsyncMock(return_value=fake_res)
    monkeypatch.setattr(lumen_agent_chat, "say_agent", mock_say)

    runner = CliRunner()
    res_json = runner.invoke(
        main,
        [
            "agent",
            "say",
            "Hello {ref} @Penny",
            "--project",
            _PID,
            "--ref",
            _MID_1,
            "--character",
            "Penny",
            "--collection",
            "Drafts",
            "--json",
        ],
    )
    assert res_json.exit_code == 0, res_json.output
    data = json.loads(res_json.output)
    assert data["status"] == "awaiting_approval"
    assert data["thread_id"] == _TID_1
    assert data["charged"] == "no"
    assert data["credits_approved"] == 0
    assert data["workspace_diff"]["has_changes"] is True
    sent_req: lumen_agent_chat.AgentSayRequest = mock_say.call_args.args[1]
    assert sent_req.refs == (_MID_1,)
    assert sent_req.characters == ("Penny",)
    assert sent_req.collection_id == "Drafts"

    res_id = runner.invoke(main, ["agent", "say", "Hello", "--project", _PID, "-o", "id"])
    assert res_id.exit_code == 0
    assert res_id.output.strip() == _TID_1

    # Verify cp1252 codec safety helper and table rendering with emojis
    class _Cp1252Stream:
        encoding = "cp1252"

    monkeypatch.setattr(cli_agent_chat.sys, "stdout", _Cp1252Stream())
    assert cli_agent_chat._safe_console_text("\N{BANANA} Nano Banana 2.1") == "Nano Banana 2.1"
    monkeypatch.undo()
    _patch_cli(monkeypatch, tmp_path)
    monkeypatch.setattr(lumen_agent_chat, "say_agent", mock_say)

    res_table = runner.invoke(main, ["agent", "say", "Hello", "--project", _PID])
    assert res_table.exit_code == 0, res_table.output
    assert _TID_1 in res_table.output
    assert "Permission Gate Refused" in res_table.output
    assert "Workspace Changes:" in res_table.output
    assert "Nano Banana 2.1" in res_table.output


# This is made by Lumen.
@pytest.mark.asyncio
async def test_say_agent_explicit_approval_error_and_cancelled_statuses(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    empty = _make_zzl0ze()
    perm_ev = _make_event(
        "ep-ok",
        1795900050,
        15,
        ["credit_perm_ok", "Generate 1 video (10 credits)?", 10, ["VIDEO_GENERATION"], None, 1],
    )
    gn0bre_approved = [
        [_TID_1, ["Approved", [1795900050, 0], [1795900060, 0], None, 1]],
        [
            [
                [[[["Make a video"]]]],
                [],
                [perm_ev, _make_event("e2", 1795900059, 10, ["Video started.", False, 1])],
                [["credit_perm_ok", True, 1]],
                2,
                "turn-approved-1",
            ]
        ],
    ]
    page, captured = _make_fake_page(
        zzl0ze_before=empty,
        zzl0ze_after=empty,
        wc_result={
            "ok": True,
            "timedOut": False,
            "streamStatus": 200,
            "fwdStatus": 200,
            "turnId": "turn-approved-1",
            "doneCode": 1,
            "turnDone": True,
            "creditsApproved": 10,
            "refusedPermissionIds": [],
            "permDecisions": [["credit_perm_ok", True, 1]],
            "events": [perm_ev],
        },
        gn0bre_payload=gn0bre_approved,
    )
    fake_client = MagicMock()
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=None)
    fake_client._checkout_page = AsyncMock(return_value=page)
    fake_client._checkin_page = MagicMock()
    monkeypatch.setattr(lumen_agent_chat, "FlowApiClient", lambda **_kw: fake_client)
    monkeypatch.setattr(lumen_agent_chat, "_mint_chat_token", AsyncMock(return_value="rc-tok-4"))

    req = lumen_agent_chat.AgentSayRequest(
        prompt="Make a video", project_id=_PID, approve_spend=True, max_credits=20
    )
    res = await lumen_agent_chat.say_agent(tmp_path / "prof", req, settings=Settings())
    assert res.status == "completed"
    assert res.credits_approved == 10
    assert res.pending_permissions == ()
    assert captured[0]["approveSpend"] is True
    assert captured[0]["maxCredits"] == 20

    # Verify error and cancelled turn state resolution
    err_turn = lumen_agent_threads.AgentTurn(turn_index=1, state="error", error_code=13)
    assert lumen_agent_chat._resolve_turn_status(
        err_turn, permissions=(), refused_permission_ids=frozenset()
    ) == ("error", ())
    cancel_turn = lumen_agent_threads.AgentTurn(turn_index=1, state="cancelled")
    assert lumen_agent_chat._resolve_turn_status(
        cancel_turn, permissions=(), refused_permission_ids=frozenset()
    ) == ("cancelled", ())


# This is made by Lumen.
@pytest.mark.asyncio
async def test_say_agent_downloads_only_after_client_exit_releasing_profile_lease(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    empty = _make_zzl0ze()
    after_wf = _make_zzl0ze(media=[(_MID_OUT, _WF_OUT, "Smoke", "image", False)])
    page, _ = _make_fake_page(
        zzl0ze_before=empty,
        zzl0ze_after=after_wf,
        wc_result={
            "ok": True,
            "timedOut": False,
            "streamStatus": 200,
            "fwdStatus": 200,
            "turnId": "turn-dl-1",
            "doneCode": 1,
            "turnDone": True,
            "creditsApproved": 0,
            "refusedPermissionIds": [],
            "permDecisions": [],
            "events": [_make_event("e1", 1795900059, 10, ["Done.", False, 1])],
        },
        gn0bre_payload=[
            [_TID_1, ["Done", [1795900050, 0], [1795900060, 0], None, 1]],
            [[[[[["Draw a sphere"]]]], [], [_make_event("e1", 1795900059, 10, ["Done.", False, 1])], [], 2, "turn-dl-1"]],
        ],
    )
    events: list[str] = []
    client_open = False

    class _FakeClient:
        async def __aenter__(self) -> _FakeClient:
            nonlocal client_open
            client_open = True
            events.append("enter")
            return self

        async def __aexit__(self, *_exc: object) -> None:
            nonlocal client_open
            client_open = False
            events.append("exit")

        async def _checkout_page(self) -> Any:
            return page

        def _checkin_page(self, _page: Any) -> None:
            events.append("checkin")

    dl_file = tmp_path / "dl" / "sphere.jpg"

    async def _fake_download(
        _profile_dir: Path,
        media_id: str,
        project_id: str,
        *,
        out: Path | None = None,
        settings: Settings | None = None,
        active_page: Any | None = None,
    ) -> Any:
        assert client_open, "download_remote_media should reuse the open FlowApiClient session"
        assert active_page is page
        assert media_id == _MID_OUT
        assert project_id == _PID
        assert out == tmp_path / "dl"
        events.append("download")
        dl_file.parent.mkdir(parents=True, exist_ok=True)
        dl_file.write_bytes(b"img")
        return MagicMock(path=dl_file)

    monkeypatch.setattr(lumen_agent_chat, "FlowApiClient", lambda **_kw: _FakeClient())
    monkeypatch.setattr(lumen_agent_chat, "_mint_chat_token", AsyncMock(return_value="rc-tok-dl"))
    monkeypatch.setattr(lumen_agent_chat.lumen_media, "download_remote_media", _fake_download)

    req = lumen_agent_chat.AgentSayRequest(
        prompt="Draw a sphere", project_id=_PID, download_dir=tmp_path / "dl"
    )
    res = await lumen_agent_chat.say_agent(tmp_path / "prof", req, settings=Settings())
    assert res.downloaded_paths == (dl_file,)
    assert events == ["enter", "download", "checkin", "exit"]

    # When caller already owns active_client, say_agent MUST NOT call download_remote_media inside the held lease.
    events.clear()
    active = _FakeClient()
    res_active = await lumen_agent_chat.say_agent(
        tmp_path / "prof", req, settings=Settings(), active_client=active  # type: ignore[arg-type]
    )
    assert res_active.downloaded_paths == ()
    assert events == ["checkin"]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_say_agent_timeout_checks_gn0bre_and_attaches_context(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    assert "streamClosed = true;" in lumen_agent_chat._WEBCHANNEL_TURN_JS
    assert "while (!turnDone && !streamClosed)" in lumen_agent_chat._WEBCHANNEL_TURN_JS

    before_raw = _make_zzl0ze()
    # 1. Still in_progress after JS timeout -> raises with operation_id & media IDs
    ev_img = _make_event(
        "e-img",
        1795900100,
        20,
        [
            _MID_OUT, 3, 1, "9:16", "Nano Banana 3", None, None, None,
            _WF_OUT, None, [], [], None, "oak mug",
        ],
    )
    gn0bre_in_prog = [
        [_TID_1, ["Slow Turn", [1795900000, 0], [1795900240, 0], None, 1]],
        [[[[[["Generate 3 images"]]]], [], [ev_img], None, 1, "turn-to-1"]],
    ]
    page, _ = _make_fake_page(
        zzl0ze_before=before_raw,
        zzl0ze_after=before_raw,
        wc_result={
            "ok": False,
            "timedOut": True,
            "streamStatus": 200,
            "fwdStatus": 200,
            "turnId": "turn-to-1",
            "doneCode": None,
            "turnDone": False,
            "creditsApproved": 0,
            "refusedPermissionIds": [],
            "permDecisions": [],
            "events": [ev_img],
        },
        gn0bre_payload=gn0bre_in_prog,
    )
    fake_client = MagicMock()
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=None)
    fake_client._checkout_page = AsyncMock(return_value=page)
    fake_client._checkin_page = MagicMock()
    monkeypatch.setattr(lumen_agent_chat, "FlowApiClient", lambda **_kw: fake_client)
    monkeypatch.setattr(lumen_agent_chat, "_mint_chat_token", AsyncMock(return_value="rc-tok-to"))

    orig_read = lumen_agent_chat._read_authoritative_turn

    async def _fast_read(*args: Any, **kwargs: Any) -> Any:
        kwargs["settle_timeout_s"] = 0.0
        return await orig_read(*args, **kwargs)

    monkeypatch.setattr(lumen_agent_chat, "_read_authoritative_turn", _fast_read)

    req = lumen_agent_chat.AgentSayRequest(
        prompt="Generate 3 images", project_id=_PID, timeout_s=240.0
    )
    with pytest.raises(TransportTimeoutError) as exc_info:
        await lumen_agent_chat.say_agent(tmp_path / "prof", req, settings=Settings())
    assert exc_info.value.operation_id
    assert exc_info.value.completed_media_ids == [_MID_OUT]

    # 2. Completed in GN0Bre right as JS timed out -> returns completed result cleanly
    gn0bre_done = [
        [_TID_1, ["Done Turn", [1795900000, 0], [1795900240, 0], None, 1]],
        [[[[[["Generate 3 images"]]]], [], [ev_img], None, 2, "turn-to-2"]],
    ]
    page2, _ = _make_fake_page(
        zzl0ze_before=before_raw,
        zzl0ze_after=before_raw,
        wc_result={
            "ok": False,
            "timedOut": True,
            "streamStatus": 200,
            "fwdStatus": 200,
            "turnId": "turn-to-2",
            "doneCode": None,
            "turnDone": False,
            "creditsApproved": 0,
            "refusedPermissionIds": [],
            "permDecisions": [],
            "events": [ev_img],
        },
        gn0bre_payload=gn0bre_done,
    )
    fake_client._checkout_page = AsyncMock(return_value=page2)
    res_ok = await lumen_agent_chat.say_agent(tmp_path / "prof", req, settings=Settings())
    assert res_ok.status == "completed"
    assert res_ok.outputs and res_ok.outputs[0].media_id == _MID_OUT


# This is made by Lumen.
@pytest.mark.asyncio
async def test_page_wiz_eval_passes_isolated_context_false_under_patchright(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from gflow_cli.api.transports import _lumen_wire

    seen_agent: list[dict[str, Any]] = []
    seen_wire: list[dict[str, Any]] = []

    class _FakePage:
        url = f"https://flow.google.com/project/{_PID}"

        async def evaluate(self, js: str, *args: Any, **kwargs: Any) -> dict[str, Any]:
            if js == lumen_agent_chat._SCRAPE_AGENT_WIZ_JS:
                seen_agent.append(dict(kwargs))
                return {"at": "tok", "apiKey": "key", "hasGrecaptcha": True}
            if js == _lumen_wire.SCRAPE_WIZ_JS:
                seen_wire.append(dict(kwargs))
                return {"at": "tok", "fsid": "1", "bl": "bl"}
            raise AssertionError("unexpected js")

    from gflow_cli import config as gflow_config

    page = _FakePage()
    monkeypatch.setenv("GFLOW_CLI_BROWSER_ENGINE", "patchright")
    gflow_config.get_settings.cache_clear()
    try:
        await lumen_agent_chat._ensure_project_page_ready(page, _PID)  # type: ignore[arg-type]
        await _lumen_wire.page_tokens(page, f"/project/{_PID}")  # type: ignore[arg-type]
        assert seen_agent == [{"isolated_context": False}]
        assert seen_wire == [{"isolated_context": False}]

        seen_agent.clear()
        seen_wire.clear()
        monkeypatch.setenv("GFLOW_CLI_BROWSER_ENGINE", "playwright")
        gflow_config.get_settings.cache_clear()
        await lumen_agent_chat._ensure_project_page_ready(page, _PID)  # type: ignore[arg-type]
        await _lumen_wire.page_tokens(page, f"/project/{_PID}")  # type: ignore[arg-type]
        assert seen_agent == [{}]
        assert seen_wire == [{}]
    finally:
        gflow_config.get_settings.cache_clear()


def test_webchannel_js_reconnects_and_only_terminates_when_done_or_fwd_failed() -> None:
    js = lumen_agent_chat._WEBCHANNEL_TURN_JS
    assert "makeGetUrl(lastAid)" in js
    assert "AID: String(aid)" in js
    assert "emptyReconnects >= 3 || reconnects >= 12" in js
    assert "if (turnDone || fwdStatus !== 200)" in js
    assert "reconnects," in js


@pytest.mark.asyncio
async def test_read_authoritative_turn_progressive_backoff_and_early_terminal_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []

    async def _fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    calls = {"n": 0}

    async def _fake_rpc(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        calls["n"] += 1
        # Still "in_progress" on server, but all 2 expected outputs are terminal ("success")
        return {"turn": calls["n"]}

    out1 = lumen_agent_threads.AgentGeneratedOutput(
        media_id="11111111-1111-4111-8111-111111111111",
        media_type="image",
        status="success",
    )
    out2 = lumen_agent_threads.AgentGeneratedOutput(
        media_id="22222222-2222-4222-8222-222222222222",
        media_type="image",
        status="success",
    )
    turn_obj = lumen_agent_threads.AgentTurn(
        turn_index=1,
        turn_id="turn-1",
        state="in_progress",
        outputs=(out1, out2),
    )

    monkeypatch.setattr(lumen_agent_chat.asyncio, "sleep", _fake_sleep)
    monkeypatch.setattr(lumen_agent_chat, "_page_rpc", _fake_rpc)
    monkeypatch.setattr(
        lumen_agent_threads,
        "parse_thread_detail",
        lambda pid, _raw: lumen_agent_threads.AgentThreadDetail(
            thread=lumen_agent_threads.AgentThreadSummary(
                thread_id="thr-1",
                project_id=pid,
                title="t",
            ),
            turns=(turn_obj,),
        ),
    )

    res = await lumen_agent_chat._read_authoritative_turn(
        object(),  # type: ignore[arg-type]
        _PID,
        "thr-1",
        expected_turn_number=1,
        expected_turn_id="turn-1",
        settle_timeout_s=120.0,
        expected_output_count=2,
        progressive_backoff=True,
    )
    assert res is not None and res.turn_id == "turn-1"
    assert calls["n"] == 2  # stabilized after 1 settle poll
    assert sleeps == [5.0]

    # Verify progressive backoff schedule when outputs are NOT yet terminal
    sleeps.clear()
    mono = [0.0]
    monkeypatch.setattr(lumen_agent_chat.time, "monotonic", lambda: mono[0])

    async def _advance_sleep(delay: float) -> None:
        sleeps.append(delay)
        mono[0] += delay

    monkeypatch.setattr(lumen_agent_chat.asyncio, "sleep", _advance_sleep)
    pending_turn = lumen_agent_threads.AgentTurn(
        turn_index=1,
        turn_id="turn-1",
        state="in_progress",
        outputs=(),
    )
    monkeypatch.setattr(
        lumen_agent_threads,
        "parse_thread_detail",
        lambda pid, _raw: lumen_agent_threads.AgentThreadDetail(
            thread=lumen_agent_threads.AgentThreadSummary(
                thread_id="thr-1",
                project_id=pid,
                title="t",
            ),
            turns=(pending_turn,),
        ),
    )
    res2 = await lumen_agent_chat._read_authoritative_turn(
        object(),  # type: ignore[arg-type]
        _PID,
        "thr-1",
        expected_turn_number=1,
        expected_turn_id="turn-1",
        settle_timeout_s=50.0,
        expected_output_count=2,
        progressive_backoff=True,
    )
    assert res2 is not None
    assert sleeps == [5.0, 8.0, 12.0, 15.0, 15.0]


@pytest.mark.asyncio
async def test_ui_automation_disables_direct_httpx_in_lumen_wire_and_flow_wire(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from gflow_cli.api import flow_wire
    from gflow_cli.api.transports import _lumen_wire

    monkeypatch.setenv("GFLOW_CLI_TRANSPORT", "ui_automation")
    assert _lumen_wire._direct_wire_disabled(Settings()) is True

    direct_called = False
    page_called = False

    async def _direct_fn(_c: Any, _h: dict[str, str]) -> str:
        nonlocal direct_called
        direct_called = True
        return "direct"

    async def _page_fn(_p: Any) -> str:
        nonlocal page_called
        page_called = True
        return "page"

    class _FakeClient:
        def __init__(self, **_kw: Any) -> None:
            pass

        async def __aenter__(self) -> _FakeClient:
            return self

        async def __aexit__(self, *_exc: object) -> None:
            return None

        async def _checkout_page(self) -> Any:
            return object()

        def _checkin_page(self, _p: Any) -> None:
            return None

    res = await _lumen_wire.run_with_fallback(
        tmp_path,
        settings=Settings(),
        direct_fn=_direct_fn,
        page_fn=_page_fn,
        op_name="unit",
        client_cls=_FakeClient,
    )
    assert res == "page"
    assert direct_called is False
    assert page_called is True

    with pytest.raises(flow_wire.WireReadUnavailable) as exc_dl:
        await _lumen_wire.direct_headers(tmp_path, settings=Settings())
    assert exc_dl.value.reason is flow_wire.WireFallbackReason.UI_AUTOMATION

    home = tmp_path / "gflow_home"
    prof = home / "profiles" / "p1"
    prof.mkdir(parents=True, exist_ok=True)
    with pytest.raises(flow_wire.WireReadUnavailable) as exc_fw:
        await flow_wire._execute_direct_rpc(
            prof, "nzlxg", settings=Settings(home=home, transport="ui_automation")
        )
    assert exc_fw.value.reason is flow_wire.WireFallbackReason.UI_AUTOMATION


@pytest.mark.asyncio
async def test_warm_human_interaction_moves_mouse_or_respects_skip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    moves: list[tuple[int, int]] = []
    sleeps: list[float] = []

    class _Mouse:
        async def move(self, x: int, y: int, *, steps: int = 1) -> None:
            assert 8 <= steps <= 14
            moves.append((x, y))

    class _Page:
        mouse = _Mouse()

    async def _fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(lumen_agent_chat.asyncio, "sleep", _fake_sleep)
    monkeypatch.delenv("GFLOW_CLI_SKIP_HUMAN_WARMUP", raising=False)
    await lumen_agent_chat._warm_human_interaction(_Page())  # type: ignore[arg-type]
    assert 2 <= len(moves) <= 3
    assert len(sleeps) == len(moves) + 1

    moves.clear()
    sleeps.clear()
    monkeypatch.setenv("GFLOW_CLI_SKIP_HUMAN_WARMUP", "1")
    await lumen_agent_chat._warm_human_interaction(_Page())  # type: ignore[arg-type]
    assert moves == [] and sleeps == []


@pytest.mark.asyncio
async def test_warm_human_interaction_focuses_composer_and_fails_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []

    class _Mouse:
        async def move(self, _x: float, _y: float, *, steps: int = 1) -> None:
            events.append(f"move:{steps}")

        async def wheel(self, _dx: float, dy: float) -> None:
            events.append(f"wheel:{dy > 0}")

        async def click(self, x: float, y: float) -> None:
            events.append(f"click:{200 <= x <= 600}:{400 <= y <= 460}")

    class _Composer:
        async def wait_for(self, *, state: str, timeout: int) -> None:
            events.append(f"wait:{state}:{timeout}")

        async def bounding_box(self) -> dict[str, float]:
            return {"x": 200.0, "y": 400.0, "width": 400.0, "height": 60.0}

    class _Loc:
        first = _Composer()

    class _Page:
        mouse = _Mouse()

        def locator(self, _sel: str) -> _Loc:
            return _Loc()

    monkeypatch.setattr(lumen_agent_chat.asyncio, "sleep", AsyncMock(return_value=None))
    monkeypatch.delenv("GFLOW_CLI_SKIP_HUMAN_WARMUP", raising=False)
    meta = await lumen_agent_chat._warm_human_interaction(_Page())  # type: ignore[arg-type]
    assert meta == {"warmed": True, "composer_focused": True}
    assert events[0] == "wait:visible:8000"
    assert "wheel:True" in events
    assert "click:True:True" in events

    # Fail-open when locator / bounding_box raises or returns None
    class _BrokenLoc:
        async def wait_for(self, **_kw: Any) -> None:
            raise RuntimeError("detached")

        async def bounding_box(self) -> None:
            return None

    class _BrokenPage:
        mouse = _Mouse()

        def locator(self, _sel: str) -> Any:
            return _BrokenLoc()

    events.clear()
    meta2 = await lumen_agent_chat._warm_human_interaction(_BrokenPage())  # type: ignore[arg-type]
    assert meta2 == {"warmed": True, "composer_focused": False}
    assert not any(e.startswith("click:") for e in events)
