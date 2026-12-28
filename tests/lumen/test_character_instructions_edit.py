"""Tier 1 unit & wire tests for Epic 1, Slice 1.4: Character & Instructions Update CRUD.

# This is made by Lumen.

Covers:
1. Pure wire payload builders for ``Zzl0ze``, ``wDg3C``, ``rzMKMb`` (single/combined/clear/LF),
   ``LXpojc`` (slot 0/1 delete), and ``Sc7aEb`` (slot 0/1 bind).
2. Anonymized response fixtures for ``Zzl0ze`` slot 5, ``wDg3C``, ``rzMKMb``, ``LXpojc``, and
   ``Sc7aEb`` (including archived filtering, slot occupancy, thumbnail preservation, and zero
   signed URL leakage).
3. Character selector resolution (``--id``, ``--name``, not-found, ambiguous -> exit 11).
4. ``edit_remote_character`` orchestration: direct HTTP, Playwright ``EVAL_FETCH_JS`` fallback,
   ``wDg3C`` / ``as29s`` lag fallbacks, local-file validation & upload BEFORE slot delete,
   occupied-slot ``LXpojc`` + ``Sc7aEb`` vs empty-slot ``Sc7aEb``, and HTTP/gRPC errors.
5. ``gflow character edit`` CLI validation, outputs (``json``/``id``/``table``), and exit codes.
6. ``gflow instructions edit`` CLI validation, ref classification/dedup/removal/clear, invariant
   enforcement, card ID + order + master-switch (``True`` and ``False``) preservation, and outputs.
"""

# This is made by Lumen.
from __future__ import annotations

import base64
import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from click.testing import CliRunner

from gflow_cli import cli_character_lumen, cli_instructions
from gflow_cli.api import flow_wire
from gflow_cli.api.character import Character
from gflow_cli.api.dto import AssetInfo
from gflow_cli.api.flow_wire import Tokens, WireFallbackReason, WireReadUnavailable
from gflow_cli.api.image import AgentInstruction, ProjectBrief
from gflow_cli.api.transports import lumen_characters
from gflow_cli.cli import main
from gflow_cli.config import Settings
from gflow_cli.errors import (
    ConfigurationError,
    FlowApiError,
    NetworkError,
    RateLimitError,
    WireFormatError,
)

_PID = "11111111-1111-4111-8111-111111111111"
_OTHER_PID = "99999999-9999-4999-8999-999999999999"

_EID_A = "eeeeeeee-1111-4111-8111-111111111111"
_EID_B = "eeeeeeee-2222-4222-8222-222222222222"
_EID_ARCHIVED = "eeeeeeee-3333-4333-8333-333333333333"
_EID_DUP_1 = "eeeeeeee-4444-4444-8444-444444444444"
_EID_DUP_2 = "eeeeeeee-5555-4555-8555-555555555555"

_WF_FACE_OLD = "aaaaaaaa-1111-4111-8111-111111111111"
_WF_BODY_OLD = "aaaaaaaa-2222-4222-8222-222222222222"
_WF_PROJ_IMG = "aaaaaaaa-3333-4333-8333-333333333333"
_WF_FACE_NEW = "aaaaaaaa-4444-4444-8444-444444444444"
_WF_BODY_NEW = "aaaaaaaa-5555-4555-8555-555555555555"

_MID_FACE_OLD = "bbbbbbbb-1111-4111-8111-111111111111"
_MID_BODY_OLD = "bbbbbbbb-2222-4222-8222-222222222222"
_MID_PROJ_IMG = "bbbbbbbb-3333-4333-8333-333333333333"
_MID_FACE_NEW = "bbbbbbbb-4444-4444-8444-444444444444"
_MID_BODY_NEW = "bbbbbbbb-5555-4555-8555-555555555555"
_MID_UPLOADED = "bbbbbbbb-6666-4666-8666-666666666666"
_MID_FRESH = "bbbbbbbb-7777-4777-8777-777777777777"

_SIGNED_SECRET = (
    "https://flow-content.google/image/bbbbbbbb-1111-4111-8111-111111111111"
    "?Expires=1795912907&KeyName=labs-flow-prod-cdn-key&Signature=secret-sig"
)

_TINY_PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgYGBgAAAABQABpfZFQAAAAABJRU5ErkJggg=="
)


def _wrap_batch_frame(rpcid: str, payload: Any) -> str:
    inner = json.dumps(payload, separators=(",", ":"))
    outer = json.dumps([["wrb.fr", rpcid, inner, None, None, None, "generic"]])
    return f")]}}'\n\n{len(outer)}\n{outer}\n"


def _wrap_batch_error(rpcid: str, code: int) -> str:
    outer = json.dumps([["wrb.fr", rpcid, None, None, None, [code], "generic"]])
    return f")]}}'\n\n{len(outer)}\n{outer}\n"


def _make_entity_row(
    *,
    project_id: str = _PID,
    entity_id: str = _EID_A,
    display_name: str = "Hero",
    images: list[list[str]] | None = None,
    voice: str | None = "charon",
    personality: str | None = "Calm narrator",
    thumbnail_media_id: str | None = _MID_FACE_OLD,
    archived: bool = False,
) -> list[Any]:
    parts: list[Any] = [
        images if images is not None else [[_WF_FACE_OLD]],
        [[None, voice]] if voice is not None else None,
        personality,
    ]
    while parts and parts[-1] is None:
        parts.pop()
    info: list[Any] = [1, display_name, parts]
    if archived:
        info.extend([None, True])
    return [
        project_id,
        entity_id,
        None,
        info,
        thumbnail_media_id,
        [128, 128] if thumbnail_media_id else None,
        [1795897490, 0],
        [1795897533, 0],
    ]


def _make_zzl0ze_fixture(characters: list[list[Any]] | None = None) -> list[Any]:
    chars = (
        characters
        if characters is not None
        else [
            _make_entity_row(
                entity_id=_EID_A,
                display_name="Hero",
                images=[[_WF_FACE_OLD], [_WF_BODY_OLD]],
                voice="charon",
                personality="Calm narrator",
                thumbnail_media_id=_MID_FACE_OLD,
            ),
            _make_entity_row(
                entity_id=_EID_B,
                display_name="Sidekick",
                images=[[_WF_FACE_OLD]],
                voice=None,
                personality=None,
                thumbnail_media_id=_MID_FACE_OLD,
            ),
            _make_entity_row(
                entity_id=_EID_ARCHIVED,
                display_name="ArchivedChar",
                archived=True,
            ),
        ]
    )
    return [
        None,  # slot 0: collections
        [
            [
                _WF_FACE_OLD,
                None,
                None,
                ["face.png", [1, 0], None, None, _MID_FACE_OLD],
                _PID,
                _EID_A,
            ],
            [
                _WF_BODY_OLD,
                None,
                None,
                ["body.png", [1, 0], None, None, _MID_BODY_OLD],
                _PID,
                _EID_A,
            ],
            [_WF_PROJ_IMG, None, None, ["proj.png", [1, 0], None, None, _MID_PROJ_IMG], _PID],
        ],  # slot 1: workflows
        [
            [
                _MID_FACE_OLD,
                _PID,
                _WF_FACE_OLD,
                None,
                None,
                [[1, 0], None, None, None, None, _SIGNED_SECRET],
            ],
            [
                _MID_PROJ_IMG,
                _PID,
                _WF_PROJ_IMG,
                None,
                None,
                [[1, 0], None, None, None, None, _SIGNED_SECRET],
            ],
        ],  # slot 2: media
        [],  # slot 3: voices
        None,  # slot 4: scenes
        chars,  # slot 5: characters
        None,  # slot 6: scene clips
        None,  # slot 7: agentInfo
    ]


# ===========================================================================
# 1. Pure payload builders (lumen_characters)
# ===========================================================================


# This is made by Lumen.
class TestCharacterPayloadBuilders:
    def test_rename_only_payload(self) -> None:
        payload = lumen_characters.build_patch_character_payload(_PID, _EID_A, new_name="Hero v2")
        assert payload == [
            [_PID, _EID_A, None, [None, "Hero v2"]],
            [["entity_info.display_name"]],
        ]

    def test_voice_and_personality_combined_payload_normalizes_case_and_lf(self) -> None:
        payload = lumen_characters.build_patch_character_payload(
            _PID,
            _EID_A,
            new_name="Hero v3",
            voice="Aoede",
            personality="Line 1\r\nLine 2",
        )
        assert payload == [
            [
                _PID,
                _EID_A,
                None,
                [None, "Hero v3", [None, [[None, "aoede"]], "Line 1\nLine 2"]],
            ],
            [
                [
                    "entity_info.display_name",
                    "entity_info.character_info.audio_references",
                    "entity_info.character_info.personality_notes",
                ]
            ],
        ]

    def test_clear_voice_and_clear_personality_emit_empty_char_info(self) -> None:
        p_voice = lumen_characters.build_patch_character_payload(_PID, _EID_A, clear_voice=True)
        assert p_voice == [
            [_PID, _EID_A, None, [None, None, []]],
            [["entity_info.character_info.audio_references"]],
        ]
        p_notes = lumen_characters.build_patch_character_payload(
            _PID, _EID_A, clear_personality=True
        )
        assert p_notes == [
            [_PID, _EID_A, None, [None, None, []]],
            [["entity_info.character_info.personality_notes"]],
        ]
        p_empty_str = lumen_characters.build_patch_character_payload(_PID, _EID_A, personality="")
        assert p_empty_str == p_notes

    def test_mixed_set_and_clear_payloads(self) -> None:
        p1 = lumen_characters.build_patch_character_payload(
            _PID, _EID_A, voice="Fenrir", clear_personality=True
        )
        assert p1 == [
            [_PID, _EID_A, None, [None, None, [None, [[None, "fenrir"]]]]],
            [
                [
                    "entity_info.character_info.audio_references",
                    "entity_info.character_info.personality_notes",
                ]
            ],
        ]
        p2 = lumen_characters.build_patch_character_payload(
            _PID, _EID_A, clear_voice=True, personality="Stoic"
        )
        assert p2 == [
            [_PID, _EID_A, None, [None, None, [None, None, "Stoic"]]],
            [
                [
                    "entity_info.character_info.audio_references",
                    "entity_info.character_info.personality_notes",
                ]
            ],
        ]

    def test_patch_payload_rejects_empty_and_conflicts(self) -> None:
        with pytest.raises(ValueError, match="at least one"):
            lumen_characters.build_patch_character_payload(_PID, _EID_A)
        with pytest.raises(ValueError, match="mutually exclusive"):
            lumen_characters.build_patch_character_payload(
                _PID, _EID_A, voice="Charon", clear_voice=True
            )
        with pytest.raises(ValueError, match="mutually exclusive"):
            lumen_characters.build_patch_character_payload(
                _PID, _EID_A, personality="x", clear_personality=True
            )

    def test_delete_and_bind_image_slot_payloads(self) -> None:
        assert lumen_characters.build_delete_character_image_payload(_PID, _EID_A, 0) == [
            None,
            _PID,
            _EID_A,
            0,
        ]
        assert lumen_characters.build_delete_character_image_payload(_PID, _EID_A, 1) == [
            None,
            _PID,
            _EID_A,
            1,
        ]
        with pytest.raises(ValueError, match="slot_index"):
            lumen_characters.build_delete_character_image_payload(_PID, _EID_A, 2)

        bind = lumen_characters.build_bind_character_image_payload(
            _MID_PROJ_IMG,
            _PID,
            _EID_A,
            1,
            request_ids=("REQ-1", "REQ-2"),
        )
        assert bind == [
            _MID_PROJ_IMG,
            None,
            None,
            _PID,
            None,
            None,
            None,
            [None, None, [_EID_A, [1]]],
            None,
            "REQ-1",
            "REQ-2",
        ]
        with pytest.raises(ValueError, match="slot_index"):
            lumen_characters.build_bind_character_image_payload(_MID_PROJ_IMG, _PID, _EID_A, 3)

    def test_get_entity_and_project_read_payloads(self) -> None:
        assert lumen_characters.build_get_entity_payload(_EID_A) == [None, [_EID_A]]
        assert lumen_characters.build_project_read_payload(_PID) == [
            f"projects/{_PID}",
            None,
            None,
            None,
            [1],
        ]


# ===========================================================================
# 2. Pure response parsers & selectors (lumen_characters)
# ===========================================================================


# This is made by Lumen.
class TestCharacterParsersAndSelectors:
    def test_parse_project_characters_skips_archived_and_tracks_slots(self) -> None:
        parsed = lumen_characters.parse_project_characters(_PID, _make_zzl0ze_fixture())
        assert len(parsed) == 2
        char_a, slots_a = parsed[0]
        assert char_a.entity_id == _EID_A
        assert char_a.display_name == "Hero"
        assert char_a.voice == "Charon"
        assert char_a.personality == "Calm narrator"
        assert char_a.workflow_ids == (_WF_FACE_OLD, _WF_BODY_OLD)
        assert char_a.thumbnail_media_id == _MID_FACE_OLD
        assert slots_a == (True, True)

        char_b, slots_b = parsed[1]
        assert char_b.entity_id == _EID_B
        assert char_b.voice is None
        assert char_b.personality is None
        assert slots_b == (True, False)
        assert _SIGNED_SECRET not in repr(parsed)

    def test_parse_patch_character_response_preserves_fallback_thumb(self) -> None:
        echo = [
            _make_entity_row(
                entity_id=_EID_A,
                display_name="Hero Renamed",
                images=[[_WF_FACE_OLD], []],
                voice="aoede",
                personality=None,
                thumbnail_media_id=None,
            )
        ]
        char = lumen_characters.parse_patch_character_response(
            echo,
            expected_entity_id=_EID_A,
            fallback_thumbnail_media_id=_MID_FACE_OLD,
        )
        assert char.display_name == "Hero Renamed"
        assert char.voice == "Aoede"
        assert char.personality is None
        assert char.workflow_ids == (_WF_FACE_OLD,)
        assert char.thumbnail_media_id == _MID_FACE_OLD

    def test_parse_patch_character_response_rejects_mismatch_or_empty(self) -> None:
        with pytest.raises(WireFormatError, match="carries no character"):
            lumen_characters.parse_patch_character_response([], expected_entity_id=_EID_A)
        echo_wrong = [_make_entity_row(entity_id=_EID_B)]
        with pytest.raises(WireFormatError, match="entity ID mismatch"):
            lumen_characters.parse_patch_character_response(echo_wrong, expected_entity_id=_EID_A)

    def test_parse_get_entity_response_handles_nested_wdg3c(self) -> None:
        wdg = [
            [
                [
                    _make_entity_row(
                        entity_id=_EID_A, images=[[_WF_FACE_OLD], []], thumbnail_media_id=None
                    )
                ]
            ]
        ]
        parsed = lumen_characters.parse_get_entity_response(
            wdg,
            expected_entity_id=_EID_A,
            expected_project_id=_PID,
            fallback_thumbnail_media_id=_MID_FACE_OLD,
        )
        assert parsed is not None
        char, slots = parsed
        assert char.entity_id == _EID_A
        assert char.thumbnail_media_id == _MID_FACE_OLD
        assert slots == (True, False)

        # Wrong project returns None
        assert (
            lumen_characters.parse_get_entity_response(
                wdg, expected_entity_id=_EID_A, expected_project_id=_OTHER_PID
            )
            is None
        )

    def test_parse_bind_character_image_response(self) -> None:
        reply = [
            [_MID_BODY_NEW, _PID, _WF_BODY_NEW],
            [
                _WF_BODY_NEW,
                None,
                None,
                ["body.png", [1, 0], None, None, _MID_BODY_NEW],
                _PID,
                _EID_A,
            ],
        ]
        assert lumen_characters.parse_bind_character_image_response(
            reply, expected_entity_id=_EID_A
        ) == (_WF_BODY_NEW, _MID_BODY_NEW)

        wrong = [
            [_MID_BODY_NEW, _PID, _WF_BODY_NEW],
            [_WF_BODY_NEW, None, None, ["body.png"], _PID, _EID_B],
        ]
        with pytest.raises(WireFormatError, match="bound to"):
            lumen_characters.parse_bind_character_image_response(wrong, expected_entity_id=_EID_A)

    def test_resolve_character_selector_exact_not_found_and_ambiguous(self) -> None:
        dups = lumen_characters.parse_project_characters(
            _PID,
            _make_zzl0ze_fixture(
                [
                    _make_entity_row(entity_id=_EID_DUP_1, display_name="Twin"),
                    _make_entity_row(entity_id=_EID_DUP_2, display_name="Twin"),
                ]
            ),
        )
        assert (
            lumen_characters.resolve_character_selector(dups, entity_id=_EID_DUP_2)[0].entity_id
            == _EID_DUP_2
        )
        with pytest.raises(ConfigurationError, match="ambiguous character name"):
            lumen_characters.resolve_character_selector(dups, name="Twin")
        with pytest.raises(ConfigurationError, match="character not found"):
            lumen_characters.resolve_character_selector(dups, name="Missing")


# ===========================================================================
# 3. Direct HTTP + Playwright fallback + slot orchestration tests
# ===========================================================================


# This is made by Lumen.
class TestEditRemoteCharacterOrchestration:
    async def test_direct_http_metadata_edit_uses_single_rzmkmb(self, tmp_path: Path) -> None:
        sent_rpcs: list[tuple[str, Any]] = []

        async def _fake_direct_rpc(
            client: Any,
            profile_dir: Path,
            headers: dict[str, str],
            rpcid: str,
            payload_obj: list[Any],
            *,
            source_path: str,
            target_label: str | None = None,
        ) -> Any:
            sent_rpcs.append((rpcid, payload_obj))
            if rpcid == "Zzl0ze":
                return _make_zzl0ze_fixture()
            if rpcid == "rzMKMb":
                return [
                    _make_entity_row(
                        entity_id=_EID_A,
                        display_name="Hero Prime",
                        images=[[_WF_FACE_OLD], [_WF_BODY_OLD]],
                        voice="fenrir",
                        personality="Bold guide",
                        thumbnail_media_id=None,
                    )
                ]
            raise AssertionError(f"unexpected rpc {rpcid}")

        with (
            patch.object(
                lumen_characters,
                "_direct_headers",
                new=AsyncMock(return_value={"cookie": "a=b", "user-agent": "ua"}),
            ),
            patch.object(lumen_characters, "_direct_rpc", side_effect=_fake_direct_rpc),
        ):
            updated = await lumen_characters.edit_remote_character(
                tmp_path,
                _PID,
                name="Hero",
                edit=lumen_characters.CharacterEditRequest(
                    new_name="Hero Prime", voice="Fenrir", personality="Bold guide"
                ),
            )

        assert [r for r, _ in sent_rpcs] == ["Zzl0ze", "rzMKMb"]
        assert updated.entity_id == _EID_A
        assert updated.display_name == "Hero Prime"
        assert updated.voice == "Fenrir"
        assert updated.personality == "Bold guide"
        assert updated.thumbnail_media_id == _MID_FACE_OLD

    async def test_uuid_face_swap_and_clear_body_uses_lxpojc_and_sc7aeb(
        self, tmp_path: Path
    ) -> None:
        sent_rpcs: list[tuple[str, Any]] = []

        async def _fake_direct_rpc(
            client: Any,
            profile_dir: Path,
            headers: dict[str, str],
            rpcid: str,
            payload_obj: list[Any],
            *,
            source_path: str,
            target_label: str | None = None,
        ) -> Any:
            sent_rpcs.append((rpcid, payload_obj))
            if rpcid == "Zzl0ze":
                return _make_zzl0ze_fixture()
            if rpcid == "wDg3C":
                if any(r == "Sc7aEb" for r, _ in sent_rpcs):
                    return [
                        [
                            [
                                _make_entity_row(
                                    entity_id=_EID_A,
                                    images=[[_WF_FACE_NEW], []],
                                    thumbnail_media_id=None,
                                )
                            ]
                        ]
                    ]
                return [
                    [
                        [
                            _make_entity_row(
                                entity_id=_EID_A,
                                images=[[_WF_FACE_OLD], [_WF_BODY_OLD]],
                                thumbnail_media_id=None,
                            )
                        ]
                    ]
                ]
            if rpcid == "LXpojc":
                return [
                    _make_entity_row(entity_id=_EID_A, images=[[], []], thumbnail_media_id=None)
                ]
            if rpcid == "Sc7aEb":
                return [
                    [_MID_FACE_NEW, _PID, _WF_FACE_NEW],
                    [_WF_FACE_NEW, None, None, ["proj.png"], _PID, _EID_A],
                ]
            raise AssertionError(f"unexpected rpc {rpcid}")

        with (
            patch.object(
                lumen_characters,
                "_direct_headers",
                new=AsyncMock(return_value={"cookie": "a=b", "user-agent": "ua"}),
            ),
            patch.object(lumen_characters, "_direct_rpc", side_effect=_fake_direct_rpc),
        ):
            # Pass workflow UUID (_WF_PROJ_IMG) to verify workflow_id -> media_id resolution!
            updated = await lumen_characters.edit_remote_character(
                tmp_path,
                _PID,
                entity_id=_EID_A,
                edit=lumen_characters.CharacterEditRequest(image_ref=_WF_PROJ_IMG, clear_body=True),
            )

        assert [r for r, _ in sent_rpcs] == [
            "Zzl0ze",
            "wDg3C",
            "LXpojc",
            "Sc7aEb",
            "LXpojc",
            "wDg3C",
        ]
        # Verify slot 0 was cleared then bound with resolved _MID_PROJ_IMG, then slot 1 cleared
        assert sent_rpcs[2][1] == [None, _PID, _EID_A, 0]
        assert sent_rpcs[3][1][0] == _MID_PROJ_IMG
        assert sent_rpcs[3][1][7] == [None, None, [_EID_A, [0]]]
        assert sent_rpcs[4][1] == [None, _PID, _EID_A, 1]
        assert updated.workflow_ids == (_WF_FACE_NEW,)
        assert updated.thumbnail_media_id == _MID_FACE_NEW

    async def test_local_file_upload_runs_before_slot_delete_and_skips_lxpojc_on_empty_body(
        self, tmp_path: Path
    ) -> None:
        body_png = tmp_path / "body.png"
        body_png.write_bytes(_TINY_PNG)
        call_order: list[str] = []

        async def _fake_direct_rpc(
            client: Any,
            profile_dir: Path,
            headers: dict[str, str],
            rpcid: str,
            payload_obj: list[Any],
            *,
            source_path: str,
            target_label: str | None = None,
        ) -> Any:
            call_order.append(rpcid)
            if rpcid == "Zzl0ze":
                return _make_zzl0ze_fixture()
            if rpcid == "wDg3C":
                if "Sc7aEb" in call_order:
                    return [
                        [
                            [
                                _make_entity_row(
                                    entity_id=_EID_B,
                                    display_name="Sidekick",
                                    images=[[_WF_FACE_OLD], [_WF_BODY_NEW]],
                                    voice=None,
                                    personality=None,
                                    thumbnail_media_id=None,
                                )
                            ]
                        ]
                    ]
                return [
                    [
                        [
                            _make_entity_row(
                                entity_id=_EID_B,
                                display_name="Sidekick",
                                images=[[_WF_FACE_OLD]],
                                voice=None,
                                personality=None,
                                thumbnail_media_id=None,
                            )
                        ]
                    ]
                ]
            if rpcid == "Sc7aEb":
                assert payload_obj[0] == _MID_UPLOADED
                assert payload_obj[7] == [None, None, [_EID_B, [1]]]
                return [
                    [_MID_BODY_NEW, _PID, _WF_BODY_NEW],
                    [_WF_BODY_NEW, None, None, ["body.png"], _PID, _EID_B],
                ]
            raise AssertionError(f"unexpected rpc {rpcid}")

        async def _fake_upload(
            profile_dir: Path,
            project_id: str,
            *,
            face_path: Path | None,
            body_path: Path | None,
            settings: Any,
        ) -> tuple[str | None, str | None]:
            call_order.append("upload_image")
            assert face_path is None
            assert body_path == body_png
            return None, _MID_UPLOADED

        with (
            patch.object(
                lumen_characters,
                "_direct_headers",
                new=AsyncMock(return_value={"cookie": "a=b", "user-agent": "ua"}),
            ),
            patch.object(lumen_characters, "_direct_rpc", side_effect=_fake_direct_rpc),
            patch.object(lumen_characters, "_upload_local_images", side_effect=_fake_upload),
        ):
            updated = await lumen_characters.edit_remote_character(
                tmp_path,
                _PID,
                entity_id=_EID_B,
                edit=lumen_characters.CharacterEditRequest(body_image_ref=str(body_png)),
            )

        # Sidekick had empty slot 1, so LXpojc was NOT called; upload ran before Sc7aEb!
        assert call_order == ["Zzl0ze", "wDg3C", "upload_image", "Sc7aEb", "wDg3C"]
        assert updated.workflow_ids == (_WF_FACE_OLD, _WF_BODY_NEW)
        assert updated.thumbnail_media_id == _MID_FACE_OLD

    async def test_wdg3c_and_as29s_lag_fallback_when_zzl0ze_is_stale(self, tmp_path: Path) -> None:
        sent_rpcs: list[str] = []

        async def _fake_direct_rpc(
            client: Any,
            profile_dir: Path,
            headers: dict[str, str],
            rpcid: str,
            payload_obj: list[Any],
            *,
            source_path: str,
            target_label: str | None = None,
        ) -> Any:
            sent_rpcs.append(rpcid)
            if rpcid == "Zzl0ze":
                return [None, [], [], [], None, [], None, None]
            if rpcid == "wDg3C":
                return [
                    [
                        [
                            _make_entity_row(
                                entity_id=_EID_A, images=[[_WF_FACE_OLD]], thumbnail_media_id=None
                            )
                        ]
                    ]
                ]
            if rpcid == "as29s":
                return [_MID_FRESH, _PID, _WF_BODY_NEW]
            if rpcid == "Sc7aEb":
                return [
                    [_MID_BODY_NEW, _PID, _WF_BODY_NEW],
                    [_WF_BODY_NEW, None, None, ["fresh.png"], _PID, _EID_A],
                ]
            raise AssertionError(f"unexpected rpc {rpcid}")

        with (
            patch.object(
                lumen_characters,
                "_direct_headers",
                new=AsyncMock(return_value={"cookie": "a=b", "user-agent": "ua"}),
            ),
            patch.object(lumen_characters, "_direct_rpc", side_effect=_fake_direct_rpc),
        ):
            updated = await lumen_characters.edit_remote_character(
                tmp_path,
                _PID,
                entity_id=_EID_A,
                edit=lumen_characters.CharacterEditRequest(body_image_ref=_MID_FRESH),
            )

        assert "as29s" in sent_rpcs
        assert "wDg3C" in sent_rpcs
        assert updated.entity_id == _EID_A

    async def test_wire_fallback_uses_playwright_page_rpc(self, tmp_path: Path) -> None:
        fake_page = MagicMock()
        fake_page.url = f"https://flow.google.com/project/{_PID}"
        eval_calls: list[Any] = []

        async def _fake_eval(script: str, arg: Any = None) -> Any:
            eval_calls.append(arg)
            if arg is None:
                return {"at": "tok-1", "fsid": "123", "bl": "boq_test"}
            url = str(arg["url"])
            if "rpcids=Zzl0ze" in url:
                return {"status": 200, "text": _wrap_batch_frame("Zzl0ze", _make_zzl0ze_fixture())}
            if "rpcids=LXpojc" in url:
                return {
                    "status": 200,
                    "text": _wrap_batch_frame(
                        "LXpojc",
                        [
                            _make_entity_row(
                                entity_id=_EID_A,
                                images=[[_WF_FACE_OLD], []],
                                thumbnail_media_id=None,
                            )
                        ],
                    ),
                }
            if "rpcids=wDg3C" in url:
                return {
                    "status": 200,
                    "text": _wrap_batch_frame(
                        "wDg3C",
                        [
                            [
                                [
                                    _make_entity_row(
                                        entity_id=_EID_A,
                                        images=[[_WF_FACE_OLD], [_WF_BODY_OLD]],
                                        thumbnail_media_id=None,
                                    )
                                ]
                            ]
                        ],
                    ),
                }
            raise AssertionError(f"unexpected url {url}")

        fake_page.evaluate = AsyncMock(side_effect=_fake_eval)

        class _FakeFlowClient:
            def __init__(self, **_kw: Any) -> None:
                pass

            async def __aenter__(self) -> _FakeFlowClient:
                return self

            async def __aexit__(self, *_a: Any) -> bool:
                return False

            async def _checkout_page(self) -> Any:
                return fake_page

            def _checkin_page(self, _p: Any) -> None:
                pass

        with (
            patch.object(
                lumen_characters,
                "_direct_headers",
                new=AsyncMock(side_effect=WireReadUnavailable(WireFallbackReason.DISABLED)),
            ),
            patch.object(lumen_characters, "FlowApiClient", _FakeFlowClient),
        ):
            updated = await lumen_characters.edit_remote_character(
                tmp_path,
                _PID,
                entity_id=_EID_A,
                edit=lumen_characters.CharacterEditRequest(clear_body=True),
                settings=Settings(_env_file=None, wire_reads=False),  # pyright: ignore[reportCallIssue]
            )

        assert updated.workflow_ids == (_WF_FACE_OLD,)
        assert updated.thumbnail_media_id == _MID_FACE_OLD

    async def test_direct_rpc_maps_429_503_and_grpc_errors(self, tmp_path: Path) -> None:
        mock_http = AsyncMock(spec=httpx.AsyncClient)

        with patch.object(
            flow_wire,
            "shell_tokens",
            new=AsyncMock(return_value=Tokens(at="at-tok", fsid="1", bl="boq_1")),
        ):
            mock_http.post.return_value = httpx.Response(429, text="rate limited")
            with pytest.raises(RateLimitError):
                await lumen_characters._direct_rpc(
                    mock_http, tmp_path, {}, "rzMKMb", [], source_path=f"/project/{_PID}"
                )

            mock_http.post.return_value = httpx.Response(503, text="unavailable")
            with pytest.raises(NetworkError):
                await lumen_characters._direct_rpc(
                    mock_http, tmp_path, {}, "rzMKMb", [], source_path=f"/project/{_PID}"
                )

            mock_http.post.return_value = httpx.Response(200, text=_wrap_batch_error("rzMKMb", 5))
            with pytest.raises(FlowApiError) as exc_info:
                await lumen_characters._direct_rpc(
                    mock_http, tmp_path, {}, "rzMKMb", [], source_path=f"/project/{_PID}"
                )
            assert exc_info.value.status == 404
            assert exc_info.value.code == 5


# ===========================================================================
# 4. CLI tests — `gflow character edit`
# ===========================================================================


# This is made by Lumen.
class TestCharacterEditCli:
    def _patch_cli(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        result: Character | None = None,
        exc: Exception | None = None,
    ) -> list[dict[str, Any]]:
        recorded: list[dict[str, Any]] = []

        async def _fake_edit(
            profile_dir: Path,
            project_id: str,
            *,
            entity_id: str | None = None,
            name: str | None = None,
            edit: lumen_characters.CharacterEditRequest,
            settings: Any = None,
        ) -> Character:
            recorded.append(
                {
                    "project_id": project_id,
                    "entity_id": entity_id,
                    "name": name,
                    "edit": edit,
                }
            )
            if exc is not None:
                raise exc
            assert result is not None
            return result

        monkeypatch.setattr(cli_character_lumen, "_resolve_profile", lambda p: p or "default")
        monkeypatch.setattr(cli_character_lumen, "_make_provider_dir", lambda _n: Path("/fake"))
        monkeypatch.setattr(lumen_characters, "edit_remote_character", _fake_edit)
        return recorded

    def test_validation_errors_exit_2(self, tmp_path: Path) -> None:
        runner = CliRunner()
        # Neither --id nor --name
        r1 = runner.invoke(main, ["character", "edit", "--project", _PID, "--new-name", "X"])
        assert r1.exit_code == 2
        # Both --id and --name
        r2 = runner.invoke(
            main,
            [
                "character",
                "edit",
                "--project",
                _PID,
                "--id",
                _EID_A,
                "--name",
                "Hero",
                "--new-name",
                "X",
            ],
        )
        assert r2.exit_code == 2
        assert "mutually exclusive" in r2.output
        # No mutator provided
        r3 = runner.invoke(main, ["character", "edit", "--project", _PID, "--id", _EID_A])
        assert r3.exit_code == 2
        assert "Provide at least one change" in r3.output
        # Blank --new-name
        r4 = runner.invoke(
            main, ["character", "edit", "--project", _PID, "--id", _EID_A, "--new-name", "   "]
        )
        assert r4.exit_code == 2
        # Invalid --voice
        r5 = runner.invoke(
            main, ["character", "edit", "--project", _PID, "--id", _EID_A, "--voice", "NotAVoice"]
        )
        assert r5.exit_code == 2
        assert "unknown voice" in r5.output
        # --voice + --clear-voice
        r6 = runner.invoke(
            main,
            [
                "character",
                "edit",
                "--project",
                _PID,
                "--id",
                _EID_A,
                "--voice",
                "Charon",
                "--clear-voice",
            ],
        )
        assert r6.exit_code == 2
        # --personality + --clear-personality
        r7 = runner.invoke(
            main,
            [
                "character",
                "edit",
                "--project",
                _PID,
                "--id",
                _EID_A,
                "--personality",
                "hi",
                "--clear-personality",
            ],
        )
        assert r7.exit_code == 2
        # --body-image + --clear-body
        r8 = runner.invoke(
            main,
            [
                "character",
                "edit",
                "--project",
                _PID,
                "--id",
                _EID_A,
                "--body-image",
                _MID_PROJ_IMG,
                "--clear-body",
            ],
        )
        assert r8.exit_code == 2
        # Missing local file path for --image
        r9 = runner.invoke(
            main,
            [
                "character",
                "edit",
                "--project",
                _PID,
                "--id",
                _EID_A,
                "--image",
                str(tmp_path / "missing.png"),
            ],
        )
        assert r9.exit_code == 2
        assert "file not found" in r9.output

    def test_ambiguous_name_exits_11(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._patch_cli(
            monkeypatch,
            exc=ConfigurationError(
                detail="ambiguous character name 'Twin'", route="batchexecute:Zzl0ze"
            ),
        )
        res = CliRunner().invoke(
            main, ["character", "edit", "--project", _PID, "--name", "Twin", "--new-name", "Twin2"]
        )
        assert res.exit_code == 11

    def test_json_id_and_table_outputs(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        png = tmp_path / "face2.png"
        png.write_bytes(_TINY_PNG)
        updated = Character(
            entity_id=_EID_A,
            display_name="Hero Renamed",
            project_id=_PID,
            workflow_ids=(_WF_FACE_NEW,),
            voice="Aoede",
            personality="Witty",
            thumbnail_media_id=_MID_FACE_NEW,
        )
        recorded = self._patch_cli(monkeypatch, result=updated)
        runner = CliRunner()

        r_json = runner.invoke(
            main,
            [
                "character",
                "edit",
                "--project",
                _PID,
                "--name",
                "Hero",
                "--new-name",
                "Hero Renamed",
                "--voice",
                "aoede",
                "--personality",
                "Witty",
                "--image",
                str(png),
                "--clear-body",
                "--json",
            ],
            catch_exceptions=False,
        )
        assert r_json.exit_code == 0
        data = json.loads(r_json.output)
        assert data == {
            "status": "ok",
            "character": {
                "entity_id": _EID_A,
                "display_name": "Hero Renamed",
                "project_id": _PID,
                "workflow_ids": [_WF_FACE_NEW],
                "voice": "Aoede",
                "personality": "Witty",
                "thumbnail_media_id": _MID_FACE_NEW,
            },
        }
        assert recorded[0]["edit"].voice == "Aoede"
        assert recorded[0]["edit"].clear_body is True
        assert recorded[0]["edit"].image_ref == str(png)

        r_id = runner.invoke(
            main,
            ["character", "edit", "--project", _PID, "--id", _EID_A, "--clear-voice", "-o", "id"],
            catch_exceptions=False,
        )
        assert r_id.exit_code == 0
        assert r_id.output.strip() == _EID_A

        r_tbl = runner.invoke(
            main,
            [
                "character",
                "edit",
                "--project",
                _PID,
                "--id",
                _EID_A,
                "--personality",
                "",
            ],
            catch_exceptions=False,
        )
        assert r_tbl.exit_code == 0
        assert "Character updated:" in r_tbl.output
        assert "Hero Renamed" in r_tbl.output
        assert recorded[2]["edit"].clear_personality is True
        assert recorded[2]["edit"].personality is None


# ===========================================================================
# 5. CLI tests — `gflow instructions edit`
# ===========================================================================


class _FakeInstructionsClient:
    def __init__(self, brief: ProjectBrief) -> None:
        self.brief = brief
        self.patched: list[dict[str, Any]] = []
        self.uploads: list[tuple[str, Path]] = []

    async def __aenter__(self) -> _FakeInstructionsClient:
        return self

    async def __aexit__(self, *_a: Any) -> bool:
        return False

    async def get_agent_info(self, project_id: str) -> ProjectBrief:
        return self.brief

    async def patch_agent_info(
        self,
        project_id: str,
        *,
        enabled: bool | None = None,
        cards: tuple[AgentInstruction, ...] | None = None,
    ) -> dict[str, Any]:
        self.patched.append({"project_id": project_id, "enabled": enabled, "cards": cards})
        if cards is not None:
            self.brief = ProjectBrief(
                enabled=enabled if enabled is not None else self.brief.enabled,
                cards=cards,
                agent_toggle_state=self.brief.agent_toggle_state,
            )
        return {}

    async def upload_image(self, project_id: str, image_path: Path) -> AssetInfo:
        self.uploads.append((project_id, image_path))
        return AssetInfo(
            name=_MID_UPLOADED,
            project_id=project_id,
            workflow_id="wf-up",
            display_name=image_path.name,
            width=128,
            height=128,
        )


def _sample_brief(*, master_enabled: bool = True) -> ProjectBrief:
    return ProjectBrief(
        enabled=master_enabled,
        cards=(
            AgentInstruction(
                id="card-1",
                title="Palette",
                text="Warm analog film",
                enabled=True,
                image_media_ids=(_MID_FACE_OLD,),
                character_ids=(_EID_A,),
            ),
            AgentInstruction(
                id="card-2",
                title="Framing",
                text="Medium closeup",
                enabled=False,
                image_media_ids=(),
                character_ids=(),
            ),
        ),
    )


# This is made by Lumen.
class TestInstructionsEditCli:
    def _patch(self, monkeypatch: pytest.MonkeyPatch, client: _FakeInstructionsClient) -> None:
        monkeypatch.setattr(cli_instructions, "FlowApiClient", lambda **_kw: client)
        monkeypatch.setattr(cli_instructions, "_resolve_profile", lambda p: p or "default")
        monkeypatch.setattr(cli_instructions, "_make_provider_dir", lambda _n: Path("/fake"))

    def test_validation_errors_exit_2(self) -> None:
        runner = CliRunner()
        # Neither TITLE nor --id
        assert (
            runner.invoke(
                main, ["instructions", "edit", "--project", _PID, "--text", "x"]
            ).exit_code
            == 2
        )
        # Both TITLE and --id
        assert (
            runner.invoke(
                main,
                [
                    "instructions",
                    "edit",
                    "Palette",
                    "--id",
                    "card-1",
                    "--project",
                    _PID,
                    "--text",
                    "x",
                ],
            ).exit_code
            == 2
        )
        # No mutators
        r_no_mut = runner.invoke(main, ["instructions", "edit", "Palette", "--project", _PID])
        assert r_no_mut.exit_code == 2
        assert "Provide at least one change" in r_no_mut.output
        # --clear-refs combined with --add-ref or --rm-ref
        r_conflict = runner.invoke(
            main,
            [
                "instructions",
                "edit",
                "Palette",
                "--project",
                _PID,
                "--clear-refs",
                "--add-ref",
                _MID_PROJ_IMG,
            ],
        )
        assert r_conflict.exit_code == 2
        # Blank --title
        assert (
            runner.invoke(
                main, ["instructions", "edit", "Palette", "--project", _PID, "--title", "  "]
            ).exit_code
            == 2
        )

    def test_edit_preserves_card_id_order_siblings_and_master_switch_false(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        local_png = tmp_path / "mood.png"
        local_png.write_bytes(_TINY_PNG)
        client = _FakeInstructionsClient(_sample_brief(master_enabled=False))
        self._patch(monkeypatch, client)

        res = CliRunner().invoke(
            main,
            [
                "instructions",
                "edit",
                "Palette",
                "--project",
                _PID,
                "--title",
                "Palette v2",
                "--text",
                "Cool twilight tones",
                "--add-ref",
                _MID_FACE_OLD,  # duplicate -> deduplicated!
                "--add-ref",
                _MID_PROJ_IMG,
                "--add-ref",
                str(local_png),
                "--add-ref",
                "HeroChar",
                "--disable",
                "--json",
            ],
            catch_exceptions=False,
        )
        assert res.exit_code == 0
        data = json.loads(res.output)
        assert data == {
            "status": "ok",
            "command": "instructions edit",
            "project_id": _PID,
            "card": {
                "id": "card-1",
                "title": "Palette v2",
                "enabled": False,
                "text": "Cool twilight tones",
                "image_media_ids": [_MID_FACE_OLD, _MID_PROJ_IMG, _MID_UPLOADED],
                "character_ids": [_EID_A, "HeroChar"],
            },
        }
        assert len(client.patched) == 1
        assert client.patched[0]["enabled"] is False
        cards = client.patched[0]["cards"]
        assert [c.id for c in cards] == ["card-1", "card-2"]
        assert cards[1].title == "Framing"
        assert cards[1].enabled is False
        assert len(client.uploads) == 1

    def test_rm_ref_enable_and_id_table_outputs_preserve_master_switch_true(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _FakeInstructionsClient(_sample_brief(master_enabled=True))
        self._patch(monkeypatch, client)
        runner = CliRunner()

        r_id = runner.invoke(
            main,
            [
                "instructions",
                "edit",
                "--id",
                "card-1",
                "--project",
                _PID,
                "--rm-ref",
                _MID_FACE_OLD,
                "--rm-ref",
                f"projects/{_PID}/entities/{_EID_A}",
                "-o",
                "id",
            ],
            catch_exceptions=False,
        )
        assert r_id.exit_code == 0
        assert r_id.output.strip() == "card-1"
        assert client.patched[0]["enabled"] is True
        assert client.brief.cards[0].image_media_ids == ()
        assert client.brief.cards[0].character_ids == ()

        r_tbl = runner.invoke(
            main,
            [
                "instructions",
                "edit",
                "--id",
                "card-2",
                "--project",
                _PID,
                "--enable",
            ],
            catch_exceptions=False,
        )
        assert r_tbl.exit_code == 0
        assert "Updated enabled card Framing (card-2)" in r_tbl.output
        assert client.brief.cards[1].enabled is True

    def test_rm_ref_missing_and_invariant_violation_exit_2(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _FakeInstructionsClient(_sample_brief(master_enabled=True))
        self._patch(monkeypatch, client)
        runner = CliRunner()

        # Removing a ref not on the card exits 2 and sends no PATCH
        r_missing = runner.invoke(
            main,
            ["instructions", "edit", "Palette", "--project", _PID, "--rm-ref", "not-attached"],
        )
        assert r_missing.exit_code == 2
        assert "not currently attached" in r_missing.output
        assert client.patched == []

        # Clearing refs AND setting empty text violates card invariant -> exit 2
        r_empty = runner.invoke(
            main,
            [
                "instructions",
                "edit",
                "Palette",
                "--project",
                _PID,
                "--text",
                "",
                "--clear-refs",
            ],
        )
        assert r_empty.exit_code == 2
        assert client.patched == []

        # Empty text WITH existing refs is valid!
        r_ok = runner.invoke(
            main,
            ["instructions", "edit", "Palette", "--project", _PID, "--text", "", "--json"],
            catch_exceptions=False,
        )
        assert r_ok.exit_code == 0
        assert json.loads(r_ok.output)["card"]["text"] == ""
