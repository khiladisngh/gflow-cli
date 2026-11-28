"""Unit tests for Lumen's flow.google.com fork fixes.

# This is made by Lumen.

Covers:
1. `upload_image` migrated fallback + CLI `--project` / `--json` / `#772` reuse.
2. `character_create` `--face-prompt` / `--body-prompt` migrated fallback on AuthExpiredError.
3. `migrated_character` archived filtering + `delete_character` + client fallback.
4. `migrated_instructions` `Zzl0ze` slot 7 parsing + `Kcr7Ub` payload/echo + client fallback.
"""

# This is made by Lumen.
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from click.testing import CliRunner

from gflow_cli.api.character import CharacterImageRequest
from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.dto import AssetInfo, GeneratedImage, ProjectInfo
from gflow_cli.api.image import AgentInstruction, ImageRef, ProjectBrief
from gflow_cli.api.transports import migrated_character, migrated_instructions
from gflow_cli.errors import AisandboxAuthError, AuthExpiredError
from gflow_cli.services.character_create import character_create

_PID = "c4a836e2-23f8-454a-9023-ade6e1f5a659"
_PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64


# ---------------------------------------------------------------------------
# 1. image upload on flow.google.com
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_upload_image_falls_back_to_in_place_on_aisandbox_auth_error(tmp_path: Path) -> None:
    png = tmp_path / "plate.png"
    png.write_bytes(_PNG)

    c = FlowApiClient.__new__(FlowApiClient)
    c.settings = SimpleNamespace(flow_host="auto")  # type: ignore[assignment]
    c.transport = MagicMock()
    c._post_json = AsyncMock(side_effect=AisandboxAuthError(detail="410 gone"))  # type: ignore[method-assign]
    c.upload_reference_in_place = AsyncMock(  # type: ignore[method-assign]
        return_value=ImageRef(name="media-in-place-1", display_name="plate.png", in_project=True)
    )

    asset = await c.upload_image(_PID, png)
    assert asset.name == "media-in-place-1"
    assert asset.project_id == _PID
    assert asset.display_name == "plate.png"
    c.upload_reference_in_place.assert_awaited_once_with(_PID, png)


def test_cli_image_upload_reuses_recorded_upload_in_project(tmp_path: Path) -> None:
    from gflow_cli.cli import main

    png = tmp_path / "plate.png"
    png.write_bytes(_PNG)
    recorded = ImageRef(name="reused-uuid-99", display_name="plate.png", in_project=True)
    recorder = MagicMock()

    with (
        patch("gflow_cli.cli_image._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_image._make_provider_dir", return_value=tmp_path / "prof"),
        patch("gflow_cli.cli_image.OperationRecorder.open", return_value=recorder),
        patch("gflow_cli.services.reference_uploads._recorded_upload", return_value=recorded),
        patch("gflow_cli.cli_image.FlowApiClient") as client_cls,
    ):
        res = CliRunner().invoke(
            main, ["image", "upload", str(png), "--project", _PID, "--json"], catch_exceptions=False
        )

    assert res.exit_code == 0, res.output
    data = json.loads(res.output)
    assert data["asset_uuid"] == "reused-uuid-99"
    assert data["project_id"] == _PID
    assert data["reused"] is True
    client_cls.assert_not_called()


def test_cli_image_upload_with_project_skips_create_project(tmp_path: Path) -> None:
    from gflow_cli.cli import main

    png = tmp_path / "plate.png"
    png.write_bytes(_PNG)
    client = MagicMock()
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=False)
    client.create_project = AsyncMock()
    client.upload_image = AsyncMock(
        return_value=AssetInfo(
            name="new-uuid-42",
            project_id=_PID,
            workflow_id="",
            display_name="plate.png",
            width=800,
            height=600,
        )
    )
    recorder = MagicMock()

    with (
        patch("gflow_cli.cli_image._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_image._make_provider_dir", return_value=tmp_path / "prof"),
        patch("gflow_cli.cli_image.OperationRecorder.open", return_value=recorder),
        patch("gflow_cli.services.reference_uploads._recorded_upload", return_value=None),
        patch("gflow_cli.cli_image.FlowApiClient", return_value=client),
    ):
        res = CliRunner().invoke(
            main, ["image", "upload", str(png), "--project", _PID, "--json"], catch_exceptions=False
        )

    assert res.exit_code == 0, res.output
    data = json.loads(res.output)
    assert data == {
        "status": "ok",
        "asset_uuid": "new-uuid-42",
        "project_id": _PID,
        "display_name": "plate.png",
        "width": 800,
        "height": 600,
        "reused": False,
    }
    client.create_project.assert_not_awaited()
    client.upload_image.assert_awaited_once_with(_PID, png)


# ---------------------------------------------------------------------------
# 2. character create --face-prompt [--body-prompt] on flow.google.com
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_character_create_falls_back_to_migrated_prompt_flow(tmp_path: Path) -> None:
    client = MagicMock()
    client.settings = SimpleNamespace(flow_host="auto")
    client._context = object()  # noqa: SLF001
    client._out_dir = tmp_path  # noqa: SLF001
    client.create_entity = AsyncMock(
        side_effect=AuthExpiredError(detail="UNAUTHORIZED", status=401)
    )
    gen_face = GeneratedImage(
        media_name="m-face",
        workflow_id="wf-face",
        seed=1,
        prompt="face",
        model_name_type="NARWHAL",
        aspect_ratio="IMAGE_ASPECT_RATIO_PORTRAIT_THREE_FOUR",
        fife_url="https://lh3.googleusercontent.com/face",
        dimensions=(768, 1024),
    )
    gen_body = GeneratedImage(
        media_name="m-body",
        workflow_id="wf-body",
        seed=2,
        prompt="body",
        model_name_type="NARWHAL",
        aspect_ratio="IMAGE_ASPECT_RATIO_LANDSCAPE",
        fife_url="https://lh3.googleusercontent.com/body",
        dimensions=(1376, 768),
    )
    client.generate_image = AsyncMock(side_effect=[gen_face, gen_body])

    async def fake_download(_img: GeneratedImage, out_path: Path) -> Path:
        # Simulate Flow's MIME-based suffix rewrite (e.g. .png -> .jpg).
        actual = out_path.with_suffix(".jpg")
        actual.write_bytes(_PNG)
        return actual

    client.download_image = AsyncMock(side_effect=fake_download)
    client.create_character_from_files = AsyncMock(
        return_value=migrated_character.CreatedCharacter(
            entity_id="ent-migrated-1",
            workflow_ids=("wf-slot0", "wf-slot1"),
            media_ids=("mid-slot0", "mid-slot1"),
        )
    )

    recorder = MagicMock()
    recorder.repository.find_incomplete_character.return_value = None
    recorder.record_character_started.return_value = "row-1"

    result = await character_create(
        client,
        recorder,
        profile_name="default",
        profile_dir=tmp_path / "prof",
        project_id=_PID,
        name="Nora",
        face=CharacterImageRequest(prompt="candid woman portrait"),
        body=CharacterImageRequest(prompt="navy sweater and jeans"),
        voice="Kore",
        personality="warm",
    )

    assert result.entity_id == "ent-migrated-1"
    assert result.workflow_ids == ("wf-slot0", "wf-slot1")
    assert result.generated_new is True
    assert len(result.image_paths) == 2
    assert client.generate_image.await_count == 2
    client.create_character_from_files.assert_awaited_once()
    call_kw = client.create_character_from_files.call_args.kwargs
    assert call_kw["name"] == "Nora"
    assert call_kw["voice"] == "Kore"
    assert call_kw["personality"] == "warm"
    assert call_kw["portrait"].is_file()
    assert call_kw["body"].is_file()


# ---------------------------------------------------------------------------
# 3. character list filters archived + character rm on flow.google.com
# ---------------------------------------------------------------------------


def test_migrated_character_parse_skips_archived_entities() -> None:
    payload = [
        None,
        [],
        [],
        [],
        None,
        [
            [
                _PID,
                "ent-active",
                None,
                [1, "ActiveChar", [[["wf-1"]], None, "notes"]],
                "thumb-1",
            ],
            [
                _PID,
                "ent-archived",
                None,
                [1, "BinnedChar", [[["wf-2"]], None, "notes"], None, True],
                "thumb-2",
            ],
        ],
        None,
        None,
    ]
    parsed = migrated_character.parse_project_read(payload, project_id=_PID)
    assert [c.entity_id for c in parsed.characters] == ["ent-active"]


@pytest.mark.asyncio
async def test_delete_characters_falls_back_to_migrated_on_aisandbox_error() -> None:
    c = FlowApiClient.__new__(FlowApiClient)
    c.settings = SimpleNamespace(flow_host="auto")  # type: ignore[assignment]
    c._context = object()  # type: ignore[assignment]  # noqa: SLF001
    c._page = None  # type: ignore[assignment]  # noqa: SLF001
    c._post_json = AsyncMock(side_effect=AisandboxAuthError(detail="410 gone"))  # type: ignore[method-assign]
    fake_page = object()
    c._checkout_page = AsyncMock(return_value=fake_page)  # type: ignore[method-assign]
    c._checkin_page = MagicMock()  # type: ignore[method-assign]

    with patch(
        "gflow_cli.api.transports.migrated_character.delete_character", new=AsyncMock()
    ) as del_mock:
        await c.delete_characters(_PID, ["ent-1"])

    del_mock.assert_awaited_once_with(fake_page, _PID, "ent-1")
    c._checkin_page.assert_called_once_with(fake_page)


# ---------------------------------------------------------------------------
# 4. instructions on flow.google.com (Zzl0ze slot 7 + Kcr7Ub)
# ---------------------------------------------------------------------------


def test_migrated_instructions_parses_zzl0ze_slot_7_and_builds_kcr7ub_payload() -> None:
    zzl_payload = [
        None,
        [],
        [],
        [],
        None,
        [],
        None,
        [
            None,
            [
                True,
                [
                    [
                        "6263a8c3-e9ce-4252-ac3d-54f8c387dee8",
                        "Visual Style",
                        "Keep surfaces plain.",
                        True,
                    ],
                    [
                        "card-2",
                        "Draft Rule",
                        "Disabled note.",
                        False,
                    ],
                ],
            ],
            None,
            None,
            1,
        ],
    ]
    brief = migrated_instructions.parse_project_brief_from_zzl0ze(zzl_payload)
    assert brief.enabled is True
    assert len(brief.cards) == 2
    assert brief.cards[0].id == "6263a8c3-e9ce-4252-ac3d-54f8c387dee8"
    assert brief.cards[0].title == "Visual Style"
    assert brief.cards[0].text == "Keep surfaces plain."
    assert brief.cards[0].enabled is True
    assert brief.cards[1].enabled is False

    wire = migrated_instructions.build_patch_payload(_PID, enabled=True, cards=brief.cards)
    assert wire == [
        f"projects/{_PID}",
        [
            None,
            [
                1,
                [
                    [
                        "6263a8c3-e9ce-4252-ac3d-54f8c387dee8",
                        "Visual Style",
                        "Keep surfaces plain.",
                        1,
                    ],
                    ["card-2", "Draft Rule", "Disabled note.", 0],
                ],
            ],
        ],
        [["project_brief"]],
    ]


@pytest.mark.asyncio
async def test_get_and_patch_agent_info_fall_back_on_migrated_host() -> None:
    c = FlowApiClient.__new__(FlowApiClient)
    c.settings = SimpleNamespace(flow_host="auto")  # type: ignore[assignment]
    c._context = object()  # type: ignore[assignment]  # noqa: SLF001
    c._page = None  # type: ignore[assignment]  # noqa: SLF001
    c._get_json = AsyncMock(side_effect=AuthExpiredError(detail="UNAUTHORIZED", status=401))  # type: ignore[method-assign]
    c._patch_json = AsyncMock(side_effect=AisandboxAuthError(detail="410 gone"))  # type: ignore[method-assign]
    c._labs_project_route_refused = MagicMock(return_value=True)  # type: ignore[method-assign]
    fake_page = object()
    c._checkout_page = AsyncMock(return_value=fake_page)  # type: ignore[method-assign]
    c._checkin_page = MagicMock()  # type: ignore[method-assign]

    expected = ProjectBrief(
        enabled=True,
        cards=(AgentInstruction(text="Rule text", title="Rule", id="c1", enabled=True),),
    )
    with (
        patch(
            "gflow_cli.api.transports.migrated_instructions.read_agent_info",
            new=AsyncMock(return_value=expected),
        ) as read_mock,
        patch(
            "gflow_cli.api.transports.migrated_instructions.patch_agent_info",
            new=AsyncMock(return_value={"enabled": True, "cards": []}),
        ) as patch_mock,
    ):
        got = await c.get_agent_info(_PID)
        patched = await c.patch_agent_info(_PID, enabled=True, cards=expected.cards)

    assert got == expected
    assert patched == {"enabled": True, "cards": []}
    read_mock.assert_awaited_once_with(fake_page, _PID)
    patch_mock.assert_awaited_once_with(fake_page, _PID, enabled=True, cards=expected.cards)
    # Unused import guard: ProjectInfo kept for type parity check
    assert ProjectInfo(project_id=_PID, title="").project_id == _PID
