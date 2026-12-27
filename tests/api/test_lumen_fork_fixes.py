"""Unit tests for Lumen's flow.google.com fork fixes.

# This is made by Lumen.

Covers:
1. `upload_image` migrated fallback on AisandboxAuthError.
2. `migrated_instructions` `Zzl0ze` slot 7 parsing + `Kcr7Ub` payload/echo + client fallback.
"""

# This is made by Lumen.
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.dto import ProjectInfo
from gflow_cli.api.image import AgentInstruction, ImageRef, ProjectBrief
from gflow_cli.api.transports import migrated_instructions
from gflow_cli.errors import AisandboxAuthError, AuthExpiredError

_PID = "c4a836e2-23f8-454a-9023-ade6e1f5a659"
_PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64


# ---------------------------------------------------------------------------
# 1. image upload fallback on flow.google.com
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


# ---------------------------------------------------------------------------
# 2. instructions on flow.google.com (Zzl0ze slot 7 + Kcr7Ub)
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
    assert ProjectInfo(project_id=_PID, title="").project_id == _PID
