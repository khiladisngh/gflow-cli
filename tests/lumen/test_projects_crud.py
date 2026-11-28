"""Tier 1 unit & wire tests for Epic 1, Slice 1.1: Remote Projects CRUD on flow.google.com.

# This is made by Lumen.

Covers:
1. Pure wire payload builders (`UpteDb`, `ngNC2`, `Zzl0ze`, `QI2zvc`).
2. Anonymized captured response fixtures (paginated list, project detail with active/archived
   workflows & characters, collections, scenes, brief cards, and delete reply).
3. Direct HTTP transport + automatic fallback to browser page + 404 RPC code 5 handling.
4. CLI `gflow project list --remote`, `gflow project show --remote`, and `gflow project rm`
   confirmation guards (`--yes` required non-interactively), JSON output, and local catalog cleanup.
"""

# This is made by Lumen.
from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from click.testing import CliRunner

from gflow_cli.api.flow_wire import WireFallbackReason, WireReadUnavailable
from gflow_cli.api.transports import lumen_projects
from gflow_cli.cli import main
from gflow_cli.data.models import ProjectRecord
from gflow_cli.data.repository import DataRepository
from gflow_cli.data.store import DataStore
from gflow_cli.errors import FlowApiError, WireFormatError

_PID_A = "11111111-1111-4111-8111-111111111111"
_PID_B = "22222222-2222-4222-8222-222222222222"
_PID_C = "33333333-3333-4333-8333-333333333333"
_THUMB_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"

# Anonymized UpteDb page 1 fixture matching captured flow.google.com wire shape.
_UPTEDB_PAGE_1: list[Any] = [
    [
        [
            _PID_A,
            [
                "Alpha Project",
                None,
                [1795883339, 953405000],
                "https://lh3.googleusercontent.com/asb/redacted-thumb-a",
                _THUMB_A,
                ["https://lh3.googleusercontent.com/asb/redacted-thumb-a"],
            ],
        ],
        [
            _PID_B,
            [
                "Empty Project",
                None,
                [1795883444, 859655000],
            ],
        ],
    ],
    "cursor-page-2-token",
    "cursor-page-2-token",
]

_UPTEDB_PAGE_2: list[Any] = [
    [
        [
            _PID_C,
            [
                "Gamma Project",
                None,
                [1794050406, 430984000],
            ],
        ]
    ]
]

# Anonymized ngNC2 response fixture.
_NGNC2_FIXTURE: list[Any] = [
    _PID_A,
    ["Alpha Project", _THUMB_A],
    None,
    None,
    None,
    [None, [True], None, None, 1],
]

# Anonymized Zzl0ze response fixture with collections, active/archived workflows,
# media, voices, scenes, active/archived characters, scene_clips, and brief cards.
_ZZL0ZE_RICH_FIXTURE: list[Any] = [
    # slot 0: collections (2)
    [
        ["col-1", None, ["Camera Plans", None, None, [1795212695, 0]], _PID_A],
        ["col-2", None, ["Reference Stills", None, None, [1795212700, 0]], _PID_A],
    ],
    # slot 1: workflows (3 total: 2 active, 1 archived)
    [
        ["wf-1", None, None, ["Active shot 1", [1795883852, 0], None], _PID_A],
        ["wf-2", None, None, ["Active shot 2", [1795883860, 0], False], _PID_A],
        ["wf-3", None, None, ["Binned shot", [1795883870, 0], True], _PID_A],
    ],
    # slot 2: media (4)
    [["m-1"], ["m-2"], ["m-3"], ["m-4"]],
    # slot 3: voices
    [],
    # slot 4: scenes (1)
    [["scene-1", "Opening Scene", None, [1795254674, 0], [1795254705, 0], 2, None, []]],
    # slot 5: characters (1 active, 2 archived, 1 non-character kind ignored)
    [
        [_PID_A, "ent-active", None, [1, "Mira", [[["wf-1"]], None, "calm"]], "m-1"],
        [_PID_A, "ent-arch-1", None, [1, "OldA", [[["wf-2"]], None, ""], None, True], "m-2"],
        [_PID_A, "ent-arch-2", None, [1, "OldB", [[], None, None], None, 1], None],
        [_PID_A, "ent-other", None, [2, "NotAChar", []], None],
    ],
    # slot 6: scene clips
    [[["wf-1"], "scene-1"]],
    # slot 7: agentInfo / projectBrief (enabled, 2 cards: 1 enabled, 1 disabled)
    [
        None,
        [
            True,
            [
                ["card-1", "Visual Style", "Plain daylight photography.", True],
                ["card-2", "Draft Note", "Ignore for now.", False],
            ],
        ],
        None,
        None,
        1,
    ],
]


def _batchexecute_envelope(rpcid: str, payload: object) -> str:
    inner = json.dumps(payload, separators=(",", ":"))
    line = json.dumps([["wrb.fr", rpcid, inner, None, None, None, "generic"]])
    return f")]}}'\n\n{len(line)}\n{line}\n"


def _batchexecute_error(rpcid: str, code: int) -> str:
    line = json.dumps([["wrb.fr", rpcid, None, None, None, [code], "generic"]])
    return f")]}}'\n\n{len(line)}\n{line}\n"


# ---------------------------------------------------------------------------
# 1. Payload builders
# ---------------------------------------------------------------------------


def test_payload_builders_match_captured_wire_shapes() -> None:
    assert lumen_projects.build_list_projects_payload(page_size=21) == [
        "projects/*",
        21,
        None,
        3,
        None,
        None,
        [1],
    ]
    assert lumen_projects.build_list_projects_payload(page_size=200, page_token="tok-1") == [
        "projects/*",
        100,
        "tok-1",
        3,
        None,
        None,
        [1],
    ]
    assert lumen_projects.build_list_projects_payload(page_size=0) == [
        "projects/*",
        1,
        None,
        3,
        None,
        None,
        [1],
    ]
    assert lumen_projects.build_get_project_payload(_PID_A) == [f"tools/PINHOLE/projects/{_PID_A}"]
    assert lumen_projects.build_project_read_payload(_PID_A) == [
        f"projects/{_PID_A}",
        None,
        None,
        None,
        [1],
    ]
    assert lumen_projects.build_delete_project_payload(_PID_A) == [f"projects/{_PID_A}"]


# ---------------------------------------------------------------------------
# 2. Pure response parsers
# ---------------------------------------------------------------------------


def test_parse_list_projects_response_and_empty_states() -> None:
    page = lumen_projects.parse_list_projects_response(_UPTEDB_PAGE_1)
    assert page.next_page_token == "cursor-page-2-token"
    assert len(page.projects) == 2

    first, second = page.projects
    assert first.project_id == _PID_A
    assert first.title == "Alpha Project"
    assert first.created_at == "2026-11-28T16:28:59Z"
    assert first.thumbnail_media_id == _THUMB_A
    assert first.has_thumbnail is True
    assert first.url == f"https://flow.google.com/project/{_PID_A}"

    assert second.project_id == _PID_B
    assert second.title == "Empty Project"
    assert second.created_at == "2026-11-28T16:30:44Z"
    assert second.thumbnail_media_id is None
    assert second.has_thumbnail is False

    assert lumen_projects.parse_list_projects_response([]) == lumen_projects.RemoteProjectsPage(
        projects=(), next_page_token=None
    )
    assert lumen_projects.parse_list_projects_response([None]) == lumen_projects.RemoteProjectsPage(
        projects=(), next_page_token=None
    )

    with pytest.raises(WireFormatError):
        lumen_projects.parse_list_projects_response({"not": "a list"})
    with pytest.raises(WireFormatError):
        lumen_projects.parse_list_projects_response(["not-a-list-rows"])


def test_parse_project_detail_rich_and_empty() -> None:
    detail = lumen_projects.parse_project_detail(
        _PID_A, _ZZL0ZE_RICH_FIXTURE, ngnc2_payload=_NGNC2_FIXTURE
    )
    assert detail.project_id == _PID_A
    assert detail.title == "Alpha Project"
    assert detail.thumbnail_media_id == _THUMB_A
    assert detail.workflow_count == 3
    assert detail.active_workflow_count == 2
    assert detail.archived_workflow_count == 1
    assert detail.media_count == 4
    assert detail.active_character_count == 1
    assert detail.archived_character_count == 2
    assert detail.collection_count == 2
    assert detail.scene_count == 1
    assert detail.brief_enabled is True
    assert detail.instruction_card_count == 2
    assert detail.enabled_instruction_card_count == 1

    empty = lumen_projects.parse_project_detail(
        _PID_B, [None, None, None, [], None, None, None, None]
    )
    assert empty.title is None
    assert empty.workflow_count == 0
    assert empty.media_count == 0
    assert empty.active_character_count == 0
    assert empty.archived_character_count == 0
    assert empty.collection_count == 0
    assert empty.scene_count == 0
    assert empty.brief_enabled is False
    assert empty.instruction_card_count == 0

    with pytest.raises(WireFormatError):
        lumen_projects.parse_project_detail(_PID_A, "malformed")


def test_parse_delete_project_response() -> None:
    assert lumen_projects.parse_delete_project_response([]) is True
    with pytest.raises(WireFormatError):
        lumen_projects.parse_delete_project_response(None)


# ---------------------------------------------------------------------------
# 3. Pagination, page execution, fallback, and 404 error handling
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_page_list_projects_paginates_and_respects_limit() -> None:
    page = MagicMock()
    page.url = "https://flow.google.com/"
    page.evaluate = AsyncMock(
        side_effect=[
            {"at": "tok", "fsid": "1", "bl": "b"},
            {"status": 200, "text": _batchexecute_envelope("UpteDb", _UPTEDB_PAGE_1)},
            {"at": "tok", "fsid": "1", "bl": "b"},
            {"status": 200, "text": _batchexecute_envelope("UpteDb", _UPTEDB_PAGE_2)},
        ]
    )

    items = await lumen_projects.page_list_projects(page, limit=10)
    assert [p.project_id for p in items] == [_PID_A, _PID_B, _PID_C]


@pytest.mark.asyncio
async def test_list_remote_projects_falls_back_to_browser_when_direct_unavailable(
    tmp_path: Path,
) -> None:
    fake_page = MagicMock()
    fake_page.url = "https://flow.google.com/"
    fake_page.evaluate = AsyncMock(
        side_effect=[
            {"at": "tok", "fsid": "1", "bl": "b"},
            {"status": 200, "text": _batchexecute_envelope("UpteDb", _UPTEDB_PAGE_2)},
        ]
    )
    fake_client = MagicMock()
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=False)
    fake_client._checkout_page = AsyncMock(return_value=fake_page)  # noqa: SLF001
    fake_client._checkin_page = MagicMock()  # noqa: SLF001

    with (
        patch(
            "gflow_cli.api.transports.lumen_projects._direct_headers_and_client",
            new=AsyncMock(side_effect=WireReadUnavailable(WireFallbackReason.DISABLED)),
        ),
        patch("gflow_cli.api.transports.lumen_projects.FlowApiClient", return_value=fake_client),
    ):
        items = await lumen_projects.list_remote_projects(tmp_path / "profile", limit=5)

    assert [p.project_id for p in items] == [_PID_C]
    fake_client._checkin_page.assert_called_once_with(fake_page)  # noqa: SLF001


@pytest.mark.asyncio
async def test_page_show_and_delete_raise_404_on_grpc_not_found() -> None:
    page = MagicMock()
    page.url = f"https://flow.google.com/project/{_PID_A}"
    page.evaluate = AsyncMock(
        side_effect=[
            {"at": "tok", "fsid": "1", "bl": "b"},
            {"status": 200, "text": _batchexecute_error("Zzl0ze", 5)},
        ]
    )
    with pytest.raises(FlowApiError) as exc_info:
        await lumen_projects.page_show_project(page, _PID_A)
    assert exc_info.value.status == 404
    assert exc_info.value.code == 5

    page.evaluate = AsyncMock(
        side_effect=[
            {"at": "tok", "fsid": "1", "bl": "b"},
            {"status": 200, "text": _batchexecute_error("QI2zvc", 5)},
        ]
    )
    with pytest.raises(FlowApiError) as del_exc:
        await lumen_projects.page_delete_project(page, _PID_A)
    assert del_exc.value.status == 404
    assert del_exc.value.code == 5


# ---------------------------------------------------------------------------
# 4. CLI tests (`project list --remote`, `project show --remote`, `project rm`)
# ---------------------------------------------------------------------------


@pytest.fixture
def local_db(tmp_path: Path) -> Path:
    p = tmp_path / "catalog.db"
    with DataStore.open(p) as store:
        repo = DataRepository(store)
        repo.upsert_profile("default", tmp_path / "profile")
        repo.upsert_project(
            ProjectRecord(
                id="local-rec-1",
                profile_name="default",
                flow_project_id=_PID_A,
                title="Local Cached Title",
                source="gflow-cli",
            )
        )
    return p


def test_cli_project_list_remote_json_table_and_id(tmp_path: Path) -> None:
    summaries = list(lumen_projects.parse_list_projects_response(_UPTEDB_PAGE_1).projects)
    runner = CliRunner()
    with (
        patch("gflow_cli.cli_project._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_project._make_provider_dir", return_value=tmp_path / "profile"),
        patch(
            "gflow_cli.cli_project.lumen_projects.list_remote_projects",
            new=AsyncMock(return_value=summaries),
        ) as list_mock,
    ):
        res_json = runner.invoke(main, ["project", "list", "--remote", "--limit", "10", "--json"])
        assert res_json.exit_code == 0, res_json.output
        data = json.loads(res_json.output)
        assert data["status"] == "ok"
        assert data["source"] == "remote"
        assert data["profile"] == "default"
        assert data["total"] == 2
        assert data["projects"][0]["project_id"] == _PID_A
        assert data["projects"][0]["title"] == "Alpha Project"
        assert data["projects"][0]["has_thumbnail"] is True
        list_mock.assert_awaited_once_with(tmp_path / "profile", limit=10)

        res_id = runner.invoke(main, ["project", "list", "--remote", "-o", "id"])
        assert res_id.exit_code == 0, res_id.output
        assert res_id.output.splitlines() == [_PID_A, _PID_B]

        res_table = runner.invoke(main, ["project", "list", "--remote"])
        assert res_table.exit_code == 0, res_table.output
        assert "Alpha Project" in res_table.output
        assert "Empty Project" in res_table.output


def test_cli_project_show_remote_json_and_text(tmp_path: Path) -> None:
    detail = lumen_projects.parse_project_detail(
        _PID_A, _ZZL0ZE_RICH_FIXTURE, ngnc2_payload=_NGNC2_FIXTURE
    )
    runner = CliRunner()
    with (
        patch("gflow_cli.cli_project._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_project._make_provider_dir", return_value=tmp_path / "profile"),
        patch(
            "gflow_cli.cli_project.lumen_projects.show_remote_project",
            new=AsyncMock(return_value=detail),
        ) as show_mock,
    ):
        res_json = runner.invoke(main, ["project", "show", _PID_A, "--remote", "--json"])
        assert res_json.exit_code == 0, res_json.output
        data = json.loads(res_json.output)
        assert data["status"] == "ok"
        assert data["source"] == "remote"
        assert data["project"]["title"] == "Alpha Project"
        assert data["project"]["workflow_count"] == 3
        assert data["project"]["active_workflow_count"] == 2
        assert data["project"]["archived_workflow_count"] == 1
        assert data["project"]["media_count"] == 4
        assert data["project"]["active_character_count"] == 1
        assert data["project"]["archived_character_count"] == 2
        assert data["project"]["collection_count"] == 2
        assert data["project"]["scene_count"] == 1
        assert data["project"]["brief_enabled"] is True
        assert data["project"]["instruction_card_count"] == 2
        show_mock.assert_awaited_once_with(tmp_path / "profile", _PID_A)

        res_text = runner.invoke(main, ["project", "show", _PID_A, "--remote"])
        assert res_text.exit_code == 0, res_text.output
        assert "Alpha Project" in res_text.output
        assert "Workflows: 3 (active: 2, archived: 1)" in res_text.output
        assert "Characters: 1 active, 2 archived" in res_text.output
        assert "Collections: 2" in res_text.output


def test_cli_project_rm_requires_yes_non_interactively(tmp_path: Path) -> None:
    runner = CliRunner()
    with (
        patch("gflow_cli.cli_project._is_interactive", return_value=False),
        patch("gflow_cli.cli_project._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_project._make_provider_dir", return_value=tmp_path / "profile"),
        patch("gflow_cli.cli_project.lumen_projects.delete_remote_project") as del_mock,
    ):
        res_text = runner.invoke(main, ["project", "rm", _PID_A])
        assert res_text.exit_code == 2
        assert "--yes is required" in res_text.output
        del_mock.assert_not_called()

        res_json = runner.invoke(main, ["project", "rm", _PID_A, "--json"])
        assert res_json.exit_code == 2
        err = json.loads(res_json.output)
        assert err["status"] == 400
        assert err["title"] == "Confirmation required"
        assert err["charged"] == "no"
        del_mock.assert_not_called()


def test_cli_project_rm_interactive_abort_and_confirm(
    tmp_path: Path, local_db: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GFLOW_CLI_DB_PATH", str(local_db))
    runner = CliRunner()
    with (
        patch("gflow_cli.cli_project._is_interactive", return_value=True),
        patch("gflow_cli.cli_project._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_project._make_provider_dir", return_value=tmp_path / "profile"),
        patch(
            "gflow_cli.cli_project.lumen_projects.delete_remote_project",
            new=AsyncMock(return_value=True),
        ) as del_mock,
    ):
        res_abort = runner.invoke(main, ["project", "rm", _PID_A], input="n\n")
        assert res_abort.exit_code == 0
        assert "Aborted." in res_abort.output
        del_mock.assert_not_awaited()

        res_ok = runner.invoke(main, ["project", "rm", _PID_A], input="y\n")
        assert res_ok.exit_code == 0, res_ok.output
        assert f"Deleted project {_PID_A}" in res_ok.output
        del_mock.assert_awaited_once_with(tmp_path / "profile", _PID_A)


def test_cli_project_rm_yes_cleans_local_catalog_and_handles_remote_only(
    tmp_path: Path, local_db: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GFLOW_CLI_DB_PATH", str(local_db))
    runner = CliRunner()
    with (
        patch("gflow_cli.cli_project._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_project._make_provider_dir", return_value=tmp_path / "profile"),
        patch(
            "gflow_cli.cli_project.lumen_projects.delete_remote_project",
            new=AsyncMock(return_value=True),
        ) as del_mock,
    ):
        # 1. Project exists in local SQLite catalog -> deleted locally too
        res_local = runner.invoke(main, ["project", "rm", _PID_A, "--yes", "--json"])
        assert res_local.exit_code == 0, res_local.output
        data_local = json.loads(res_local.output)
        assert data_local == {
            "status": "ok",
            "project_id": _PID_A,
            "profile": "default",
            "deleted": True,
            "local_catalog_removed": True,
            "charged": "no",
        }
        with DataStore.open(local_db) as store:
            assert DataRepository(store).get_project("default", _PID_A) is None

        # 2. Project is remote-only (not in local catalog) -> still succeeds gracefully
        res_remote_only = runner.invoke(main, ["project", "rm", _PID_B, "--yes", "--json"])
        assert res_remote_only.exit_code == 0, res_remote_only.output
        data_ro = json.loads(res_remote_only.output)
        assert data_ro["deleted"] is True
        assert data_ro["local_catalog_removed"] is False
        assert del_mock.await_count == 2


def test_cli_project_rm_remote_error_leaves_local_catalog_intact(
    tmp_path: Path, local_db: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GFLOW_CLI_DB_PATH", str(local_db))
    runner = CliRunner()
    with (
        patch("gflow_cli.cli_project._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_project._make_provider_dir", return_value=tmp_path / "profile"),
        patch(
            "gflow_cli.cli_project.lumen_projects.delete_remote_project",
            new=AsyncMock(
                side_effect=FlowApiError("Project not found", status=404, code=5, charged="no")
            ),
        ),
    ):
        res = runner.invoke(main, ["project", "rm", _PID_A, "--yes", "--json"])
        assert res.exit_code != 0
        with DataStore.open(local_db) as store:
            assert DataRepository(store).get_project("default", _PID_A) is not None
