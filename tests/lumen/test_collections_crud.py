"""Tier 1 unit & wire tests for Epic 1, Slice 1.3: Collections / Asset Stacks CRUD.

# This is made by Lumen.

Covers:
1. Pure wire payload builders (`Uxbujd`, `O2COMe`, `kVdhHf` add/move/remove, `cz8Z4b`).
2. Anonymized captured response fixtures (`Zzl0ze` slots 0/1/2/5, `Uxbujd`, `O2COMe`,
   `kVdhHf`, `cz8Z4b`).
3. Collection reference resolution by UUID or unique case-insensitive name, including
   ambiguous-name (400) and not-found (404) errors.
4. No signed URL leakage in `collection show --json` output.
5. Safe ungroup-by-default vs `--delete-items` cascade deletion, including nested collections.
6. Direct HTTP + Playwright `EVAL_FETCH_JS` fallback + `as29s` lag fallback + HTTP/gRPC errors.
7. All CLI subcommands (`list`, `show`, `create`, `rename`, `add`, `remove`, `rm`),
   non-interactive `--yes` guard (exit `2`), and Windows `GetConsoleMode` safety.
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

from gflow_cli import cli_collection
from gflow_cli.api import flow_wire
from gflow_cli.api.flow_wire import Tokens, WireFallbackReason, WireReadUnavailable
from gflow_cli.api.transports import lumen_collections
from gflow_cli.cli import main
from gflow_cli.config import Settings
from gflow_cli.errors import (
    FlowApiError,
    RateLimitError,
    RpcResponseUnavailableError,
    WireFormatError,
)

_PID = "11111111-1111-4111-8111-111111111111"
_OTHER_PID = "99999999-9999-4999-8999-999999999999"

_COL_1 = "cccccccc-1111-4111-8111-111111111111"
_COL_2 = "cccccccc-2222-4222-8222-222222222222"
_COL_CHILD = "cccccccc-3333-4333-8333-333333333333"
_COL_ARCHIVED = "cccccccc-4444-4444-8444-444444444444"
_COL_DUP_A = "cccccccc-5555-4555-8555-555555555555"
_COL_DUP_B = "cccccccc-6666-4666-8666-666666666666"

_WF_1 = "aaaaaaaa-1111-4111-8111-111111111111"
_WF_2 = "aaaaaaaa-2222-4222-8222-222222222222"
_WF_3 = "aaaaaaaa-3333-4333-8333-333333333333"
_WF_TRASHED = "aaaaaaaa-4444-4444-8444-444444444444"
_WF_FRESH = "aaaaaaaa-5555-4555-8555-555555555555"

_MID_1 = "bbbbbbbb-1111-4111-8111-111111111111"
_MID_1_4K = "bbbbbbbb-1112-4111-8111-111111111111"
_MID_2 = "bbbbbbbb-2222-4222-8222-222222222222"
_MID_3 = "bbbbbbbb-3333-4333-8333-333333333333"
_MID_TRASHED = "bbbbbbbb-4444-4444-8444-444444444444"
_MID_FRESH = "bbbbbbbb-5555-4555-8555-555555555555"
_ENT_1 = "eeeeeeee-1111-4111-8111-111111111111"

_SIGNED_SECRET_URL = (
    "https://flow-content.google/image/bbbbbbbb-1111-4111-8111-111111111111"
    "?Expires=1795912907&KeyName=labs-flow-prod-cdn-key&Signature=super-secret-sig"
)

# Anonymized captured Zzl0ze fixture matching flow.google.com wire shape.
_ZZL0ZE_FIXTURE: list[Any] = [
    # slot 0: collections (active root, active nested child, empty col, archived col)
    [
        [
            _COL_1,
            None,
            ["Hero Stills", _MID_1, None, [1795895954, 0], None, [1795895955, 0]],
            _PID,
        ],
        [
            _COL_CHILD,
            _COL_1,
            ["Closeups", None, None, [1795895960, 0], None, [1795895960, 0]],
            _PID,
        ],
        [
            _COL_2,
            None,
            ["B-Roll Clips", None, None, [1795895900, 0], None, [1795895900, 0]],
            _PID,
        ],
        [
            _COL_ARCHIVED,
            None,
            ["Archived Stack", None, True, [1795895800, 0], None, [1795895800, 0]],
            _PID,
        ],
    ],
    # slot 1: workflows
    [
        [
            _WF_1,
            _COL_1,
            None,
            ["Hero frame", [1795894000, 0], None, True, _MID_1, None, [1795894010, 0]],
            _PID,
        ],
        [
            _WF_2,
            None,
            None,
            ["Root still", [1795894100, 0], None, False, _MID_2, None, [1795894110, 0]],
            _PID,
        ],
        [
            _WF_3,
            _COL_CHILD,
            None,
            ["Nested closeup", [1795894200, 0], None, False, _MID_3, None, [1795894210, 0]],
            _PID,
        ],
        [
            _WF_TRASHED,
            _COL_1,
            None,
            ["Binned frame", [1795893000, 0], True, False, _MID_TRASHED, None, [1795893010, 0]],
            _PID,
        ],
    ],
    # slot 2: media (includes 4K upscale sharing _WF_1 + signed URLs that must never leak)
    [
        [
            _MID_1,
            _PID,
            _WF_1,
            None,
            None,
            [
                [1795894000, 0],
                "Hero frame",
                None,
                None,
                None,
                _SIGNED_SECRET_URL,
                [None, None, [["Cinematic hero still"]], None, 1],
                None,
                None,
                1,
                _SIGNED_SECRET_URL,
                None,
                None,
                102400,
            ],
            [
                [
                    None,
                    1,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "Cinematic hero still",
                    36,
                    "",
                    None,
                    _WF_1,
                    None,
                    _SIGNED_SECRET_URL,
                    2,
                    None,
                    None,
                    None,
                    "image/jpeg",
                ],
                None,
                [1024, 1024],
            ],
        ],
        [
            _MID_1_4K,
            _PID,
            _WF_1,
            None,
            None,
            [[1795894005, 0], None, None, None, None, _SIGNED_SECRET_URL, None, None, None, 1],
            [
                [
                    None,
                    1,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "Cinematic hero still",
                    36,
                    "",
                    None,
                    _WF_1,
                    None,
                    _SIGNED_SECRET_URL,
                    2,
                    None,
                    None,
                    None,
                    "image/jpeg",
                ],
                None,
                [4096, 4096],
            ],
        ],
        [
            _MID_2,
            _PID,
            _WF_2,
            None,
            None,
            [[1795894100, 0], "Root still", None, None, None, None, None, None, None, 1],
            [None, [None, None, None, _SIGNED_SECRET_URL, None, None, "image/png"], [64, 64]],
        ],
        [
            _MID_3,
            _PID,
            _WF_3,
            None,
            None,
            [[1795894200, 0], "Nested closeup", None, None, None, None, None, None, None, 1],
            [None, [None, None, None, _SIGNED_SECRET_URL, None, None, "image/png"], [64, 64]],
        ],
        [
            _MID_TRASHED,
            _PID,
            _WF_TRASHED,
            None,
            None,
            [[1795893000, 0], "Binned frame", None, None, None, None, None, None, None, 1],
            [None, [None, None, None, _SIGNED_SECRET_URL, None, None, "image/png"], [64, 64]],
        ],
    ],
    [],  # slot 3: voices
    [],  # slot 4: scenes
    # slot 5: entities (character inside _COL_1)
    [
        [_ENT_1, _PID, _COL_1, [1, "Penny", None, None, False]],
    ],
    [],  # slot 6: scene clips
    [],  # slot 7: agent info
]

_AS29S_FRESH_FIXTURE: list[Any] = [
    _MID_FRESH,
    _PID,
    _WF_FRESH,
    None,
    None,
    [
        [1795896000, 0],
        "fresh.png",
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        1,
        None,
        None,
        None,
        99,
    ],
    [None, [None, None, None, _SIGNED_SECRET_URL, None, None, "image/png"], [64, 64]],
]


def _wrap_batchexecute(rpcid: str, payload: Any) -> str:
    frame = json.dumps([["wrb.fr", rpcid, json.dumps(payload), None, None, None, "generic"]])
    return f")]}}'\n\n{len(frame)}\n{frame}\n"


def _wrap_rpc_error(rpcid: str, code: int) -> str:
    frame = json.dumps([["wrb.fr", rpcid, None, None, None, [code], "generic"]])
    return f")]}}'\n\n{len(frame)}\n{frame}\n"


# ---------------------------------------------------------------------------
# 1. Pure payload builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_payload_builders_match_verified_wire_shapes() -> None:
    assert lumen_collections.build_create_collection_payload(_PID, "Hero Stills") == [
        f"projects/{_PID}",
        [None, None, ["Hero Stills"], _PID],
    ]
    assert lumen_collections.build_create_collection_payload(
        _PID, "Closeups", parent_id=_COL_1
    ) == [
        f"projects/{_PID}",
        [None, _COL_1, ["Closeups"], _PID],
    ]
    assert lumen_collections.build_rename_collection_payload(_COL_1, _PID, "New Name") == [
        [_COL_1, None, ["New Name"], _PID],
        [["metadata.display_name"]],
    ]
    assert lumen_collections.build_move_items_payload(
        _PID, _COL_1, workflow_ids=[_WF_1, _WF_2]
    ) == [
        _PID,
        [_COL_1],
        [_WF_1, _WF_2],
    ]
    assert lumen_collections.build_move_items_payload(_PID, None, workflow_ids=[_WF_1]) == [
        _PID,
        None,
        [_WF_1],
        None,
        None,
        [],
    ]
    assert lumen_collections.build_move_items_payload(
        _PID,
        None,
        workflow_ids=[_WF_1],
        child_collection_ids=[_COL_CHILD],
        entity_ids=[_ENT_1],
    ) == [_PID, None, [_WF_1], [_COL_CHILD], None, [], [_ENT_1]]
    assert lumen_collections.build_delete_collection_payload(_PID, _COL_1) == [
        [_COL_1],
        None,
        _PID,
    ]
    assert lumen_collections.build_delete_collection_payload(
        _PID, _COL_1, workflow_ids=[_WF_1]
    ) == [[_COL_1], [_WF_1], _PID]


# ---------------------------------------------------------------------------
# 2. Pure response parsers & ID/name resolution
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_parse_project_collections_decodes_counts_hierarchy_and_skips_archived() -> None:
    cols = lumen_collections.parse_project_collections(_PID, _ZZL0ZE_FIXTURE)
    # Archived collection skipped; sorted newest-first (_COL_CHILD, _COL_1, _COL_2).
    assert [c.collection_id for c in cols] == [_COL_CHILD, _COL_1, _COL_2]

    by_id = {c.collection_id: c for c in cols}
    c1 = by_id[_COL_1]
    assert c1.name == "Hero Stills"
    assert c1.parent_id is None
    assert c1.thumbnail_media_id == _MID_1
    # Excludes trashed _WF_TRASHED; counts active _WF_1 (with 2 media rows: original + 4K)
    assert c1.item_count == 1
    assert c1.workflow_ids == (_WF_1,)
    assert c1.media_ids == (_MID_1, _MID_1_4K)
    assert c1.created_at is not None
    assert c1.updated_at is not None

    child = by_id[_COL_CHILD]
    assert child.parent_id == _COL_1
    assert child.item_count == 1
    assert child.workflow_ids == (_WF_3,)
    assert child.media_ids == (_MID_3,)

    c2 = by_id[_COL_2]
    assert c2.item_count == 0
    assert c2.workflow_ids == ()
    assert c2.media_ids == ()


# This is made by Lumen.
def test_parse_project_collections_rejects_non_list() -> None:
    with pytest.raises(WireFormatError):
        lumen_collections.parse_project_collections(_PID, {"bad": True})


# This is made by Lumen.
def test_resolve_collection_ref_handles_id_unique_name_ambiguous_and_not_found() -> None:
    cols = [
        lumen_collections.RemoteCollection(
            collection_id=_COL_1, project_id=_PID, name="Hero Stills"
        ),
        lumen_collections.RemoteCollection(collection_id=_COL_DUP_A, project_id=_PID, name="Dup"),
        lumen_collections.RemoteCollection(collection_id=_COL_DUP_B, project_id=_PID, name="dup"),
    ]
    assert (
        lumen_collections.resolve_collection_ref(
            cols, _COL_1.upper(), project_id=_PID
        ).collection_id
        == _COL_1
    )
    assert (
        lumen_collections.resolve_collection_ref(
            cols, "  hero stills ", project_id=_PID
        ).collection_id
        == _COL_1
    )
    with pytest.raises(FlowApiError) as amb:
        lumen_collections.resolve_collection_ref(cols, "Dup", project_id=_PID)
    assert amb.value.status == 400
    assert _COL_DUP_A in str(amb.value)
    assert _COL_DUP_B in str(amb.value)

    with pytest.raises(FlowApiError) as missing:
        lumen_collections.resolve_collection_ref(cols, "Does Not Exist", project_id=_PID)
    assert missing.value.status == 404
    assert missing.value.code == 5


# This is made by Lumen.
def test_mutation_response_parsers_validate_frames() -> None:
    created = lumen_collections.parse_create_collection_response(
        [_COL_1, None, ["Alpha", None, None, [1795895954, 0], None, [1795895954, 0]], _PID],
        project_id=_PID,
    )
    assert created.collection_id == _COL_1
    assert created.name == "Alpha"

    renamed = lumen_collections.parse_rename_collection_response(
        [_COL_1, None, ["Alpha 2", None, None, [1795895954, 0], None, [1795895959, 0]], _PID],
        expected_collection_id=_COL_1,
        project_id=_PID,
    )
    assert renamed.name == "Alpha 2"

    with pytest.raises(WireFormatError):
        lumen_collections.parse_rename_collection_response(
            [_COL_2, None, ["Wrong"], _PID],
            expected_collection_id=_COL_1,
            project_id=_PID,
        )

    wfs, mids = lumen_collections.parse_move_items_response(
        [_COL_1, [[_WF_1, _COL_1, None, ["Hero", None, None, None, _MID_1], _PID]]],
        expected_collection_id=_COL_1,
    )
    assert wfs == [_WF_1]
    assert mids == [_MID_1]

    wfs_root, mids_root = lumen_collections.parse_move_items_response(
        [None, [[_WF_1, None, None, ["Hero", None, None, None, _MID_1], _PID]]],
        expected_collection_id=None,
    )
    assert wfs_root == [_WF_1]
    assert mids_root == [_MID_1]

    with pytest.raises(WireFormatError):
        lumen_collections.parse_move_items_response([_COL_2, []], expected_collection_id=_COL_1)

    with pytest.raises(WireFormatError):
        lumen_collections.parse_move_items_response(
            [_COL_1, [[_WF_1, _COL_2, None, [], _PID]]],
            expected_collection_id=_COL_1,
        )

    assert lumen_collections.parse_delete_collection_response([]) is True
    with pytest.raises(WireFormatError):
        lumen_collections.parse_delete_collection_response("bad")


# ---------------------------------------------------------------------------
# 3. Async wire operations (direct HTTP + Playwright fallback + error paths)
# ---------------------------------------------------------------------------


def _patch_direct_env(tmp_path: Path, responses: list[tuple[str, int, str]]) -> Any:
    """Return a context manager patching direct HTTP transport with scripted responses."""
    queue = list(responses)
    sent: list[tuple[str, list[Any]]] = []

    async def _fake_post(self: httpx.AsyncClient, url: str, **kwargs: Any) -> httpx.Response:
        from urllib.parse import parse_qs, urlsplit

        qs = parse_qs(urlsplit(url).query)
        rpcid = qs["rpcids"][0]
        form = parse_qs(str(kwargs.get("content", "")))
        envelope = json.loads(form["f.req"][0])
        inner = json.loads(envelope[0][0][1])
        sent.append((rpcid, inner))
        expected_rpc, status, body = queue.pop(0)
        assert rpcid == expected_rpc, f"Expected RPC {expected_rpc}, got {rpcid}"
        return httpx.Response(status, text=body, request=httpx.Request("POST", url))

    return sent, _fake_post


# This is made by Lumen.
@pytest.mark.asyncio
async def test_direct_http_list_and_show_no_signed_url_leak(tmp_path: Path) -> None:
    responses = [
        ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
        ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
    ]
    sent, fake_post = _patch_direct_env(tmp_path, responses)
    settings = Settings(wire_reads=True)

    with (
        patch.object(
            lumen_collections,
            "_direct_headers",
            AsyncMock(return_value={"cookie": "a=b", "user-agent": "UA"}),
        ),
        patch.object(
            flow_wire,
            "shell_tokens",
            AsyncMock(return_value=Tokens(at="tok", fsid="123", bl="boq")),
        ),
        patch.object(httpx.AsyncClient, "post", fake_post),
    ):
        cols = await lumen_collections.list_remote_collections(tmp_path, _PID, settings=settings)
        assert len(cols) == 3

        detail = await lumen_collections.show_remote_collection(
            tmp_path, "Hero Stills", _PID, settings=settings
        )
        assert detail.collection.collection_id == _COL_1
        # Trashed item in _COL_1 excluded; original + 4K active items included
        assert {it.media_id for it in detail.items} == {_MID_1, _MID_1_4K}
        serialized = json.dumps(detail.to_dict())
        assert "flow-content.google" not in serialized
        assert "super-secret-sig" not in serialized
    assert len(sent) == 2


# This is made by Lumen.
@pytest.mark.asyncio
async def test_create_collection_empty_and_with_items_and_as29s_fallback(tmp_path: Path) -> None:
    # Case A: empty create (only Uxbujd, no Zzl0ze or kVdhHf)
    sent_a, fake_post_a = _patch_direct_env(
        tmp_path,
        [
            (
                "Uxbujd",
                200,
                _wrap_batchexecute(
                    "Uxbujd",
                    [
                        _COL_2,
                        None,
                        ["Empty Col", None, None, [1795895954, 0], None, [1795895954, 0]],
                        _PID,
                    ],
                ),
            )
        ],
    )
    settings = Settings(wire_reads=True)
    with (
        patch.object(
            lumen_collections,
            "_direct_headers",
            AsyncMock(return_value={"cookie": "a=b", "user-agent": "UA"}),
        ),
        patch.object(
            flow_wire,
            "shell_tokens",
            AsyncMock(return_value=Tokens(at="tok", fsid="123", bl="boq")),
        ),
        patch.object(httpx.AsyncClient, "post", fake_post_a),
    ):
        empty = await lumen_collections.create_remote_collection(
            tmp_path, _PID, "Empty Col", settings=settings
        )
        assert empty.collection_id == _COL_2
        assert empty.item_count == 0
    assert [rpc for rpc, _ in sent_a] == ["Uxbujd"]

    # Case B: create with mixed media_id + duplicate workflow_id + freshly uploaded item via as29s
    sent_b, fake_post_b = _patch_direct_env(
        tmp_path,
        [
            ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
            ("as29s", 200, _wrap_batchexecute("as29s", _AS29S_FRESH_FIXTURE)),
            (
                "Uxbujd",
                200,
                _wrap_batchexecute(
                    "Uxbujd",
                    [
                        _COL_1,
                        None,
                        ["Packed Col", None, None, [1795895954, 0], None, [1795895954, 0]],
                        _PID,
                    ],
                ),
            ),
            (
                "kVdhHf",
                200,
                _wrap_batchexecute(
                    "kVdhHf",
                    [
                        _COL_1,
                        [
                            [_WF_2, _COL_1, None, ["Root", None, None, None, _MID_2], _PID],
                            [
                                _WF_FRESH,
                                _COL_1,
                                None,
                                ["fresh.png", None, None, None, _MID_FRESH],
                                _PID,
                            ],
                        ],
                    ],
                ),
            ),
        ],
    )
    with (
        patch.object(
            lumen_collections,
            "_direct_headers",
            AsyncMock(return_value={"cookie": "a=b", "user-agent": "UA"}),
        ),
        patch.object(
            flow_wire,
            "shell_tokens",
            AsyncMock(return_value=Tokens(at="tok", fsid="123", bl="boq")),
        ),
        patch.object(httpx.AsyncClient, "post", fake_post_b),
    ):
        packed = await lumen_collections.create_remote_collection(
            tmp_path, _PID, "Packed Col", item_ids=[_MID_2, _WF_2, _MID_FRESH], settings=settings
        )
        assert packed.item_count == 2
        assert packed.workflow_ids == (_WF_2, _WF_FRESH)
        assert packed.media_ids == (_MID_2, _MID_FRESH)
    assert [rpc for rpc, _ in sent_b] == ["Zzl0ze", "as29s", "Uxbujd", "kVdhHf"]
    assert sent_b[3][1] == [_PID, [_COL_1], [_WF_2, _WF_FRESH]]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_create_collection_invalid_item_aborts_before_creating(tmp_path: Path) -> None:
    sent, fake_post = _patch_direct_env(
        tmp_path,
        [
            ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
            ("as29s", 200, _wrap_rpc_error("as29s", 5)),
        ],
    )
    with (
        patch.object(
            lumen_collections,
            "_direct_headers",
            AsyncMock(return_value={"cookie": "a=b", "user-agent": "UA"}),
        ),
        patch.object(
            flow_wire,
            "shell_tokens",
            AsyncMock(return_value=Tokens(at="tok", fsid="123", bl="boq")),
        ),
        patch.object(httpx.AsyncClient, "post", fake_post),
        pytest.raises(FlowApiError) as exc,
    ):
        await lumen_collections.create_remote_collection(
            tmp_path,
            _PID,
            "Should Not Create",
            item_ids=["00000000-0000-4000-8000-000000000000"],
            settings=Settings(wire_reads=True),
        )
    assert exc.value.status == 404
    assert [rpc for rpc, _ in sent] == ["Zzl0ze", "as29s"]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_rename_add_and_remove_items_wire_flows(tmp_path: Path) -> None:
    sent, fake_post = _patch_direct_env(
        tmp_path,
        [
            # rename
            ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
            (
                "O2COMe",
                200,
                _wrap_batchexecute(
                    "O2COMe",
                    [
                        _COL_1,
                        None,
                        ["Hero V2", _MID_1, None, [1795895954, 0], None, [1795896000, 0]],
                        _PID,
                    ],
                ),
            ),
            # add
            ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
            (
                "kVdhHf",
                200,
                _wrap_batchexecute(
                    "kVdhHf",
                    [_COL_2, [[_WF_1, _COL_2, None, ["Hero", None, None, None, _MID_1], _PID]]],
                ),
            ),
            # remove
            ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
            (
                "kVdhHf",
                200,
                _wrap_batchexecute(
                    "kVdhHf",
                    [None, [[_WF_1, None, None, ["Hero", None, None, None, _MID_1], _PID]]],
                ),
            ),
        ],
    )
    settings = Settings(wire_reads=True)
    with (
        patch.object(
            lumen_collections,
            "_direct_headers",
            AsyncMock(return_value={"cookie": "a=b", "user-agent": "UA"}),
        ),
        patch.object(
            flow_wire,
            "shell_tokens",
            AsyncMock(return_value=Tokens(at="tok", fsid="123", bl="boq")),
        ),
        patch.object(httpx.AsyncClient, "post", fake_post),
    ):
        renamed = await lumen_collections.rename_remote_collection(
            tmp_path, "Hero Stills", _PID, "Hero V2", settings=settings
        )
        assert renamed.name == "Hero V2"
        assert renamed.item_count == 1

        added = await lumen_collections.add_items_to_collection(
            tmp_path, "B-Roll Clips", [_MID_1], _PID, settings=settings
        )
        assert added.action == "add"
        assert added.collection_id == _COL_2
        assert added.workflow_ids == (_WF_1,)

        removed = await lumen_collections.remove_items_from_collection(
            tmp_path, _COL_1, [_WF_1], _PID, settings=settings
        )
        assert removed.action == "remove"
        assert removed.workflow_ids == (_WF_1,)

    assert sent[1][1] == [[_COL_1, None, ["Hero V2"], _PID], [["metadata.display_name"]]]
    assert sent[3][1] == [_PID, [_COL_2], [_WF_1]]
    assert sent[5][1] == [_PID, None, [_WF_1], None, None, []]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_delete_collection_ungroups_safely_by_default_and_handles_nested(
    tmp_path: Path,
) -> None:
    # Delete _COL_1 (root collection containing _WF_1, _WF_TRASHED, _COL_CHILD, _ENT_1)
    sent_root, fake_post_root = _patch_direct_env(
        tmp_path,
        [
            ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
            (
                "kVdhHf",
                200,
                _wrap_batchexecute(
                    "kVdhHf",
                    [
                        None,
                        [
                            [_WF_1, None, None, ["Hero", None, None, None, _MID_1], _PID],
                            [
                                _WF_TRASHED,
                                None,
                                None,
                                ["Bin", None, True, None, _MID_TRASHED],
                                _PID,
                            ],
                        ],
                    ],
                ),
            ),
            ("cz8Z4b", 200, _wrap_batchexecute("cz8Z4b", [])),
        ],
    )
    settings = Settings(wire_reads=True)
    with (
        patch.object(
            lumen_collections,
            "_direct_headers",
            AsyncMock(return_value={"cookie": "a=b", "user-agent": "UA"}),
        ),
        patch.object(
            flow_wire,
            "shell_tokens",
            AsyncMock(return_value=Tokens(at="tok", fsid="123", bl="boq")),
        ),
        patch.object(httpx.AsyncClient, "post", fake_post_root),
    ):
        res = await lumen_collections.delete_remote_collection(
            tmp_path, "Hero Stills", _PID, delete_items=False, settings=settings
        )
        assert res.deleted is True
        assert res.items_deleted is False
        assert set(res.ungrouped_workflow_ids) == {_WF_1, _WF_TRASHED}
        assert res.ungrouped_child_collection_ids == (_COL_CHILD,)
    assert sent_root[1][1] == [_PID, None, [_WF_1, _WF_TRASHED], [_COL_CHILD], None, [], [_ENT_1]]
    assert sent_root[2][1] == [[_COL_1], None, _PID]

    # Delete nested _COL_CHILD (parent_id=_COL_1) -> moves _WF_3 to parent _COL_1, NOT root
    sent_child, fake_post_child = _patch_direct_env(
        tmp_path,
        [
            ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
            (
                "kVdhHf",
                200,
                _wrap_batchexecute(
                    "kVdhHf",
                    [_COL_1, [[_WF_3, _COL_1, None, ["Nested", None, None, None, _MID_3], _PID]]],
                ),
            ),
            ("cz8Z4b", 200, _wrap_batchexecute("cz8Z4b", [])),
        ],
    )
    with (
        patch.object(
            lumen_collections,
            "_direct_headers",
            AsyncMock(return_value={"cookie": "a=b", "user-agent": "UA"}),
        ),
        patch.object(
            flow_wire,
            "shell_tokens",
            AsyncMock(return_value=Tokens(at="tok", fsid="123", bl="boq")),
        ),
        patch.object(httpx.AsyncClient, "post", fake_post_child),
    ):
        res_child = await lumen_collections.delete_remote_collection(
            tmp_path, _COL_CHILD, _PID, delete_items=False, settings=settings
        )
        assert res_child.ungrouped_workflow_ids == (_WF_3,)
    assert sent_child[1][1] == [_PID, [_COL_1], [_WF_3]]

    # Delete empty _COL_2 -> skips kVdhHf completely, calls cz8Z4b directly
    sent_empty, fake_post_empty = _patch_direct_env(
        tmp_path,
        [
            ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
            ("cz8Z4b", 200, _wrap_batchexecute("cz8Z4b", [])),
        ],
    )
    with (
        patch.object(
            lumen_collections,
            "_direct_headers",
            AsyncMock(return_value={"cookie": "a=b", "user-agent": "UA"}),
        ),
        patch.object(
            flow_wire,
            "shell_tokens",
            AsyncMock(return_value=Tokens(at="tok", fsid="123", bl="boq")),
        ),
        patch.object(httpx.AsyncClient, "post", fake_post_empty),
    ):
        res_empty = await lumen_collections.delete_remote_collection(
            tmp_path, _COL_2, _PID, delete_items=False, settings=settings
        )
        assert res_empty.ungrouped_workflow_ids == ()
    assert [rpc for rpc, _ in sent_empty] == ["Zzl0ze", "cz8Z4b"]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_delete_collection_with_delete_items_cascades_without_ungrouping(
    tmp_path: Path,
) -> None:
    sent, fake_post = _patch_direct_env(
        tmp_path,
        [
            ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
            ("cz8Z4b", 200, _wrap_batchexecute("cz8Z4b", [])),
        ],
    )
    with (
        patch.object(
            lumen_collections,
            "_direct_headers",
            AsyncMock(return_value={"cookie": "a=b", "user-agent": "UA"}),
        ),
        patch.object(
            flow_wire,
            "shell_tokens",
            AsyncMock(return_value=Tokens(at="tok", fsid="123", bl="boq")),
        ),
        patch.object(httpx.AsyncClient, "post", fake_post),
    ):
        res = await lumen_collections.delete_remote_collection(
            tmp_path, _COL_1, _PID, delete_items=True, settings=Settings(wire_reads=True)
        )
        assert res.deleted is True
        assert res.items_deleted is True
        # Subtree includes _COL_1 and nested _COL_CHILD workflows
        assert set(res.deleted_workflow_ids) == {_WF_1, _WF_3, _WF_TRASHED}
        assert _MID_1 in res.deleted_media_ids
        assert _MID_3 in res.deleted_media_ids
    assert [rpc for rpc, _ in sent] == ["Zzl0ze", "cz8Z4b"]
    assert sent[1][1] == [[_COL_1], None, _PID]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_playwright_fallback_and_rate_limit_errors(tmp_path: Path) -> None:
    page = MagicMock()
    page.url = f"https://flow.google.com/project/{_PID}"
    page.evaluate = AsyncMock(
        side_effect=[
            {"at": "page-at", "fsid": "99", "bl": "boq"},
            {"status": 200, "text": _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)},
        ]
    )
    fake_client = MagicMock()
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=None)
    fake_client._checkout_page = AsyncMock(return_value=page)
    fake_client._checkin_page = MagicMock()

    with (
        patch.object(
            lumen_collections,
            "_direct_headers",
            AsyncMock(side_effect=WireReadUnavailable(WireFallbackReason.DISABLED)),
        ),
        patch.object(lumen_collections, "FlowApiClient", return_value=fake_client),
    ):
        cols = await lumen_collections.list_remote_collections(tmp_path, _PID)
        assert len(cols) == 3

    # Direct HTTP 429 surfaces RateLimitError; write RPC 503 raises RpcResponseUnavailableError
    with (
        patch.object(lumen_collections.flow_wire, "forget_tokens"),
        pytest.raises(RateLimitError),
    ):
        lumen_collections._check_direct_status(429, tmp_path, "Uxbujd")
    with (
        patch.object(lumen_collections.flow_wire, "forget_tokens"),
        pytest.raises(RpcResponseUnavailableError) as caught_503,
    ):
        lumen_collections._check_direct_status(503, tmp_path, "Uxbujd")
    assert caught_503.value.charged == "no"
    assert caught_503.value.next_action == "reconcile"


# This is made by Lumen.
@pytest.mark.asyncio
async def test_cross_project_item_rejected_on_as29s_fallback(tmp_path: Path) -> None:
    other_as29s = list(_AS29S_FRESH_FIXTURE)
    other_as29s[1] = _OTHER_PID
    _, fake_post = _patch_direct_env(
        tmp_path,
        [
            ("Zzl0ze", 200, _wrap_batchexecute("Zzl0ze", _ZZL0ZE_FIXTURE)),
            ("as29s", 200, _wrap_batchexecute("as29s", other_as29s)),
        ],
    )
    with (
        patch.object(
            lumen_collections,
            "_direct_headers",
            AsyncMock(return_value={"cookie": "a=b", "user-agent": "UA"}),
        ),
        patch.object(
            flow_wire,
            "shell_tokens",
            AsyncMock(return_value=Tokens(at="tok", fsid="123", bl="boq")),
        ),
        patch.object(httpx.AsyncClient, "post", fake_post),
        pytest.raises(FlowApiError) as exc,
    ):
        await lumen_collections.add_items_to_collection(
            tmp_path, _COL_1, [_MID_FRESH], _PID, settings=Settings(wire_reads=True)
        )
    assert exc.value.status == 404
    assert "does not belong" in str(exc.value)


# ---------------------------------------------------------------------------
# 4. CLI tests (`gflow collection ...`) + Windows GetConsoleMode guard
# ---------------------------------------------------------------------------


def _sample_collection(
    name: str = "Hero Stills", count: int = 1
) -> lumen_collections.RemoteCollection:
    return lumen_collections.RemoteCollection(
        collection_id=_COL_1,
        project_id=_PID,
        name=name,
        parent_id=None,
        item_count=count,
        workflow_ids=(_WF_1,) if count else (),
        media_ids=(_MID_1,) if count else (),
        created_at="2026-11-28T19:00:00Z",
    )


# This is made by Lumen.
def test_cli_list_show_create_rename_add_remove(tmp_path: Path) -> None:
    runner = CliRunner()
    col = _sample_collection()
    detail = lumen_collections.RemoteCollectionDetail(
        collection=col,
        items=tuple(
            item
            for item in lumen_collections.lumen_media.parse_project_media(_PID, _ZZL0ZE_FIXTURE)
            if not item.is_trashed and _COL_1 in item.collection_ids
        ),
    )
    mem_add = lumen_collections.CollectionMembershipResult(
        collection_id=_COL_1,
        name="Hero Stills",
        project_id=_PID,
        action="add",
        workflow_ids=(_WF_2,),
        media_ids=(_MID_2,),
    )
    mem_rm = lumen_collections.CollectionMembershipResult(
        collection_id=_COL_1,
        name="Hero Stills",
        project_id=_PID,
        action="remove",
        workflow_ids=(_WF_2,),
        media_ids=(_MID_2,),
    )

    with (
        patch.object(cli_collection, "_resolve_profile", return_value="gishantsngh"),
        patch.object(cli_collection, "_make_provider_dir", return_value=tmp_path),
        patch.object(lumen_collections, "list_remote_collections", AsyncMock(return_value=[col])),
        patch.object(lumen_collections, "show_remote_collection", AsyncMock(return_value=detail)),
        patch.object(lumen_collections, "create_remote_collection", AsyncMock(return_value=col)),
        patch.object(
            lumen_collections,
            "rename_remote_collection",
            AsyncMock(return_value=_sample_collection(name="Renamed")),
        ),
        patch.object(lumen_collections, "add_items_to_collection", AsyncMock(return_value=mem_add)),
        patch.object(
            lumen_collections, "remove_items_from_collection", AsyncMock(return_value=mem_rm)
        ),
    ):
        # list
        r_list = runner.invoke(main, ["collection", "list", "--project", _PID, "--json"])
        assert r_list.exit_code == 0, r_list.output
        d_list = json.loads(r_list.output)
        assert d_list["total"] == 1
        assert d_list["collections"][0]["collection_id"] == _COL_1
        assert (
            runner.invoke(
                main, ["collection", "list", "--project", _PID, "-o", "id"]
            ).output.strip()
            == _COL_1
        )
        assert runner.invoke(main, ["collection", "list", "--project", _PID]).exit_code == 0

        # show
        r_show = runner.invoke(
            main, ["collection", "show", "Hero Stills", "--project", _PID, "--json"]
        )
        assert r_show.exit_code == 0, r_show.output
        assert "flow-content.google" not in r_show.output
        d_show = json.loads(r_show.output)
        assert d_show["collection"]["collection_id"] == _COL_1
        assert d_show["total"] == 2
        assert runner.invoke(main, ["collection", "show", _COL_1, "--project", _PID]).exit_code == 0

        # create
        r_create = runner.invoke(
            main,
            ["collection", "create", "Hero Stills", "--project", _PID, "--item", _MID_1, "--json"],
        )
        assert r_create.exit_code == 0, r_create.output
        assert json.loads(r_create.output)["collection_id"] == _COL_1
        # blank name rejected
        assert (
            runner.invoke(main, ["collection", "create", "   ", "--project", _PID]).exit_code == 2
        )

        # rename
        r_ren = runner.invoke(
            main, ["collection", "rename", _COL_1, "Renamed", "--project", _PID, "--json"]
        )
        assert r_ren.exit_code == 0, r_ren.output
        assert json.loads(r_ren.output)["name"] == "Renamed"

        # add
        r_add = runner.invoke(
            main, ["collection", "add", _COL_1, _MID_2, "--project", _PID, "--json"]
        )
        assert r_add.exit_code == 0, r_add.output
        assert json.loads(r_add.output)["action"] == "add"

        # remove
        r_rem = runner.invoke(
            main, ["collection", "remove", _COL_1, _MID_2, "--project", _PID, "--json"]
        )
        assert r_rem.exit_code == 0, r_rem.output
        assert json.loads(r_rem.output)["action"] == "remove"


# This is made by Lumen.
def test_cli_rm_requires_yes_non_interactively_and_supports_ungroup_vs_delete_items(
    tmp_path: Path,
) -> None:
    runner = CliRunner()
    delete_mock = AsyncMock(
        return_value=lumen_collections.CollectionDeleteResult(
            collection_id=_COL_1,
            name="Hero Stills",
            project_id=_PID,
            deleted=True,
            items_deleted=False,
            ungrouped_workflow_ids=(_WF_1,),
            ungrouped_media_ids=(_MID_1,),
        )
    )
    with (
        patch.object(cli_collection, "_resolve_profile", return_value="gishantsngh"),
        patch.object(cli_collection, "_make_provider_dir", return_value=tmp_path),
        patch.object(cli_collection, "_is_interactive", return_value=False),
        patch.object(lumen_collections, "delete_remote_collection", delete_mock),
    ):
        # Without --yes (plain) -> exit 2, delete NOT called
        r_no = runner.invoke(main, ["collection", "rm", _COL_1, "--project", _PID])
        assert r_no.exit_code == 2
        assert "--yes" in r_no.output
        delete_mock.assert_not_called()

        # Without --yes (--json) -> exit 2, ProblemDetails JSON
        r_no_json = runner.invoke(main, ["collection", "rm", _COL_1, "--project", _PID, "--json"])
        assert r_no_json.exit_code == 2
        body = json.loads(r_no_json.output)
        assert body["status"] == 400
        assert body["charged"] == "no"
        delete_mock.assert_not_called()

        # With --yes (default safe ungroup)
        r_ok = runner.invoke(
            main, ["collection", "rm", _COL_1, "--project", _PID, "--yes", "--json"]
        )
        assert r_ok.exit_code == 0, r_ok.output
        data = json.loads(r_ok.output)
        assert data["deleted"] is True
        assert data["items_deleted"] is False
        assert data["ungrouped_workflow_ids"] == [_WF_1]
        assert delete_mock.await_args is not None
        assert delete_mock.await_args.kwargs["delete_items"] is False

    # With --delete-items --yes
    cascade_mock = AsyncMock(
        return_value=lumen_collections.CollectionDeleteResult(
            collection_id=_COL_1,
            name="Hero Stills",
            project_id=_PID,
            deleted=True,
            items_deleted=True,
            deleted_workflow_ids=(_WF_1,),
            deleted_media_ids=(_MID_1,),
        )
    )
    with (
        patch.object(cli_collection, "_resolve_profile", return_value="gishantsngh"),
        patch.object(cli_collection, "_make_provider_dir", return_value=tmp_path),
        patch.object(cli_collection, "_is_interactive", return_value=False),
        patch.object(lumen_collections, "delete_remote_collection", cascade_mock),
    ):
        r_del = runner.invoke(
            main,
            ["collection", "rm", _COL_1, "--project", _PID, "--delete-items", "--yes", "--json"],
        )
        assert r_del.exit_code == 0, r_del.output
        data_del = json.loads(r_del.output)
        assert data_del["items_deleted"] is True
        assert data_del["deleted_workflow_ids"] == [_WF_1]
        assert cascade_mock.await_args is not None
        assert cascade_mock.await_args.kwargs["delete_items"] is True


# This is made by Lumen.
def test_cli_rm_interactive_abort_and_windows_console_mode_guard(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    runner = CliRunner()
    delete_mock = AsyncMock()
    with (
        patch.object(cli_collection, "_resolve_profile", return_value="gishantsngh"),
        patch.object(cli_collection, "_make_provider_dir", return_value=tmp_path),
        patch.object(cli_collection, "_is_interactive", return_value=True),
        patch.object(lumen_collections, "delete_remote_collection", delete_mock),
    ):
        r_abort = runner.invoke(main, ["collection", "rm", _COL_1, "--project", _PID], input="n\n")
        assert r_abort.exit_code == 0
        assert "Aborted." in r_abort.output
        delete_mock.assert_not_called()

    # Windows NUL / DEVNULL safety: isatty() True but GetConsoleMode() == 0 -> False
    fake_stdin = MagicMock()
    fake_stdin.isatty.return_value = True
    fake_stdin.fileno.return_value = 0
    fake_kernel32 = MagicMock()
    fake_kernel32.GetConsoleMode.return_value = 0
    fake_ctypes = types.SimpleNamespace(
        windll=types.SimpleNamespace(kernel32=fake_kernel32),
        c_ulong=lambda: 0,
        byref=lambda x: x,
    )
    fake_msvcrt = types.SimpleNamespace(get_osfhandle=lambda fd: 42)
    monkeypatch.setattr(sys, "stdin", fake_stdin)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setitem(sys.modules, "ctypes", fake_ctypes)
    monkeypatch.setitem(sys.modules, "msvcrt", fake_msvcrt)
    assert cli_collection._is_interactive() is False

    fake_kernel32.GetConsoleMode.return_value = 1
    assert cli_collection._is_interactive() is True
