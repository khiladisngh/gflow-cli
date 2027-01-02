"""Tier 1 unit & wire tests for Epic 2, Slice 2.3: Flow Agent Batch Workflows (`gflow agent batch`).

# This is made by Lumen.

Covers:
1. JSON (object & list) and TOML (`[[item]]`) manifest parsing, auto-IDs, duplicate ID rejection,
   blank prompt rejection, path-traversal filename sanitization, and `--prompt` list parsing.
2. Mode resolution (`auto` / `single-turn` / `per-item`), chunking (`1..8`), and structured prompt
   builders (preserving `{ref}`/`@Character` mentions and per-item model/aspect overrides).
3. Deterministic optimal 1-to-1 prompt-to-output bipartite matching (out-of-order outputs, exact,
   expanded-prompt similarity, positional tie-breaks, single-item, extra unmatched outputs,
   fewer outputs than items).
4. Mocked `run_agent_batch` workflows: multi-chunk thread continuation, `workspace_diff` fallback,
   prompt-matched downloads with stem collision avoidance, `--rename-outputs`, `--collection`
   (create-if-missing, existing resolution, per-item overrides, missing UUID 404),
   `--trash-unmatched`, `per-item` heterogeneous bindings & `--separate-threads`, and
   fail-closed cumulative credit guarding halting mid-batch while preserving partial results.
5. CLI `gflow agent batch` usage guards (exit 2), `table` / `json` / `id` / atomic `--report`,
   Windows cp1252 safety, and zero signed URL leakage.
"""

# This is made by Lumen.
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from click.testing import CliRunner

from gflow_cli import cli_agent_batch
from gflow_cli.api.transports import (
    lumen_agent_batch,
    lumen_agent_chat,
    lumen_agent_threads,
    lumen_collections,
    lumen_media,
)
from gflow_cli.cli import main
from gflow_cli.config import Settings
from gflow_cli.errors import ConfigurationError, FlowApiError
from gflow_cli.services import media_trash

_PID = "11111111-1111-4111-8111-111111111111"
_TID_1 = "aaaaaaaa-1111-4111-8111-111111111111"
_TID_2 = "aaaaaaaa-2222-4222-8222-222222222222"
_MID_1 = "bbbbbbbb-1111-4111-8111-111111111111"
_MID_2 = "bbbbbbbb-2222-4222-8222-222222222222"
_MID_3 = "bbbbbbbb-3333-4333-8333-333333333333"
_MID_4 = "bbbbbbbb-4444-4444-8444-444444444444"
_MID_EXTRA = "bbbbbbbb-9999-4999-8999-999999999999"
_WF_1 = "cccccccc-1111-4111-8111-111111111111"
_WF_2 = "cccccccc-2222-4222-8222-222222222222"
_WF_3 = "cccccccc-3333-4333-8333-333333333333"
_WF_EXTRA = "cccccccc-9999-4999-8999-999999999999"
_COL_1 = "dddddddd-1111-4111-8111-111111111111"
_COL_2 = "dddddddd-2222-4222-8222-222222222222"
_COL_MISSING = "dddddddd-9999-4999-8999-999999999999"

_SIGNED_SECRET = (
    "https://flow-content.google/image/bbbbbbbb-1111-4111-8111-111111111111"
    "?Expires=1795999999&KeyName=labs-flow-prod-cdn-key&Signature=top-secret"
)


def _out(
    media_id: str,
    *,
    workflow_id: str | None = None,
    prompt: str | None = None,
    media_type: str = "image",
    status: str = "success",
    aspect_ratio: str | None = "1:1",
    model: str | None = "Nano Banana 2.1",
) -> lumen_agent_threads.AgentGeneratedOutput:
    return lumen_agent_threads.AgentGeneratedOutput(
        media_id=media_id,
        workflow_id=workflow_id,
        media_type=media_type,
        status=status,
        aspect_ratio=aspect_ratio,
        model=model,
        prompt=prompt,
    )


def _settings(tmp_path: Path) -> Settings:
    return Settings(output_dir=tmp_path / "out")


# ---------------------------------------------------------------------------
# 1. Manifest parsing, prompt inputs & filename sanitization
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_load_json_object_and_list_manifests(tmp_path: Path) -> None:
    ref_img = tmp_path / "ref.png"
    ref_img.write_bytes(b"not-checked-here")

    obj_path = tmp_path / "batch_obj.json"
    obj_path.write_text(
        json.dumps(
            {
                "items": [
                    {
                        "id": "mug",
                        "prompt": "A bright red ceramic mug on a white table",
                        "name": "Red Mug Hero",
                        "filename": "mug.jpg",
                        "aspect_ratio": "1:1",
                        "model": "Nano Banana 2.1",
                        "refs": ["ref.png"],
                        "characters": ["Penny"],
                        "collection": "Props",
                    },
                    {
                        "prompt": "A glowing blue glass lantern in fresh snow",
                        "aspect": "16:9",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    items = lumen_agent_batch.load_batch_manifest(obj_path)
    assert len(items) == 2
    assert items[0].id == "mug"
    assert items[0].name == "Red Mug Hero"
    assert items[0].filename == "mug"
    assert items[0].aspect_ratio == "1:1"
    assert items[0].refs == (str(ref_img),)
    assert items[0].characters == ("Penny",)
    assert items[0].collection == "Props"
    assert items[1].id == "item-02"
    assert items[1].aspect_ratio == "16:9"

    list_path = tmp_path / "batch_list.json"
    list_path.write_text(
        json.dumps([{"prompt": "First"}, {"prompt": "Second"}]),
        encoding="utf-8",
    )
    list_items = lumen_agent_batch.load_batch_manifest(list_path)
    assert [i.id for i in list_items] == ["item-01", "item-02"]


# This is made by Lumen.
def test_load_toml_manifest(tmp_path: Path) -> None:
    toml_path = tmp_path / "batch.toml"
    toml_path.write_text(
        '[[item]]\nid = "hero"\nprompt = "Golden sunset lighthouse"\n'
        'aspect_ratio = "16:9"\ncollection = "Key Art"\n\n'
        '[[item]]\nprompt = "Cozy rain-streaked window"\nfilename = "window.01"\n',
        encoding="utf-8",
    )
    items = lumen_agent_batch.load_batch_manifest(toml_path)
    assert len(items) == 2
    assert items[0].id == "hero"
    assert items[0].collection == "Key Art"
    assert items[1].id == "item-02"
    assert items[1].filename == "window_01"


# This is made by Lumen.
@pytest.mark.parametrize(
    ("content", "suffix", "match"),
    [
        ("[]", ".json", "contains no items"),
        (
            '{"items": [{"id": "dup", "prompt": "a"}, {"id": "dup", "prompt": "b"}]}',
            ".json",
            "Duplicate",
        ),
        ('[{"id": "a", "prompt": "   "}]', ".json", "prompt"),
        ('[{"id": "a", "prompt": "ok", "filename": "../escape"}]', ".json", "Unsafe filename"),
        ('[{"id": "a", "prompt": "ok", "filename": "sub/dir"}]', ".json", "Unsafe filename"),
        ('[{"id": "a", "prompt": "ok", "refs": "not-a-list"}]', ".json", "must be a list"),
        ("{bad json", ".json", "Could not parse"),
        ('{"other": []}', ".json", "must contain"),
    ],
)
def test_manifest_validation_errors(tmp_path: Path, content: str, suffix: str, match: str) -> None:
    path = tmp_path / f"bad{suffix}"
    path.write_text(content, encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        lumen_agent_batch.load_batch_manifest(path)


# This is made by Lumen.
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("mug", "mug"),
        ("mug.jpg", "mug"),
        ("Hero Shot.PNG", "Hero_Shot"),
        ("shot.01", "shot_01"),
        ("  my-asset_02  ", "my-asset_02"),
    ],
)
def test_sanitize_filename_stem_valid(raw: str, expected: str) -> None:
    assert lumen_agent_batch.sanitize_filename_stem(raw) == expected


# This is made by Lumen.
@pytest.mark.parametrize(
    "bad",
    ["", "   ", "../evil", "a/b", r"a\b", "C:evil", "CON", "nul", "....", "a\x00b"],
)
def test_sanitize_filename_stem_rejects_unsafe(bad: str) -> None:
    with pytest.raises(ValueError, match="Unsafe filename|empty"):
        lumen_agent_batch.sanitize_filename_stem(bad)


# This is made by Lumen.
def test_build_items_from_prompts() -> None:
    items = lumen_agent_batch.build_items_from_prompts(["red mug", "blue lantern"])
    assert [(i.id, i.prompt) for i in items] == [
        ("item-01", "red mug"),
        ("item-02", "blue lantern"),
    ]
    with pytest.raises(ValueError, match="at least one"):
        lumen_agent_batch.build_items_from_prompts([])
    with pytest.raises(ValueError, match="blank"):
        lumen_agent_batch.build_items_from_prompts(["ok", "  "])


# ---------------------------------------------------------------------------
# 2. Mode selection, chunking & prompt builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_resolve_batch_mode_and_chunking() -> None:
    uniform = (
        lumen_agent_batch.AgentBatchItem(id="a", prompt="red mug"),
        lumen_agent_batch.AgentBatchItem(id="b", prompt="blue lantern"),
    )
    hetero = (
        lumen_agent_batch.AgentBatchItem(id="a", prompt="red mug {ref}", refs=(_MID_1,)),
        lumen_agent_batch.AgentBatchItem(id="b", prompt="blue lantern"),
    )
    assert lumen_agent_batch.resolve_batch_mode(uniform, mode="auto") == "single-turn"
    assert lumen_agent_batch.resolve_batch_mode(uniform[:1], mode="auto") == "per-item"
    assert lumen_agent_batch.resolve_batch_mode(hetero, mode="auto") == "per-item"
    assert (
        lumen_agent_batch.resolve_batch_mode(uniform, mode="auto", separate_threads=True)
        == "per-item"
    )
    assert lumen_agent_batch.resolve_batch_mode(uniform, mode="per-item") == "per-item"

    with pytest.raises(ValueError, match="separate-threads"):
        lumen_agent_batch.resolve_batch_mode(uniform, mode="single-turn", separate_threads=True)
    with pytest.raises(ValueError, match="differing"):
        lumen_agent_batch.resolve_batch_mode(hetero, mode="single-turn")

    chunks = lumen_agent_batch.chunk_items(
        tuple(lumen_agent_batch.AgentBatchItem(id=f"i-{k}", prompt=f"p{k}") for k in range(5)),
        chunk_size=2,
    )
    assert [(off, len(ch)) for off, ch in chunks] == [(0, 2), (2, 2), (4, 1)]
    chunks_24 = lumen_agent_batch.chunk_items(
        tuple(lumen_agent_batch.AgentBatchItem(id=f"i-{k}", prompt=f"p{k}") for k in range(24)),
        chunk_size=24,
    )
    assert [(off, len(ch)) for off, ch in chunks_24] == [(0, 24)]
    with pytest.raises(ValueError, match="chunk-size"):
        lumen_agent_batch.chunk_items(uniform, chunk_size=25)


# This is made by Lumen.
def test_prompt_builders_include_overrides_and_preserve_mentions() -> None:
    items = (
        lumen_agent_batch.AgentBatchItem(id="mug", prompt="Bright red mug", aspect_ratio="1:1"),
        lumen_agent_batch.AgentBatchItem(
            id="wide", prompt="Glowing lantern", aspect_ratio="16:9", model="Nano Banana 3"
        ),
    )
    chunk_prompt = lumen_agent_batch.build_chunk_prompt(
        items, default_model="Nano Banana 2.1", default_aspect="1:1"
    )
    assert "Generate exactly 2 separate, distinct images" in chunk_prompt
    assert 'Use image model "Nano Banana 2.1" and aspect ratio 1:1' in chunk_prompt
    assert "1. Bright red mug" in chunk_prompt
    assert "2. Glowing lantern (model: Nano Banana 3, aspect ratio: 16:9)" in chunk_prompt

    single_item = lumen_agent_batch.AgentBatchItem(
        id="c1", prompt="Put @Penny holding {ref} on a rooftop"
    )
    single_prompt = lumen_agent_batch.build_per_item_prompt(
        single_item, default_model="Nano Banana 2.1", default_aspect="9:16"
    )
    assert "Put @Penny holding {ref} on a rooftop" in single_prompt
    assert "9:16" in single_prompt


# ---------------------------------------------------------------------------
# 3. Deterministic optimal 1-to-1 prompt-to-output matching
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_match_outputs_out_of_order_expanded_prompts_and_unmatched() -> None:
    items = (
        lumen_agent_batch.AgentBatchItem(
            id="mug", prompt="A bright red ceramic mug on a white table"
        ),
        lumen_agent_batch.AgentBatchItem(
            id="lantern", prompt="A glowing blue glass lantern in fresh snow"
        ),
    )
    # Outputs arrive in reversed order plus an unrelated extra image!
    outputs = (
        _out(
            _MID_2,
            workflow_id=_WF_2,
            prompt=(
                "Close-up twilight photograph of a glowing blue glass lantern "
                "nestled in fresh white snow"
            ),
        ),
        _out(
            _MID_EXTRA,
            workflow_id=_WF_EXTRA,
            prompt="Abstract yellow geometric pattern on black canvas",
        ),
        _out(
            _MID_1,
            workflow_id=_WF_1,
            prompt=(
                "Studio photograph of a glossy bright red ceramic mug sitting on a "
                "clean white table"
            ),
        ),
    )
    matched, unmatched = lumen_agent_batch.match_outputs_to_items(items, outputs)
    assert matched[0][0].media_id == _MID_1
    assert matched[0][1] > 0.5
    assert matched[0][2] == "prompt_similarity"
    assert matched[1][0].media_id == _MID_2
    assert matched[1][1] > 0.5
    assert matched[1][2] == "prompt_similarity"
    assert [u.media_id for u in unmatched] == [_MID_EXTRA]


# This is made by Lumen.
def test_match_outputs_exact_positional_single_and_partial() -> None:
    items = (
        lumen_agent_batch.AgentBatchItem(id="a", prompt="Red mug"),
        lumen_agent_batch.AgentBatchItem(id="b", prompt="Blue lantern"),
    )
    # Exact match
    m_exact, u_exact = lumen_agent_batch.match_outputs_to_items(
        items, (_out(_MID_2, prompt="blue lantern"), _out(_MID_1, prompt="red mug"))
    )
    assert m_exact[0][0].media_id == _MID_1 and m_exact[0][2] == "exact" and m_exact[0][1] == 1.0
    assert m_exact[1][0].media_id == _MID_2 and m_exact[1][2] == "exact" and m_exact[1][1] == 1.0
    assert u_exact == ()

    # Blank output prompts fall back to positional order cleanly
    m_pos, u_pos = lumen_agent_batch.match_outputs_to_items(
        items, (_out(_MID_1, prompt=None), _out(_MID_2, prompt=None))
    )
    assert m_pos[0][0].media_id == _MID_1 and m_pos[0][2] == "positional"
    assert m_pos[1][0].media_id == _MID_2 and m_pos[1][2] == "positional"
    assert u_pos == ()

    # Single item with blank prompt -> single_item
    m_one, _ = lumen_agent_batch.match_outputs_to_items(items[:1], (_out(_MID_1, prompt=None),))
    assert m_one[0][0].media_id == _MID_1 and m_one[0][2] == "single_item"

    # Fewer outputs than items (m < n)
    m_few, u_few = lumen_agent_batch.match_outputs_to_items(
        items, (_out(_MID_2, prompt="Blue lantern in snow"),)
    )
    assert 0 not in m_few
    assert m_few[1][0].media_id == _MID_2
    assert u_few == ()


# ---------------------------------------------------------------------------
# 4. End-to-end mocked batch orchestration & housekeeping
# ---------------------------------------------------------------------------


# This is made by Lumen.
@pytest.mark.asyncio
async def test_run_agent_batch_single_turn_housekeeping_and_collections(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    say_calls: list[lumen_agent_chat.AgentSayRequest] = []

    async def fake_say(
        _profile_dir: Path,
        req: lumen_agent_chat.AgentSayRequest,
        *,
        settings: Settings | None = None,
    ) -> lumen_agent_chat.AgentSayResult:
        say_calls.append(req)
        if len(say_calls) == 1:
            # Chunk 1: out-of-order outputs + 1 extra unmatched + workspace_diff fallback.
            return lumen_agent_chat.AgentSayResult(
                project_id=_PID,
                thread_id=_TID_1,
                turn_id="turn-1",
                turn_state="completed",
                status="completed",
                outputs=(
                    _out(_MID_2, workflow_id=_WF_2, prompt="Blue lantern in fresh snow"),
                    _out(_MID_EXTRA, workflow_id=_WF_EXTRA, prompt="Random stray doodle"),
                ),
                workspace_diff=lumen_agent_chat.WorkspaceDiff(
                    added_media=(
                        lumen_media.RemoteMediaItem(
                            media_id=_MID_1,
                            workflow_id=_WF_1,
                            project_id=_PID,
                            media_type="image",
                            title="Generated",
                            prompt_excerpt="Bright red ceramic mug on white table",
                        ),
                    )
                ),
            )
        # Chunk 2: continues the same thread_id!
        return lumen_agent_chat.AgentSayResult(
            project_id=_PID,
            thread_id=_TID_1,
            turn_id="turn-2",
            turn_state="completed",
            status="completed",
            outputs=(
                _out(
                    _MID_3,
                    workflow_id=_WF_3,
                    prompt=f"Green emerald teapot {_SIGNED_SECRET}",
                ),
            ),
        )

    download_calls: list[tuple[str, Path | None]] = []

    async def fake_download(
        _profile_dir: Path,
        media_id: str,
        project_id: str,
        *,
        out: Path | None = None,
        settings: Settings | None = None,
        active_page: Any | None = None,
    ) -> lumen_media.DownloadedMedia:
        download_calls.append((media_id, out))
        assert out is not None
        dest = out.with_suffix(".jpg")
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(b"\xff\xd8\xff\xe0fakejpeg")
        return lumen_media.DownloadedMedia(
            media_id=media_id,
            workflow_id=f"wf-{media_id[-4:]}",
            project_id=project_id,
            media_type="image",
            path=dest,
            size_bytes=12,
            mime_type="image/jpeg",
        )

    rename_calls: list[tuple[str, str]] = []

    async def fake_rename(
        _profile_dir: Path,
        media_id: str,
        project_id: str,
        new_title: str,
        *,
        settings: Settings | None = None,
        active_page: Any | None = None,
    ) -> lumen_media.MediaUpdateResult:
        rename_calls.append((media_id, new_title))
        return lumen_media.MediaUpdateResult(
            media_id=media_id,
            workflow_id=f"wf-{media_id[-4:]}",
            project_id=project_id,
            title=new_title,
            is_favorite=False,
            is_trashed=False,
        )

    existing_col = lumen_collections.RemoteCollection(
        collection_id=_COL_1, project_id=_PID, name="Existing Set"
    )
    list_cols = AsyncMock(return_value=[existing_col])
    add_cols = AsyncMock(
        return_value=lumen_collections.CollectionMembershipResult(
            collection_id=_COL_1,
            name="Existing Set",
            project_id=_PID,
            action="add",
            workflow_ids=(_WF_1, _WF_2),
            media_ids=(_MID_1, _MID_2),
        )
    )
    create_col = AsyncMock(
        return_value=lumen_collections.RemoteCollection(
            collection_id=_COL_2,
            project_id=_PID,
            name="New Teapots",
            item_count=1,
            workflow_ids=(_WF_3,),
            media_ids=(_MID_3,),
        )
    )
    trash_mock = AsyncMock(
        return_value=media_trash.MediaTrashResult(
            media_id=_MID_EXTRA,
            project_id=_PID,
            workflow_id=_WF_EXTRA,
            profile_name="gishantsngh",
            status="trashed",
            archived=True,
        )
    )

    monkeypatch.setattr(lumen_agent_chat, "say_agent", fake_say)
    monkeypatch.setattr(lumen_media, "download_remote_media", fake_download)
    monkeypatch.setattr(lumen_media, "rename_remote_media", fake_rename)
    monkeypatch.setattr(lumen_collections, "list_remote_collections", list_cols)
    monkeypatch.setattr(lumen_collections, "add_items_to_collection", add_cols)
    monkeypatch.setattr(lumen_collections, "create_remote_collection", create_col)
    monkeypatch.setattr(media_trash, "trash_media_service", trash_mock)

    out_dir = tmp_path / "dl"
    req = lumen_agent_batch.AgentBatchRequest(
        project_id=_PID,
        items=(
            lumen_agent_batch.AgentBatchItem(
                id="mug", prompt="Bright red ceramic mug on white table", name="Hero Mug"
            ),
            lumen_agent_batch.AgentBatchItem(
                id="lantern", prompt="Blue lantern in fresh snow", filename="mug"
            ),
            lumen_agent_batch.AgentBatchItem(
                id="teapot", prompt="Green emerald teapot", collection="New Teapots"
            ),
        ),
        mode="auto",
        chunk_size=2,
        out_dir=out_dir,
        rename_outputs=True,
        collection="Existing Set",
        trash_unmatched=True,
        profile_name="gishantsngh",
    )
    res = await lumen_agent_batch.run_agent_batch(
        tmp_path / "profile", req, settings=_settings(tmp_path)
    )

    assert res.status == "completed"
    assert res.mode_used == "single-turn"
    assert res.thread_id == _TID_1
    assert res.turn_ids == ("turn-1", "turn-2")
    # Chunk 2 continued the thread from Chunk 1
    assert len(say_calls) == 2
    assert say_calls[0].thread_id is None
    assert say_calls[1].thread_id == _TID_1

    # Stem collision avoided: mug.jpg and mug-2.jpg
    assert [it.media_id for it in res.items] == [_MID_1, _MID_2, _MID_3]
    assert res.items[0].downloaded_path == out_dir / "mug.jpg"
    assert res.items[1].downloaded_path == out_dir / "mug-2.jpg"
    assert res.items[2].downloaded_path == out_dir / "teapot.jpg"

    assert rename_calls == [(_MID_1, "Hero Mug"), (_MID_2, "lantern"), (_MID_3, "teapot")]
    add_cols.assert_awaited_once()
    create_col.assert_awaited_once()
    assert res.items[0].collection_id == _COL_1
    assert res.items[1].collection_id == _COL_1
    assert res.items[2].collection_id == _COL_2
    assert res.trashed_unmatched_ids == (_MID_EXTRA,)
    trash_mock.assert_awaited_once_with(
        _WF_EXTRA,
        profile="gishantsngh",
        project_id=_PID,
        route="agent.batch.trash_unmatched",
    )

    # Zero signed URLs leaked in serialized dict!
    serialized = json.dumps(res.to_dict())
    assert "flow-content.google" not in serialized
    assert "Signature=" not in serialized
    assert res.summary.matched == 3
    assert res.summary.downloaded == 3
    assert res.summary.renamed == 3
    assert res.summary.organized == 3
    assert res.summary.trashed_unmatched == 1


# This is made by Lumen.
@pytest.mark.asyncio
async def test_run_agent_batch_credit_guard_halts_and_preserves_partial(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[lumen_agent_chat.AgentSayRequest] = []
    perm = lumen_agent_threads.AgentPermissionRequest(
        permission_id="perm-10c",
        summary="Generate video (10 credits)",
        credits=10,
        video_count=1,
    )

    async def fake_say(
        _profile_dir: Path,
        req: lumen_agent_chat.AgentSayRequest,
        *,
        settings: Settings | None = None,
    ) -> lumen_agent_chat.AgentSayResult:
        calls.append(req)
        if len(calls) == 1:
            return lumen_agent_chat.AgentSayResult(
                project_id=_PID,
                thread_id=_TID_1,
                turn_id="t1",
                turn_state="completed",
                status="completed",
                outputs=(_out(_MID_1, workflow_id=_WF_1, prompt="Item one"),),
                credits_approved=3,
            )
        return lumen_agent_chat.AgentSayResult(
            project_id=_PID,
            thread_id=_TID_1,
            turn_id="t2",
            turn_state="awaiting_input",
            status="awaiting_approval",
            pending_permissions=(perm,),
            permissions=(perm,),
            credits_approved=0,
        )

    monkeypatch.setattr(lumen_agent_chat, "say_agent", fake_say)

    req = lumen_agent_batch.AgentBatchRequest(
        project_id=_PID,
        items=(
            lumen_agent_batch.AgentBatchItem(id="one", prompt="Item one"),
            lumen_agent_batch.AgentBatchItem(id="two", prompt="Item two"),
            lumen_agent_batch.AgentBatchItem(id="three", prompt="Item three"),
        ),
        mode="per-item",
        approve_spend=True,
        max_credits=5,
    )
    res = await lumen_agent_batch.run_agent_batch(
        tmp_path / "profile", req, settings=_settings(tmp_path)
    )

    # Third item was never sent because chunk 2 halted on awaiting_approval!
    assert len(calls) == 2
    assert calls[0].approve_spend is True and calls[0].max_credits == 5
    # Remaining budget passed to turn 2: 5 - 3 = 2
    assert calls[1].approve_spend is True and calls[1].max_credits == 2

    assert res.status == "awaiting_approval"
    assert res.credits_approved == 3
    assert [it.status for it in res.items] == ["matched", "awaiting_approval", "skipped"]
    assert res.items[0].media_id == _MID_1
    assert len(res.pending_permissions) == 1
    assert res.pending_permissions[0].permission_id == "perm-10c"


# This is made by Lumen.
@pytest.mark.asyncio
async def test_run_agent_batch_per_item_separate_threads_and_error_handling(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen_reqs: list[lumen_agent_chat.AgentSayRequest] = []

    async def fake_say(
        _profile_dir: Path,
        req: lumen_agent_chat.AgentSayRequest,
        *,
        settings: Settings | None = None,
    ) -> lumen_agent_chat.AgentSayResult:
        seen_reqs.append(req)
        if len(seen_reqs) == 1:
            return lumen_agent_chat.AgentSayResult(
                project_id=_PID,
                thread_id=_TID_1,
                turn_id="t1",
                status="completed",
                outputs=(_out(_MID_1, workflow_id=_WF_1, prompt="Shot A"),),
            )
        return lumen_agent_chat.AgentSayResult(
            project_id=_PID,
            thread_id=_TID_2,
            turn_id="t2",
            turn_state="error",
            status="error",
        )

    monkeypatch.setattr(lumen_agent_chat, "say_agent", fake_say)

    req = lumen_agent_batch.AgentBatchRequest(
        project_id=_PID,
        items=(
            lumen_agent_batch.AgentBatchItem(id="a", prompt="Shot A {ref}", refs=(_MID_3,)),
            lumen_agent_batch.AgentBatchItem(id="b", prompt="Shot B @Penny", characters=("Penny",)),
        ),
        mode="auto",
        separate_threads=True,
    )
    res = await lumen_agent_batch.run_agent_batch(
        tmp_path / "profile", req, settings=_settings(tmp_path)
    )

    assert res.mode_used == "per-item"
    assert res.status == "partial"
    assert res.thread_ids == (_TID_1, _TID_2)
    assert seen_reqs[0].thread_id is None and seen_reqs[0].refs == (_MID_3,)
    assert seen_reqs[1].thread_id is None and seen_reqs[1].characters == ("Penny",)
    assert [it.status for it in res.items] == ["matched", "failed"]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_run_agent_batch_missing_collection_uuid_raises_404(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(
        lumen_agent_chat,
        "say_agent",
        AsyncMock(
            return_value=lumen_agent_chat.AgentSayResult(
                project_id=_PID,
                thread_id=_TID_1,
                status="completed",
                outputs=(_out(_MID_1, workflow_id=_WF_1, prompt="Solo"),),
            )
        ),
    )
    monkeypatch.setattr(lumen_collections, "list_remote_collections", AsyncMock(return_value=[]))

    req = lumen_agent_batch.AgentBatchRequest(
        project_id=_PID,
        items=(lumen_agent_batch.AgentBatchItem(id="solo", prompt="Solo"),),
        collection=_COL_MISSING,
    )
    with pytest.raises(FlowApiError, match="not found"):
        await lumen_agent_batch.run_agent_batch(
            tmp_path / "profile", req, settings=_settings(tmp_path)
        )


# This is made by Lumen.
@pytest.mark.asyncio
async def test_run_agent_batch_validation_errors(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError, match="at least one item"):
        await lumen_agent_batch.run_agent_batch(
            tmp_path / "profile",
            lumen_agent_batch.AgentBatchRequest(project_id=_PID, items=()),
        )
    with pytest.raises(ConfigurationError, match="max-credits"):
        await lumen_agent_batch.run_agent_batch(
            tmp_path / "profile",
            lumen_agent_batch.AgentBatchRequest(
                project_id=_PID,
                items=(lumen_agent_batch.AgentBatchItem(id="a", prompt="ok"),),
                approve_spend=True,
                max_credits=0,
            ),
        )


# ---------------------------------------------------------------------------
# 5. CLI tests: usage guards, table/json/id, --report, cp1252 safety
# ---------------------------------------------------------------------------


# This is made by Lumen.
@pytest.mark.parametrize(
    "extra_args",
    [
        [],  # neither --file nor --prompt
        ["--prompt", "ok", "--approve-spend"],  # --approve-spend without --max-credits > 0
        ["--prompt", "ok", "--max-credits", "5"],  # --max-credits without --approve-spend
        ["--prompt", "ok", "--thread", "   "],  # blank thread
        ["--prompt", "a", "--prompt", "b", "--mode", "single-turn", "--separate-threads"],
    ],
)
def test_cli_agent_batch_usage_guards_exit_2(extra_args: list[str]) -> None:
    runner = CliRunner()
    res = runner.invoke(main, ["agent", "batch", "--project", _PID, *extra_args])
    assert res.exit_code == 2, res.output

    res_json = runner.invoke(main, ["agent", "batch", "--project", _PID, *extra_args, "--json"])
    assert res_json.exit_code == 2, res_json.output
    data = json.loads(res_json.output)
    assert data["status"] == 400
    assert data["charged"] == "no"


# This is made by Lumen.
def test_cli_agent_batch_rejects_file_and_prompt_together(tmp_path: Path) -> None:
    manifest = tmp_path / "m.json"
    manifest.write_text(json.dumps([{"prompt": "hi"}]), encoding="utf-8")
    res = CliRunner().invoke(
        main,
        ["agent", "batch", "--project", _PID, "--file", str(manifest), "--prompt", "hi"],
    )
    assert res.exit_code == 2
    assert "not both" in res.output


# This is made by Lumen.
def test_cli_agent_batch_json_id_table_report_and_cp1252(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake_result = lumen_agent_batch.AgentBatchResult(
        status="completed",
        project_id=_PID,
        thread_id=_TID_1,
        thread_ids=(_TID_1,),
        turn_ids=("turn-1",),
        mode_used="single-turn",
        items=(
            lumen_agent_batch.AgentBatchItemResult(
                item_id="mug",
                prompt="Red mug \U0001f525",
                status="matched",
                thread_id=_TID_1,
                turn_id="turn-1",
                media_id=_MID_1,
                workflow_id=_WF_1,
                media_type="image",
                match_score=0.95,
                match_method="prompt_similarity",
                downloaded_path=tmp_path / "mug.jpg",
                renamed_title="Red Mug \u2728",
                collection_id=_COL_1,
                collection_name="Batch \U0001f680",
            ),
            lumen_agent_batch.AgentBatchItemResult(
                item_id="lantern",
                prompt="Blue lantern",
                status="matched",
                thread_id=_TID_1,
                turn_id="turn-1",
                media_id=_MID_2,
                workflow_id=_WF_2,
                media_type="image",
                match_score=1.0,
                match_method="exact",
                downloaded_path=tmp_path / "lantern.jpg",
            ),
        ),
        summary=lumen_agent_batch.AgentBatchSummary(
            total=2, matched=2, downloaded=2, renamed=1, organized=1
        ),
    )

    monkeypatch.setattr(cli_agent_batch, "_resolve_profile", lambda _p: "gishantsngh")
    monkeypatch.setattr(cli_agent_batch, "_make_provider_dir", lambda _p: tmp_path / "prof")
    monkeypatch.setattr(lumen_agent_batch, "run_agent_batch", AsyncMock(return_value=fake_result))

    report_path = tmp_path / "reports" / "batch-report.json"
    runner = CliRunner()

    # JSON + atomic --report
    res_json = runner.invoke(
        main,
        [
            "agent",
            "batch",
            "--project",
            _PID,
            "--prompt",
            "Red mug",
            "--prompt",
            "Blue lantern",
            "--report",
            str(report_path),
            "--json",
        ],
    )
    assert res_json.exit_code == 0, res_json.output
    parsed = json.loads(res_json.output)
    assert parsed["status"] == "completed"
    assert parsed["charged"] == "no"
    assert parsed["profile"] == "gishantsngh"
    assert "flow-content.google" not in res_json.output
    assert report_path.is_file()
    report_data = json.loads(report_path.read_text(encoding="utf-8"))
    assert report_data == parsed

    # -o id -> one matched media_id per line
    res_id = runner.invoke(
        main,
        [
            "agent",
            "batch",
            "--project",
            _PID,
            "--prompt",
            "Red mug",
            "--prompt",
            "Blue lantern",
            "-o",
            "id",
        ],
    )
    assert res_id.exit_code == 0, res_id.output
    assert res_id.output.strip().splitlines() == [_MID_1, _MID_2]

    # Table output with simulated cp1252 stdout encoding
    class _Cp1252Stdout:
        encoding = "cp1252"

    monkeypatch.setattr(cli_agent_batch.sys, "stdout", _Cp1252Stdout())
    assert cli_agent_batch._safe_console_text("Red Mug \u2728 \U0001f680") == "Red Mug"

    res_tbl = runner.invoke(
        main,
        [
            "agent",
            "batch",
            "--project",
            _PID,
            "--prompt",
            "Red mug",
            "--prompt",
            "Blue lantern",
            "--report",
            str(report_path),
        ],
    )
    assert res_tbl.exit_code == 0, res_tbl.output
    assert "completed" in res_tbl.output
    assert _MID_1 in res_tbl.output
    assert _MID_2 in res_tbl.output


def test_agent_batch_normalizes_nano3_cli_alias() -> None:
    single = [lumen_agent_batch.AgentBatchItem(id="one", prompt="Neon rain alley")]
    chunk = lumen_agent_batch.build_chunk_prompt(
        single, default_model="nano3", default_aspect="9:16"
    )
    assert 'Use image model "Nano Banana 3" and aspect ratio 9:16' in chunk
    per_item = lumen_agent_batch.build_per_item_prompt(
        lumen_agent_batch.AgentBatchItem(id="two", prompt="Wet rooftop", model="nano-banana-3"),
        default_model="Nano Banana 2.1",
        default_aspect="9:16",
    )
    assert 'Generate 1 image using image model "Nano Banana 3"' in per_item


# This is made by Lumen.
def test_pool_refs_single_turn_binding_and_cap() -> None:
    items = (
        lumen_agent_batch.AgentBatchItem(
            id="s1",
            prompt="Using image 1 as her figure and image 2 as the place, Della laughs.",
            refs=(_MID_1, _MID_2),
            characters=("Della Rook",),
        ),
        lumen_agent_batch.AgentBatchItem(
            id="s2",
            prompt="Candid photo from {ref1} and {ref2} in the reverse angle.",
            refs=(_MID_1, _MID_3),
            characters=("Della Rook",),
        ),
    )
    assert (
        lumen_agent_batch.resolve_batch_mode(
            items, mode="single-turn", pool_refs=True, chunk_size=24
        )
        == "single-turn"
    )
    req = lumen_agent_batch.AgentBatchRequest(
        project_id=_PID,
        items=items,
        mode="single-turn",
        chunk_size=24,
        pool_refs=True,
    )
    plan = lumen_agent_batch._build_turn_plan(req, "single-turn")
    assert len(plan) == 1
    _, _, prompt, pooled_refs, pooled_chars = plan[0]
    assert pooled_refs == (_MID_1, _MID_2, _MID_3)
    assert pooled_chars == ("Della Rook",)
    assert "[Use ONLY these attached references in order: image 1={ref1}, image 2={ref2}]" in prompt
    assert "from {ref1} and {ref3} in the reverse angle." in prompt

    too_many = tuple(
        lumen_agent_batch.AgentBatchItem(
            id=f"r-{k}",
            prompt=f"shot {k}",
            refs=(f"bbbbbbbb-0000-4000-8000-{k:012d}",),
        )
        for k in range(15)
    )
    with pytest.raises(ValueError, match="14-ref"):
        lumen_agent_batch.resolve_batch_mode(
            too_many, mode="single-turn", pool_refs=True, chunk_size=24
        )


# This is made by Lumen.
@pytest.mark.asyncio
async def test_run_agent_batch_recovers_stragglers_via_thread_show(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(lumen_agent_batch, "_STRAGGLER_POLL_DELAYS_S", (0.0,))
    items = (
        lumen_agent_batch.AgentBatchItem(id="a", prompt="Red ceramic mug on oak table"),
        lumen_agent_batch.AgentBatchItem(id="b", prompt="Blue glass lantern in fresh snow"),
    )
    say_mock = AsyncMock(
        return_value=lumen_agent_chat.AgentSayResult(
            project_id=_PID,
            thread_id=_TID_1,
            turn_id="turn-1",
            status="completed",
            turn_state="completed",
            outputs=(_out(_MID_1, workflow_id=_WF_1, prompt="Red ceramic mug on oak table"),),
        )
    )
    thread_detail = lumen_agent_threads.AgentThreadDetail(
        thread=lumen_agent_threads.AgentThreadSummary(
            thread_id=_TID_1,
            project_id=_PID,
            title="Batch",
            state="active",
        ),
        turns=(
            lumen_agent_threads.AgentTurn(
                turn_index=1,
                turn_id="turn-1",
                state="completed",
                outputs=(
                    _out(_MID_1, workflow_id=_WF_1, prompt="Red ceramic mug on oak table"),
                    _out(_MID_2, workflow_id=_WF_2, prompt="Blue glass lantern in fresh snow"),
                ),
            ),
        ),
    )
    get_thread_mock = AsyncMock(return_value=thread_detail)
    monkeypatch.setattr(lumen_agent_chat, "say_agent", say_mock)
    monkeypatch.setattr(lumen_agent_threads, "get_agent_thread_detail_direct", get_thread_mock)

    req = lumen_agent_batch.AgentBatchRequest(
        project_id=_PID,
        items=items,
        mode="single-turn",
        chunk_size=4,
        recover_stragglers=True,
    )
    res = await lumen_agent_batch.run_agent_batch(tmp_path, req, settings=_settings(tmp_path))
    assert res.status == "completed"
    assert [it.media_id for it in res.items] == [_MID_1, _MID_2]
    get_thread_mock.assert_awaited_once()


def test_agent_batch_refuses_retired_image_models() -> None:
    single = [lumen_agent_batch.AgentBatchItem(id="one", prompt="Neon alley", model="nano-pro")]
    with pytest.raises(ConfigurationError, match="retired image model"):
        lumen_agent_batch.build_chunk_prompt(single)


# This is made by Lumen.
@pytest.mark.asyncio
async def test_run_agent_batch_recovers_partial_on_timeout_and_cli_writes_report_exit_9(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from gflow_cli.errors import TransportTimeoutError

    items = (
        lumen_agent_batch.AgentBatchItem(id="s1", prompt="Red ceramic mug on oak table"),
        lumen_agent_batch.AgentBatchItem(id="s2", prompt="Blue glass lantern in fresh snow"),
    )
    timeout_exc = TransportTimeoutError(
        detail="Flow Agent chat turn timed out after 360s",
        route="agent:webchannel",
        charged="maybe",
        next_action="reconcile",
        operation_id=_TID_1,
        retryable=False,
    )
    timeout_exc.completed_media_ids = [_MID_1]
    monkeypatch.setattr(lumen_agent_chat, "say_agent", AsyncMock(side_effect=timeout_exc))
    monkeypatch.setattr(
        lumen_agent_threads,
        "get_agent_thread_detail_direct",
        AsyncMock(
            return_value=lumen_agent_threads.AgentThreadDetail(
                thread=lumen_agent_threads.AgentThreadSummary(
                    thread_id=_TID_1, project_id=_PID, title="Batch", state="active"
                ),
                turns=(
                    lumen_agent_threads.AgentTurn(
                        turn_index=1,
                        turn_id="turn-to-1",
                        state="in_progress",
                        outputs=(
                            _out(_MID_1, workflow_id=_WF_1, prompt="Red ceramic mug on oak table"),
                        ),
                    ),
                ),
            )
        ),
    )

    req = lumen_agent_batch.AgentBatchRequest(
        project_id=_PID, items=items, mode="single-turn", chunk_size=4, timeout_s=360.0
    )
    res_partial = await lumen_agent_batch.run_agent_batch(
        tmp_path, req, settings=_settings(tmp_path)
    )
    assert res_partial.timed_out is True
    assert res_partial.status == "partial"
    assert res_partial.thread_id == _TID_1
    assert res_partial.items[0].status == "matched"
    assert res_partial.items[0].media_id == _MID_1
    assert res_partial.items[1].status == "failed"
    assert "timed out" in (res_partial.items[1].error or "").lower()


# This is made by Lumen.
def test_cli_agent_batch_timeout_writes_report_and_exits_9(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from gflow_cli.errors import TransportTimeoutError

    timeout_exc = TransportTimeoutError(
        detail="Flow Agent chat turn timed out after 360s",
        route="agent:webchannel",
        charged="maybe",
        next_action="reconcile",
        operation_id=_TID_1,
        retryable=False,
    )
    timeout_exc.completed_media_ids = [_MID_1]
    # CLI exit 9 + atomic --report when timed_out=True and 0 matched
    empty_to = lumen_agent_batch.AgentBatchResult(
        status="failed",
        project_id=_PID,
        thread_id=_TID_2,
        thread_ids=(_TID_2,),
        mode_used="single-turn",
        timed_out=True,
        timeout_detail="Flow Agent chat turn timed out after 360s",
        items=(
            lumen_agent_batch.AgentBatchItemResult(
                item_id="item-01",
                prompt="Red mug",
                status="failed",
                thread_id=_TID_2,
                error="Agent turn timed out after 360s",
            ),
        ),
        summary=lumen_agent_batch.AgentBatchSummary(total=1, matched=0, failed=1),
    )
    monkeypatch.setattr(cli_agent_batch, "_resolve_profile", lambda _p: "gishantsngh")
    monkeypatch.setattr(cli_agent_batch, "_make_provider_dir", lambda _p: tmp_path / "prof")
    monkeypatch.setattr(lumen_agent_batch, "run_agent_batch", AsyncMock(return_value=empty_to))

    report_path = tmp_path / "timeout.result.json"
    runner = CliRunner()
    res_cli = runner.invoke(
        main,
        [
            "agent", "batch", "--project", _PID, "--prompt", "Red mug",
            "--report", str(report_path), "--json",
        ],
    )
    assert res_cli.exit_code == 9
    assert report_path.is_file()
    saved = json.loads(report_path.read_text(encoding="utf-8"))
    assert saved["timed_out"] is True
    assert saved["thread_id"] == _TID_2

    # Fallback atomic --report when run_agent_batch raises GFlowError directly
    monkeypatch.setattr(lumen_agent_batch, "run_agent_batch", AsyncMock(side_effect=timeout_exc))
    fb_report = tmp_path / "fallback.result.json"
    res_fb = runner.invoke(
        main,
        [
            "agent", "batch", "--project", _PID, "--prompt", "Red mug",
            "--report", str(fb_report), "--json",
        ],
    )
    assert res_fb.exit_code == 9
    assert fb_report.is_file()
    fb = json.loads(fb_report.read_text(encoding="utf-8"))
    assert fb["timed_out"] is True
    assert fb["thread_id"] == _TID_1
    assert fb["completed_media_ids"] == [_MID_1]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_run_agent_batch_turn_delay_and_waf_preserves_turn1_media_ids(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from gflow_cli.errors import WafRejectionError

    items = (
        lumen_agent_batch.AgentBatchItem(id="s1", prompt="Red ceramic mug on oak table"),
        lumen_agent_batch.AgentBatchItem(id="s2", prompt="Blue glass lantern in fresh snow"),
    )
    slept: list[float] = []

    async def _fake_sleep(secs: float) -> None:
        slept.append(secs)

    monkeypatch.setattr(lumen_agent_batch.asyncio, "sleep", _fake_sleep)
    monkeypatch.setattr(lumen_agent_batch.random, "uniform", lambda a, b: (a + b) / 2.0)

    client_enters = 0

    class _FakeClient:
        def __init__(self, **_kw: object) -> None:
            pass

        async def __aenter__(self) -> _FakeClient:
            nonlocal client_enters
            client_enters += 1
            return self

        async def __aexit__(self, *_exc: object) -> None:
            return None

        async def _checkout_page(self) -> object:
            return object()

        def _checkin_page(self, _page: object) -> None:
            return None

    monkeypatch.setattr(lumen_agent_batch, "FlowApiClient", _FakeClient)
    monkeypatch.setattr(lumen_agent_batch, "_download_matched_items", AsyncMock())
    monkeypatch.setattr(lumen_agent_batch, "_rename_matched_items", AsyncMock())
    monkeypatch.setattr(lumen_agent_batch, "_organize_matched_items", AsyncMock())
    monkeypatch.setattr(lumen_agent_batch, "_trash_unmatched_outputs", AsyncMock(return_value=()))

    # 1. Default turn_delay=(0, 0) sleeps zero across 2 warm-session turns
    ok_replies = [
        lumen_agent_chat.AgentSayResult(
            project_id=_PID,
            thread_id=_TID_1,
            turn_id="t1",
            status="completed",
            turn_state="completed",
            outputs=(_out(_MID_1, workflow_id=_WF_1, prompt="Red ceramic mug on oak table"),),
        ),
        lumen_agent_chat.AgentSayResult(
            project_id=_PID,
            thread_id=_TID_1,
            turn_id="t2",
            status="completed",
            turn_state="completed",
            outputs=(_out(_MID_2, workflow_id=_WF_2, prompt="Blue glass lantern in snow"),),
        ),
    ]

    async def _say_ok(
        _p: Path,
        _req: object,
        *,
        settings: object = None,
        active_client: object = None,
        active_page: object = None,
    ) -> lumen_agent_chat.AgentSayResult:
        assert active_client is not None and active_page is not None
        return ok_replies.pop(0)

    monkeypatch.setattr(lumen_agent_chat, "say_agent", _say_ok)
    req_zero = lumen_agent_batch.AgentBatchRequest(
        project_id=_PID, items=items, mode="single-turn", chunk_size=1
    )
    res_zero = await lumen_agent_batch.run_agent_batch(
        tmp_path, req_zero, settings=_settings(tmp_path)
    )
    assert res_zero.status == "completed"
    assert slept == []
    assert client_enters == 1

    # 2. turn_delay=(30, 60) sleeps 45s between turns inside 1 shared client,
    #    and WAF on turn 2 preserves turn 1 media_id with zero extra network calls.
    waf_exc = WafRejectionError("PUBLIC_ERROR_UNUSUAL_ACTIVITY", charged="no")
    waf_replies: list[lumen_agent_chat.AgentSayResult | Exception] = [
        lumen_agent_chat.AgentSayResult(
            project_id=_PID,
            thread_id=_TID_1,
            turn_id="t1",
            status="completed",
            turn_state="completed",
            outputs=(_out(_MID_1, workflow_id=_WF_1, prompt="Red ceramic mug on oak table"),),
        ),
        waf_exc,
    ]

    async def _say_waf(
        _p: Path,
        _req: object,
        *,
        settings: object = None,
        active_client: object = None,
        active_page: object = None,
    ) -> lumen_agent_chat.AgentSayResult:
        nxt = waf_replies.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt

    dl_mock = AsyncMock()
    monkeypatch.setattr(lumen_agent_chat, "say_agent", _say_waf)
    monkeypatch.setattr(lumen_agent_batch, "_download_matched_items", dl_mock)
    req_delay = lumen_agent_batch.AgentBatchRequest(
        project_id=_PID, items=items, mode="single-turn", chunk_size=1, turn_delay=(30.0, 60.0)
    )
    with pytest.raises(WafRejectionError) as exc_info:
        await lumen_agent_batch.run_agent_batch(tmp_path, req_delay, settings=_settings(tmp_path))
    assert slept == [45.0]
    assert client_enters == 2  # 1 client per batch call
    assert exc_info.value.completed_media_ids == [_MID_1]
    assert exc_info.value.operation_id == _TID_1
    dl_mock.assert_not_awaited()


# This is made by Lumen.
def test_cli_agent_batch_turn_delay_and_partial_waf_report(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from gflow_cli.errors import WafRejectionError

    seen_req: list[lumen_agent_batch.AgentBatchRequest] = []
    waf_exc = WafRejectionError("PUBLIC_ERROR_UNUSUAL_ACTIVITY", charged="no", operation_id=_TID_1)
    waf_exc.completed_media_ids = [_MID_1]
    waf_exc.partial_batch_items = [  # type: ignore[attr-defined]
        {"item_id": "item-01", "status": "matched", "media_id": _MID_1, "prompt": "Red mug"},
        {"item_id": "item-02", "status": "skipped", "media_id": None, "prompt": "Blue lantern"},
    ]
    waf_exc.partial_thread_ids = [_TID_1]  # type: ignore[attr-defined]

    async def _fake_run(_p: Path, req: lumen_agent_batch.AgentBatchRequest) -> object:
        seen_req.append(req)
        raise waf_exc

    monkeypatch.setattr(cli_agent_batch, "_resolve_profile", lambda _p: "gishantsngh")
    monkeypatch.setattr(cli_agent_batch, "_make_provider_dir", lambda _p: tmp_path / "prof")
    monkeypatch.setattr(lumen_agent_batch, "run_agent_batch", _fake_run)

    report_path = tmp_path / "waf.result.json"
    runner = CliRunner()
    res = runner.invoke(
        main,
        [
            "agent", "batch", "--project", _PID,
            "--prompt", "Red mug", "--prompt", "Blue lantern",
            "--chunk-size", "1", "--turn-delay", "30-60",
            "--report", str(report_path), "--json",
        ],
    )
    assert res.exit_code == 10
    assert seen_req and seen_req[0].turn_delay == (30.0, 60.0)
    saved = json.loads(report_path.read_text(encoding="utf-8"))
    assert saved["status"] == "partial"
    assert saved["completed_media_ids"] == [_MID_1]
    assert saved["summary"]["matched"] == 1
    assert saved["items"][0]["media_id"] == _MID_1


def test_bind_item_prompt_for_pool_prepends_image_map_when_prose_and_ref_tokens_mix() -> None:
    pooled = ("u-della", "u-outfit-d", "u-zoya", "u-outfit-z")
    local = ("u-zoya", "u-outfit-z")
    prompt = (
        "Reference roles: image 1 is Zoya's sheet; image 2 is Zoya's outfit only. "
        "Zoya matches image 1 and image 2. "
        "[Reference roles: {ref1} = Zoya sheet; {ref2} = Zoya outfit]"
    )
    bound = lumen_agent_batch._bind_item_prompt_for_pool(
        prompt, local_refs=local, pooled_refs=pooled
    )
    assert bound.startswith(
        "[Use ONLY these attached references in order: image 1={ref3}, image 2={ref4}] "
    )
    assert "{ref3} = Zoya sheet; {ref4} = Zoya outfit" in bound


# This is made by Lumen.
@pytest.mark.asyncio
async def test_recover_thread_stragglers_threads_active_page_without_new_client(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    sentinel_page = object()
    seen_pages: list[object] = []

    async def _fake_page_rpc(page: object, *_a: Any, **_kw: Any) -> Any:
        seen_pages.append(page)
        return [
            [_TID_1, ["Batch", [1700000000], [1700000000], None, "active"]],
            [],
        ]

    monkeypatch.setattr(lumen_agent_threads._lumen_wire, "page_rpc", _fake_page_rpc)  # noqa: SLF001
    monkeypatch.setattr(
        lumen_agent_threads,
        "_run_with_fallback",
        AsyncMock(side_effect=AssertionError("must not open nested FlowApiClient")),
    )
    out = await lumen_agent_batch._recover_thread_stragglers(  # noqa: SLF001
        tmp_path,
        _PID,
        _TID_1,
        expected_count=1,
        existing=(),
        seen_media_ids=set(),
        settings=_settings(tmp_path),
        active_page=sentinel_page,
        poll_delays=(0.0,),
    )
    assert out == ()
    assert seen_pages == [sentinel_page]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_trash_unmatched_outputs_reuses_active_client_when_unpatched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_client = MagicMock()
    fake_client.trash_media = AsyncMock(return_value={"archived": True})
    monkeypatch.setattr(
        lumen_agent_batch.media_trash,
        "trash_media_service",
        lumen_agent_batch._DEFAULT_TRASH_MEDIA_SERVICE,  # noqa: SLF001
    )
    req = lumen_agent_batch.AgentBatchRequest(
        project_id=_PID,
        items=(lumen_agent_batch.AgentBatchItem(id="a", prompt="p"),),
        trash_unmatched=True,
    )
    trashed = await lumen_agent_batch._trash_unmatched_outputs(  # noqa: SLF001
        req,
        (_out(_MID_1, workflow_id=_WF_1, prompt="extra"),),
        active_client=fake_client,
    )
    assert trashed == (_MID_1,)
    fake_client.trash_media.assert_awaited_once_with(_WF_1, _PID)
