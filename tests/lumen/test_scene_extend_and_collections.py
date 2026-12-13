"""Tier 1 unit & wire tests for scene-in-collection CRUD, scene copy, and in-scene video extend.

# This is made by Lumen.

0 credits, 0 live network calls.
"""

# This is made by Lumen.
from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest
from click.testing import CliRunner

from gflow_cli import cli_scene_lumen, cli_video
from gflow_cli.api.transports import (
    _lumen_scene_wire as sw,
)
from gflow_cli.api.transports import (
    _lumen_video_wire as vw,
)
from gflow_cli.api.transports import (
    lumen_collections,
    lumen_scene_extend,
    lumen_scenes,
    lumen_video_studio,
)
from gflow_cli.cli import main as cli
from gflow_cli.errors import ConfigurationError

if TYPE_CHECKING:
    from pathlib import Path

PID = "11111111-1111-4111-8111-111111111111"
CID = "22222222-2222-4222-8222-222222222222"
SID = "33333333-3333-4333-8333-333333333333"
SID2 = "44444444-4444-4444-8444-444444444444"
WF1 = "55555555-5555-4555-8555-555555555555"
MID1 = "66666666-6666-4666-8666-666666666666"
WF2 = "77777777-7777-4777-8777-777777777777"
MID2 = "88888888-8888-4888-8888-888888888888"


def _sample_zzl0ze(*, scene_in_col: bool = True) -> list[Any]:
    col_row = [
        CID,
        None,
        ["Week 49 Scenes", None, False, [1764000000, 0], False, [1764000100, 0]],
        PID,
    ]
    wf_row = [WF1, CID, None, ["Clip 1", [1764000000, 0], False, False, MID1], PID]
    media_row = [
        MID1,
        PID,
        WF1,
        None,
        None,
        [None, "Clip 1"],
        None,
        [[[720, 1280, [4, 0]]], None],
    ]
    scene_row = [
        SID,
        "Intro Scene",
        None,
        [1764000000, 0],
        [1764000200, 0],
        1,
        CID if scene_in_col else None,
        [False, False],
    ]
    sw_row = [
        [WF1, None, None, ["Clip 1", None, False, False, MID1], PID],
        SID,
        [0, [4, 0], [0, 0], [4, 0]],
    ]
    return [[col_row], [wf_row], [media_row], [], [scene_row], [], [sw_row], None]


def _sample_remote_scene(*, clips: tuple[sw.RemoteSceneClip, ...] = ()) -> sw.RemoteScene:
    return sw.RemoteScene(
        scene_id=SID,
        project_id=PID,
        title="Intro Scene",
        aspect_ratio="9:16",
        aspect_code=1,
        parent_collection_id=CID,
        clips=clips,
    )


def _sample_clip(pos: int = 0, wf: str = WF1, mid: str = MID1) -> sw.RemoteSceneClip:
    return sw.RemoteSceneClip(
        workflow_id=wf,
        scene_id=SID,
        media_id=mid,
        title=f"Clip {pos}",
        position=pos,
        start_time=0.0,
        end_time=4.0,
        total_duration=4.0,
        project_id=PID,
    )


def _sample_extend_usages() -> tuple[vw.VideoCatalogUsage, ...]:
    return (
        vw.VideoCatalogUsage(
            family_id="macaron_cookie",
            family_name="Omni 1.2 Flash",
            key="macaron_cookie_extend_3s_360p",
            tier_costs={3: 3},
            requirement_sets=(frozenset({1, 6, 14, 18, 19}),),
            max_refs=3,
            aspects=(2, 1),
            duration_s=3,
            resolutions=(4,),
            is_extend_in_place=True,
            is_variable_duration=False,
            duration_pricing={},
        ),
        vw.VideoCatalogUsage(
            family_id="macaron_cookie",
            family_name="Omni 1.2 Flash",
            key="macaron_cookie_extend_4s",
            tier_costs={3: 12},
            requirement_sets=(frozenset({1, 6, 14, 18, 19}),),
            max_refs=3,
            aspects=(2, 1),
            duration_s=4,
            resolutions=(1,),
            is_extend_in_place=True,
            is_variable_duration=False,
            duration_pricing={},
        ),
    )


# ---------------------------------------------------------------------------
# Wire & Collection Scene Membership Tests
# ---------------------------------------------------------------------------


def test_parse_project_collections_includes_scenes() -> None:
    cols = lumen_collections.parse_project_collections(PID, _sample_zzl0ze(scene_in_col=True))
    assert len(cols) == 1
    assert cols[0].collection_id == CID
    assert cols[0].workflow_ids == (WF1,)
    assert cols[0].scene_ids == (SID,)
    assert cols[0].item_count == 2
    assert cols[0].to_dict()["scene_ids"] == [SID]


def test_collect_direct_contents_includes_scenes_for_safe_ungroup() -> None:
    wfs, mids, children, entities, scenes = lumen_collections._collect_direct_contents(
        _sample_zzl0ze(scene_in_col=True), CID
    )
    assert wfs == [WF1]
    assert mids == [MID1]
    assert children == []
    assert entities == []
    assert scenes == [SID]
    payload = lumen_collections.build_move_items_payload(
        PID, None, workflow_ids=wfs, scene_ids=scenes
    )
    # m38dl KIb: slot 0=pid, slot 2=wf_ids, slot 5=[], slot 7=scene_ids (field 8)
    assert payload[0] == PID
    assert payload[1] is None
    assert payload[2] == [WF1]
    assert payload[5] == []
    assert payload[7] == [SID]


@pytest.mark.asyncio
async def test_resolve_mixed_item_ids_separates_media_and_scenes() -> None:
    async def _never_called(*_a: Any, **_kw: Any) -> Any:
        raise AssertionError("as29s should not be called for IDs present in Zzl0ze")

    wfs, mids, sids = await lumen_collections._resolve_mixed_item_ids(
        _never_called, [MID1, SID], PID, _sample_zzl0ze(scene_in_col=False)
    )
    assert wfs == [WF1]
    assert mids == [MID1]
    assert sids == [SID]


# ---------------------------------------------------------------------------
# Wire Tests for In-Scene `fZytfe` Extend (`m38dl` TIb / mAb / UM contract)
# ---------------------------------------------------------------------------


def test_build_video_extend_payload_in_scene_encodes_ey_and_um() -> None:
    payload = vw.build_video_extend_payload(
        source_media_id=MID1,
        prompt="The camera glides forward.",
        wire_key="macaron_cookie_extend_3s_360p",
        aspect_slot=1,
        resolution_code=4,
        references=(),
        characters=(),
        project_id=PID,
        recaptcha_token="tok-123",
        batch_id="BATCH-1",
        request_id="REQ-1",
        placeholder_id="PH-1",
        workflow_id=WF1,
        scene_id=SID,
        scene_position=2,
    )
    payload_any: Any = payload
    item = payload_any[0][0]
    ey = item[5]
    assert ey == [SID, None, None, None, "REQ-1", "PH-1"]
    assert item[12] == [4]  # 360p gN=[4]
    batch_ctx = payload_any[2]
    assert batch_ctx == ["BATCH-1", 1, None, [SID, 2]]


def test_build_video_extend_payload_standalone_preserves_workflow_id() -> None:
    payload: Any = vw.build_video_extend_payload(
        source_media_id=MID1,
        prompt="Keep moving.",
        wire_key="macaron_cookie_extend_4s",
        aspect_slot=2,
        resolution_code=1,
        references=(),
        characters=(),
        project_id=PID,
        recaptcha_token="tok-123",
        batch_id="BATCH-2",
        request_id="REQ-2",
        workflow_id=WF1,
    )
    item = payload[0][0]
    assert item[5] == [None, WF1, None, None, "REQ-2"]
    assert payload[2] == ["BATCH-2", 1]


# ---------------------------------------------------------------------------
# In-Scene Target Resolution, Fallback Attach & In-Place Stitch Tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_resolve_scene_extend_target_last_and_explicit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scene = _sample_remote_scene(clips=(_sample_clip(0, WF1, MID1), _sample_clip(1, WF2, MID2)))

    async def _fake_show(*_a: Any, **_kw: Any) -> sw.RemoteScene:
        return scene

    monkeypatch.setattr(lumen_scenes, "show_remote_scene", _fake_show)

    t_last = await lumen_scene_extend.resolve_scene_extend_target(
        tmp_path, project_id=PID, scene_ref=SID, source="last", insert_at=None
    )
    assert t_last.effective_source == MID2
    assert t_last.insert_position == 2

    t_mid = await lumen_scene_extend.resolve_scene_extend_target(
        tmp_path, project_id=PID, scene_ref=SID, source=MID1, insert_at=None
    )
    assert t_mid.effective_source == MID1
    assert t_mid.insert_position == 1

    with pytest.raises(ConfigurationError, match="out of range"):
        await lumen_scene_extend.resolve_scene_extend_target(
            tmp_path, project_id=PID, scene_ref=SID, source=MID1, insert_at=5
        )


@pytest.mark.asyncio
async def test_ensure_segment_in_scene_skips_if_present_and_attaches_if_absent(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scene_with = _sample_remote_scene(
        clips=(_sample_clip(0, WF1, MID1), _sample_clip(1, WF2, MID2))
    )
    scene_without = _sample_remote_scene(clips=(_sample_clip(0, WF1, MID1),))
    edits: list[lumen_scenes.SceneEditRequest] = []

    async def _fake_edit(
        _pdir: Path, _ref: str, _pid: str, req: lumen_scenes.SceneEditRequest, **_kw: Any
    ) -> sw.RemoteScene:
        edits.append(req)
        return scene_with

    monkeypatch.setattr(lumen_scenes, "edit_remote_scene", _fake_edit)

    async def _show_present(*_a: Any, **_kw: Any) -> sw.RemoteScene:
        return scene_with

    monkeypatch.setattr(lumen_scenes, "show_remote_scene", _show_present)
    await lumen_scene_extend.ensure_segment_in_scene(
        tmp_path, project_id=PID, scene_id=SID, new_media_id=MID2, new_workflow_id=WF2, position=1
    )
    assert edits == []

    async def _show_absent(*_a: Any, **_kw: Any) -> sw.RemoteScene:
        return scene_without

    monkeypatch.setattr(lumen_scenes, "show_remote_scene", _show_absent)
    await lumen_scene_extend.ensure_segment_in_scene(
        tmp_path, project_id=PID, scene_id=SID, new_media_id=MID2, new_workflow_id=WF2, position=1
    )
    assert len(edits) == 1
    assert edits[0].add_clips == (MID2,)
    assert edits[0].insert_at == 1


def test_stitch_in_place_copies_final_without_reconcat(tmp_path: Path) -> None:
    seg1 = tmp_path / "seg01.mp4"
    seg2 = tmp_path / "seg02.mp4"
    seg1.write_bytes(b"clip-seg1")
    seg2.write_bytes(b"clip-full-grown-seg2")
    out = tmp_path / "final.mp4"
    items = (
        vw.ExtendSegmentItem(
            1, "p1", MID1, MID1, WF1, "macaron_cookie_extend_3s_360p", 3, str(seg1)
        ),
        vw.ExtendSegmentItem(
            2, "p2", MID1, MID2, WF1, "macaron_cookie_extend_3s_360p", 3, str(seg2)
        ),
    )
    res = lumen_scene_extend.stitch_or_copy_extend_segments(
        items, stitch=True, in_place=True, out_dir=tmp_path, output_file=out, stem="clip"
    )
    assert res == str(out)
    assert out.read_bytes() == b"clip-full-grown-seg2"


# ---------------------------------------------------------------------------
# CLI Tests: `scene copy`, `scene list/create/edit --collection`, `video extend --scene --dry-run`
# ---------------------------------------------------------------------------


def _setup_cli_profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    pdir = tmp_path / "profile"
    pdir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(cli_scene_lumen, "_resolve_profile", lambda _p=None: "test")
    monkeypatch.setattr(cli_scene_lumen, "_make_provider_dir", lambda _n: pdir)
    monkeypatch.setattr(cli_video, "_resolve_profile", lambda _p=None: "test")
    monkeypatch.setattr(cli_video, "_make_provider_dir", lambda _n: pdir)
    return pdir


def test_cli_scene_copy_and_collection_flags(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _setup_cli_profile(tmp_path, monkeypatch)
    copied_scene = sw.RemoteScene(
        scene_id=SID2,
        project_id=PID,
        title="Intro Copy",
        aspect_ratio="9:16",
        aspect_code=1,
        parent_collection_id=CID,
        clips=(_sample_clip(0, WF1, MID1),),
    )
    calls: list[dict[str, Any]] = []

    async def _fake_copy(_pdir: Path, scene_ref: str, project_id: str, **kw: Any) -> sw.RemoteScene:
        calls.append({"scene_ref": scene_ref, "project_id": project_id, **kw})
        return copied_scene

    monkeypatch.setattr(lumen_scenes, "copy_remote_scene", _fake_copy)
    runner = CliRunner()
    res = runner.invoke(
        cli,
        [
            "scene",
            "copy",
            SID,
            "--project",
            PID,
            "--title",
            "Intro Copy",
            "--collection",
            "Week 49 Scenes",
            "--profile",
            "test",
            "--json",
        ],
    )
    assert res.exit_code == 0, res.output
    data = json.loads(res.output)
    assert data["scene_id"] == SID2
    assert data["parent_collection_id"] == CID
    assert calls[0]["target_collection_ref"] == "Week 49 Scenes"
    assert calls[0]["new_title"] == "Intro Copy"


def test_cli_video_extend_in_scene_dry_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _setup_cli_profile(tmp_path, monkeypatch)
    scene = _sample_remote_scene(clips=(_sample_clip(0, WF1, MID1),))

    async def _fake_show(*_a: Any, **_kw: Any) -> sw.RemoteScene:
        return scene

    async def _fake_catalog(
        *_a: Any, **_kw: Any
    ) -> tuple[int, int, str, tuple[vw.VideoCatalogUsage, ...]]:
        return 3, 51, "macaron_cookie", _sample_extend_usages()

    async def _fake_resolve_vid(*_a: Any, **_kw: Any) -> vw.ResolvedRemoteVideo:
        return vw.ResolvedRemoteVideo(
            media_id=MID1,
            workflow_id=WF1,
            project_id=PID,
            display_name="Clip 0",
            duration_s=4.0,
            aspect="9:16",
        )

    monkeypatch.setattr(lumen_scenes, "show_remote_scene", _fake_show)
    monkeypatch.setattr(lumen_video_studio, "fetch_live_catalog_and_entitlements", _fake_catalog)
    monkeypatch.setattr(lumen_video_studio, "resolve_remote_video_target", _fake_resolve_vid)

    runner = CliRunner()
    res = runner.invoke(
        cli,
        [
            "video",
            "extend",
            "last",
            "Keep moving forward",
            "--scene",
            SID,
            "--project",
            PID,
            "--duration",
            "3",
            "--resolution",
            "360p",
            "--max-credits",
            "5",
            "--profile",
            "test",
            "--dry-run",
            "--json",
        ],
    )
    assert res.exit_code == 0, res.output
    data = json.loads(res.output)
    assert data["dry_run"] is True
    assert data["credits_spent"] == 0
    assert data["wire_key"] == "macaron_cookie_extend_3s_360p"
    assert data["total_credits"] == 3
    assert data["scene_id"] == SID
    assert data["scene_position"] == 1
    assert data["wire_preview"]["payload"][2][3] == [SID, 1]


# This is made by Lumen.
@pytest.mark.asyncio
async def test_ensure_segment_in_scene_replaces_superseded_cumulative_source(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scene_both = _sample_remote_scene(
        clips=(_sample_clip(0, WF1, MID1), _sample_clip(1, WF2, MID2))
    )
    scene_replaced = _sample_remote_scene(clips=(_sample_clip(0, WF2, MID2),))
    edits: list[lumen_scenes.SceneEditRequest] = []

    async def _show_both(*_a: Any, **_kw: Any) -> sw.RemoteScene:
        return scene_both

    async def _fake_edit(
        _pdir: Path, _ref: str, _pid: str, req: lumen_scenes.SceneEditRequest, **_kw: Any
    ) -> sw.RemoteScene:
        edits.append(req)
        return scene_replaced

    monkeypatch.setattr(lumen_scenes, "show_remote_scene", _show_both)
    monkeypatch.setattr(lumen_scenes, "edit_remote_scene", _fake_edit)

    updated = await lumen_scene_extend.ensure_segment_in_scene(
        tmp_path,
        project_id=PID,
        scene_id=SID,
        new_media_id=MID2,
        new_workflow_id=WF2,
        position=1,
        replace_source_workflow_id=WF1,
    )
    assert len(edits) == 1
    assert edits[0].rm_clips == ("0",)
    assert len(updated.clips) == 1
    assert updated.clips[0].workflow_id == WF2
    assert (
        lumen_scene_extend.next_scene_insert_position(
            updated, new_media_id=MID2, new_workflow_id=WF2, fallback=2
        )
        == 1
    )


# This is made by Lumen.
@pytest.mark.asyncio
async def test_in_scene_extend_inherits_scene_aspect_ratio_over_default(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scene = _sample_remote_scene(clips=(_sample_clip(0, WF1, MID1),))

    async def _fake_show(*_a: Any, **_kw: Any) -> sw.RemoteScene:
        return scene

    async def _fake_catalog(
        *_a: Any, **_kw: Any
    ) -> tuple[int, int, str, tuple[vw.VideoCatalogUsage, ...]]:
        return 3, 35, "macaron_cookie", _sample_extend_usages()

    async def _fake_resolve_vid(*_a: Any, **_kw: Any) -> vw.ResolvedRemoteVideo:
        # Simulate Veo clip row where width/height were absent and defaulted to 16:9.
        return vw.ResolvedRemoteVideo(
            media_id=MID1,
            workflow_id=WF1,
            project_id=PID,
            display_name="Portrait Clip",
            duration_s=4.0,
            aspect="16:9",
        )

    monkeypatch.setattr(lumen_scenes, "show_remote_scene", _fake_show)
    monkeypatch.setattr(lumen_video_studio, "fetch_live_catalog_and_entitlements", _fake_catalog)
    monkeypatch.setattr(lumen_video_studio, "resolve_remote_video_target", _fake_resolve_vid)

    plan = await lumen_video_studio.run_lumen_video_extend_chain(
        lumen_video_studio.LumenVideoExtendChainRequest(
            source="last",
            prompts=("Continue portrait shot",),
            segments=1,
            scene_id=SID,
            duration=3,
            resolution="360p",
            dry_run=True,
        ),
        profile_dir=tmp_path,
        project_id=PID,
    )
    assert isinstance(plan, vw.VideoDryRunPlan)
    assert plan.quote.aspect == "9:16"
    assert plan.quote.aspect_slot == 1


# This is made by Lumen.
def test_validate_extend_cumulative_duration_enforces_40s_cap() -> None:
    lumen_scene_extend.validate_extend_cumulative_duration(
        source_duration_s=30.0, segment_duration_s=10, segment_count=1, is_in_place=True
    )
    lumen_scene_extend.validate_extend_cumulative_duration(
        source_duration_s=10.0, segment_duration_s=10, segment_count=3, is_in_place=True
    )
    with pytest.raises(ConfigurationError, match="caps at 40s cumulative"):
        lumen_scene_extend.validate_extend_cumulative_duration(
            source_duration_s=40.0, segment_duration_s=10, segment_count=1, is_in_place=True
        )
    with pytest.raises(ConfigurationError, match="caps at 40s cumulative"):
        lumen_scene_extend.validate_extend_cumulative_duration(
            source_duration_s=10.0, segment_duration_s=10, segment_count=4, is_in_place=True
        )
    # Explicit override and non-in-place models remain allowed.
    lumen_scene_extend.validate_extend_cumulative_duration(
        source_duration_s=40.0,
        segment_duration_s=10,
        segment_count=1,
        is_in_place=True,
        allow_over_cap=True,
    )
    lumen_scene_extend.validate_extend_cumulative_duration(
        source_duration_s=40.0, segment_duration_s=10, segment_count=1, is_in_place=False
    )


# This is made by Lumen.
@pytest.mark.asyncio
async def test_ensure_segment_in_scene_preserves_source_when_duration_capped(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scene_both = _sample_remote_scene(
        clips=(_sample_clip(0, WF1, MID1), _sample_clip(1, WF2, MID2))
    )
    edits: list[lumen_scenes.SceneEditRequest] = []

    async def _show_both(*_a: Any, **_kw: Any) -> sw.RemoteScene:
        return scene_both

    async def _fake_edit(
        _pdir: Path, _ref: str, _pid: str, req: lumen_scenes.SceneEditRequest, **_kw: Any
    ) -> sw.RemoteScene:
        edits.append(req)
        return scene_both

    monkeypatch.setattr(lumen_scenes, "show_remote_scene", _show_both)
    monkeypatch.setattr(lumen_scenes, "edit_remote_scene", _fake_edit)

    updated = await lumen_scene_extend.ensure_segment_in_scene(
        tmp_path,
        project_id=PID,
        scene_id=SID,
        new_media_id=MID2,
        new_workflow_id=WF2,
        position=1,
        replace_source_workflow_id=WF1,
        previous_duration_s=40.04,
        new_duration_s=41.02,
    )
    assert edits == []
    assert len(updated.clips) == 2


# This is made by Lumen.
@pytest.mark.asyncio
async def test_in_scene_extend_rejects_over_40s_before_billing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from dataclasses import replace

    long_clip = replace(_sample_clip(0, WF1, MID1), end_time=40.0, total_duration=40.0)
    scene = _sample_remote_scene(clips=(long_clip,))

    async def _fake_show(*_a: Any, **_kw: Any) -> sw.RemoteScene:
        return scene

    async def _fake_catalog(
        *_a: Any, **_kw: Any
    ) -> tuple[int, int, str, tuple[vw.VideoCatalogUsage, ...]]:
        return 3, 35, "macaron_cookie", _sample_extend_usages()

    async def _fake_resolve_vid(*_a: Any, **_kw: Any) -> vw.ResolvedRemoteVideo:
        return vw.ResolvedRemoteVideo(
            media_id=MID1,
            workflow_id=WF1,
            project_id=PID,
            display_name="40s Clip",
            duration_s=40.0,
            aspect="9:16",
        )

    monkeypatch.setattr(lumen_scenes, "show_remote_scene", _fake_show)
    monkeypatch.setattr(lumen_video_studio, "fetch_live_catalog_and_entitlements", _fake_catalog)
    monkeypatch.setattr(lumen_video_studio, "resolve_remote_video_target", _fake_resolve_vid)

    with pytest.raises(ConfigurationError, match="caps at 40s cumulative"):
        await lumen_video_studio.run_lumen_video_extend_chain(
            lumen_video_studio.LumenVideoExtendChainRequest(
                source="last",
                prompts=("Would cross 40s",),
                segments=1,
                scene_id=SID,
                duration=3,
                resolution="360p",
                dry_run=True,
            ),
            profile_dir=tmp_path,
            project_id=PID,
        )


# This is made by Lumen.
def test_validate_extend_ingredient_slots_enforces_5_slot_cap() -> None:
    lumen_scene_extend.validate_extend_ingredient_slots(ref_count=1, character_count=2)
    lumen_scene_extend.validate_extend_ingredient_slots(ref_count=3, character_count=1)
    with pytest.raises(ConfigurationError, match="5 combined ingredient slots"):
        lumen_scene_extend.validate_extend_ingredient_slots(ref_count=1, character_count=3)
    with pytest.raises(ConfigurationError, match="5 combined ingredient slots"):
        lumen_scene_extend.validate_extend_ingredient_slots(ref_count=2, character_count=2)


# This is made by Lumen.
def test_build_video_prompt_document_interleaves_inline_at_ref_and_character_chips() -> None:
    ref1 = vw.ResolvedMediaRef(media_id=MID1, display_name="Living Room Trio")
    ref2 = vw.ResolvedMediaRef(media_id=MID2, display_name="Sofa Two Shot")
    della = vw.ResolvedCharacterRef(entity_id=WF1, display_name="Della Rook")
    doc = vw.build_video_prompt_document(
        "Shot 1 matching @ref1: @Della Rook smiles. Hard cut to @ref2.",
        media_refs=(ref1, ref2),
        characters=(della,),
    )
    parts = doc[2][0]
    assert parts == [
        ["Shot 1 matching "],
        [None, [[MID1, "Living Room Trio"]]],
        [": "],
        [None, [None, None, [WF1, "Della Rook"]]],
        [" smiles. Hard cut to "],
        [None, [[MID2, "Sofa Two Shot"]]],
        ["."],
    ]


# This is made by Lumen.
def test_extract_at_mentions_and_chips_handle_multiword_names_and_coded_refs() -> None:
    prompt = (
        "Characters: @Jo Park and @Della Rook. Match @ref1. "
        "0.0-4.0s @Jo speaks from @26W51_001_02_ST; @Della Rook closes."
    )
    assert vw.extract_at_mentions(prompt) == (
        "Jo Park",
        "Della Rook",
        "ref1",
        "Jo",
        "26W51_001_02_ST",
    )
    ref1 = vw.ResolvedMediaRef(media_id=MID1, display_name="26W51_001_02_ST.jpg")
    jo = vw.ResolvedCharacterRef(entity_id=WF1, display_name="Jo Park")
    della = vw.ResolvedCharacterRef(entity_id=WF2, display_name="Della Rook")
    doc = vw.build_video_prompt_document(prompt, media_refs=(ref1,), characters=(jo, della))
    assert isinstance(doc[2], list)
    parts = doc[2][0]
    jo_chip = [None, [None, None, [WF1, "Jo Park"]]]
    della_chip = [None, [None, None, [WF2, "Della Rook"]]]
    ref_chip = [None, [[MID1, "26W51_001_02_ST.jpg"]]]
    assert parts.count(jo_chip) == 2
    assert parts.count(della_chip) == 2
    assert parts.count(ref_chip) == 2
