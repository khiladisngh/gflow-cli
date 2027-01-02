"""Tier 1 unit & wire contract tests for Epic 3 Slice 3.1 (Image Gaps & In-Editor Editing).

# This is made by Lumen.
"""

# This is made by Lumen.
from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qs

import pytest
from click.testing import CliRunner

from gflow_cli.api.dto import GeneratedImage, ProjectInfo
from gflow_cli.api.image import (
    AgentInstruction,
    Aspect,
    GenerateImageRequest,
    ImageRef,
    Model,
    ThinkingLevel,
)
from gflow_cli.api.transports import lumen_image_edit as mod
from gflow_cli.cli import main
from gflow_cli.errors import BatchPartialError, ConfigurationError, FlowApiError, WireFormatError
from gflow_cli.image_batch import BatchOutcome, BatchPromptItem

_PID = "11111111-1111-4111-8111-111111111111"
_MEDIA_A = "22222222-2222-4222-8222-222222222222"
_MEDIA_B = "33333333-3333-4333-8333-333333333333"
_WF_A = "44444444-4444-4444-8444-444444444444"
_WF_B = "55555555-5555-4555-8555-555555555555"
_ENT_A = "66666666-6666-4666-8666-666666666666"
_ENT_B = "77777777-7777-4777-8777-777777777777"
_SIGNED_URL = "https://lh3.googleusercontent.com/secret-signed-token=s1024"


# This is made by Lumen.
def _make_png(
    w: int = 32, h: int = 32, rgba: tuple[int, int, int, int] = (200, 50, 40, 255)
) -> bytes:
    from PIL import Image

    img = Image.new("RGBA", (w, h), rgba)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


# This is made by Lumen.
def _decode_rpc_body(body: str) -> tuple[str, Any, str]:
    qs = parse_qs(body)
    outer = json.loads(qs["f.req"][0])
    rpcid = outer[0][0][0]
    payload = json.loads(outer[0][0][1])
    at_token = qs["at"][0]
    return rpcid, payload, at_token


# ---------------------------------------------------------------------------
# Per-call -i instruction composition (never mutates persistent brief)
# ---------------------------------------------------------------------------


# This is made by Lumen.
class TestPerCallInstructions:
    def test_empty_or_blank_instructions_leave_prompt_unchanged(self) -> None:
        assert mod.compose_prompt_with_instructions("a fox", ()) == "a fox"
        assert mod.compose_prompt_with_instructions("a fox", ("   ", "")) == "a fox"

    def test_single_instruction_prefixes_cleanly(self) -> None:
        out = mod.compose_prompt_with_instructions("a fox", ("use warm lighting",))
        assert out == "Instruction: use warm lighting\n\na fox"

    def test_multiple_instructions_format_as_bullet_list(self) -> None:
        out = mod.compose_prompt_with_instructions(
            "a fox", ("use warm lighting", "  ", "flat vector style")
        )
        assert out == "Instructions:\n- use warm lighting\n- flat vector style\n\na fox"


# ---------------------------------------------------------------------------
# Crop geometry & sAVZzc payload / parser
# ---------------------------------------------------------------------------


# This is made by Lumen.
class TestCropWireAndGeometry:
    def test_crop_box_validation_rejects_inverted_bounds(self) -> None:
        with pytest.raises(ValueError, match="vertical"):
            mod.CropBox(top=0.8, left=0.0, bottom=0.2, right=1.0)
        with pytest.raises(ValueError, match="horizontal"):
            mod.CropBox(top=0.0, left=0.7, bottom=1.0, right=0.5)

    def test_parse_crop_rect_normalized_and_pixels(self) -> None:
        norm = mod.parse_crop_rect("0.1,0.2,0.5,0.6", width=None, height=None)
        assert norm.to_wire() == [0.2, 0.1, 0.8, 0.6]

        px = mod.parse_crop_rect("100,200,400,300", width=1000, height=1000)
        assert px.to_wire() == [0.2, 0.1, 0.5, 0.5]

    @pytest.mark.parametrize(
        "bad",
        ["0.1,0.2,0.3", "a,b,c,d", "-0.1,0,0.5,0.5", "0.5,0.5,0.8,0.8", "0,0,0,0.5"],
    )
    def test_parse_crop_rect_rejects_invalid_specs(self, bad: str) -> None:
        with pytest.raises(ConfigurationError):
            mod.parse_crop_rect(bad, width=100, height=100)

    def test_parse_crop_rect_pixels_without_dimensions_fails(self) -> None:
        with pytest.raises(ConfigurationError, match="dimensions"):
            mod.parse_crop_rect("10,10,50,50", width=None, height=None)

    def test_crop_box_for_aspect_landscape_and_portrait(self) -> None:
        wide = mod.crop_box_for_aspect(1000, 1000, "16:9")
        assert wide.left == 0.0 and wide.right == 1.0
        assert pytest.approx(wide.bottom - wide.top, rel=1e-4) == 9 / 16

        tall = mod.crop_box_for_aspect(1920, 1080, "1:1")
        assert tall.top == 0.0 and tall.bottom == 1.0
        assert pytest.approx(tall.right - tall.left, rel=1e-4) == 1080 / 1920

        same = mod.crop_box_for_aspect(1024, 1024, "1:1")
        assert same.to_wire() == [0, 0, 1, 1]

    def test_crop_box_for_aspect_rejects_bad_ratio(self) -> None:
        with pytest.raises(ConfigurationError, match="crop-aspect"):
            mod.crop_box_for_aspect(1000, 1000, "wide")

    def test_build_crop_payload_and_parse_response_redacts_signed_url(self) -> None:
        box = mod.CropBox(top=0.1, left=0.1, bottom=0.9, right=0.9)
        payload = mod.build_crop_payload(_MEDIA_A, box, request_id="req-1")
        assert payload == [1, _MEDIA_A, None, [0.1, 0.1, 0.9, 0.9], None, None, "req-1"]

        wire_reply = [
            [
                _MEDIA_B,
                _PID,
                _WF_A,
                None,
                None,
                [[1700000000]],
                [[None] * 13 + [_SIGNED_URL] + [None] * 4 + ["image/png"], None, [819, 819]],
            ],
            [_WF_A],
        ]
        parsed = mod.parse_crop_response(wire_reply, fallback_project_id=_PID)
        assert parsed.media_id == _MEDIA_B
        assert parsed.workflow_id == _WF_A
        assert (parsed.width, parsed.height) == (819, 819)
        assert parsed.mime_type == "image/png"
        assert parsed._download_url == _SIGNED_URL  # noqa: SLF001
        dumped = json.dumps(parsed.to_dict())
        assert _SIGNED_URL not in dumped
        assert "googleusercontent" not in dumped

    def test_parse_crop_response_rejects_malformed(self) -> None:
        with pytest.raises(WireFormatError):
            mod.parse_crop_response([], fallback_project_id=_PID)
        with pytest.raises(WireFormatError):
            mod.parse_crop_response([["only-one"]], fallback_project_id=_PID)


# ---------------------------------------------------------------------------
# Studio ogiZ0b & hidden maseQ wire builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
class TestStudioWireBuilders:
    def test_build_ogiz0b_combines_multiple_refs_and_characters(self) -> None:
        body = mod.build_ogiz0b_studio_body(
            prompt="standing together",
            model="BELUGA",
            project_id=_PID,
            recaptcha_token="tok-123",
            at_token="at-456",
            batch_id="BATCH-1",
            entry_seeds=(101,),
            aspect=Aspect.SQUARE,
            references=((_MEDIA_A, "Cube"), (_MEDIA_B, "Sphere")),
            characters=((_ENT_A, "Penny"), (_ENT_B, "Della")),
            thinking_level=ThinkingLevel.HIGH,
        )
        rpcid, inner, at = _decode_rpc_body(body)
        assert rpcid == "ogiZ0b"
        assert at == "at-456"
        entry = inner[1][0]
        assert entry[2] == [
            [_MEDIA_A, None, None, None, 1],
            [_MEDIA_B, None, None, None, 1],
        ]
        assert entry[3] == 101
        assert entry[4] == 1  # SQUARE
        assert entry[5] == "BELUGA"
        assert entry[8] == [
            [
                [None, [[_MEDIA_A, "Cube"]]],
                [None, [[_MEDIA_B, "Sphere"]]],
                [None, [None, None, [_ENT_A, "Penny"]]],
                [None, [None, None, [_ENT_B, "Della"]]],
                [" standing together"],
            ]
        ]
        assert entry[10] == [[_ENT_A], [_ENT_B]]
        assert entry[14] == 4  # HIGH

    def test_build_ogiz0b_in_editor_edit_sets_base_type2_workflow_and_aspect_zero(self) -> None:
        body = mod.build_ogiz0b_studio_body(
            prompt="make the cube blue",
            model="BELUGA",
            project_id=_PID,
            recaptcha_token="tok-123",
            at_token="at-456",
            batch_id="BATCH-2",
            entry_seeds=(202, 303),
            aspect=None,
            base_media_id=_MEDIA_A,
            workflow_id=_WF_A,
            references=((_MEDIA_B, "Palette"),),
            entry_request_ids=("req-a", "req-b"),
        )
        rpcid, inner, _ = _decode_rpc_body(body)
        assert rpcid == "ogiZ0b"
        assert inner[3][7] == _WF_A
        assert len(inner[1]) == 2
        first = inner[1][0]
        assert first[2] == [
            [_MEDIA_A, None, None, None, 2],
            [_MEDIA_B, None, None, None, 1],
        ]
        assert first[4] == 0  # preserve original aspect
        assert first[7][7] == _WF_A
        assert first[13] == "req-a"
        assert inner[1][1][13] == "req-b"

    def test_build_hidden_maseq_body_sets_is_hidden_and_workflow(self) -> None:
        png = _make_png(8, 8)
        body = mod.build_hidden_maseq_body(
            project_id=_PID,
            recaptcha_token="tok-up",
            at_token="at-up",
            image_bytes=png,
            mime="image/png",
            display_name="masked.png",
            request_ids=("ID-1", "ID-2"),
            workflow_id=_WF_A,
            is_hidden=True,
        )
        rpcid, frame, _ = _decode_rpc_body(body)
        assert rpcid == "maseQ"
        assert frame[0][5] == _PID
        assert frame[0][7] == _WF_A
        assert frame[2] == "image/png"
        assert frame[3] is True
        assert frame[7] is True
        assert frame[8] == "masked.png"
        assert frame[10:12] == ["ID-1", "ID-2"]


# ---------------------------------------------------------------------------
# Mask / Annotation compositing & edit prompt synthesis
# ---------------------------------------------------------------------------


# This is made by Lumen.
class TestCompositingAndEditPrompt:
    def test_composite_mask_grayscale_and_rgba(self) -> None:
        from PIL import Image

        base = _make_png(40, 40, (20, 120, 200, 255))
        # White square mask on black background
        m = Image.new("L", (20, 20), 0)
        for x in range(5, 15):
            for y in range(5, 15):
                m.putpixel((x, y), 255)
        mbuf = io.BytesIO()
        m.save(mbuf, format="PNG")

        out_bytes, w, h = mod.composite_mask_overlay(base, mbuf.getvalue())
        assert (w, h) == (40, 40)
        assert out_bytes[:8] == b"\x89PNG\r\n\x1a\n"

        # RGBA mask with transparent background + opaque center
        ma = Image.new("RGBA", (40, 40), (0, 0, 0, 0))
        for x in range(10, 30):
            for y in range(10, 30):
                ma.putpixel((x, y), (255, 255, 255, 255))
        mabuf = io.BytesIO()
        ma.save(mabuf, format="PNG")
        out_rgba, w2, h2 = mod.composite_mask_overlay(base, mabuf.getvalue())
        assert (w2, h2) == (40, 40)
        assert out_rgba[:8] == b"\x89PNG\r\n\x1a\n"

    def test_composite_mask_rejects_empty_mask(self) -> None:
        base = _make_png(20, 20)
        empty_mask = _make_png(20, 20, (0, 0, 0, 255))
        with pytest.raises(ConfigurationError, match="no active"):
            mod.composite_mask_overlay(base, empty_mask)

    def test_composite_annotation_overlay_resizes_and_outputs_png(self) -> None:
        base = _make_png(48, 32, (240, 240, 240, 255))
        overlay = _make_png(24, 16, (255, 0, 0, 128))
        out, w, h = mod.composite_annotation_overlay(base, overlay)
        assert (w, h) == (48, 32)
        assert out[:8] == b"\x89PNG\r\n\x1a\n"

    def test_build_edit_prompt_variants(self) -> None:
        p1 = mod.build_edit_prompt(None, erase=True, has_mask=True, has_annotate=False)
        assert "erase" in p1.lower() and "masked" in p1.lower()

        p2 = mod.build_edit_prompt(
            "coffee mug",
            erase=True,
            has_mask=False,
            has_annotate=False,
            instructions=("keep table",),
        )
        assert "Instruction: keep table" in p2
        assert "coffee mug" in p2

        p3 = mod.build_edit_prompt("add neon sign", erase=False, has_mask=True, has_annotate=False)
        assert "masked region" in p3 and "add neon sign" in p3

        p4 = mod.build_edit_prompt("follow arrows", erase=False, has_mask=False, has_annotate=True)
        assert "drawn annotations" in p4 and "follow arrows" in p4


# ---------------------------------------------------------------------------
# Live remote resolution (uncatalogued media/workflow UUIDs & characters)
# ---------------------------------------------------------------------------


# This is made by Lumen.
class TestRemoteResolvers:
    async def test_resolve_remote_image_by_media_and_workflow_uuid(self) -> None:
        zzl0ze = [
            [],
            [[_WF_A, None, None, ["Hero Shot", [1700000000], False, False, _MEDIA_A], _PID]],
            [
                [
                    _MEDIA_A,
                    _PID,
                    _WF_A,
                    None,
                    None,
                    [[1700000000], "Hero Shot"],
                    [[None] * 13 + [_SIGNED_URL], None, [1024, 1024]],
                ]
            ],
        ]
        as29s_ok = [
            _MEDIA_A,
            _PID,
            _WF_A,
            None,
            None,
            [[1700000000]],
            [[None] * 13 + [_SIGNED_URL], None, [1024, 1024]],
        ]

        async def _call_media(rpcid: str, payload: list[Any], _src: str, _lbl: str | None) -> Any:
            if rpcid == "as29s":
                return as29s_ok
            return zzl0ze

        res_m = await mod._resolve_image_via_rpc(_call_media, _PID, _MEDIA_A)  # noqa: SLF001
        assert res_m.media_id == _MEDIA_A
        assert res_m.workflow_id == _WF_A
        assert res_m.display_name == "Hero Shot"
        assert (res_m.width, res_m.height) == (1024, 1024)

        async def _call_wf(rpcid: str, payload: list[Any], _src: str, _lbl: str | None) -> Any:
            if rpcid == "as29s":
                raise FlowApiError("not found", status=404, code=5, route="batchexecute:as29s")
            return zzl0ze

        res_wf = await mod._resolve_image_via_rpc(_call_wf, _PID, _WF_A)  # noqa: SLF001
        assert res_wf.media_id == _MEDIA_A
        assert res_wf.workflow_id == _WF_A

    async def test_resolve_remote_image_rejects_foreign_project(self) -> None:
        other_pid = "99999999-9999-4999-8999-999999999999"
        as29s_foreign = [
            _MEDIA_A,
            other_pid,
            _WF_A,
            None,
            None,
            [[1700000000]],
            [[None] * 13 + [_SIGNED_URL], None, [512, 512]],
        ]

        async def _call(rpcid: str, _payload: list[Any], _src: str, _lbl: str | None) -> Any:
            return as29s_foreign if rpcid == "as29s" else [[], [], []]

        with pytest.raises(FlowApiError, match="does not belong"):
            await mod._resolve_image_via_rpc(_call, _PID, _MEDIA_A)  # noqa: SLF001

    async def test_resolve_remote_character_by_entity_id_and_name(self) -> None:
        char_row = [_PID, _ENT_A, None, [1, "Penny", [[[_WF_A]]]]]
        wdg3c_reply = [[[char_row]]]
        zzl0ze_reply = [[], [], [], [], [], [char_row]]

        async def _call(rpcid: str, _payload: list[Any], _src: str, _lbl: str | None) -> Any:
            return wdg3c_reply if rpcid == "wDg3C" else zzl0ze_reply

        eid, name = await mod._resolve_character_via_rpc(_call, _PID, _ENT_A)  # noqa: SLF001
        assert (eid, name) == (_ENT_A, "Penny")

        eid2, name2 = await mod._resolve_character_via_rpc(_call, _PID, "penny")  # noqa: SLF001
        assert (eid2, name2) == (_ENT_A, "Penny")

        with pytest.raises(FlowApiError, match="not found"):
            await mod._resolve_character_via_rpc(_call, _PID, "Ghost")  # noqa: SLF001

    async def test_active_client_helper_reuses_live_session_without_second_client(
        self, tmp_path: Path
    ) -> None:
        fake_page = MagicMock()
        fake_client = MagicMock()
        fake_client.transport = MagicMock(_page=fake_page)
        seen_headers: dict[str, str] = {}

        async def _direct(_hc: Any, headers: dict[str, str]) -> str:
            seen_headers.update(headers)
            return "ok-from-live-cookies"

        async def _page(_p: Any) -> str:
            raise AssertionError("page fallback should not run when direct succeeds")

        with (
            patch("gflow_cli.api.client.FlowApiClient") as client_cls,
            patch.object(
                mod,
                "_session_headers",
                AsyncMock(return_value={"cookie": "SID=abc", "user-agent": "Chrome/130"}),
            ),
        ):
            res = await mod._run_with_client_or_fallback(  # noqa: SLF001
                tmp_path,
                active_client=fake_client,
                settings=None,
                direct_fn=_direct,
                page_fn=_page,
                op_name="test_reuse",
            )
        assert res == "ok-from-live-cookies"
        assert seen_headers["cookie"] == "SID=abc"
        client_cls.assert_not_called()

    async def test_download_verified_output_passes_media_id_and_project_id_correctly(
        self, tmp_path: Path
    ) -> None:
        out_dir = tmp_path / "out"
        saved_path = out_dir / f"{_MEDIA_B}.jpg"
        dl_mock = AsyncMock(return_value=MagicMock(path=saved_path))
        with patch.object(mod.lumen_media, "download_remote_media", dl_mock):
            res = await mod._download_verified_output(  # noqa: SLF001
                profile_dir=tmp_path,
                project_id=_PID,
                media_id=_MEDIA_B,
                signed_url=None,
                out_dir=out_dir,
                out_file=None,
                index=1,
                total=1,
            )
        assert res == saved_path
        dl_mock.assert_awaited_once_with(
            tmp_path,
            media_id=_MEDIA_B,
            project_id=_PID,
            out=out_dir,
            settings=None,
        )


# ---------------------------------------------------------------------------
# End-to-end mocked execution: studio i2i, migrated batch, and edit_image
# ---------------------------------------------------------------------------


# This is made by Lumen.
class TestExecutionPaths:
    async def test_run_lumen_studio_images_mixed_refs_char_and_instructions(
        self, tmp_path: Path
    ) -> None:
        local_png = tmp_path / "local.png"
        local_png.write_bytes(_make_png(16, 16))
        fake_client = MagicMock()
        fake_client.upload_reference_in_place = AsyncMock(
            return_value=ImageRef(name=_MEDIA_B, display_name="local-1234.png", in_project=True)
        )
        fake_out = GeneratedImage(
            media_name="88888888-8888-4888-8888-888888888888",
            workflow_id=_WF_B,
            seed=42,
            prompt="p",
            model_name_type=None,
            aspect_ratio="IMAGE_ASPECT_RATIO_SQUARE",
            fife_url=_SIGNED_URL,
            dimensions=(1024, 1024),
        )
        req = GenerateImageRequest(
            prompt="a studio shot",
            model=Model.NARWHAL,
            aspect=Aspect.SQUARE,
            refs=(ImageRef(name=_MEDIA_A),),  # uncatalogued remote UUID
            ref_paths=(local_png,),
            reference_entities=(_ENT_A,),
            instructions=(AgentInstruction("soft rim light"),),
        )
        captured: dict[str, Any] = {}

        async def _fake_send(_client: Any, **kwargs: Any) -> list[GeneratedImage]:
            captured.update(kwargs)
            return [fake_out]

        with (
            patch.object(
                mod,
                "resolve_remote_image_target",
                AsyncMock(
                    return_value=mod.ResolvedRemoteImage(
                        media_id=_MEDIA_A, workflow_id=_WF_A, project_id=_PID, display_name="Remote"
                    )
                ),
            ),
            patch.object(
                mod, "resolve_remote_character", AsyncMock(return_value=(_ENT_A, "Penny"))
            ),
            patch.object(mod, "_send_studio_ogiz0b", side_effect=_fake_send),
        ):
            imgs, updated = await mod.run_lumen_studio_images(
                fake_client,
                profile_dir=tmp_path,
                project_id=_PID,
                req=req,
                count=1,
            )

        assert len(imgs) == 1
        assert captured["references"] == ((_MEDIA_A, "Remote"), (_MEDIA_B, "local-1234.png"))
        assert captured["characters"] == ((_ENT_A, "Penny"),)
        assert captured["prompt"] == "Instruction: soft rim light\n\na studio shot"
        assert updated.original_prompt == "a studio shot"
        assert updated.reference_entity_names == ("Penny",)

    async def test_run_migrated_manifest_batch_fail_fast_and_success(self, tmp_path: Path) -> None:
        fake_client = MagicMock()
        fake_client.create_project = AsyncMock(return_value=ProjectInfo(project_id=_PID, title="b"))
        fake_img = GeneratedImage(
            media_name=_MEDIA_A,
            workflow_id=_WF_A,
            seed=1,
            prompt="p0",
            model_name_type=None,
            aspect_ratio="IMAGE_ASPECT_RATIO_SQUARE",
            fife_url=_SIGNED_URL,
            dimensions=(512, 512),
        )
        rows = (
            BatchPromptItem(
                text="first prompt", aspect_ratio="1:1", model="nano2", count=1, index=0
            ),
            BatchPromptItem(
                text="second prompt", aspect_ratio="1:1", model="nano2", count=1, index=1
            ),
        )
        sent_prompts: list[str] = []

        async def _fake_send(_client: Any, **kwargs: Any) -> list[GeneratedImage]:
            sent_prompts.append(kwargs["prompt"])
            return [fake_img]

        async def _fake_dl(**kwargs: Any) -> list[BatchOutcome]:
            return [
                BatchOutcome(
                    index=item.index,
                    prompt=item,
                    status="ok",
                    images=[fake_img],
                    saved_paths=[tmp_path / f"img_{item.index}.png"],
                )
                for item in kwargs["prompts"][: len(kwargs["results"])]
            ]

        with (
            patch.object(mod, "_send_studio_ogiz0b", side_effect=_fake_send),
            patch("gflow_cli.image_batch._download_results", side_effect=_fake_dl),
        ):
            outcomes = await mod.run_migrated_manifest_batch(
                client=fake_client,
                profile_dir=tmp_path,
                prompts=rows,
                output_dir=tmp_path,
                continue_on_error=True,
                jitter_range=(0.0, 0.0),
                project_id=_PID,
                instructions=("pastel palette",),
            )
        assert len(outcomes) == 2
        assert all(p.startswith("Instruction: pastel palette") for p in sent_prompts)
        fake_client.create_project.assert_not_awaited()

        # Fail-fast on row 1 raises BatchPartialError carrying row 0 salvage
        async def _fail_second(_client: Any, **kwargs: Any) -> list[GeneratedImage]:
            if "second" in kwargs["prompt"]:
                raise FlowApiError("boom", status=500, route="ogiZ0b")
            return [fake_img]

        with (
            patch.object(mod, "_send_studio_ogiz0b", side_effect=_fail_second),
            patch("gflow_cli.image_batch._download_results", side_effect=_fake_dl),
            pytest.raises(BatchPartialError) as exc_info,
        ):
            await mod.run_migrated_manifest_batch(
                client=fake_client,
                profile_dir=tmp_path,
                prompts=rows,
                output_dir=tmp_path,
                continue_on_error=False,
                jitter_range=(0.0, 0.0),
                project_id=_PID,
            )
        assert len(exc_info.value.partial_results) == 1

    async def test_edit_image_remote_crop_only_runs_without_browser_and_hides_signed_url(
        self, tmp_path: Path
    ) -> None:
        out_file = tmp_path / "cropped.png"
        req = mod.ImageEditRequest(
            target=_MEDIA_A,
            project_id=_PID,
            crop_aspect="16:9",
            out_file=out_file,
        )
        with (
            patch("gflow_cli.api.client.FlowApiClient") as client_cls,
            patch.object(
                mod,
                "resolve_remote_image_target",
                AsyncMock(
                    return_value=mod.ResolvedRemoteImage(
                        media_id=_MEDIA_A,
                        workflow_id=_WF_A,
                        project_id=_PID,
                        display_name="Cube",
                        width=1024,
                        height=1024,
                    )
                ),
            ),
            patch.object(
                mod,
                "crop_remote_image_rpc",
                AsyncMock(
                    return_value=mod.CropMediaResult(
                        media_id=_MEDIA_B,
                        workflow_id=_WF_A,
                        project_id=_PID,
                        width=1024,
                        height=576,
                        mime_type="image/png",
                        _download_url=_SIGNED_URL,
                    )
                ),
            ),
            patch.object(mod, "_download_verified_output", AsyncMock(return_value=out_file)),
        ):
            res = await mod.edit_image(tmp_path, req)

        client_cls.assert_not_called()
        assert res.mode == "crop"
        assert res.cropped_media_id == _MEDIA_B
        assert res.charged == "no"
        serialized = json.dumps(res.to_dict())
        assert _SIGNED_URL not in serialized
        assert "googleusercontent" not in serialized

    async def test_edit_image_crop_then_masked_erase_uses_hidden_upload_and_ogiz0b(
        self, tmp_path: Path
    ) -> None:
        from PIL import Image

        mask_path = tmp_path / "mask.png"
        m = Image.new("L", (32, 32), 0)
        for x in range(8, 24):
            for y in range(8, 24):
                m.putpixel((x, y), 255)
        m.save(mask_path, format="PNG")
        out_dir = tmp_path / "out"
        saved_file = out_dir / "edited.png"
        hidden_id = "99999999-9999-4999-8999-999999999999"
        final_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"

        fake_client = MagicMock()
        fake_client.__aenter__ = AsyncMock(return_value=fake_client)
        fake_client.__aexit__ = AsyncMock(return_value=None)
        fake_gen = GeneratedImage(
            media_name=final_id,
            workflow_id=_WF_A,
            seed=99,
            prompt="erased",
            model_name_type=None,
            aspect_ratio="IMAGE_ASPECT_RATIO_SQUARE",
            fife_url=_SIGNED_URL,
            dimensions=(800, 800),
        )
        req = mod.ImageEditRequest(
            target=_MEDIA_A,
            project_id=_PID,
            crop_rect="0.1,0.1,0.8,0.8",
            mask_path=mask_path,
            erase=True,
            prompt="the cube",
            out_dir=out_dir,
        )
        send_mock = AsyncMock(return_value=[fake_gen])
        upload_mock = AsyncMock(
            return_value=ImageRef(name=hidden_id, display_name="masked.png", in_project=True)
        )
        with (
            patch("gflow_cli.api.client.FlowApiClient", return_value=fake_client),
            patch.object(
                mod,
                "resolve_remote_image_target",
                AsyncMock(
                    return_value=mod.ResolvedRemoteImage(
                        media_id=_MEDIA_A,
                        workflow_id=_WF_A,
                        project_id=_PID,
                        display_name="Cube",
                        width=1000,
                        height=1000,
                    )
                ),
            ),
            patch.object(
                mod,
                "crop_remote_image_rpc",
                AsyncMock(
                    return_value=mod.CropMediaResult(
                        media_id=_MEDIA_B,
                        workflow_id=_WF_A,
                        project_id=_PID,
                        width=800,
                        height=800,
                    )
                ),
            ),
            patch.object(
                mod, "_fetch_remote_image_bytes", AsyncMock(return_value=_make_png(32, 32))
            ),
            patch.object(mod, "_post_hidden_upload", upload_mock),
            patch.object(mod, "_send_studio_ogiz0b", send_mock),
            patch.object(mod, "_download_verified_output", AsyncMock(return_value=saved_file)),
        ):
            res = await mod.edit_image(tmp_path, req)

        assert res.mode == "crop+erase"
        assert res.cropped_media_id == _MEDIA_B
        assert upload_mock.await_args is not None
        assert upload_mock.await_args.kwargs["is_hidden"] is True
        assert send_mock.await_args is not None
        assert send_mock.await_args.kwargs["base_media_id"] == hidden_id
        assert send_mock.await_args.kwargs["workflow_id"] == _WF_A
        assert res.images[0].media_id == final_id
        assert _SIGNED_URL not in json.dumps(res.to_dict())


# ---------------------------------------------------------------------------
# CLI validation & output formatting tests (`gflow image edit`, `i2i`, `batch`)
# ---------------------------------------------------------------------------


# This is made by Lumen.
class TestImageStudioCli:
    def test_image_edit_cli_validation_errors(self, tmp_path: Path) -> None:
        runner = CliRunner()
        mask = tmp_path / "m.png"
        mask.write_bytes(_make_png(8, 8))
        ann = tmp_path / "a.png"
        ann.write_bytes(_make_png(8, 8))

        cases = [
            (["image", "edit", _MEDIA_A, "--prompt", "hi"], "--project is required"),
            (["image", "edit", _MEDIA_A, "--project", _PID], "at least one edit action"),
            (
                [
                    "image",
                    "edit",
                    _MEDIA_A,
                    "--project",
                    _PID,
                    "--crop",
                    "0,0,0.5,0.5",
                    "--crop-aspect",
                    "1:1",
                ],
                "mutually exclusive",
            ),
            (
                [
                    "image",
                    "edit",
                    _MEDIA_A,
                    "--project",
                    _PID,
                    "--mask",
                    str(mask),
                    "--annotate",
                    str(ann),
                    "--prompt",
                    "x",
                ],
                "mutually exclusive",
            ),
            (
                ["image", "edit", _MEDIA_A, "--project", _PID, "--mask", str(mask)],
                "--mask requires",
            ),
            (
                ["image", "edit", _MEDIA_A, "--project", _PID, "--annotate", str(ann)],
                "--annotate requires",
            ),
            (["image", "edit", _MEDIA_A, "--project", _PID, "--erase"], "--erase requires"),
            (
                ["image", "edit", _MEDIA_A, "--project", _PID, "--crop-aspect", "1:1", "-n", "2"],
                "Crop-only",
            ),
        ]
        with patch("gflow_cli.cli_image_lumen._resolve_profile", return_value="default"):
            for args, expected in cases:
                res = runner.invoke(main, args)
                assert res.exit_code == 2, f"{args}: {res.output}"
                assert expected in res.output, f"{args}: expected {expected!r} in {res.output!r}"

    def test_image_edit_cli_json_id_and_table_outputs(self, tmp_path: Path) -> None:
        runner = CliRunner(env={"COLUMNS": "200"})
        fake_res = mod.ImageEditResult(
            mode="edit",
            project_id=_PID,
            source_media_id=_MEDIA_A,
            source_workflow_id=_WF_A,
            model="NARWHAL",
            aspect="original",
            images=(
                mod.EditedImageItem(
                    media_id=_MEDIA_B,
                    workflow_id=_WF_A,
                    seed=7,
                    width=1024,
                    height=1024,
                    path=tmp_path / "out.png",
                ),
            ),
            charged="no",
        )
        with (
            patch("gflow_cli.cli_image_lumen._resolve_profile", return_value="default"),
            patch("gflow_cli.cli_image_lumen._make_provider_dir", return_value=tmp_path),
            patch(
                "gflow_cli.api.transports.lumen_image_edit.edit_image",
                AsyncMock(return_value=fake_res),
            ),
        ):
            r_json = runner.invoke(
                main,
                ["image", "edit", _MEDIA_A, "--project", _PID, "--prompt", "brighter", "--json"],
            )
            assert r_json.exit_code == 0, r_json.output
            doc = json.loads(r_json.output)
            assert doc["status"] == "ok"
            assert doc["images"][0]["media_id"] == _MEDIA_B
            assert "fife_url" not in r_json.output
            assert "download_url" not in r_json.output

            r_id = runner.invoke(
                main,
                ["image", "edit", _MEDIA_A, "--project", _PID, "--prompt", "brighter", "-o", "id"],
            )
            assert r_id.exit_code == 0, r_id.output
            assert r_id.output.strip() == _MEDIA_B

            r_tbl = runner.invoke(
                main, ["image", "edit", _MEDIA_A, "--project", _PID, "--prompt", "brighter"]
            )
            assert r_tbl.exit_code == 0, r_tbl.output
            assert _MEDIA_B in r_tbl.output

    def test_image_batch_cli_forwards_lumen_options(self, tmp_path: Path) -> None:
        runner = CliRunner()
        manifest = tmp_path / "p.tsv"
        manifest.write_text("red cube\nblue cube\n", encoding="utf-8")
        captured: dict[str, Any] = {}

        async def _fake_batch(**kwargs: Any) -> list[BatchOutcome]:
            captured.update(kwargs)
            return [
                BatchOutcome(
                    index=0,
                    prompt=kwargs["prompts"][0],
                    status="ok",
                    saved_paths=[tmp_path / "a.png"],
                ),
                BatchOutcome(
                    index=1,
                    prompt=kwargs["prompts"][1],
                    status="ok",
                    saved_paths=[tmp_path / "b.png"],
                ),
            ]

        with (
            patch("gflow_cli.cli_image._resolve_profile", return_value="default"),
            patch("gflow_cli.cli_image._make_provider_dir", return_value=tmp_path),
            patch("gflow_cli.cli_image.run_manifest_image_batch", side_effect=_fake_batch),
        ):
            res = runner.invoke(
                main,
                [
                    "image",
                    "batch",
                    str(manifest),
                    "--project",
                    _PID,
                    "--ref",
                    _MEDIA_A,
                    "--character",
                    _ENT_A,
                    "-i",
                    "studio light",
                    "--out",
                    str(tmp_path / "out"),
                ],
            )
        assert res.exit_code == 0, res.output
        assert captured["project_id"] == _PID
        assert captured["shared_refs"] == (_MEDIA_A,)
        assert captured["shared_characters"] == (_ENT_A,)
        assert captured["instructions"] == ("studio light",)

    def test_image_t2i_and_i2i_character_validation(self, tmp_path: Path) -> None:
        runner = CliRunner()
        # Multi-prompt t2i rejects --character
        r1 = runner.invoke(main, ["image", "t2i", "one", "two", "--character", _ENT_A])
        assert r1.exit_code == 2
        assert "--character" in r1.output

        # i2i cap counts --ref + --character together (imagen4 max=3)
        r2 = runner.invoke(
            main,
            [
                "image",
                "i2i",
                "blend",
                "--model",
                "imagen4",
                "--ref",
                _MEDIA_A,
                "--ref",
                _MEDIA_B,
                "--character",
                _ENT_A,
                "--character",
                _ENT_B,
            ],
        )
        assert r2.exit_code == 2
        assert "at most 3" in r2.output

    def test_should_use_lumen_studio_direct_supports_nano3_non_portrait(self) -> None:
        from gflow_cli.api.image import Aspect, GenerateImageRequest, Model
        from gflow_cli.api.transports.direct_http import DirectHttpTransport

        fake_client = MagicMock()
        fake_client.transport = MagicMock(spec=DirectHttpTransport)

        with patch.object(mod, "get_settings", return_value=MagicMock(flow_host="auto")):
            # Multi-output NB3 falls outside direct_can_serve -> Lumen studio ogiZ0b
            # (v0.125+ upstream direct_can_serve now handles all 5 classic count-1 aspects natively)
            assert mod.should_use_lumen_studio_direct(
                fake_client,
                GenerateImageRequest(
                    prompt="city rain",
                    aspect=Aspect.LANDSCAPE,
                    count=2,
                    model=Model.BELUGA_THINKING_MED,
                ),
            )
            # Portrait & landscape count-1 NB3 go through upstream direct_can_serve
            assert not mod.should_use_lumen_studio_direct(
                fake_client,
                GenerateImageRequest(
                    prompt="city rain",
                    aspect=Aspect.PORTRAIT,
                    model=Model.BELUGA_THINKING_MED,
                ),
            )
            assert not mod.should_use_lumen_studio_direct(
                fake_client,
                GenerateImageRequest(
                    prompt="city rain",
                    aspect=Aspect.LANDSCAPE,
                    model=Model.BELUGA_THINKING_MED,
                ),
            )

    @pytest.mark.asyncio
    async def test_edit_image_nano3_zero_credits_and_default_stays_nano2(
        self, tmp_path: Path
    ) -> None:
        assert mod.ImageEditRequest(target=_MEDIA_A).model is Model.NARWHAL

        final_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        out_dir = tmp_path / "out"
        out_dir.mkdir(parents=True, exist_ok=True)
        saved_file = out_dir / "edited.png"
        saved_file.write_bytes(_make_png(16, 16))

        fake_client = MagicMock()
        fake_client.__aenter__ = AsyncMock(return_value=fake_client)
        fake_client.__aexit__ = AsyncMock(return_value=None)
        fake_gen = GeneratedImage(
            media_name=final_id,
            workflow_id=_WF_A,
            seed=11,
            prompt="warm coat",
            model_name_type=None,
            aspect_ratio="IMAGE_ASPECT_RATIO_PORTRAIT",
            fife_url=_SIGNED_URL,
            dimensions=(768, 1376),
        )
        req = mod.ImageEditRequest(
            target=_MEDIA_A,
            project_id=_PID,
            prompt="change jacket to wool coat",
            model=Model.BELUGA_THINKING_MED,
            out_dir=out_dir,
        )
        with (
            patch("gflow_cli.api.client.FlowApiClient", return_value=fake_client),
            patch.object(
                mod,
                "resolve_remote_image_target",
                AsyncMock(
                    return_value=mod.ResolvedRemoteImage(
                        media_id=_MEDIA_A,
                        workflow_id=_WF_A,
                        project_id=_PID,
                        display_name="Hero",
                        width=768,
                        height=1376,
                    )
                ),
            ),
            patch.object(mod, "_send_studio_ogiz0b", AsyncMock(return_value=[fake_gen])),
            patch.object(mod, "_download_verified_output", AsyncMock(return_value=saved_file)),
        ):
            res = await mod.edit_image(tmp_path, req)

        assert res.model == "BELUGA_THINKING_MED"
        assert res.charged == "no"


# This is made by Lumen.
class TestUiAutomationNoDirectHttp:
    async def test_active_client_helper_skips_httpx_under_ui_automation(
        self, tmp_path: Path
    ) -> None:
        from gflow_cli.config import Settings

        fake_page = MagicMock()
        fake_client = MagicMock()
        fake_client.transport = MagicMock(_page=fake_page)
        fake_client.settings = Settings(
            gflow_home=tmp_path / "home", transport="ui_automation"
        )

        async def _direct_boom(_hc: Any, _headers: dict[str, str]) -> str:
            raise AssertionError("direct_fn / httpx must NOT run under UI_AUTOMATION")

        async def _page_ok(p: Any) -> str:
            assert p is fake_page
            return "ok-from-page"

        with patch.object(mod, "_client", side_effect=AssertionError("_client must not open")):
            res = await mod._run_with_client_or_fallback(  # noqa: SLF001
                tmp_path,
                active_client=fake_client,
                settings=fake_client.settings,
                direct_fn=_direct_boom,
                page_fn=_page_ok,
                op_name="test_ui_auto",
            )
        assert res == "ok-from-page"

    async def test_hidden_upload_and_studio_ogiz0b_use_page_fetch_under_ui_automation(
        self, tmp_path: Path
    ) -> None:
        from gflow_cli.config import Settings

        fake_page = MagicMock()
        eval_calls: list[dict[str, Any]] = []

        async def _fake_eval(script: str, arg: dict[str, Any]) -> dict[str, Any]:
            assert script == mod._lumen_wire.EVAL_FETCH_JS  # noqa: SLF001
            eval_calls.append(arg)
            if "rpcids=maseQ" in arg["url"]:
                return {"status": 200, "text": f')]}}\'\n[["wrb.fr","maseQ","[\\"{_MEDIA_A}\\"]"]]'}
            inner = [
                [
                    [
                        _MEDIA_B,
                        _PID,
                        _WF_A,
                        None,
                        None,
                        [[1700000000]],
                        [[None] * 13 + [_SIGNED_URL], None, [512, 512]],
                    ]
                ]
            ]
            wrb = json.dumps([["wrb.fr", "ogiZ0b", json.dumps(inner)]])
            return {"status": 200, "text": f')]}}\'\n{wrb}'}

        fake_page.evaluate = AsyncMock(side_effect=_fake_eval)
        fake_tokens = MagicMock()
        fake_tokens.mint = AsyncMock(return_value="tok-recap")
        fake_client = MagicMock()
        fake_client.settings = Settings(
            gflow_home=tmp_path / "home", transport="ui_automation"
        )
        fake_client.transport = MagicMock(_page=fake_page)

        with (
            patch.object(mod, "_client", side_effect=AssertionError("_client must not open")),
            patch.object(mod, "_client_mint_handles", return_value=(fake_page, fake_tokens)),
            patch.object(
                mod._lumen_wire,  # noqa: SLF001
                "page_tokens",
                AsyncMock(return_value=("at-tok", "fsid-1", "bl-1")),
            ),
            patch.object(
                mod,
                "ogiz0b_reply_images",
                return_value=[
                    GeneratedImage(
                        media_name=_MEDIA_B,
                        workflow_id=_WF_A,
                        seed=7,
                        prompt="p",
                        model_name_type=None,
                        aspect_ratio="IMAGE_ASPECT_RATIO_SQUARE",
                        fife_url=_SIGNED_URL,
                        dimensions=(512, 512),
                    )
                ],
            ),
        ):
            up = await mod._post_hidden_upload(  # noqa: SLF001
                fake_client,
                profile_dir=tmp_path,
                project_id=_PID,
                image_bytes=_make_png(8, 8),
                display_name="mask.png",
            )
            assert up.name == _MEDIA_A
            imgs = await mod._send_studio_ogiz0b(  # noqa: SLF001
                fake_client,
                profile_dir=tmp_path,
                project_id=_PID,
                prompt="make blue",
                model=Model.BELUGA_THINKING_MED,
                aspect=Aspect.SQUARE,
                count=1,
            )
            assert len(imgs) == 1 and imgs[0].media_name == _MEDIA_B
        assert len(eval_calls) == 2
        assert "rpcids=maseQ" in eval_calls[0]["url"]
        assert "rpcids=ogiZ0b" in eval_calls[1]["url"]


# This is made by Lumen. (end)
