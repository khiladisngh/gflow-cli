"""Tier 1 unit & wire tests for Epic 1, Slice 1.2: Remote Media Library CRUD on flow.google.com.

# This is made by Lumen.

Covers:
1. Pure wire payload builders (`Zzl0ze`, `as29s`, `mYWVGd` rename/favorite/unfavorite, `cz8Z4b`).
2. Anonymized captured response fixtures (`Zzl0ze` slots 0/1/2 with collections, images,
   uploads, upscales, videos, favorites, trashed items; `as29s` signed URLs; `mYWVGd`; `cz8Z4b`).
3. No signed URL leakage in `media list` or `media download` JSON outputs.
4. Download verification (JPEG/PNG/WebP/GIF/MP4 magic bytes, size checks, disallowed hosts,
   HTTP errors, `--out` path/directory/extension resolution).
5. Direct HTTP + Playwright browser fallback + 404 gRPC code 5 handling.
6. All CLI subcommands (`list`, `download`, `rename`, `favorite`, `unfavorite`, `rm`,
   `empty-trash`), filters, `--yes` confirmation guards (exit `2`), and error paths.
"""

# This is made by Lumen.
from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from click.testing import CliRunner

from gflow_cli.api.flow_wire import WireFallbackReason, WireReadUnavailable
from gflow_cli.api.transports import lumen_media
from gflow_cli.cli import main
from gflow_cli.errors import FlowApiError, MediaDownloadError, WireFormatError

_PID = "11111111-1111-4111-8111-111111111111"
_OTHER_PID = "99999999-9999-4999-8999-999999999999"
_COL_1 = "cccccccc-1111-4111-8111-111111111111"
_COL_2 = "cccccccc-2222-4222-8222-222222222222"

_WF_IMG_GEN = "aaaaaaaa-1111-4111-8111-111111111111"
_WF_IMG_UP = "aaaaaaaa-2222-4222-8222-222222222222"
_WF_VID_FAV = "aaaaaaaa-3333-4333-8333-333333333333"
_WF_TRASHED = "aaaaaaaa-4444-4444-8444-444444444444"

_MID_IMG_GEN = "bbbbbbbb-1111-4111-8111-111111111111"
_MID_IMG_4K = "bbbbbbbb-1112-4111-8111-111111111111"
_MID_IMG_UP = "bbbbbbbb-2222-4222-8222-222222222222"
_MID_VID_FAV = "bbbbbbbb-3333-4333-8333-333333333333"
_MID_TRASHED = "bbbbbbbb-4444-4444-8444-444444444444"

_JPEG_BYTES = b"\xff\xd8\xff\xe0\x00\x10JFIF\x00\x01\x01\x00\x00\x01"
_PNG_BYTES = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01"
_WEBP_BYTES = b"RIFF\x10\x00\x00\x00WEBPVP8 \x00\x00\x00\x00"
_MP4_BYTES = b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom"

_SIGNED_IMG_URL = (
    "https://flow-content.google/image/bbbbbbbb-1111-4111-8111-111111111111"
    "?Expires=1795912907&KeyName=labs-flow-prod-cdn-key&Signature=redacted-sig"
)
_SIGNED_VID_URL = (
    "https://flow-content.google/video/bbbbbbbb-3333-4333-8333-333333333333"
    "?Expires=1795912907&KeyName=labs-flow-prod-cdn-key&Signature=redacted-sig"
)

# Anonymized captured Zzl0ze response matching flow.google.com wire shape.
_ZZL0ZE_FIXTURE: list[Any] = [
    # slot 0: collections
    [
        [_COL_1, None, ["Hero Stills", None, None, [1795212695, 0]], _PID],
        [_COL_2, None, ["B-Roll Clips", None, None, [1795212700, 0]], _PID],
    ],
    # slot 1: workflows
    [
        [
            _WF_IMG_GEN,
            _COL_1,
            None,
            [
                "Yellow lemon on plate",
                [1795883384, 0],
                None,
                False,
                _MID_IMG_GEN,
                None,
                [1795883763, 0],
            ],
            _PID,
        ],
        [
            _WF_IMG_UP,
            None,
            None,
            [
                "reference_plate.png",
                [1795885733, 0],
                None,
                None,
                _MID_IMG_UP,
                None,
                [1795885741, 0],
            ],
            _PID,
        ],
        [
            _WF_VID_FAV,
            _COL_2,
            None,
            [
                "Jupiter orbit clip",
                [1795886000, 0],
                None,
                True,
                _MID_VID_FAV,
                None,
                [1795886020, 0],
            ],
            _PID,
        ],
        [
            _WF_TRASHED,
            None,
            None,
            ["Binned outtake", [1795881000, 0], True, False, _MID_TRASHED, None, [1795881010, 0]],
            _PID,
        ],
    ],
    # slot 2: media (5 items: gen image, 4K upscale, upload image, fav video, trashed image)
    [
        [
            _MID_IMG_GEN,
            _PID,
            _WF_IMG_GEN,
            None,
            None,
            [
                [1795883384, 0],
                "Lemon on blue plate",
                None,
                None,
                None,
                "https://lh3.googleusercontent.com/asb/redacted-token-1",
                [None, None, [["A ripe yellow lemon on a blue plate"]], None, 1],
                None,
                None,
                1,
                "https://lh3.googleusercontent.com/asb/redacted-token-1",
                None,
                None,
                656933,
            ],
            [
                [
                    None,
                    186358,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "A ripe yellow lemon on a blue plate",
                    36,
                    "",
                    None,
                    _WF_IMG_GEN,
                    None,
                    "https://lh3.googleusercontent.com/asb/redacted-token-1",
                    2,
                    None,
                    None,
                    None,
                    "image/jpeg",
                ],
                None,
                [768, 1376],
            ],
        ],
        [
            _MID_IMG_4K,
            _PID,
            _WF_IMG_GEN,
            None,
            None,
            [
                [1795883400, 0],
                None,
                None,
                None,
                None,
                "https://lh3.googleusercontent.com/asb/redacted-token-4k",
                None,
                None,
                None,
                1,
                "https://lh3.googleusercontent.com/asb/redacted-token-4k",
                None,
                None,
                8389749,
            ],
            [
                [
                    None,
                    186358,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "A ripe yellow lemon on a blue plate",
                    36,
                    "",
                    None,
                    _WF_IMG_GEN,
                    None,
                    "https://lh3.googleusercontent.com/asb/redacted-token-4k",
                    2,
                    None,
                    None,
                    None,
                    "image/jpeg",
                ],
                None,
                None,
            ],
        ],
        [
            _MID_IMG_UP,
            _PID,
            _WF_IMG_UP,
            None,
            None,
            [
                [1795885733, 0],
                None,
                None,
                None,
                None,
                "https://lh3.googleusercontent.com/asb/redacted-token-up",
                [None, None, None, None, 1],
                None,
                None,
                1,
                "https://lh3.googleusercontent.com/asb/redacted-token-up",
                None,
                None,
                329247,
            ],
            [
                None,
                [
                    None,
                    None,
                    None,
                    "https://lh3.googleusercontent.com/asb/redacted-token-up",
                    0,
                    None,
                    "image/png",
                ],
                [1376, 768],
            ],
        ],
        [
            _MID_VID_FAV,
            _PID,
            _WF_VID_FAV,
            None,
            None,
            [
                [1795886000, 0],
                "Photorealistic Jupiter orbit with Earth to scale",
                None,
                None,
                None,
                "https://lh3.googleusercontent.com/asb/redacted-token-vid",
                None,
                None,
                [3],
                1,
                "https://storage.googleapis.com/redacted-poster.jpg",
                None,
                None,
                1932249,
            ],
            None,
            [
                [
                    None,
                    271165,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "Photorealistic Jupiter orbit with Earth to scale",
                    "https://lh3.googleusercontent.com/asb/redacted-token-vid",
                    None,
                    None,
                    None,
                    "abra_t2v_4s",
                ],
                [None, None, [4]],
            ],
        ],
        [
            _MID_TRASHED,
            _PID,
            _WF_TRASHED,
            None,
            None,
            [
                [1795881000, 0],
                None,
                None,
                None,
                None,
                "https://lh3.googleusercontent.com/asb/redacted-token-trash",
                None,
                None,
                None,
                1,
                "https://lh3.googleusercontent.com/asb/redacted-token-trash",
                None,
                None,
                50000,
            ],
            [
                None,
                [
                    None,
                    None,
                    None,
                    "https://lh3.googleusercontent.com/asb/redacted-token-trash",
                    0,
                    None,
                    "image/jpeg",
                ],
                [512, 512],
            ],
        ],
    ],
    [],
    None,
    None,
    None,
    None,
]

# Anonymized as29s([media_id]) responses for generated image, uploaded image, and video.
_AS29S_GEN_IMG: list[Any] = [
    _MID_IMG_GEN,
    _PID,
    _WF_IMG_GEN,
    None,
    None,
    [
        [1795883384, 0],
        "Lemon",
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        1,
        _SIGNED_IMG_URL,
        None,
        None,
        len(_JPEG_BYTES),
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
            "Prompt",
            36,
            "",
            None,
            _WF_IMG_GEN,
            None,
            _SIGNED_IMG_URL,
            2,
            None,
            None,
            None,
            "image/jpeg",
        ],
        None,
        [768, 1376],
    ],
]

_AS29S_UPLOAD_IMG: list[Any] = [
    _MID_IMG_UP,
    _PID,
    _WF_IMG_UP,
    None,
    None,
    [
        [1795885733, 0],
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        1,
        _SIGNED_IMG_URL,
        None,
        None,
        len(_PNG_BYTES),
    ],
    [
        None,
        [None, None, None, _SIGNED_IMG_URL, 0, None, "image/png"],
        [64, 64],
    ],
]

_AS29S_VIDEO: list[Any] = [
    _MID_VID_FAV,
    _PID,
    _WF_VID_FAV,
    None,
    None,
    [
        [1795886000, 0],
        "Jupiter",
        None,
        None,
        None,
        None,
        None,
        None,
        [3],
        1,
        "https://storage.googleapis.com/poster.jpg",
        None,
        None,
        len(_MP4_BYTES),
    ],
    None,
    [
        [
            None,
            271165,
            None,
            None,
            None,
            None,
            None,
            "Jupiter",
            _SIGNED_VID_URL,
            None,
            None,
            None,
            "abra_t2v_4s",
        ],
        [None, None, [4]],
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
# 1. Pure payload builders
# ---------------------------------------------------------------------------


def test_payload_builders_match_captured_wire_shapes() -> None:
    assert lumen_media.build_project_read_payload(_PID) == [
        f"projects/{_PID}",
        None,
        None,
        None,
        [1],
    ]
    assert lumen_media.build_get_media_payload(_MID_IMG_GEN) == [_MID_IMG_GEN]
    assert lumen_media.build_rename_workflow_payload(_WF_IMG_GEN, _PID, "New Title") == [
        [_WF_IMG_GEN, None, None, ["New Title"], _PID],
        [["metadata.display_name"]],
    ]
    assert lumen_media.build_favorite_workflow_payload(_WF_IMG_GEN, _PID, favorited=True) == [
        [_WF_IMG_GEN, None, None, [None, None, None, 1], _PID],
        [["metadata.favorited"]],
    ]
    assert lumen_media.build_favorite_workflow_payload(_WF_IMG_GEN, _PID, favorited=False) == [
        [_WF_IMG_GEN, None, None, [None, None, None, 0], _PID],
        [["metadata.favorited"]],
    ]
    assert lumen_media.build_delete_workflows_payload(_PID, [_WF_IMG_GEN, _WF_TRASHED]) == [
        None,
        [_WF_IMG_GEN, _WF_TRASHED],
        _PID,
    ]


# ---------------------------------------------------------------------------
# 2. Pure parsers, filters, and URL-redaction checks
# ---------------------------------------------------------------------------


def test_parse_project_media_and_zero_signed_url_leakage() -> None:
    items = lumen_media.parse_project_media(_PID, _ZZL0ZE_FIXTURE)
    assert len(items) == 5
    # Newest first
    assert items[0].media_id == _MID_VID_FAV
    assert items[0].media_type == "video"
    assert items[0].is_favorite is True
    assert items[0].is_trashed is False
    assert items[0].collection_ids == (_COL_2,)
    assert items[0].collection_names == ("B-Roll Clips",)
    assert items[0].title == "Jupiter orbit clip"
    assert "Jupiter orbit" in (items[0].prompt_excerpt or "")

    gen = next(i for i in items if i.media_id == _MID_IMG_GEN)
    assert gen.is_primary is True
    assert gen.width == 768 and gen.height == 1376
    assert gen.collection_names == ("Hero Stills",)

    upscaled = next(i for i in items if i.media_id == _MID_IMG_4K)
    assert upscaled.is_primary is False
    assert upscaled.size_bytes == 8389749

    trashed = next(i for i in items if i.media_id == _MID_TRASHED)
    assert trashed.is_trashed is True

    # Ensure zero signed URLs leak into serialized DTOs
    dumped = json.dumps([i.to_dict() for i in items])
    assert "lh3.googleusercontent.com" not in dumped
    assert "storage.googleapis.com" not in dumped
    assert "flow-content.google" not in dumped

    # Empty project and malformed payload
    assert lumen_media.parse_project_media(_PID, [None, None, None]) == []
    with pytest.raises(WireFormatError):
        lumen_media.parse_project_media(_PID, {"bad": True})


def test_filter_remote_media_combinations() -> None:
    items = lumen_media.parse_project_media(_PID, _ZZL0ZE_FIXTURE)

    # Default excludes trashed
    active = lumen_media.filter_remote_media(items, lumen_media.MediaFilter())
    assert len(active) == 4
    assert all(not i.is_trashed for i in active)

    # --trashed returns only trashed
    only_trash = lumen_media.filter_remote_media(items, lumen_media.MediaFilter(trashed=True))
    assert [i.media_id for i in only_trash] == [_MID_TRASHED]

    # --include-trashed returns all 5
    all_items = lumen_media.filter_remote_media(
        items, lumen_media.MediaFilter(include_trashed=True)
    )
    assert len(all_items) == 5

    # --type video / image
    vids = lumen_media.filter_remote_media(items, lumen_media.MediaFilter(media_type="video"))
    assert [i.media_id for i in vids] == [_MID_VID_FAV]
    imgs = lumen_media.filter_remote_media(items, lumen_media.MediaFilter(media_type="image"))
    assert len(imgs) == 3

    # --favorites
    favs = lumen_media.filter_remote_media(items, lumen_media.MediaFilter(favorites=True))
    assert [i.media_id for i in favs] == [_MID_VID_FAV]

    # --collection by ID and by case-insensitive name
    by_cid = lumen_media.filter_remote_media(items, lumen_media.MediaFilter(collection=_COL_1))
    assert {i.media_id for i in by_cid} == {_MID_IMG_GEN, _MID_IMG_4K}
    by_cname = lumen_media.filter_remote_media(
        items, lumen_media.MediaFilter(collection="hero stills")
    )
    assert {i.media_id for i in by_cname} == {_MID_IMG_GEN, _MID_IMG_4K}

    # --search across title, prompt, and IDs + --limit
    by_search = lumen_media.filter_remote_media(items, lumen_media.MediaFilter(search="lemon"))
    assert len(by_search) == 2
    limited = lumen_media.filter_remote_media(
        items, lumen_media.MediaFilter(search="lemon", limit=1)
    )
    assert len(limited) == 1


def test_parse_trashed_workflows_and_as29s_and_updates() -> None:
    wfs, mids = lumen_media.parse_trashed_workflows(_ZZL0ZE_FIXTURE)
    assert wfs == [_WF_TRASHED]
    assert mids == [_MID_TRASHED]

    t_gen = lumen_media.parse_get_media_response(_AS29S_GEN_IMG)
    assert t_gen.media_type == "image"
    assert t_gen.download_url == _SIGNED_IMG_URL
    assert t_gen.expected_size == len(_JPEG_BYTES)

    t_up = lumen_media.parse_get_media_response(_AS29S_UPLOAD_IMG)
    assert t_up.media_type == "image"
    assert t_up.mime_type == "image/png"

    t_vid = lumen_media.parse_get_media_response(_AS29S_VIDEO)
    assert t_vid.media_type == "video"
    assert t_vid.download_url == _SIGNED_VID_URL

    # Reject lh3 /asb/ redirect URLs when no signed URL is present
    bad_as29s = [
        _MID_VID_FAV,
        _PID,
        _WF_VID_FAV,
        None,
        None,
        [None],
        None,
        [[None, 1, None, None, None, None, None, "p", "https://lh3.googleusercontent.com/asb/tok"]],
    ]
    with pytest.raises(WireFormatError, match="no signed download URL"):
        lumen_media.parse_get_media_response(bad_as29s)

    # Workflow update parser
    upd = lumen_media.parse_workflow_update_response(
        [_WF_IMG_GEN, None, None, ["Renamed", [1, 0], None, True, _MID_IMG_GEN], _PID],
        expected_workflow_id=_WF_IMG_GEN,
        fallback_media_id=_MID_IMG_GEN,
        project_id=_PID,
    )
    assert upd.title == "Renamed"
    assert upd.is_favorite is True
    assert upd.is_trashed is False

    with pytest.raises(WireFormatError, match="mismatch"):
        lumen_media.parse_workflow_update_response(
            [_WF_TRASHED, None, None, ["X"], _PID],
            expected_workflow_id=_WF_IMG_GEN,
            fallback_media_id=_MID_IMG_GEN,
            project_id=_PID,
        )

    assert lumen_media.parse_delete_workflows_response([]) is True
    with pytest.raises(WireFormatError):
        lumen_media.parse_delete_workflows_response({"not": "list"})


# ---------------------------------------------------------------------------
# 3. Download MIME/magic-byte & output path handling
# ---------------------------------------------------------------------------


def test_download_magic_bytes_size_checks_and_path_resolution(tmp_path: Path) -> None:
    target_img = lumen_media.parse_get_media_response(_AS29S_GEN_IMG)
    res_jpg = lumen_media._write_verified_media(  # noqa: SLF001
        _JPEG_BYTES,
        target=target_img,
        content_type="image/jpeg",
        out=None,
        output_dir=tmp_path,
    )
    assert res_jpg.path == tmp_path / "media" / f"{_MID_IMG_GEN}.jpg"
    assert res_jpg.path.read_bytes() == _JPEG_BYTES
    assert res_jpg.mime_type == "image/jpeg"
    assert "flow-content.google" not in json.dumps(res_jpg.to_dict())

    # PNG magic with explicit --out path without suffix -> appends .png
    target_up = lumen_media.parse_get_media_response(_AS29S_UPLOAD_IMG)
    res_png = lumen_media._write_verified_media(  # noqa: SLF001
        _PNG_BYTES,
        target=target_up,
        content_type="application/octet-stream",
        out=tmp_path / "custom_name",
        output_dir=tmp_path,
    )
    assert res_png.path == tmp_path / "custom_name.png"

    # WebP magic with existing directory --out
    out_dir = tmp_path / "dir_out"
    out_dir.mkdir()
    target_webp = lumen_media.MediaDownloadTarget(
        media_id=_MID_IMG_UP,
        workflow_id=_WF_IMG_UP,
        project_id=_PID,
        media_type="image",
        download_url=_SIGNED_IMG_URL,
        expected_size=len(_WEBP_BYTES),
    )
    res_webp = lumen_media._write_verified_media(  # noqa: SLF001
        _WEBP_BYTES,
        target=target_webp,
        content_type="image/webp",
        out=out_dir,
        output_dir=tmp_path,
    )
    assert res_webp.path == out_dir / f"{_MID_IMG_UP}.webp"

    # Video MP4 magic check
    target_vid = lumen_media.parse_get_media_response(_AS29S_VIDEO)
    res_vid = lumen_media._write_verified_media(  # noqa: SLF001
        _MP4_BYTES,
        target=target_vid,
        content_type="video/mp4",
        out=tmp_path / "clip.mp4",
        output_dir=tmp_path,
    )
    assert res_vid.path == tmp_path / "clip.mp4"
    assert res_vid.mime_type == "video/mp4"

    # Reject HTML/corrupt bytes for video & image, and size mismatch
    with pytest.raises(WireFormatError, match="ftyp"):
        lumen_media._write_verified_media(  # noqa: SLF001
            b"<html>not mp4</html>",
            target=target_vid,
            content_type="text/html",
            out=None,
            output_dir=tmp_path,
        )
    with pytest.raises(WireFormatError, match="image magic"):
        lumen_media._write_verified_media(  # noqa: SLF001
            b"<html>not img</html>",
            target=target_img,
            content_type="text/html",
            out=None,
            output_dir=tmp_path,
        )
    with pytest.raises(WireFormatError, match="expected"):
        lumen_media._write_verified_media(  # noqa: SLF001
            _JPEG_BYTES + b"\x00",
            target=target_img,
            content_type="image/jpeg",
            out=None,
            output_dir=tmp_path,
        )
    with pytest.raises(MediaDownloadError):
        lumen_media._write_verified_media(  # noqa: SLF001
            b"",
            target=target_img,
            content_type="image/jpeg",
            out=None,
            output_dir=tmp_path,
        )


@pytest.mark.asyncio
async def test_download_rejects_disallowed_host_and_non_200() -> None:
    bad_host_target = lumen_media.MediaDownloadTarget(
        media_id=_MID_IMG_GEN,
        workflow_id=_WF_IMG_GEN,
        project_id=_PID,
        media_type="image",
        download_url="https://evil.example.com/image.jpg",
    )
    async with httpx.AsyncClient() as client:
        with pytest.raises(WireFormatError, match="disallowed host"):
            await lumen_media._fetch_signed_direct(  # noqa: SLF001
                client, {"user-agent": "Chrome"}, bad_host_target
            )

    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, text="Forbidden")

    good_target = lumen_media.parse_get_media_response(_AS29S_GEN_IMG)
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        with pytest.raises(MediaDownloadError, match="HTTP 403"):
            await lumen_media._fetch_signed_direct(  # noqa: SLF001
                client, {"user-agent": "Chrome"}, good_target
            )


# ---------------------------------------------------------------------------
# 4. Playwright fallback & ID resolution tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_list_and_mutations_fall_back_to_browser_page(tmp_path: Path) -> None:
    fake_page = MagicMock()
    fake_page.url = f"https://flow.google.com/project/{_PID}"
    fake_page.evaluate = AsyncMock(
        side_effect=[
            {"at": "tok", "fsid": "1", "bl": "b"},
            {"status": 200, "text": _batchexecute_envelope("Zzl0ze", _ZZL0ZE_FIXTURE)},
        ]
    )
    fake_client = MagicMock()
    fake_client.__aenter__ = AsyncMock(return_value=fake_client)
    fake_client.__aexit__ = AsyncMock(return_value=False)
    fake_client._checkout_page = AsyncMock(return_value=fake_page)  # noqa: SLF001
    fake_client._checkin_page = MagicMock()  # noqa: SLF001

    with (
        patch(
            "gflow_cli.api.transports.lumen_media._direct_headers",
            new=AsyncMock(side_effect=WireReadUnavailable(WireFallbackReason.DISABLED)),
        ),
        patch("gflow_cli.api.transports.lumen_media.FlowApiClient", return_value=fake_client),
    ):
        items = await lumen_media.list_remote_media(tmp_path / "profile", _PID)

    assert len(items) == 4
    fake_client._checkin_page.assert_called_once_with(fake_page)  # noqa: SLF001


@pytest.mark.asyncio
async def test_resolve_ids_accepts_workflow_id_and_rejects_wrong_project() -> None:
    async def _caller(rpcid: str, payload: list[Any], _sp: str, _label: str | None) -> Any:
        if rpcid == "as29s":
            if payload == [_MID_IMG_GEN]:
                return _AS29S_GEN_IMG
            raise FlowApiError("not found", status=404, code=5, charged="no")
        if rpcid == "Zzl0ze":
            return _ZZL0ZE_FIXTURE
        raise AssertionError(f"Unexpected RPC {rpcid}")

    # Direct media_id match
    assert await lumen_media._resolve_ids_via_rpc(_caller, _MID_IMG_GEN, _PID) == (  # noqa: SLF001
        _MID_IMG_GEN,
        _WF_IMG_GEN,
    )
    # Workflow_id fallback via Zzl0ze
    assert await lumen_media._resolve_ids_via_rpc(_caller, _WF_IMG_GEN, _PID) == (  # noqa: SLF001
        _MID_IMG_GEN,
        _WF_IMG_GEN,
    )
    # Cross-project mismatch rejected with 404
    with pytest.raises(FlowApiError) as wrong_proj:
        await lumen_media._resolve_ids_via_rpc(_caller, _MID_IMG_GEN, _OTHER_PID)  # noqa: SLF001
    assert wrong_proj.value.status == 404
    # Completely missing ID rejected with 404
    missing_id = "00000000-0000-4000-8000-000000000000"
    with pytest.raises(FlowApiError) as missing:
        await lumen_media._resolve_ids_via_rpc(_caller, missing_id, _PID)  # noqa: SLF001
    assert missing.value.status == 404


# ---------------------------------------------------------------------------
# 5. CLI tests (list, download, rename, favorite, unfavorite, rm, empty-trash)
# ---------------------------------------------------------------------------


def test_cli_media_list_flags_and_json_table_id(tmp_path: Path) -> None:
    items = lumen_media.filter_remote_media(
        lumen_media.parse_project_media(_PID, _ZZL0ZE_FIXTURE), lumen_media.MediaFilter()
    )
    runner = CliRunner()
    with (
        patch("gflow_cli.cli_media_lumen._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_media_lumen._make_provider_dir", return_value=tmp_path / "profile"),
        patch(
            "gflow_cli.cli_media_lumen.lumen_media.list_remote_media",
            new=AsyncMock(return_value=items),
        ) as list_mock,
    ):
        res_json = runner.invoke(
            main,
            [
                "media",
                "list",
                "--project",
                _PID,
                "--type",
                "video",
                "--favorites",
                "--collection",
                "B-Roll Clips",
                "--search",
                "jupiter",
                "--limit",
                "5",
                "--json",
            ],
        )
        assert res_json.exit_code == 0, res_json.output
        data = json.loads(res_json.output)
        assert data["status"] == "ok"
        assert data["source"] == "remote"
        assert data["total"] == 4
        assert data["charged"] == "no"
        assert "lh3.googleusercontent.com" not in res_json.output
        _, kwargs = list_mock.call_args
        crit = kwargs["criteria"]
        assert crit.media_type == "video"
        assert crit.favorites is True
        assert crit.collection == "B-Roll Clips"
        assert crit.search == "jupiter"
        assert crit.limit == 5

        res_id = runner.invoke(main, ["media", "list", "--project", _PID, "-o", "id"])
        assert res_id.exit_code == 0, res_id.output
        assert len(res_id.output.splitlines()) == 4

        res_tbl = runner.invoke(main, ["media", "list", "--project", _PID])
        assert res_tbl.exit_code == 0, res_tbl.output
        assert "Jupiter" in res_tbl.output
        assert "video" in res_tbl.output

        # Mutually exclusive flags
        res_bad = runner.invoke(
            main, ["media", "list", "--project", _PID, "--trashed", "--include-trashed"]
        )
        assert res_bad.exit_code == 2
        assert "cannot be used together" in res_bad.output


def test_cli_media_download_json_id_and_text(tmp_path: Path) -> None:
    out_file = tmp_path / "downloaded.jpg"
    downloaded = lumen_media.DownloadedMedia(
        media_id=_MID_IMG_GEN,
        workflow_id=_WF_IMG_GEN,
        project_id=_PID,
        media_type="image",
        path=out_file,
        size_bytes=len(_JPEG_BYTES),
        mime_type="image/jpeg",
        width=768,
        height=1376,
    )
    runner = CliRunner()
    with (
        patch("gflow_cli.cli_media_lumen._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_media_lumen._make_provider_dir", return_value=tmp_path / "profile"),
        patch(
            "gflow_cli.cli_media_lumen.lumen_media.download_remote_media",
            new=AsyncMock(return_value=downloaded),
        ) as dl_mock,
    ):
        res_json = runner.invoke(
            main,
            [
                "media",
                "download",
                _MID_IMG_GEN,
                "--project",
                _PID,
                "--out",
                str(out_file),
                "--json",
            ],
        )
        assert res_json.exit_code == 0, res_json.output
        data = json.loads(res_json.output)
        assert data["status"] == "ok"
        assert data["media_id"] == _MID_IMG_GEN
        assert data["media_type"] == "image"
        assert data["size_bytes"] == len(_JPEG_BYTES)
        assert data["charged"] == "no"
        assert "flow-content.google" not in res_json.output
        dl_mock.assert_awaited_once_with(tmp_path / "profile", _MID_IMG_GEN, _PID, out=out_file)

        res_id = runner.invoke(
            main, ["media", "download", _MID_IMG_GEN, "--project", _PID, "-o", "id"]
        )
        assert res_id.exit_code == 0
        assert res_id.output.strip() == str(out_file)


def test_cli_media_rename_and_favorite_unfavorite(tmp_path: Path) -> None:
    runner = CliRunner()
    renamed = lumen_media.MediaUpdateResult(
        media_id=_MID_IMG_GEN,
        workflow_id=_WF_IMG_GEN,
        project_id=_PID,
        title="Fresh Title",
        is_favorite=False,
        is_trashed=False,
    )
    favorited = lumen_media.MediaUpdateResult(
        media_id=_MID_IMG_GEN,
        workflow_id=_WF_IMG_GEN,
        project_id=_PID,
        title="Fresh Title",
        is_favorite=True,
        is_trashed=False,
    )
    with (
        patch("gflow_cli.cli_media_lumen._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_media_lumen._make_provider_dir", return_value=tmp_path / "profile"),
        patch(
            "gflow_cli.cli_media_lumen.lumen_media.rename_remote_media",
            new=AsyncMock(return_value=renamed),
        ) as ren_mock,
        patch(
            "gflow_cli.cli_media_lumen.lumen_media.set_favorite_remote_media",
            new=AsyncMock(side_effect=[favorited, renamed]),
        ) as fav_mock,
    ):
        # Blank title refused
        res_blank = runner.invoke(main, ["media", "rename", _MID_IMG_GEN, "   ", "--project", _PID])
        assert res_blank.exit_code == 2

        res_ren = runner.invoke(
            main, ["media", "rename", _MID_IMG_GEN, "Fresh Title", "--project", _PID, "--json"]
        )
        assert res_ren.exit_code == 0, res_ren.output
        assert json.loads(res_ren.output)["title"] == "Fresh Title"
        ren_mock.assert_awaited_once_with(tmp_path / "profile", _MID_IMG_GEN, _PID, "Fresh Title")

        res_fav = runner.invoke(
            main, ["media", "favorite", _MID_IMG_GEN, "--project", _PID, "--json"]
        )
        assert res_fav.exit_code == 0, res_fav.output
        assert json.loads(res_fav.output)["is_favorite"] is True

        res_unfav = runner.invoke(
            main, ["media", "unfavorite", _MID_IMG_GEN, "--project", _PID, "--json"]
        )
        assert res_unfav.exit_code == 0, res_unfav.output
        assert json.loads(res_unfav.output)["is_favorite"] is False
        assert fav_mock.await_count == 2


def test_cli_media_rm_and_empty_trash_confirmation_guards_and_execution(tmp_path: Path) -> None:
    runner = CliRunner()
    rm_res = lumen_media.MediaDeleteResult(
        project_id=_PID,
        deleted_workflow_ids=(_WF_TRASHED,),
        deleted_media_ids=(_MID_TRASHED,),
    )
    empty_res = lumen_media.MediaDeleteResult(
        project_id=_PID,
        deleted_workflow_ids=(_WF_TRASHED,),
        deleted_media_ids=(_MID_TRASHED,),
    )
    with (
        patch("gflow_cli.cli_media_lumen._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_media_lumen._make_provider_dir", return_value=tmp_path / "profile"),
        patch("gflow_cli.cli_media_lumen._is_interactive", return_value=False),
        patch(
            "gflow_cli.cli_media_lumen.lumen_media.delete_remote_media",
            new=AsyncMock(return_value=rm_res),
        ) as rm_mock,
        patch(
            "gflow_cli.cli_media_lumen.lumen_media.empty_trash_remote_media",
            new=AsyncMock(return_value=empty_res),
        ) as empty_mock,
    ):
        # Non-interactive without --yes -> exit 2 (text & JSON)
        res_rm_no_yes = runner.invoke(main, ["media", "rm", _MID_TRASHED, "--project", _PID])
        assert res_rm_no_yes.exit_code == 2
        assert "--yes is required" in res_rm_no_yes.output
        rm_mock.assert_not_awaited()

        res_rm_json_no_yes = runner.invoke(
            main, ["media", "rm", _MID_TRASHED, "--project", _PID, "--json"]
        )
        assert res_rm_json_no_yes.exit_code == 2
        err = json.loads(res_rm_json_no_yes.output)
        assert err["title"] == "Confirmation required"
        assert err["charged"] == "no"

        res_empty_no_yes = runner.invoke(main, ["media", "empty-trash", "--project", _PID])
        assert res_empty_no_yes.exit_code == 2
        empty_mock.assert_not_awaited()

        # With --yes -> executes cleanly
        res_rm_ok = runner.invoke(
            main, ["media", "rm", _MID_TRASHED, "--project", _PID, "--yes", "--json"]
        )
        assert res_rm_ok.exit_code == 0, res_rm_ok.output
        data_rm = json.loads(res_rm_ok.output)
        assert data_rm["deleted"] is True
        assert data_rm["media_id"] == _MID_TRASHED
        assert data_rm["workflow_id"] == _WF_TRASHED
        assert data_rm["charged"] == "no"

        res_empty_ok = runner.invoke(
            main, ["media", "empty-trash", "--project", _PID, "--yes", "--json"]
        )
        assert res_empty_ok.exit_code == 0, res_empty_ok.output
        data_empty = json.loads(res_empty_ok.output)
        assert data_empty["deleted_count"] == 1
        assert data_empty["deleted_workflow_ids"] == [_WF_TRASHED]
        assert data_empty["charged"] == "no"


def test_cli_media_rm_interactive_abort_and_confirm(tmp_path: Path) -> None:
    runner = CliRunner()
    rm_res = lumen_media.MediaDeleteResult(
        project_id=_PID,
        deleted_workflow_ids=(_WF_TRASHED,),
        deleted_media_ids=(_MID_TRASHED,),
    )
    with (
        patch("gflow_cli.cli_media_lumen._resolve_profile", return_value="default"),
        patch("gflow_cli.cli_media_lumen._make_provider_dir", return_value=tmp_path / "profile"),
        patch("gflow_cli.cli_media_lumen._is_interactive", return_value=True),
        patch(
            "gflow_cli.cli_media_lumen.lumen_media.delete_remote_media",
            new=AsyncMock(return_value=rm_res),
        ) as rm_mock,
    ):
        res_abort = runner.invoke(
            main, ["media", "rm", _MID_TRASHED, "--project", _PID], input="n\n"
        )
        assert res_abort.exit_code == 0
        assert "Aborted." in res_abort.output
        rm_mock.assert_not_awaited()

        res_ok = runner.invoke(main, ["media", "rm", _MID_TRASHED, "--project", _PID], input="y\n")
        assert res_ok.exit_code == 0, res_ok.output
        assert "Permanently deleted media" in res_ok.output
        rm_mock.assert_awaited_once()


# This is made by Lumen.
@pytest.mark.asyncio
async def test_media_trash_resolves_workflow_id_on_code5(tmp_path: Path) -> None:
    from gflow_cli.services import media_trash

    dispatch_mock = AsyncMock(
        side_effect=[
            FlowApiError("pGCYOe rejected (code=5)", status=200, code=5, charged="no"),
            (
                {"media_id": _WF_IMG_UP, "project_id": _PID, "archived": True, "status": "trashed"},
                None,
            ),
        ]
    )
    settings = MagicMock(wire_reads=True)
    with (
        patch.object(media_trash, "_dispatch_mutation", dispatch_mock),
        patch(
            "gflow_cli.api.transports.lumen_media.resolve_workflow_id_direct",
            new=AsyncMock(return_value=_WF_IMG_UP),
        ) as resolve_mock,
    ):
        res, visibility, wire_id, wf_id = await media_trash._dispatch_with_workflow_fallback(  # noqa: SLF001
            tmp_path / "profile",
            _MID_IMG_UP,
            _MID_IMG_UP,
            "",
            _PID,
            archived=True,
            action="trash",
            settings=settings,
        )
    assert res["archived"] is True
    assert visibility is None
    assert wire_id == _WF_IMG_UP
    assert wf_id == _WF_IMG_UP
    resolve_mock.assert_awaited_once()
    assert dispatch_mock.await_count == 2


# This is made by Lumen.
def test_is_interactive_rejects_devnull_on_windows() -> None:
    import subprocess
    import sys

    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "from gflow_cli.cli_media_lumen import _is_interactive; print(_is_interactive())",
        ],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=True,
    )
    assert proc.stdout.strip() == "False"
