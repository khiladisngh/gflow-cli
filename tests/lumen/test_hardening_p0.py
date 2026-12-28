# pyright: reportPrivateUsage=false
"""Regression tests pinning all 7 P0 hardening fixes and shared wire guards.

# This is made by Lumen.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from click.testing import CliRunner

from gflow_cli import cli_agent_batch, cli_agent_chat
from gflow_cli.api import flow_wire
from gflow_cli.api.flow_wire import Tokens, WireFallbackReason, WireReadUnavailable
from gflow_cli.api.transports import (
    _lumen_video_poll,
    _lumen_wire,
    lumen_agent_batch,
    lumen_agent_chat,
    lumen_agent_threads,
    lumen_media,
    lumen_scene_extend,
    lumen_video_studio,
    lumen_video_upload,
)
from gflow_cli.api.transports._lumen_video_wire import VideoCreditQuote
from gflow_cli.api.transports.batchexecute import GenerationRecord
from gflow_cli.cli import main
from gflow_cli.config import Settings
from gflow_cli.errors import (
    AuthExpiredError,
    ConfigurationError,
    ContentPolicyError,
    InsufficientCreditsError,
    MediaDownloadError,
    ModelAccessDeniedError,
    ModelQuotaReachedError,
    NetworkError,
    RateLimitError,
    RpcResponseUnavailableError,
    TransportTimeoutError,
    UploadConsentRequiredError,
    WafRejectionError,
)

_PID = "11111111-1111-4111-8111-111111111111"
_TID = "22222222-2222-4222-8222-222222222222"
_MID_1 = "33333333-3333-4333-8333-333333333333"
_MID_2 = "44444444-4444-4444-8444-444444444444"
_MID_3 = "55555555-5555-4555-8555-555555555555"
_WF_1 = "66666666-6666-4666-8666-666666666666"
_WF_2 = "77777777-7777-4777-8777-777777777777"
_SID_1 = "88888888-8888-4888-8888-888888888888"


def _settings(tmp_path: Path) -> Settings:
    return Settings(_env_file=None, output_dir=tmp_path, wire_reads=True)  # pyright: ignore[reportCallIssue]


# ---------------------------------------------------------------------------
# P0-1: async video agent say --download polls until ready & attaches reconcile
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_p0_1_agent_say_download_waits_for_async_video_and_attaches_reconcile(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    pending_turn = lumen_agent_threads.AgentTurn(
        turn_index=1,
        turn_id="turn-1",
        state="completed",
        outputs=(
            lumen_agent_threads.AgentGeneratedOutput(
                media_id=_MID_1,
                workflow_id=_WF_1,
                media_type="video",
                status="pending",
            ),
        ),
    )
    ready_turn = lumen_agent_threads.AgentTurn(
        turn_index=1,
        turn_id="turn-1",
        state="completed",
        outputs=(
            lumen_agent_threads.AgentGeneratedOutput(
                media_id=_MID_1,
                workflow_id=_WF_1,
                media_type="video",
                status="success",
            ),
        ),
    )
    poll_calls = {"gn0bre": 0, "as29s": 0}
    as29s_ready = [
        _MID_1,
        _PID,
        _WF_1,
        None,
        None,
        [None],
        None,
        [
            [
                None,
                1,
                None,
                None,
                None,
                None,
                None,
                "clip",
                "https://flow-content.google/v1/ok.mp4",
            ],
        ],
    ]

    async def fake_page_rpc(_page: Any, rpcid: str, _payload: list[Any], **_kw: Any) -> Any:
        if rpcid == lumen_agent_threads.GET_THREAD_RPC:
            poll_calls["gn0bre"] += 1
            return [
                [_TID, ["", None, None, None, 1]],
                [
                    [
                        [["hi"]],
                        [],
                        [],
                        None,
                        2,
                        "turn-1",
                    ]
                ],
            ]
        if rpcid == lumen_media.GET_MEDIA_RPC:
            poll_calls["as29s"] += 1
            return as29s_ready
        raise AssertionError(rpcid)

    monkeypatch.setattr(lumen_agent_chat, "_page_rpc", fake_page_rpc)
    monkeypatch.setattr(lumen_agent_chat, "_ASYNC_OUTPUT_POLL_S", 0.0)
    monkeypatch.setattr(
        lumen_agent_threads,
        "parse_thread_detail",
        lambda _pid, _raw: lumen_agent_threads.AgentThreadDetail(
            thread=lumen_agent_threads.AgentThreadSummary(
                thread_id=_TID, project_id=_PID, title="T"
            ),
            turns=(ready_turn,),
        ),
    )
    waited = await lumen_agent_chat._wait_for_async_outputs_ready(
        MagicMock(),
        _PID,
        _TID,
        pending_turn,
        expected_turn_number=1,
        expected_turn_id="turn-1",
        budget_s=5.0,
    )
    assert waited.outputs[0].status == "success"
    assert poll_calls["gn0bre"] == 1
    assert poll_calls["as29s"] == 1

    # Download failure attaches completed_media_ids, charged, next_action=reconcile, retryable=False
    async def fail_dl(*_a: Any, **_kw: Any) -> Any:
        raise MediaDownloadError(detail="CDN reset", media_id=_MID_1)

    monkeypatch.setattr(lumen_agent_chat, "_download_turn_outputs", fail_dl)
    req = lumen_agent_chat.AgentSayRequest(
        prompt="make clip",
        project_id=_PID,
        download_dir=tmp_path / "dl",
    )
    turn_res = lumen_agent_chat.AgentSayResult(
        project_id=_PID,
        thread_id=_TID,
        turn_id="turn-1",
        turn_state="completed",
        status="completed",
        outputs=ready_turn.outputs,
        credits_approved=10,
    )
    with pytest.raises(MediaDownloadError) as caught:
        await lumen_agent_chat._run_download_for_result(
            tmp_path, req, turn_res, settings=_settings(tmp_path)
        )
    assert caught.value.completed_media_ids == [_MID_1]
    assert caught.value.charged == "yes"
    assert caught.value.next_action == "reconcile"
    assert caught.value.retryable is False


# ---------------------------------------------------------------------------
# P0-2 & P0-3: WebChannel mid-stream drop, kmcUncertain, __sm__ ErrorInfo refusals
# ---------------------------------------------------------------------------


def test_p0_2_and_p0_3_webchannel_refusals_and_drop_recovery() -> None:
    # kmcUncertain raises reconcile error (not exit 0)
    with pytest.raises(TransportTimeoutError) as kmc_err:
        lumen_agent_chat._raise_for_webchannel_failure(
            {"ok": False, "kmcUncertain": True, "fwdStatus": 200}, timeout_s=30.0
        )
    assert kmc_err.value.charged == "maybe"
    assert kmc_err.value.next_action == "reconcile"
    assert kmc_err.value.retryable is False

    # Dropped stream after fwdStatus=200 signals GN0Bre recovery instead of aborting
    should_recover = lumen_agent_chat._raise_for_webchannel_failure(
        {"ok": False, "fwdStatus": 200, "turnDone": False, "streamError": "network error"},
        timeout_s=120.0,
    )
    assert should_recover is True

    # in_progress turn state raises TransportTimeoutError(reconcile)
    with pytest.raises(TransportTimeoutError) as ip_err:
        lumen_agent_chat._resolve_turn_status(
            lumen_agent_threads.AgentTurn(turn_index=1, state="in_progress"),
            permissions=(),
            refused_permission_ids=frozenset(),
        )
    assert ip_err.value.charged == "maybe"
    assert ip_err.value.next_action == "reconcile"
    assert ip_err.value.retryable is False

    # __sm__ ErrorInfo: WAF (Exit 10), IP filter (Exit 5), daily quota (Exit 47)
    sm_waf = json.dumps(
        [
            "__sm__",
            [7, [["type.googleapis.com/google.rpc.ErrorInfo", ["PUBLIC_ERROR_UNUSUAL_ACTIVITY"]]]],
        ]
    )
    with pytest.raises(WafRejectionError) as waf_err:
        lumen_agent_chat._raise_for_webchannel_failure(
            {"ok": False, "fwdStatus": 200, "smFrames": [sm_waf]}, timeout_s=30.0
        )
    assert waf_err.value.retryable is False
    assert waf_err.value.next_action == "reconcile"

    sm_ip = json.dumps(
        [
            "__sm__",
            [
                3,
                [
                    [
                        "type.googleapis.com/google.rpc.ErrorInfo",
                        ["PUBLIC_ERROR_IMAGE_OUTPUT_IP_FILTER"],
                    ]
                ],
            ],
        ]
    )
    with pytest.raises(ContentPolicyError) as ip_pol_err:
        lumen_agent_chat._raise_for_webchannel_failure(
            {"ok": False, "fwdStatus": 200, "smFrames": [sm_ip]}, timeout_s=30.0
        )
    assert ip_pol_err.value.retryable is False

    sm_quota = json.dumps(
        [
            "__sm__",
            [
                8,
                [
                    [
                        "type.googleapis.com/google.rpc.ErrorInfo",
                        ["PUBLIC_ERROR_PER_MODEL_DAILY_QUOTA_REACHED_UPGRADEABLE"],
                    ]
                ],
            ],
        ]
    )
    with pytest.raises(ModelQuotaReachedError) as q_err:
        lumen_agent_chat._raise_for_webchannel_failure(
            {"ok": False, "fwdStatus": 200, "smFrames": [sm_quota]}, timeout_s=30.0
        )
    assert q_err.value.retryable is False

    # Init 403 WAF is uncharged + next_action="wait"
    with pytest.raises(WafRejectionError) as init_waf:
        lumen_agent_chat._raise_for_webchannel_failure(
            {"ok": False, "stage": "init", "status": 403, "fwdStatus": 0}, timeout_s=30.0
        )
    assert init_waf.value.charged == "no"
    assert init_waf.value.next_action == "wait"
    assert init_waf.value.retryable is False


def test_p0_6_cli_agent_say_exits_1_on_error_and_0_on_awaiting_approval(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(cli_agent_chat, "_resolve_profile", lambda _p: "demo")
    monkeypatch.setattr(cli_agent_chat, "_make_provider_dir", lambda _p: tmp_path)
    monkeypatch.setattr(cli_agent_batch, "_resolve_profile", lambda _p: "demo")
    monkeypatch.setattr(cli_agent_batch, "_make_provider_dir", lambda _p: tmp_path)
    runner = CliRunner()
    err_res = lumen_agent_chat.AgentSayResult(
        project_id=_PID, thread_id=_TID, status="error", turn_state="error"
    )
    monkeypatch.setattr(lumen_agent_chat, "say_agent", AsyncMock(return_value=err_res))
    r_err = runner.invoke(main, ["agent", "say", "hi there", "--project", _PID, "--json"])
    assert r_err.exit_code == 1, r_err.output

    await_res = lumen_agent_chat.AgentSayResult(
        project_id=_PID, thread_id=_TID, status="awaiting_approval", turn_state="completed"
    )
    monkeypatch.setattr(lumen_agent_chat, "say_agent", AsyncMock(return_value=await_res))
    r_await = runner.invoke(main, ["agent", "say", "hi there", "--project", _PID, "--json"])
    assert r_await.exit_code == 0, r_await.output

    batch_err = lumen_agent_batch.AgentBatchResult(status="failed", project_id=_PID)
    monkeypatch.setattr(lumen_agent_batch, "run_agent_batch", AsyncMock(return_value=batch_err))
    r_batch = runner.invoke(
        main, ["agent", "batch", "--project", _PID, "--prompt", "red mug", "--json"]
    )
    assert r_batch.exit_code == 1, r_batch.output


# ---------------------------------------------------------------------------
# P0-4 & P0-5: Kuhn-Munkres floor/dominance, failed outputs, turn-scoped stragglers, {{ref1}}
# ---------------------------------------------------------------------------


def test_p0_4_matcher_floor_dominance_and_failed_output_matching() -> None:
    items = (
        lumen_agent_batch.AgentBatchItem(id="a", prompt="Vintage brass telescope on velvet desk"),
        lumen_agent_batch.AgentBatchItem(id="b", prompt="Cobalt ceramic teacup beside orchid"),
    )
    unrelated = lumen_agent_threads.AgentGeneratedOutput(
        media_id=_MID_1,
        media_type="image",
        status="success",
        prompt="Snowy mountain cabin under aurora",
    )
    matched, unmatched = lumen_agent_batch.match_outputs_to_items(items, (unrelated,))
    assert matched == {}
    assert [u.media_id for u in unmatched] == [_MID_1]

    # Dominance rejection: out_1 strongly belongs to item 1, never stolen by item 0
    both_outs = (
        lumen_agent_threads.AgentGeneratedOutput(
            media_id=_MID_1,
            media_type="image",
            status="success",
            prompt="Cobalt ceramic teacup beside orchid with steam",
        ),
        lumen_agent_threads.AgentGeneratedOutput(
            media_id=_MID_2,
            media_type="image",
            status="success",
            prompt="Cobalt ceramic teacup with porcelain saucer",
        ),
    )
    m2, u2 = lumen_agent_batch.match_outputs_to_items(items, both_outs)
    assert 0 not in m2
    assert 1 in m2
    assert len(u2) == 1

    # Failed outputs matched first so surviving item does not steal another prompt's image
    failed_out = lumen_agent_threads.AgentGeneratedOutput(
        media_id=_MID_1,
        media_type="image",
        status="failed",
        prompt="Vintage brass telescope on velvet desk",
        error_message="IP filter",
    )
    ok_out = lumen_agent_threads.AgentGeneratedOutput(
        media_id=_MID_2,
        media_type="image",
        status="success",
        prompt="Cobalt ceramic teacup beside orchid",
    )
    matched_ok, failed_m, extra = lumen_agent_batch._match_chunk_with_failures(
        items, (failed_out, ok_out)
    )
    assert list(failed_m) == [0]
    assert list(matched_ok) == [1]
    assert extra == ()


def test_p0_5_pool_ref_escape_preserved() -> None:
    bound = lumen_agent_batch._bind_item_prompt_for_pool(
        "Use {ref1} and literal {{ref1}}",
        local_refs=("r2",),
        pooled_refs=("r1", "r2"),
    )
    assert bound == "Use {ref2} and literal {{ref1}}"


@pytest.mark.asyncio
async def test_p0_5_stragglers_scoped_to_turn_and_direct_gn0bre(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(lumen_agent_batch, "_STRAGGLER_POLL_DELAYS_S", (0.0,))
    old_turn = lumen_agent_threads.AgentTurn(
        turn_index=1,
        turn_id="turn-old",
        state="completed",
        outputs=(
            lumen_agent_threads.AgentGeneratedOutput(
                media_id=_MID_3, media_type="image", status="success", prompt="old turn img"
            ),
        ),
    )
    new_turn = lumen_agent_threads.AgentTurn(
        turn_index=2,
        turn_id="turn-new",
        state="completed",
        outputs=(
            lumen_agent_threads.AgentGeneratedOutput(
                media_id=_MID_1, media_type="image", status="success", prompt="new img 1"
            ),
            lumen_agent_threads.AgentGeneratedOutput(
                media_id=_MID_2, media_type="image", status="failed", error_message="filtered"
            ),
        ),
    )
    detail = lumen_agent_threads.AgentThreadDetail(
        thread=lumen_agent_threads.AgentThreadSummary(thread_id=_TID, project_id=_PID, title="T"),
        turns=(old_turn, new_turn),
    )
    direct_mock = AsyncMock(return_value=detail)
    monkeypatch.setattr(lumen_agent_threads, "get_agent_thread_detail_direct", direct_mock)
    monkeypatch.setattr(
        lumen_agent_threads,
        "get_agent_thread",
        AsyncMock(side_effect=AssertionError("must not call mrlkwd-backed get_agent_thread")),
    )
    recovered = await lumen_agent_batch._recover_thread_stragglers(
        tmp_path,
        _PID,
        _TID,
        turn_id="turn-new",
        expected_count=2,
        existing=(new_turn.outputs[0],),
        seen_media_ids={_MID_1},
        settings=_settings(tmp_path),
    )
    assert [o.media_id for o in recovered] == [_MID_1, _MID_2]
    assert recovered[1].status == "failed"
    direct_mock.assert_awaited_once()


# ---------------------------------------------------------------------------
# Step 1.4: Studio spend/security fixes + _lumen_wire double-write guard
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_video_poll_and_submit_attempt_hardening(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Post-submit jwpduf NetworkError attaches reconcile + completed_media_ids
    async def fail_poll(_rpc: str, _payload: object) -> str:
        raise NetworkError(detail="boom", status=503, route="batchexecute:jwpduf")

    with pytest.raises(NetworkError) as poll_err:
        await _lumen_video_poll._poll_jwpduf(fail_poll, _WF_1, timeout_s=0.0, interval_s=0.0)
    assert poll_err.value.charged == "maybe"
    assert poll_err.value.next_action == "reconcile"
    assert poll_err.value.retryable is False
    assert poll_err.value.completed_media_ids == [_WF_1]

    # Post-DONE download failure attaches charged="yes", reconcile, completed_media_ids
    rec = GenerationRecord(workflow_id=_WF_1, project_id=_PID, media_id=_MID_1, status=3)

    async def fake_as29s(_rpc: str, _payload: object) -> str:
        body = json.dumps(
            [
                _WF_1,
                _PID,
                _MID_1,
                None,
                None,
                [None, None, None, None, None, None, None, None, [3]],
                None,
                [
                    [
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        f"https://flow-content.google/video/{_WF_1}",
                    ]
                ],
            ]
        )
        return f')]}}\'\n\n10\n[["wrb.fr","as29s",{json.dumps(body)}]]\n'

    transport = httpx.MockTransport(lambda _req: httpx.Response(500, text="fail"))
    async with httpx.AsyncClient(transport=transport) as http:
        with pytest.raises(MediaDownloadError) as dl_err:
            await _lumen_video_poll._fetch_verified_mp4(http, fake_as29s, rec)
    assert dl_err.value.charged == "yes"
    assert dl_err.value.next_action == "reconcile"
    assert dl_err.value.retryable is False
    assert dl_err.value.completed_media_ids == [_WF_1]

    # _LumenVideoSubmitAttempt exempts ModelQuotaReachedError & ModelAccessDeniedError
    forget_mock = MagicMock()
    monkeypatch.setattr(flow_wire, "forget_tokens", forget_mock)
    for exc_cls in (ModelQuotaReachedError, ModelAccessDeniedError):
        attempt = _lumen_video_poll._LumenVideoSubmitAttempt(
            "YhhmEf", "video", tmp_path, MagicMock()
        )
        attempt.sent = True
        with pytest.raises(exc_cls):
            async with attempt:
                raise exc_cls("refused", charged="no")
    assert forget_mock.call_count == 2


def test_video_insufficient_credits_and_extend_40s_without_source_duration() -> None:
    quote = VideoCreditQuote(
        operation="t2v",
        rpc_id="YhhmEf",
        family_id="macaron_cookie",
        wire_key="omni_1_2",
        aspect="9:16",
        aspect_slot=1,
        resolution="720p",
        resolution_code=1,
        duration_s=10,
        quantity=1,
        unit_credits=20,
        total_credits=20,
        service_tier=3,
        account_credits=5,
        max_refs=None,
    )
    with pytest.raises(InsufficientCreditsError) as err:
        lumen_video_studio.enforce_video_credit_budget(quote, max_credits=50)
    assert err.value.charged == "no"
    assert err.value.next_action == "wait"

    # Unconditionally enforces 40s ceiling even when source_duration_s is None
    with pytest.raises(ConfigurationError, match="40s"):
        lumen_scene_extend.validate_extend_cumulative_duration(
            source_duration_s=None,
            segment_duration_s=10,
            segment_count=5,
            is_in_place=True,
        )


@pytest.mark.asyncio
async def test_lumen_wire_write_rpc_no_double_write_on_read_timeout(tmp_path: Path) -> None:
    mock_http = AsyncMock(spec=httpx.AsyncClient)
    mock_http.post.side_effect = httpx.ReadTimeout("read timed out")
    with (
        patch.object(
            flow_wire, "shell_tokens", AsyncMock(return_value=Tokens(at="t", fsid="1", bl="boq"))
        ),
        pytest.raises(RpcResponseUnavailableError) as caught,
    ):
        await _lumen_wire.direct_rpc(
            mock_http,
            tmp_path,
            {},
            "Uxbujd",
            [],
            source_path=f"/project/{_PID}",
            is_write=True,
        )
    assert caught.value.charged == "no"
    assert caught.value.next_action == "reconcile"

    # ConnectError before send STILL allows Playwright fallback
    mock_http.post.side_effect = httpx.ConnectError("refused")
    with (
        patch.object(
            flow_wire, "shell_tokens", AsyncMock(return_value=Tokens(at="t", fsid="1", bl="boq"))
        ),
        pytest.raises(WireReadUnavailable) as fb,
    ):
        await _lumen_wire.direct_rpc(
            mock_http,
            tmp_path,
            {},
            "Uxbujd",
            [],
            source_path=f"/project/{_PID}",
            is_write=True,
        )
    assert fb.value.reason == WireFallbackReason.NETWORK


def test_lumen_wire_redaction_fife_upgrade_and_error_classification() -> None:
    assert _lumen_wire.redact_error_text("<!DOCTYPE html><body>oops</body>") == (
        "<HTML error body omitted>"
    )
    assert "[redacted-media-url]" in _lumen_wire.redact_error_text(
        "see https://lh4.googleusercontent.com/abc=s512 and https://rr1.googlevideo.com/v"
    )
    assert (
        _lumen_wire.upgrade_fife_image_url("https://lh3.googleusercontent.com/asb/tok123")
        == "https://lh3.googleusercontent.com/asb/tok123=s0"
    )
    assert (
        _lumen_wire.upgrade_fife_image_url("https://lh3.googleusercontent.com/abc=s512")
        == "https://lh3.googleusercontent.com/abc=s0"
    )
    # 401 -> AuthExpiredError; gRPC 16 -> AuthExpiredError; gRPC 8 -> RateLimitError(wait)
    with pytest.raises(AuthExpiredError) as e401:
        _lumen_wire.check_http_status(401, "Zzl0ze", direct=True)
    assert e401.value.next_action == "reauth"

    err_16 = ')]}\'\n\n10\n[["wrb.fr","Zzl0ze",null,null,null,[16],"generic"]]\n'
    with pytest.raises(AuthExpiredError):
        _lumen_wire.decode_rpc_body("Zzl0ze", err_16, http_status=200, direct=True)

    err_8 = ')]}\'\n\n10\n[["wrb.fr","Zzl0ze",null,null,null,[8],"generic"]]\n'
    with pytest.raises(RateLimitError) as e8:
        _lumen_wire.decode_rpc_body("Zzl0ze", err_8, http_status=200, direct=True)
    assert e8.value.next_action == "wait"

    # Video upload 403 distinguishes WAF vs consent
    with pytest.raises(WafRejectionError) as u_waf:
        lumen_video_upload._check_upload_status(
            403,
            headers={},
            direct=True,
            profile_dir=Path("."),
            body="PUBLIC_ERROR_UNUSUAL_ACTIVITY",
        )
    assert u_waf.value.retryable is False
    with pytest.raises(UploadConsentRequiredError):
        lumen_video_upload._check_upload_status(
            403, headers={}, direct=True, profile_dir=Path("."), body="consent required"
        )


def test_media_asb_s0_upscaled_video_preference_and_webm_magic() -> None:
    # Image /asb/ path upgrades to =s0 instead of being dropped
    img_row = [
        _MID_1,
        _PID,
        _WF_1,
        None,
        None,
        [None],
        [[None] * 13 + ["https://lh3.googleusercontent.com/asb/imgtok"]],
    ]
    img_target = lumen_media.parse_get_media_response(img_row)
    assert img_target.download_url == "https://lh3.googleusercontent.com/asb/imgtok=s0"

    # Video prefers upscaled (7, 4, 2) over base 720p (7, 0, 8)
    vid_row = [
        _MID_2,
        _PID,
        _WF_2,
        None,
        None,
        [None],
        None,
        [
            [None] * 8 + ["https://flow-content.google/video/base720.mp4"],
            None,
            None,
            None,
            [None, None, "https://flow-content.google/video/upscaled4k.mp4"],
        ],
    ]
    vid_target = lumen_media.parse_get_media_response(vid_row)
    assert vid_target.download_url == "https://flow-content.google/video/upscaled4k.mp4"

    # WebM EBML header supported alongside MP4 ftyp
    ext, mime = lumen_media._detect_media_extension(
        b"\x1a\x45\xdf\xa3\x9f\x42\x86\x81\x01\x42\xf7\x81\x01\x00\x00\x00",
        media_type="video",
        content_type="video/webm",
        fallback_mime=None,
    )
    assert (ext, mime) == (".webm", "video/webm")


@pytest.mark.asyncio
async def test_scotty_direct_stream_chunks_resumes_from_query_offset(tmp_path: Path) -> None:
    clip = tmp_path / "sample.mp4"
    clip.write_bytes(b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00" + b"A" * 100)
    validated = lumen_video_upload.validate_video_upload_file(clip)
    seen_commands: list[tuple[str, str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cmd = request.headers.get("x-goog-upload-command", "")
        off = request.headers.get("x-goog-upload-offset")
        seen_commands.append((cmd, off))
        if len(seen_commands) == 1:
            raise httpx.ReadTimeout("drop mid-chunk")
        if cmd == "query":
            return httpx.Response(
                200,
                headers={"x-goog-upload-status": "active", "x-goog-upload-size-received": "64"},
            )
        return httpx.Response(
            200,
            headers={"x-goog-upload-status": "final"},
            text=json.dumps({"mediaId": _MID_1, "workflow": {"name": _WF_1}}),
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        text = await lumen_video_upload._direct_stream_chunks(
            http,
            f"https://flow.google.com/upload/v1/flow/upload/video/{_PID}/session",
            common={"origin": "https://flow.google.com"},
            validated=validated,
            step=64,
            profile_dir=tmp_path,
        )
    assert _MID_1 in text
    assert seen_commands == [
        ("upload", "0"),
        ("query", None),
        ("upload, finalize", "64"),
    ]
