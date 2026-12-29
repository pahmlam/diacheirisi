"""Tests for FakeReplayAdapter replaying P0 fixtures, steer errors, timeouts, and approvals."""

import asyncio
from pathlib import Path

import pytest

from diacheirisi.codex_adapter._fake_scenarios import (
    FakeScenarioConfig,
    FakeTurnScript,
    load_fixture_inbound_frames,
)
from diacheirisi.codex_adapter._wire import build_thread_start_params, build_turn_start_params
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import (
    Decision,
    RuntimeEvent,
    SteerInput,
    ThreadSpec,
    TurnInput,
)
from diacheirisi.schemas.enums import ApprovalDecisionChoice
from diacheirisi.schemas.errors import TurnNotActiveError, UnknownOutcomeError

_FIXTURES_DIR = Path(__file__).resolve().parents[2] / "fixtures" / "codex" / "0.179.0"


# Verify FakeReplayAdapter replays all 14 P0 fixtures with generation tags preserved.
async def test_replays_all_14_p0_fixtures() -> None:
    fixture_files = sorted(_FIXTURES_DIR.glob("*.jsonl"))
    assert len(fixture_files) == 14

    for fixture_path in fixture_files:
        adapter = FakeReplayAdapter()
        await adapter.connect()
        expected_frames = load_fixture_inbound_frames(fixture_path)
        replayed_count = await adapter.replay_fixture(fixture_path)
        assert replayed_count == len(expected_frames)
        await adapter.disconnect()

        collected: list[RuntimeEvent] = []
        async for event in adapter.events():
            if event.kind != "eof":
                collected.append(event)
        assert len(collected) == len(expected_frames)
        assert all(ev.connection_generation == 1 for ev in collected)


# Verify thread/start and turn/start wire payloads explicitly bind approvalsReviewer='user'.
def test_wire_params_bind_approvals_reviewer_user() -> None:
    thread_spec = ThreadSpec(cwd="/tmp/repo")
    turn_input = TurnInput(text="Inspect repository")
    assert thread_spec.approvals_reviewer == "user"
    assert turn_input.approvals_reviewer == "user"

    thread_params = build_thread_start_params(thread_spec)
    turn_params = build_turn_start_params("thr_123", turn_input)
    assert thread_params["approvalsReviewer"] == "user"
    assert turn_params["approvalsReviewer"] == "user"


# Verify AC-16 allows active steer and raises TurnNotActiveError on wrong or ended turn IDs.
async def test_ac16_stale_steer_raises_turn_not_active() -> None:
    adapter = FakeReplayAdapter(scripts=[FakeTurnScript(wait_before_complete_seconds=0.05)])
    await adapter.connect()
    thread_ref = await adapter.start_thread(ThreadSpec(cwd="/tmp/repo"))
    turn_ref = await adapter.start_turn(thread_ref, TurnInput(text="Run task"))

    active_receipt = await adapter.steer_turn(
        turn_ref,
        SteerInput(text="Focus on tests", expected_turn_id=turn_ref.turn_id),
    )
    assert active_receipt.accepted is True

    with pytest.raises(TurnNotActiveError) as wrong_exc:
        await adapter.steer_turn(
            turn_ref,
            SteerInput(text="Stale steer", expected_turn_id="trn_wrong_id"),
        )
    assert wrong_exc.value.code == "TURN_NOT_ACTIVE"
    assert wrong_exc.value.http_status == 409

    # Wait for turn completion before steering with the now-ended turn ID.
    async for event in adapter.events():
        if event.method == "turn/completed" and event.turn_id == turn_ref.turn_id:
            break

    with pytest.raises(TurnNotActiveError) as ended_exc:
        await adapter.steer_turn(
            turn_ref,
            SteerInput(text="Too late", expected_turn_id=turn_ref.turn_id),
        )
    assert ended_exc.value.code == "TURN_NOT_ACTIVE"
    await adapter.disconnect()


# Verify simulated RPC timeouts raise UnknownOutcomeError rather than retrying blindly.
async def test_timeout_raises_unknown_outcome_without_retry() -> None:
    adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(timeout_methods=frozenset({"turn/start"}))
    )
    await adapter.connect()
    thread_ref = await adapter.start_thread(ThreadSpec(cwd="/tmp/repo"))

    with pytest.raises(UnknownOutcomeError) as exc_info:
        await adapter.start_turn(thread_ref, TurnInput(text="Hello"))
    assert exc_info.value.code == "UNKNOWN_OUTCOME"
    assert exc_info.value.http_status == 503
    await adapter.disconnect()


# Verify allow-once and deny approval responses return receipts and reject stale generations.
async def test_approval_allow_once_and_deny_receipts() -> None:
    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(approval_required=True),
            FakeTurnScript(approval_required=True),
        ]
    )
    await adapter.connect()
    thread_ref = await adapter.start_thread(ThreadSpec(cwd="/tmp/repo"))

    stale_request_ref = None
    for choice in (ApprovalDecisionChoice.ALLOW_ONCE, ApprovalDecisionChoice.DENY):
        turn_ref = await adapter.start_turn(thread_ref, TurnInput(text="Execute command"))
        req_event: RuntimeEvent | None = None
        async for event in adapter.events():
            if event.kind == "server_request":
                req_event = event
                break
        assert req_event is not None and req_event.request_ref is not None
        stale_request_ref = req_event.request_ref
        receipt = await adapter.respond_to_request(
            req_event.request_ref,
            Decision(choice=choice, reason=f"test {choice.value}"),
        )
        assert receipt.accepted is True
        assert receipt.connection_generation == 1

        seen_resolved = False
        seen_completed = False
        async for event in adapter.events():
            if event.method == "serverRequest/resolved":
                seen_resolved = True
            if event.method == "turn/completed" and event.turn_id == turn_ref.turn_id:
                seen_completed = True
                break
        assert seen_resolved is True
        assert seen_completed is True

    await adapter.disconnect()
    await adapter.connect()
    assert stale_request_ref is not None
    with pytest.raises(UnknownOutcomeError):
        await adapter.respond_to_request(
            stale_request_ref,
            Decision(choice=ApprovalDecisionChoice.ALLOW_ONCE),
        )
    await asyncio.sleep(0)
    await adapter.disconnect()
