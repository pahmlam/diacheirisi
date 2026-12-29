"""Tests for Phase 2 FakeReplayAdapter concurrency (AC-04), review scripts (AC-26), exec."""

from __future__ import annotations

import asyncio
import json

from diacheirisi.codex_adapter._fake_scenarios import (
    FakeScenarioConfig,
    FakeTurnScript,
    FakeUsageStep,
)
from diacheirisi.codex_adapter._wire import as_dict
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import (
    CommandResult,
    Decision,
    RuntimeEvent,
    SandboxedCommandSpec,
    ThreadSpec,
    TurnInput,
)
from diacheirisi.schemas.enums import ApprovalDecisionChoice


# Verify AC-04 concurrent independent threads maintain isolated usage counters and event streams.
async def test_ac04_concurrent_threads_isolated_counters_and_streams() -> None:
    adapter = FakeReplayAdapter()
    adapter.enqueue_script_for(
        "wt_alpha",
        FakeTurnScript(
            usage_steps=(
                FakeUsageStep(input_tokens=100, cached_input_tokens=20, output_tokens=10),
            ),
            agent_text="ALPHA_DONE",
            wait_before_complete_seconds=0.02,
        ),
    )
    adapter.enqueue_script_for(
        "wt_beta",
        FakeTurnScript(
            usage_steps=(
                FakeUsageStep(input_tokens=500, cached_input_tokens=50, output_tokens=50),
            ),
            agent_text="BETA_DONE",
            wait_before_complete_seconds=0.01,
        ),
    )

    await adapter.connect()
    thr_a = await adapter.start_thread(ThreadSpec(cwd="/tmp/wt_alpha"))
    thr_b = await adapter.start_thread(ThreadSpec(cwd="/tmp/wt_beta"))

    turn_a, turn_b = await asyncio.gather(
        adapter.start_turn(thr_a, TurnInput(text="work alpha")),
        adapter.start_turn(thr_b, TurnInput(text="work beta")),
    )

    completed_turns: set[str] = set()
    events_by_thread: dict[str, list[RuntimeEvent]] = {thr_a.thread_id: [], thr_b.thread_id: []}
    async for ev in adapter.events():
        if ev.thread_id in events_by_thread:
            events_by_thread[ev.thread_id].append(ev)
        if ev.method == "turn/completed" and ev.turn_id is not None:
            completed_turns.add(ev.turn_id)
            if completed_turns == {turn_a.turn_id, turn_b.turn_id}:
                break

    # Each thread receives only its own turn/usage/agentMessage events without mixing.
    for thr_id, turn_id, expected_text, expected_total in (
        (thr_a.thread_id, turn_a.turn_id, "ALPHA_DONE", 110),
        (thr_b.thread_id, turn_b.turn_id, "BETA_DONE", 550),
    ):
        evs = events_by_thread[thr_id]
        assert {e.turn_id for e in evs if e.turn_id is not None} == {turn_id}
        usage_evs = [e for e in evs if e.method == "thread/tokenUsage/updated"]
        assert len(usage_evs) == 1
        params = as_dict(usage_evs[0].payload.get("params")) or {}
        usage = as_dict(params.get("tokenUsage")) or {}
        total = as_dict(usage.get("total")) or {}
        assert total.get("totalTokens") == expected_total
        msg_evs = [
            e
            for e in evs
            if e.method == "item/completed"
            and (as_dict((as_dict(e.payload.get("params")) or {}).get("item")) or {}).get("type")
            == "agentMessage"
        ]
        assert len(msg_evs) == 1
        item = as_dict((as_dict(msg_evs[0].payload.get("params")) or {}).get("item")) or {}
        assert item.get("text") == expected_text

    # Resuming thread A emits only thread A's cumulative usage (110), unaffected by thread B.
    await adapter.resume_thread(thr_a)
    resume_usage: RuntimeEvent | None = None
    async for ev in adapter.events():
        if ev.method == "thread/tokenUsage/updated":
            resume_usage = ev
            break
    assert resume_usage is not None and resume_usage.thread_id == thr_a.thread_id
    r_params = as_dict(resume_usage.payload.get("params")) or {}
    r_total = as_dict((as_dict(r_params.get("tokenUsage")) or {}).get("total")) or {}
    assert r_total.get("totalTokens") == 110
    await adapter.disconnect()


# Verify interleaved approval requests across concurrent threads resolve independently.
async def test_interleaved_approvals_across_concurrent_threads() -> None:
    adapter = FakeReplayAdapter()
    adapter.enqueue_script_for(
        "repo_one",
        FakeTurnScript(approval_required=True, approval_command="pytest tests/one"),
    )
    adapter.enqueue_script_for(
        "repo_two",
        FakeTurnScript(approval_required=True, approval_command="pytest tests/two"),
    )

    await adapter.connect()
    thr1 = await adapter.start_thread(ThreadSpec(cwd="/tmp/repo_one"))
    thr2 = await adapter.start_thread(ThreadSpec(cwd="/tmp/repo_two"))

    turn1 = await adapter.start_turn(thr1, TurnInput(text="run one"))
    turn2 = await adapter.start_turn(thr2, TurnInput(text="run two"))

    pending_reqs: dict[str, RuntimeEvent] = {}
    async for ev in adapter.events():
        if ev.kind == "server_request" and ev.thread_id is not None:
            pending_reqs[ev.thread_id] = ev
            if len(pending_reqs) == 2:
                break

    # Respond out-of-order: thread 2 first (DENY), then thread 1 (ALLOW_ONCE).
    ref2 = pending_reqs[thr2.thread_id].request_ref
    ref1 = pending_reqs[thr1.thread_id].request_ref
    assert ref2 is not None and ref1 is not None

    rec2 = await adapter.respond_to_request(ref2, Decision(choice=ApprovalDecisionChoice.DENY))
    rec1 = await adapter.respond_to_request(
        ref1, Decision(choice=ApprovalDecisionChoice.ALLOW_ONCE)
    )
    assert rec2.accepted is True and rec1.accepted is True

    done_turns: set[str] = set()
    async for ev in adapter.events():
        if ev.method == "turn/completed" and ev.turn_id is not None:
            done_turns.add(ev.turn_id)
            if done_turns == {turn1.turn_id, turn2.turn_id}:
                break
    await adapter.disconnect()


# Verify AC-26 enqueue_review_script emits structured JSON and malformed JSON without mixing FIFO.
async def test_ac26_enqueue_review_script_and_keyed_routing() -> None:
    adapter = FakeReplayAdapter(
        scripts=[FakeTurnScript(agent_text="WORKER_FIFO")],
    )
    adapter.enqueue_review_script(
        FakeTurnScript(
            structured_output={
                "summary": "Review passed cleanly",
                "findings": [
                    {
                        "id": "F1",
                        "severity": "LOW",
                        "file": "src/app.py",
                        "line": 12,
                        "description": "Minor style note",
                    }
                ],
            }
        )
    )
    adapter.enqueue_review_script(FakeTurnScript(structured_output="{malformed-json"))

    await adapter.connect()
    thr = await adapter.start_thread(ThreadSpec(cwd="/tmp/review_repo"))

    # Review turn (output_schema set) must consume review scripts, leaving FIFO worker script.
    review_schema: dict[str, object] = {"type": "object", "required": ["summary", "findings"]}
    r1 = await adapter.start_turn(
        thr,
        TurnInput(text="Review candidate 1", output_schema=review_schema),
    )
    r1_text = ""
    async for ev in adapter.events():
        if ev.method == "item/completed" and ev.turn_id == r1.turn_id:
            item = as_dict((as_dict(ev.payload.get("params")) or {}).get("item")) or {}
            if item.get("type") == "agentMessage":
                r1_text = str(item.get("text", ""))
        if ev.method == "turn/completed" and ev.turn_id == r1.turn_id:
            break
    parsed_r1 = json.loads(r1_text)
    assert parsed_r1["summary"] == "Review passed cleanly"
    assert parsed_r1["findings"][0]["severity"] == "LOW"

    # Second review turn yields malformed JSON so ReviewerService error paths can be tested.
    r2 = await adapter.start_turn(
        thr,
        TurnInput(text="Review candidate 2", output_schema=review_schema),
    )
    r2_text = ""
    async for ev in adapter.events():
        if ev.method == "item/completed" and ev.turn_id == r2.turn_id:
            item = as_dict((as_dict(ev.payload.get("params")) or {}).get("item")) or {}
            if item.get("type") == "agentMessage":
                r2_text = str(item.get("text", ""))
        if ev.method == "turn/completed" and ev.turn_id == r2.turn_id:
            break
    assert r2_text == "{malformed-json"

    # Worker turn without output_schema still receives the untouched FIFO worker script.
    w1 = await adapter.start_turn(thr, TurnInput(text="Regular worker turn"))
    w1_text = ""
    async for ev in adapter.events():
        if ev.method == "item/completed" and ev.turn_id == w1.turn_id:
            item = as_dict((as_dict(ev.payload.get("params")) or {}).get("item")) or {}
            if item.get("type") == "agentMessage":
                w1_text = str(item.get("text", ""))
        if ev.method == "turn/completed" and ev.turn_id == w1.turn_id:
            break
    assert w1_text == "WORKER_FIFO"
    await adapter.disconnect()


# Verify AC-25/AC-61 FakeReplayAdapter supports both synchronous and asynchronous exec_handler.
async def test_ac25_ac61_sync_and_async_exec_handlers() -> None:
    seen_sync: list[SandboxedCommandSpec] = []

    # Synchronous exec handler simulating passing sandboxed gate command.
    def _sync_exec(spec: SandboxedCommandSpec) -> CommandResult:
        seen_sync.append(spec)
        return CommandResult(
            exit_code=0,
            stdout="12 passed\n",
            stderr="",
            executor="runtime-sandboxed",
        )

    sync_adapter = FakeReplayAdapter(config=FakeScenarioConfig(exec_handler=_sync_exec))
    await sync_adapter.connect()
    sync_res = await sync_adapter.exec_command(
        SandboxedCommandSpec(command=("pytest", "-q"), cwd="/tmp/wt", read_only=True)
    )
    assert sync_res.exit_code == 0
    assert sync_res.stdout == "12 passed\n"
    assert len(seen_sync) == 1 and seen_sync[0].read_only is True
    await sync_adapter.disconnect()

    # Asynchronous exec handler simulating failing/timed-out sandboxed command.
    async def _async_exec(spec: SandboxedCommandSpec) -> CommandResult:
        await asyncio.sleep(0)
        return CommandResult(
            exit_code=124 if "sleep" in spec.command else 1,
            stdout="",
            stderr="Command failed",
            timed_out="sleep" in spec.command,
            executor="runtime-sandboxed",
        )

    async_adapter = FakeReplayAdapter(config=FakeScenarioConfig(exec_handler=_async_exec))
    await async_adapter.connect()
    fail_res = await async_adapter.exec_command(
        SandboxedCommandSpec(command=("ruff", "check"), cwd="/tmp/wt")
    )
    timeout_res = await async_adapter.exec_command(
        SandboxedCommandSpec(command=("sleep", "10"), cwd="/tmp/wt")
    )
    assert fail_res.exit_code == 1 and fail_res.timed_out is False
    assert timeout_res.exit_code == 124 and timeout_res.timed_out is True
    await async_adapter.disconnect()
