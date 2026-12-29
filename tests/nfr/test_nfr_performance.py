"""Automated NFR performance, scale, burst, and resource benchmark tests (AC-39)."""

from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path
from typing import cast

import httpx
import pytest

from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.core.state_machines import transition_task
from diacheirisi.core.usage import (
    TokenUsageSnapshot,
    apply_usage_snapshot,
    create_turn_usage_state,
)
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.enums import Severity, TaskStatus
from diacheirisi.schemas.events import EventEnvelope, EventScope
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.database import Database
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.events import EventRepository
from tests.nfr.synthetic_workload import percentile, seed_scale_database


# Pair an async HTTPX client using the app's fragment pairing URL.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    """Exchange one-time pairing fragment token for an authenticated session cookie."""
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Read current process RSS in megabytes from /proc/self/status or resource usage.
def _read_rss_mb() -> float:
    """Return current process resident set size in MiB."""
    status_path = Path("/proc/self/status")
    if status_path.is_file():
        for line in status_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("VmRSS:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    return int(parts[1]) / 1024.0
    import resource

    usage = resource.getrusage(resource.RUSAGE_SELF)
    return float(usage.ru_maxrss) / 1024.0


# Measure NFR-01: SSE delivery p95 latency <= 1,000 ms at 20 events/s across 2 clients.
@pytest.mark.nfr
async def test_nfr01_sse_latency_20eps_two_clients(tmp_path: Path) -> None:
    """Verify 20 events/s across 2 concurrent SSE subscribers delivers at p95 <= 1,000 ms."""
    db_path = tmp_path / "nfr01.sqlite"
    async with Database(db_path) as db:
        await apply_migrations(db)
        repo = EventRepository(db)
        broker = EventBroker(db, repo)

        emit_ns: dict[str, int] = {}
        client_latencies_ms: list[list[float]] = [[], []]
        target_events = 100

        async def _consume(idx: int) -> None:
            """Collect live SSE frames until target_events are observed."""
            async for frame in broker.subscribe(heartbeat_seconds=5.0):
                if frame.get("event") == "ping":
                    continue
                payload_obj = cast("object", json.loads(frame["data"]))
                if not isinstance(payload_obj, dict):
                    continue
                payload_map = cast("dict[str, object]", payload_obj)
                inner = payload_map.get("payload")
                if not isinstance(inner, dict):
                    continue
                inner_map = cast("dict[str, object]", inner)
                marker = inner_map.get("marker")
                if isinstance(marker, str) and marker in emit_ns:
                    recv_ns = time.perf_counter_ns()
                    client_latencies_ms[idx].append((recv_ns - emit_ns[marker]) / 1_000_000.0)
                    if len(client_latencies_ms[idx]) >= target_events:
                        return

        c1 = asyncio.create_task(_consume(0))
        c2 = asyncio.create_task(_consume(1))
        await asyncio.sleep(0.05)

        for i in range(target_events):
            marker = f"m_{i:04d}"
            emit_ns[marker] = time.perf_counter_ns()
            await broker.emit(
                event_type="runtime.item.agentMessage.delta",
                source="nfr01.producer",
                scope=EventScope(thread_id="thr_1", turn_id="trn_1", item_id="itm_1"),
                payload={"marker": marker, "delta": "x"},
            )
            await asyncio.sleep(0.05)

        await asyncio.wait_for(asyncio.gather(c1, c2), timeout=10.0)

    all_latencies = client_latencies_ms[0] + client_latencies_ms[1]
    assert len(all_latencies) == target_events * 2
    p95 = percentile(all_latencies, 95.0)
    assert p95 <= 1000.0, f"NFR-01 p95 latency {p95:.2f} ms exceeded 1000 ms"


# Measure NFR-02: 200 events/s x 30s burst volume (6,000 events), 0 lifecycle drops & stream.gap.
@pytest.mark.nfr
async def test_nfr02_burst_200eps_30s_zero_lifecycle_drops_and_gap_marker(
    tmp_path: Path,
) -> None:
    """Verify 6,000-event burst preserves all non-delta events and emits stream.gap on stall."""
    db_path = tmp_path / "nfr02.sqlite"
    async with Database(db_path) as db:
        await apply_migrations(db)
        repo = EventRepository(db)
        broker = EventBroker(db, repo, subscriber_queue_size=128)

        total_events = 6_000
        expected_lifecycle: set[int] = set()
        received_lifecycle: set[int] = set()
        received_total = 0

        async def _fast_subscriber() -> None:
            """Drain normal SSE subscriber ensuring zero lifecycle/approval/audit drops."""
            nonlocal received_total
            async for frame in broker.subscribe(heartbeat_seconds=5.0):
                evt_name = frame.get("event", "")
                if evt_name == "ping":
                    continue
                received_total += 1
                parsed = cast("dict[str, object]", json.loads(frame["data"]))
                payload = cast("dict[str, object]", parsed.get("payload", {}))
                if evt_name != "runtime.item.agentMessage.delta":
                    seq_idx = payload.get("idx")
                    if isinstance(seq_idx, int):
                        received_lifecycle.add(seq_idx)
                if payload.get("final") is True:
                    return

        fast_task = asyncio.create_task(_fast_subscriber())
        # Subscribe stalled client via one warmup frame, then stop reading to force overflow.
        stalled_gen = broker.subscribe(heartbeat_seconds=5.0)

        async def _pull_warmup() -> dict[str, str]:
            """Consume the initial warmup frame so stalled_gen stays subscribed."""
            return await anext(stalled_gen)

        stalled_warmup_task: asyncio.Task[dict[str, str]] = asyncio.create_task(_pull_warmup())
        await asyncio.sleep(0.02)
        await broker.emit(
            event_type="task.status.changed",
            source="nfr02.warmup",
            scope=EventScope(),
            payload={"warmup": True},
        )
        await asyncio.wait_for(stalled_warmup_task, timeout=2.0)

        # Persist 6,000 events in batched DB transactions and broadcast at >200 events/s.
        batch_size = 200
        for base in range(0, total_events, batch_size):
            envelopes: list[EventEnvelope] = []
            async with db.write_tx() as tx:
                for idx in range(base, min(total_events, base + batch_size)):
                    is_final = idx == total_events - 1
                    is_lifecycle = (idx % 10 == 0) or is_final
                    if is_lifecycle:
                        expected_lifecycle.add(idx)
                        evt_type = (
                            "approval.requested"
                            if idx % 30 == 0
                            else "audit.recorded"
                            if idx % 20 == 0
                            else "task.status.changed"
                        )
                    else:
                        evt_type = "runtime.item.agentMessage.delta"
                    env = await broker.emit_in_tx(
                        tx,
                        event_type=evt_type,
                        source="nfr02.burst",
                        scope=EventScope(thread_id="thr_b", turn_id="trn_b", item_id="itm_b"),
                        payload={"idx": idx, "delta": "d", "final": is_final},
                        severity=Severity.INFO,
                    )
                    if env is not None:
                        envelopes.append(env)
            for env in envelopes:
                broker.publish_envelope(env)
            await asyncio.sleep(0.005)

        await asyncio.wait_for(fast_task, timeout=15.0)
        assert expected_lifecycle.issubset(received_lifecycle), (
            f"Missing lifecycle events: {len(expected_lifecycle - received_lifecycle)}"
        )
        assert received_total > 0
        assert await repo.latest_seq() == total_events + 1

        # Stalled subscriber must emit stream.gap when overflowing on non-delta events.
        saw_gap = False
        async for frame in stalled_gen:
            if frame.get("event") == "stream.gap":
                gap_data = cast("dict[str, object]", json.loads(frame["data"]))
                gap_payload = cast("dict[str, object]", gap_data["payload"])
                assert gap_payload["resyncRequired"] is True
                assert int(cast("int", gap_payload["asOfSeq"])) == total_events + 1
                saw_gap = True
                break
        assert saw_gap, "Expected stream.gap marker for overflowed slow SSE subscriber"


# Measure NFR-03: API metadata query p95 <= 300 ms on 100,000-event database.
@pytest.mark.nfr
async def test_nfr03_api_metadata_p95_under_300ms_on_100k_events(tmp_path: Path) -> None:
    """Verify metadata API endpoints stay below p95 <= 300 ms on a 100k-event SQLite DB."""
    data_dir = tmp_path / "data"
    await seed_scale_database(data_dir / "diacheirisi.sqlite")
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing_urls.append,
    )

    endpoints = (
        "/api/v1/events?limit=100",
        "/api/v1/projects",
        "/api/v1/runs",
        "/api/v1/usage/prompts?pageSize=100",
    )
    timings: dict[str, list[float]] = {ep: [] for ep in endpoints}

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        for ep in endpoints:
            # Warmup request
            warm = await client.get(ep)
            assert warm.status_code == 200
            for _ in range(30):
                start_ns = time.perf_counter_ns()
                resp = await client.get(ep)
                elapsed_ms = (time.perf_counter_ns() - start_ns) / 1_000_000.0
                assert resp.status_code == 200
                timings[ep].append(elapsed_ms)

    for ep, samples in timings.items():
        p95 = percentile(samples, 95.0)
        assert p95 <= 300.0, f"NFR-03 {ep} p95={p95:.2f} ms exceeded 300 ms"


# Measure NFR-04: Scheduler ready evaluation <= 2,000 ms across 1,000-task DAG DB.
@pytest.mark.nfr
async def test_nfr04_scheduler_ready_eval_under_2s(tmp_path: Path) -> None:
    """Verify downstream task unlocks to READY within 2,000 ms across 1,000 tasks."""
    data_dir = tmp_path / "data"
    seed = await seed_scale_database(data_dir / "diacheirisi.sqlite")
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        upstream = await ctx.tasks.get_task(seed.trigger_upstream_task_id)
        assert upstream is not None
        async with ctx.db.write_tx() as tx:
            val_state = transition_task(upstream.status, TaskStatus.VALIDATING)
            updated = await ctx.tasks.update_task_status(
                tx, upstream.id, expected_version=upstream.version, status=val_state
            )
            rev_state = transition_task(updated.status, TaskStatus.REVIEWING)
            updated = await ctx.tasks.update_task_status(
                tx, upstream.id, expected_version=updated.version, status=rev_state
            )
            await_state = transition_task(updated.status, TaskStatus.AWAITING_ACCEPTANCE)
            updated = await ctx.tasks.update_task_status(
                tx, upstream.id, expected_version=updated.version, status=await_state
            )
            done_state = transition_task(updated.status, TaskStatus.COMPLETED)
            await ctx.tasks.update_task_status(
                tx, upstream.id, expected_version=updated.version, status=done_state
            )

        start_ns = time.perf_counter_ns()
        async with ctx.scheduler_service._schedule_lock:  # pyright: ignore[reportPrivateUsage]
            unlocked = await ctx.scheduler_service.evaluate_dependencies_and_ready(
                seed.trigger_run_id
            )
        elapsed_ms = (time.perf_counter_ns() - start_ns) / 1_000_000.0

        downstream = await ctx.tasks.get_task(seed.trigger_downstream_task_id)
        assert downstream is not None
        assert downstream.status is TaskStatus.READY
        assert unlocked >= 1
        assert elapsed_ms <= 2000.0, f"NFR-04 ready eval took {elapsed_ms:.2f} ms (>2000 ms)"


# Measure NFR-05: Scale pagination across 10 projects, 1,000 tasks, 100,000 events (AC-39).
@pytest.mark.nfr
async def test_nfr05_scale_10_projects_1000_tasks_100k_events(tmp_path: Path) -> None:
    """Verify paginated API queries cleanly cover 10 projects, 1,000 tasks, and 100k events."""
    data_dir = tmp_path / "data"
    seed = await seed_scale_database(data_dir / "diacheirisi.sqlite")
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing_urls.append,
    )

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)

        projects = (await client.get("/api/v1/projects")).json()["projects"]
        assert len(projects) == 10

        runs = (await client.get("/api/v1/runs")).json()["runs"]
        assert len(runs) == 10

        total_tasks = 0
        for proj in projects:
            proj_tasks = (await client.get(f"/api/v1/projects/{proj['id']}/tasks")).json()["tasks"]
            assert len(proj_tasks) == 100
            total_tasks += len(proj_tasks)
        assert total_tasks == 1000

        # Cursor-paginate a slice and verify tail & prompt history pagination without OOM.
        page_1 = (await client.get("/api/v1/events?afterSeq=0&limit=1000")).json()
        assert len(page_1["events"]) == 1000
        assert page_1["nextCursor"] == page_1["events"][-1]["seq"]
        assert int(page_1["asOfSeq"]) >= seed.event_count

        page_2 = (
            await client.get(f"/api/v1/events?afterSeq={page_1['nextCursor']}&limit=1000")
        ).json()
        assert len(page_2["events"]) == 1000
        assert page_2["events"][0]["seq"] > page_1["events"][-1]["seq"]

        usage_page = (await client.get("/api/v1/usage/prompts?page=1&pageSize=100")).json()
        assert len(usage_page["rows"]) == 100
        assert usage_page["totalCount"] == 500


# Measure NFR-06: Idle daemon RSS <= 400 MB and idle CPU <= 5% of 1 core.
@pytest.mark.nfr
async def test_nfr06_idle_memory_and_cpu_bounds(tmp_path: Path) -> None:
    """Verify idle daemon RSS <= 400 MiB and idle CPU utilization <= 5% of 1 core."""
    data_dir = tmp_path / "data"
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        await asyncio.sleep(0.2)
        cpu_start = time.process_time()
        wall_start = time.monotonic()
        await asyncio.sleep(2.0)
        cpu_delta = time.process_time() - cpu_start
        wall_delta = max(0.001, time.monotonic() - wall_start)
        rss_mb = _read_rss_mb()

    cpu_pct = (cpu_delta / wall_delta) * 100.0
    assert rss_mb <= 400.0, f"NFR-06 RSS {rss_mb:.2f} MiB exceeded 400 MiB"
    assert cpu_pct <= 5.0, f"NFR-06 idle CPU {cpu_pct:.2f}% exceeded 5.0%"
    assert os.getpid() > 0


# Measure NFR-16: Per-sample usage accounting p95 overhead <= 5 ms/sample.
@pytest.mark.nfr
def test_nfr16_usage_accounting_p95_under_5ms() -> None:
    """Verify cumulative usage delta calculation stays below p95 <= 5 ms per sample."""
    state = create_turn_usage_state(
        record_id="smp_nfr16",
        account_namespace="acct_nfr",
        thread_id="thr_nfr",
        turn_id="trn_nfr",
        counter_epoch=0,
        baseline_total=TokenUsageSnapshot.zero(),
    )
    latencies_ms: list[float] = []
    sample_count = 1_200
    for idx in range(1, sample_count + 1):
        snap = TokenUsageSnapshot(
            input_tokens=idx * 100,
            cached_input_tokens=idx * 40,
            cache_write_input_tokens=0,
            output_tokens=idx * 25,
            reasoning_output_tokens=idx * 5,
            runtime_reported_total_tokens=idx * 125,
        )
        start_ns = time.perf_counter_ns()
        result = apply_usage_snapshot(
            state,
            sample_id=f"smp_{idx:05d}",
            observed_at_ms=1_700_000_000_000 + idx,
            total_snapshot=snap,
            snapshot_turn_id="trn_nfr",
        )
        latencies_ms.append((time.perf_counter_ns() - start_ns) / 1_000_000.0)
        state = result.state

    p95 = percentile(latencies_ms, 95.0)
    assert p95 <= 5.0, f"NFR-16 usage accounting p95={p95:.4f} ms exceeded 5.0 ms"
