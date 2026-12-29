"""Standalone NFR benchmark runner emitting empirical JSON and Markdown metrics."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import sqlite3
import subprocess
import tempfile
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import cast

import httpx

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


@dataclass(frozen=True, slots=True)
class LatencySummary:
    """Percentile latency breakdown in milliseconds."""

    samples: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


# Summarize latency sample list into p50/p95/p99/max.
def _summarize(samples: list[float]) -> LatencySummary:
    """Compute p50, p95, p99, and max milliseconds from latency samples."""
    return LatencySummary(
        samples=len(samples),
        p50_ms=round(percentile(samples, 50.0), 3),
        p95_ms=round(percentile(samples, 95.0), 3),
        p99_ms=round(percentile(samples, 99.0), 3),
        max_ms=round(max(samples), 3),
    )


# Read system memory total in GiB from /proc/meminfo.
def _read_mem_total_gib() -> float:
    """Return total host RAM in GiB on Linux."""
    meminfo = Path("/proc/meminfo")
    if meminfo.is_file():
        for line in meminfo.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("MemTotal:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    return round(int(parts[1]) / (1024.0 * 1024.0), 2)
    return 0.0


# Read current process RSS in MiB from /proc/self/status.
def _read_rss_mb() -> float:
    """Return current process resident set size in MiB."""
    status_path = Path("/proc/self/status")
    if status_path.is_file():
        for line in status_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("VmRSS:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    return round(int(parts[1]) / 1024.0, 2)
    return 0.0


# Measure all NFR metrics deterministically in a temporary directory.
async def run_all_benchmarks(*, burst_seconds: float = 2.0) -> dict[str, object]:
    """Execute synthetic NFR-01..06 and NFR-16 benchmarks and return structured metrics."""
    with tempfile.TemporaryDirectory(prefix="diacheirisi_nfr_bench_") as tmp_str:
        tmp_path = Path(tmp_str)

        # 1. NFR-01: 20 events/s x 2 SSE clients
        nfr01_db = tmp_path / "nfr01.sqlite"
        nfr01_latencies: list[float] = []
        async with Database(nfr01_db) as db:
            await apply_migrations(db)
            broker = EventBroker(db, EventRepository(db))
            emit_ns: dict[str, int] = {}
            c_lat: list[list[float]] = [[], []]
            target_events = 100

            async def _consume(idx: int) -> None:
                """Collect live SSE delivery timestamps."""
                async for frame in broker.subscribe(heartbeat_seconds=5.0):
                    if frame.get("event") == "ping":
                        continue
                    data = cast("dict[str, object]", json.loads(frame["data"]))
                    inner = cast("dict[str, object]", data.get("payload", {}))
                    marker = inner.get("marker")
                    if isinstance(marker, str) and marker in emit_ns:
                        c_lat[idx].append((time.perf_counter_ns() - emit_ns[marker]) / 1_000_000.0)
                        if len(c_lat[idx]) >= target_events:
                            return

            t1 = asyncio.create_task(_consume(0))
            t2 = asyncio.create_task(_consume(1))
            await asyncio.sleep(0.05)
            for i in range(target_events):
                marker = f"b_{i:04d}"
                emit_ns[marker] = time.perf_counter_ns()
                await broker.emit(
                    event_type="runtime.item.agentMessage.delta",
                    source="nfr.bench",
                    scope=EventScope(thread_id="t1", turn_id="trn1", item_id="i1"),
                    payload={"marker": marker, "delta": "tick"},
                )
                await asyncio.sleep(0.05)
            await asyncio.wait_for(asyncio.gather(t1, t2), timeout=15.0)
            nfr01_latencies = c_lat[0] + c_lat[1]

        # 2. NFR-02: 200 events/s burst (6,000 events)
        nfr02_db = tmp_path / "nfr02.sqlite"
        async with Database(nfr02_db) as db:
            await apply_migrations(db)
            repo = EventRepository(db)
            broker = EventBroker(db, repo, subscriber_queue_size=128)
            total_burst = 6_000
            expected_life: set[int] = set()
            seen_life: set[int] = set()

            async def _drain() -> None:
                """Drain fast SSE subscriber during burst."""
                async for frame in broker.subscribe(heartbeat_seconds=5.0):
                    ev = frame.get("event", "")
                    if ev == "ping":
                        continue
                    data = cast("dict[str, object]", json.loads(frame["data"]))
                    payload = cast("dict[str, object]", data.get("payload", {}))
                    if ev != "runtime.item.agentMessage.delta":
                        idx_val = payload.get("idx")
                        if isinstance(idx_val, int):
                            seen_life.add(idx_val)
                    if payload.get("final") is True:
                        return

            fast = asyncio.create_task(_drain())
            stalled = broker.subscribe(heartbeat_seconds=5.0)

            async def _pull_warmup() -> dict[str, str]:
                """Consume initial warmup frame so stalled remains subscribed."""
                return await anext(stalled)

            warmup: asyncio.Task[dict[str, str]] = asyncio.create_task(_pull_warmup())
            await asyncio.sleep(0.02)
            await broker.emit(
                event_type="task.status.changed",
                source="nfr.warmup",
                scope=EventScope(),
                payload={"warmup": True},
            )
            await asyncio.wait_for(warmup, timeout=2.0)
            burst_start = time.perf_counter()
            step_sleep = max(0.005, burst_seconds / 30.0)
            for base in range(0, total_burst, 200):
                envs: list[EventEnvelope] = []
                async with db.write_tx() as tx:
                    for idx in range(base, min(total_burst, base + 200)):
                        is_final = idx == total_burst - 1
                        is_life = (idx % 10 == 0) or is_final
                        if is_life:
                            expected_life.add(idx)
                            ev_type = "task.status.changed"
                        else:
                            ev_type = "runtime.item.agentMessage.delta"
                        env = await broker.emit_in_tx(
                            tx,
                            event_type=ev_type,
                            source="nfr.burst",
                            scope=EventScope(thread_id="tb", turn_id="trb", item_id="ib"),
                            payload={"idx": idx, "delta": "d", "final": is_final},
                            severity=Severity.INFO,
                        )
                        if env is not None:
                            envs.append(env)
                for env in envs:
                    broker.publish_envelope(env)
                if step_sleep > 0:
                    await asyncio.sleep(step_sleep)
            burst_elapsed_s = time.perf_counter() - burst_start
            await asyncio.wait_for(fast, timeout=20.0)
            gap_seen = False
            async for frame in stalled:
                if frame.get("event") == "stream.gap":
                    gap_seen = True
                    break
            dropped_life = len(expected_life - seen_life)

        # 3. NFR-03, NFR-04, NFR-05, NFR-06 on 10p/1kt/100ke DB
        scale_dir = tmp_path / "scale_data"
        seed_start = time.perf_counter()
        seed = await seed_scale_database(scale_dir / "diacheirisi.sqlite")
        seed_elapsed_s = time.perf_counter() - seed_start

        pairing_urls: list[str] = []
        app = create_app(
            DiacheirisiConfig(),
            adapter=FakeReplayAdapter(),
            data_dir=scale_dir,
            pairing_url_callback=pairing_urls.append,
        )
        endpoints = (
            "/api/v1/events?limit=100",
            "/api/v1/projects",
            "/api/v1/runs",
            "/api/v1/usage/prompts?pageSize=100",
        )
        api_timings: dict[str, list[float]] = {ep: [] for ep in endpoints}
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://127.0.0.1:8765",
            ) as client,
        ):
            raw_token = pairing_urls[-1].split("#token=", 1)[1]
            await client.post("/api/v1/auth/pair", json={"token": raw_token})
            for ep in endpoints:
                await client.get(ep)
                for _ in range(30):
                    t0 = time.perf_counter_ns()
                    resp = await client.get(ep)
                    assert resp.status_code == 200
                    api_timings[ep].append((time.perf_counter_ns() - t0) / 1_000_000.0)

            ctx = cast("AppContext", app.state.ctx)
            upstream = await ctx.tasks.get_task(seed.trigger_upstream_task_id)
            assert upstream is not None
            async with ctx.db.write_tx() as tx:
                v_st = transition_task(upstream.status, TaskStatus.VALIDATING)
                u_rec = await ctx.tasks.update_task_status(
                    tx, upstream.id, expected_version=upstream.version, status=v_st
                )
                r_st = transition_task(u_rec.status, TaskStatus.REVIEWING)
                u_rec = await ctx.tasks.update_task_status(
                    tx, upstream.id, expected_version=u_rec.version, status=r_st
                )
                a_st = transition_task(u_rec.status, TaskStatus.AWAITING_ACCEPTANCE)
                u_rec = await ctx.tasks.update_task_status(
                    tx, upstream.id, expected_version=u_rec.version, status=a_st
                )
                c_st = transition_task(u_rec.status, TaskStatus.COMPLETED)
                await ctx.tasks.update_task_status(
                    tx, upstream.id, expected_version=u_rec.version, status=c_st
                )
            sched_t0 = time.perf_counter_ns()
            async with ctx.scheduler_service._schedule_lock:  # pyright: ignore[reportPrivateUsage]
                await ctx.scheduler_service.evaluate_dependencies_and_ready(seed.trigger_run_id)
            nfr04_ms = (time.perf_counter_ns() - sched_t0) / 1_000_000.0

            # NFR-06 idle measurement
            await asyncio.sleep(0.2)
            cpu_0 = time.process_time()
            wall_0 = time.monotonic()
            await asyncio.sleep(2.0)
            idle_cpu_pct = (time.process_time() - cpu_0) / max(0.001, time.monotonic() - wall_0)
            idle_cpu_pct *= 100.0
            rss_mb = _read_rss_mb()

        # 4. NFR-16 usage accounting
        state = create_turn_usage_state(
            record_id="smp_bench",
            account_namespace="acct_bench",
            thread_id="thr_bench",
            turn_id="trn_bench",
            counter_epoch=0,
            baseline_total=TokenUsageSnapshot.zero(),
        )
        nfr16_samples: list[float] = []
        for idx in range(1, 1501):
            snap = TokenUsageSnapshot(
                input_tokens=idx * 100,
                cached_input_tokens=idx * 40,
                cache_write_input_tokens=0,
                output_tokens=idx * 20,
                reasoning_output_tokens=idx * 5,
                runtime_reported_total_tokens=idx * 120,
            )
            t0 = time.perf_counter_ns()
            res = apply_usage_snapshot(
                state,
                sample_id=f"smp_{idx:05d}",
                observed_at_ms=1_700_000_000_000 + idx,
                total_snapshot=snap,
                snapshot_turn_id="trn_bench",
            )
            nfr16_samples.append((time.perf_counter_ns() - t0) / 1_000_000.0)
            state = res.state

    git_ver = subprocess.run(
        ["git", "--version"], check=False, capture_output=True, text=True
    ).stdout.strip()
    return {
        "environment": {
            "platform": platform.platform(),
            "logical_cores": os.cpu_count(),
            "ram_gib": _read_mem_total_gib(),
            "python_version": platform.python_version(),
            "sqlite_version": sqlite3.sqlite_version,
            "git_version": git_ver,
        },
        "nfr01_sse_20eps_2_clients": asdict(_summarize(nfr01_latencies)),
        "nfr02_burst_6000_events": {
            "total_events": 6_000,
            "elapsed_s": round(burst_elapsed_s, 3),
            "effective_eps": round(6_000 / max(0.001, burst_elapsed_s), 1),
            "dropped_lifecycle_events": dropped_life,
            "stream_gap_emitted_on_stall": gap_seen,
        },
        "nfr03_api_metadata_100k": {
            ep: asdict(_summarize(vals)) for ep, vals in api_timings.items()
        },
        "nfr04_scheduler_ready_eval_ms": round(nfr04_ms, 3),
        "nfr05_scale_seed": {
            "projects": 10,
            "tasks": 1000,
            "events": seed.event_count,
            "db_size_mib": round(seed.db_size_bytes / (1024.0 * 1024.0), 2),
            "bytes_per_event_approx": round(seed.db_size_bytes / seed.event_count, 1),
            "seed_elapsed_s": round(seed_elapsed_s, 3),
        },
        "nfr06_idle_resources": {
            "rss_mib": rss_mb,
            "idle_cpu_pct": round(idle_cpu_pct, 3),
        },
        "nfr16_usage_accounting": asdict(_summarize(nfr16_samples)),
    }


# CLI entrypoint for executing the standalone Phase 5 NFR benchmark suite.
def main() -> None:
    """Parse CLI args, run benchmarks, and print JSON metrics."""
    parser = argparse.ArgumentParser(description="Run Diacheirisi Phase 5 NFR benchmarks.")
    parser.add_argument(
        "--burst-seconds",
        type=float,
        default=2.0,
        help="Target burst pacing duration in seconds for 6,000 events (use 30.0 for full 30s).",
    )
    args = parser.parse_args()
    result = asyncio.run(run_all_benchmarks(burst_seconds=float(args.burst_seconds)))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
