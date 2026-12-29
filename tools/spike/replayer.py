"""Fixture parser and deterministic replayer for redacted Codex JSONL scenarios."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from tools.spike.recorder import Direction, FixtureHeader, FixtureRecord, MessageKind


@dataclass(frozen=True)
class LoadedFixture:
    """Validated fixture header and ordered bidirectional message sequence."""

    path: Path
    header: FixtureHeader
    records: tuple[FixtureRecord, ...]

    # Yield only inbound frames (responses, errors, notifications, server requests).
    def iter_inbound(self) -> Iterator[FixtureRecord]:
        for record in self.records:
            if record.direction is Direction.IN:
                yield record

    # Yield inbound notifications matching an optional method filter.
    def iter_notifications(self, method: str | None = None) -> Iterator[FixtureRecord]:
        for record in self.records:
            if record.direction is not Direction.IN:
                continue
            if record.message_kind is not MessageKind.NOTIFICATION:
                continue
            if method is not None and record.message.get("method") != method:
                continue
            yield record


# Load and strictly validate a single .jsonl fixture file.
def load_fixture(path: Path) -> LoadedFixture:
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not lines:
        msg = f"Empty fixture file: {path}"
        raise ValueError(msg)

    raw_header: object = json.loads(lines[0])
    header = FixtureHeader.model_validate(raw_header)
    if header.record_type != "header":
        msg = f"First line of fixture {path} must have recordType='header'"
        raise ValueError(msg)

    records: list[FixtureRecord] = []
    expected_seq = 1
    for line in lines[1:]:
        raw_rec: object = json.loads(line)
        rec = FixtureRecord.model_validate(raw_rec)
        if rec.record_type != "message":
            msg = f"Unexpected recordType in {path}: {rec.record_type!r}"
            raise ValueError(msg)
        if rec.seq != expected_seq:
            msg = f"Non-sequential seq in {path}: expected {expected_seq}, got {rec.seq}"
            raise ValueError(msg)
        expected_seq += 1
        records.append(rec)

    return LoadedFixture(path=path, header=header, records=tuple(records))


# Replay a fixture and return a summary of inbound/outbound counts and methods.
def replay_fixture(path: Path) -> dict[str, object]:
    fixture = load_fixture(path)
    inbound = list(fixture.iter_inbound())
    methods: list[str] = []
    for rec in fixture.records:
        m = rec.message.get("method")
        if isinstance(m, str) and m not in methods:
            methods.append(m)
    return {
        "file": fixture.path.name,
        "scenario": fixture.header.scenario,
        "codexVersion": fixture.header.codex_version,
        "schemaFingerprint": fixture.header.schema_fingerprint,
        "totalRecords": len(fixture.records),
        "inboundCount": len(inbound),
        "outboundCount": len(fixture.records) - len(inbound),
        "methods": methods,
    }


# Parse CLI flags for tools.spike.replayer.
def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate and replay redacted Codex JSONL fixtures.",
    )
    parser.add_argument("target", type=Path, help="Fixture .jsonl file or directory of fixtures.")
    return parser.parse_args(argv)


# CLI entry point for validating and replaying one or more fixture files.
def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    target: Path = args.target
    files = sorted(target.glob("*.jsonl")) if target.is_dir() else [target]
    if not files:
        sys.stderr.write(f"No .jsonl fixtures found at {target}\n")
        return 1

    summaries = [replay_fixture(path) for path in files]
    sys.stdout.write(json.dumps(summaries, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
