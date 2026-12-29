"""Contract tests for Codex 0.180.0 upgrade, compat.json, wheel path, and fixtures."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import cast

import pytest

from diacheirisi.codex_adapter._fake_scenarios import (
    FakeScenarioConfig,
    load_fixture_inbound_frames,
)
from diacheirisi.codex_adapter.capability import CORE_CLIENT_METHODS, CORE_SERVER_SIGNALS
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import RuntimeEvent
from diacheirisi.codex_protocol import fingerprint as fp_mod
from diacheirisi.codex_protocol.fingerprint import (
    CompatManifest,
    compute_schema_fingerprint,
    default_compat_path,
    load_compat_manifest,
)
from diacheirisi.codex_protocol.generated import protocol as gen_protocol
from diacheirisi.codex_protocol.generated import v2 as gen_v2

_REPO_ROOT = Path(__file__).resolve().parents[2]
_FIXTURES_0179 = _REPO_ROOT / "fixtures" / "codex" / "0.179.0"
_FIXTURES_0180 = _REPO_ROOT / "fixtures" / "codex" / "0.180.0"
_GENERATED_META = (
    _REPO_ROOT / "src" / "diacheirisi" / "codex_protocol" / "generated" / "schema_fingerprint.json"
)


# Verify compat.json pins Codex 0.180.0, SQLite >=3.35.0, and matches generated metadata.
def test_codex_0180_manifest_and_generated_metadata_match() -> None:
    manifest = load_compat_manifest()
    assert manifest.codex.pinned_version == "0.180.0"
    assert manifest.codex.verified.get("linux") == "0.180.0"
    assert manifest.sqlite is not None
    assert manifest.sqlite.min_version == "3.35.0"
    assert manifest.sqlite.verified.get("linux") == "3.55.0"

    meta = cast("dict[str, object]", json.loads(_GENERATED_META.read_text(encoding="utf-8")))
    assert meta["codexVersion"] == manifest.codex.pinned_version
    assert meta["schemaFingerprint"] == manifest.codex.schema_fingerprint
    assert meta["experimentalSchemaFingerprint"] == manifest.codex.experimental_schema_fingerprint

    # Verify additive 0.180.0 Pydantic v2 models validate cleanly.
    cfg_read = gen_v2.ConfigReadParams(cwd=None, excludeOrigins=True, includeLayers=False)
    assert cfg_read.excludeOrigins is True
    exp_list = gen_v2.ExperimentalFeatureListParams(
        compact=True,
        cursor=None,
        limit=None,
        names=["memories"],
        threadId=None,
    )
    assert exp_list.compact is True
    assert exp_list.names == ["memories"]
    assert hasattr(gen_protocol, "ClientRequest")


# Verify default_compat_path resolves repo root in editable checkouts and wheel path otherwise.
def test_default_compat_path_resolves_editable_and_wheel_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert default_compat_path() == _REPO_ROOT / "compat.json"

    fake_pkg = tmp_path / "site-packages" / "diacheirisi" / "codex_protocol"
    fake_pkg.mkdir(parents=True)
    fake_fp = fake_pkg / "fingerprint.py"
    fake_fp.write_text("# stub\n", encoding="utf-8")
    wheel_compat = fake_pkg / "compat.json"
    wheel_compat.write_text(
        (_REPO_ROOT / "compat.json").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    monkeypatch.setattr(fp_mod, "__file__", str(fake_fp))
    resolved = fp_mod.default_compat_path()
    assert resolved == wheel_compat
    loaded = CompatManifest.model_validate(json.loads(resolved.read_text(encoding="utf-8")))
    assert loaded.codex.pinned_version == "0.180.0"


# Verify FakeScenarioConfig defaults runtime_version from compat.json pinned_version.
def test_fake_scenario_config_uses_manifest_pinned_version() -> None:
    manifest = load_compat_manifest()
    cfg = FakeScenarioConfig()
    assert cfg.runtime_version == manifest.codex.pinned_version


# Verify verify_core_contract passes when all core methods/signals exist and catches missing ones.
def test_codex_upgrade_verify_core_contract_detects_missing_and_valid(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(sys, "path", [str(_REPO_ROOT), *sys.path])
    from tools.codex_upgrade import verify_core_contract

    full_dir = tmp_path / "full"
    full_dir.mkdir()
    (full_dir / "ClientRequest.json").write_text(
        json.dumps(
            {"oneOf": [{"properties": {"method": {"const": m}}} for m in CORE_CLIENT_METHODS]}
        ),
        encoding="utf-8",
    )
    (full_dir / "ServerNotification.json").write_text(
        json.dumps(
            {"oneOf": [{"properties": {"method": {"const": s}}} for s in CORE_SERVER_SIGNALS]}
        ),
        encoding="utf-8",
    )
    (full_dir / "ServerRequest.json").write_text(json.dumps({"oneOf": []}), encoding="utf-8")
    missing_c, missing_s = verify_core_contract(full_dir)
    assert missing_c == ()
    assert missing_s == ()
    assert compute_schema_fingerprint(full_dir).startswith("sha256:")

    broken_dir = tmp_path / "broken"
    broken_dir.mkdir()
    (broken_dir / "ClientRequest.json").write_text(json.dumps({"oneOf": []}), encoding="utf-8")
    (broken_dir / "ServerNotification.json").write_text(json.dumps({"oneOf": []}), encoding="utf-8")
    (broken_dir / "ServerRequest.json").write_text(json.dumps({"oneOf": []}), encoding="utf-8")
    b_client, b_server = verify_core_contract(broken_dir)
    assert set(b_client) == set(CORE_CLIENT_METHODS)
    assert set(b_server) == set(CORE_SERVER_SIGNALS)


# Verify 0.179.0 historical fixtures stay intact and 0.180.0 fixtures replay cleanly.
async def test_codex_0180_fixtures_replay_and_0179_preserved(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(sys, "path", [str(_REPO_ROOT), *sys.path])
    from tools.spike.replayer import replay_fixture

    assert len(sorted(_FIXTURES_0179.glob("*.jsonl"))) == 14

    manifest = load_compat_manifest()
    fixtures_0180 = sorted(_FIXTURES_0180.glob("*.jsonl"))
    assert len(fixtures_0180) >= 6

    for fixture_path in fixtures_0180:
        summary = replay_fixture(fixture_path)
        assert summary["codexVersion"] == manifest.codex.pinned_version
        assert summary["schemaFingerprint"] == manifest.codex.schema_fingerprint

        adapter = FakeReplayAdapter()
        await adapter.connect()
        expected_frames = load_fixture_inbound_frames(fixture_path)
        replayed = await adapter.replay_fixture(fixture_path)
        assert replayed == len(expected_frames)
        await adapter.disconnect()

        collected: list[RuntimeEvent] = []
        async for ev in adapter.events():
            if ev.kind != "eof":
                collected.append(ev)
        assert len(collected) == len(expected_frames)
