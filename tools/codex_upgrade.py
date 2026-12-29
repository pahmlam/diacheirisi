"""Reproducible Codex App Server upgrade helper (schema diff, codegen, compat.json, contract)."""

from __future__ import annotations

import argparse
import json
import platform
import sqlite3
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

from diacheirisi.codex_adapter.capability import (
    CORE_CLIENT_METHODS,
    CORE_SERVER_SIGNALS,
    extract_schema_methods,
)
from diacheirisi.codex_protocol.fingerprint import (
    CodexCompat,
    CompatManifest,
    GitCompat,
    PythonCompat,
    SqliteCompat,
    compute_schema_fingerprint,
    load_compat_manifest,
)
from tools.codex_diff import CodexSchemaDiff, diff_schema_dirs, diff_to_dict, format_diff_report
from tools.codex_gen import (
    DEFAULT_COMPAT_PATH,
    DEFAULT_OUT_DIR,
    REPO_ROOT,
    detect_codex_version,
    export_codex_schema,
    run_generation,
)


@dataclass(frozen=True)
class UpgradeReport:
    """Structured outcome of a Codex upgrade or contract check run."""

    previous_version: str | None
    target_version: str
    previous_fingerprint: str | None
    schema_fingerprint: str
    experimental_schema_fingerprint: str
    fingerprint_changed: bool
    missing_client_methods: tuple[str, ...]
    missing_server_signals: tuple[str, ...]
    fixtures_dir_exists: bool
    check_only: bool
    diff_report: str | None
    diff_summary: dict[str, object] | None


# Verify all required CORE_CLIENT_METHODS and CORE_SERVER_SIGNALS exist in exported schemas.
def verify_core_contract(schema_dir: Path) -> tuple[tuple[str, ...], tuple[str, ...]]:
    available = extract_schema_methods(schema_dir)
    missing_client = tuple(m for m in CORE_CLIENT_METHODS if m not in available)
    missing_server = tuple(s for s in CORE_SERVER_SIGNALS if s not in available)
    return missing_client, missing_server


# Write compat.json cleanly while preserving existing python, git, and sqlite entries.
def write_compat_manifest_preserving_sqlite(
    compat_path: Path,
    *,
    existing: CompatManifest | None,
    codex_version: str,
    schema_fingerprint: str,
    experimental_fingerprint: str,
) -> CompatManifest:
    os_key = platform.system().lower()
    if existing is not None:
        verified = dict(existing.codex.verified)
        verified[os_key] = codex_version
        pending = [p for p in existing.codex.pending_platforms if p != os_key]
        sqlite_compat = existing.sqlite
        python_compat = existing.python
        git_compat = existing.git
        schema_version = existing.schema_version
    else:
        verified = {os_key: codex_version}
        pending = [p for p in ("linux", "macos", "windows") if p != os_key]
        sqlite_compat = SqliteCompat(
            minVersion="3.35.0",
            verified={os_key: sqlite3.sqlite_version},
            pendingPlatforms=[p for p in ("linux", "macos", "windows") if p != os_key],
        )
        python_compat = PythonCompat(
            minVersion="3.14",
            testedVersions=[platform.python_version()],
        )
        git_compat = GitCompat(
            minVersion="2.34.1",
            verified={},
            pendingPlatforms=["linux", "macos", "windows"],
        )
        schema_version = 1

    manifest = CompatManifest(
        schemaVersion=schema_version,
        python=python_compat,
        codex=CodexCompat(
            pinnedVersion=codex_version,
            schemaFingerprint=schema_fingerprint,
            experimentalSchemaFingerprint=experimental_fingerprint,
            verified=verified,
            pendingPlatforms=pending,
        ),
        git=git_compat,
        sqlite=sqlite_compat,
    )
    compat_path.write_text(
        json.dumps(manifest.model_dump(by_alias=True, exclude_none=True), indent=2) + "\n",
        encoding="utf-8",
    )
    return manifest


# Execute the full reproducible Codex schema inspection, diff, codegen, and contract check.
def run_upgrade(
    *,
    codex_bin: str = "codex",
    baseline_schema_dir: Path | None = None,
    out_dir: Path = DEFAULT_OUT_DIR,
    compat_path: Path = DEFAULT_COMPAT_PATH,
    check_only: bool = False,
    include_experimental_models: bool = False,
) -> UpgradeReport:
    existing = load_compat_manifest(compat_path) if compat_path.is_file() else None
    target_version = detect_codex_version(codex_bin)

    with tempfile.TemporaryDirectory(prefix="diacheirisi_codex_upgrade_") as tmp_dir:
        tmp_path = Path(tmp_dir)
        stable_dir = tmp_path / "stable"
        exp_dir = tmp_path / "experimental"

        export_codex_schema(codex_bin, stable_dir, experimental=False)
        export_codex_schema(codex_bin, exp_dir, experimental=True)

        stable_fp = compute_schema_fingerprint(stable_dir)
        exp_fp = compute_schema_fingerprint(exp_dir)
        missing_client, missing_server = verify_core_contract(stable_dir)

        diff_report: str | None = None
        diff_summary: dict[str, object] | None = None
        if baseline_schema_dir is not None:
            schema_diff: CodexSchemaDiff = diff_schema_dirs(baseline_schema_dir, stable_dir)
            prev_label = existing.codex.pinned_version if existing is not None else "baseline"
            diff_report = format_diff_report(schema_diff, prev_label, target_version)
            diff_summary = diff_to_dict(schema_diff)

    if missing_client or missing_server:
        msg = (
            f"Codex {target_version} schema missing required core methods/signals: "
            f"client={list(missing_client)}, server={list(missing_server)}"
        )
        raise RuntimeError(msg)

    if not check_only:
        run_generation(
            codex_bin=codex_bin,
            out_dir=out_dir,
            compat_path=compat_path,
            include_experimental_models=include_experimental_models,
        )
        write_compat_manifest_preserving_sqlite(
            compat_path,
            existing=existing,
            codex_version=target_version,
            schema_fingerprint=stable_fp,
            experimental_fingerprint=exp_fp,
        )

    prev_version = existing.codex.pinned_version if existing is not None else None
    prev_fp = existing.codex.schema_fingerprint if existing is not None else None
    fixtures_dir = REPO_ROOT / "fixtures" / "codex" / target_version
    return UpgradeReport(
        previous_version=prev_version,
        target_version=target_version,
        previous_fingerprint=prev_fp,
        schema_fingerprint=stable_fp,
        experimental_schema_fingerprint=exp_fp,
        fingerprint_changed=prev_fp != stable_fp,
        missing_client_methods=missing_client,
        missing_server_signals=missing_server,
        fixtures_dir_exists=fixtures_dir.is_dir(),
        check_only=check_only,
        diff_report=diff_report,
        diff_summary=diff_summary,
    )


# Convert an UpgradeReport into a JSON-serializable dictionary.
def report_to_dict(report: UpgradeReport) -> dict[str, object]:
    return {
        "previousVersion": report.previous_version,
        "targetVersion": report.target_version,
        "previousFingerprint": report.previous_fingerprint,
        "schemaFingerprint": report.schema_fingerprint,
        "experimentalSchemaFingerprint": report.experimental_schema_fingerprint,
        "fingerprintChanged": report.fingerprint_changed,
        "missingClientMethods": list(report.missing_client_methods),
        "missingServerSignals": list(report.missing_server_signals),
        "fixturesDirExists": report.fixtures_dir_exists,
        "checkOnly": report.check_only,
        "diff": report.diff_summary,
    }


# Parse CLI flags for tools.codex_upgrade.
def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Automate Codex schema diff, codegen, compat.json update, and contract check.",
    )
    parser.add_argument("--codex-bin", default="codex", help="Path to codex binary.")
    parser.add_argument(
        "--baseline-schema-dir",
        type=Path,
        default=None,
        help="Optional directory of previous Codex JSON Schemas to diff against.",
    )
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--compat-path", type=Path, default=DEFAULT_COMPAT_PATH)
    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Verify compatibility and compute fingerprints without modifying repository files.",
    )
    parser.add_argument(
        "--include-experimental",
        action="store_true",
        help="Generate Pydantic models from --experimental schema bundle.",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON summary.")
    return parser.parse_args(argv)


# CLI entry point for tools.codex_upgrade.
def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    report = run_upgrade(
        codex_bin=args.codex_bin,
        baseline_schema_dir=args.baseline_schema_dir,
        out_dir=args.out_dir,
        compat_path=args.compat_path,
        check_only=bool(args.check_only),
        include_experimental_models=bool(args.include_experimental),
    )
    if args.json:
        sys.stdout.write(json.dumps(report_to_dict(report), indent=2) + "\n")
    else:
        lines = [
            f"Codex upgrade target: {report.previous_version} -> {report.target_version}",
            f"Schema fingerprint:   {report.schema_fingerprint}",
            f"Experimental fp:      {report.experimental_schema_fingerprint}",
            f"Fingerprint changed:  {report.fingerprint_changed}",
            f"Fixtures dir present: {report.fixtures_dir_exists}",
            f"Mode:                 {'check-only' if report.check_only else 'applied'}",
        ]
        if report.diff_report:
            lines.append("")
            lines.append(report.diff_report)
        sys.stdout.write("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
