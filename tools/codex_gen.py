"""Generate Pydantic v2 models and canonical fingerprints from Codex App Server schema."""

from __future__ import annotations

import argparse
import json
import platform
import subprocess
import sys
import tempfile
from pathlib import Path

from diacheirisi.codex_protocol.fingerprint import (
    CodexCompat,
    CompatManifest,
    GitCompat,
    PythonCompat,
    compute_schema_fingerprint,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT_DIR = REPO_ROOT / "src" / "diacheirisi" / "codex_protocol" / "generated"
DEFAULT_COMPAT_PATH = REPO_ROOT / "compat.json"


# Run a subprocess with explicit argv list and return stdout text.
def _run_exec(argv: list[str]) -> str:
    result = subprocess.run(
        argv,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        msg = f"Command failed ({result.returncode}): {' '.join(argv)}\n{result.stderr.strip()}"
        raise RuntimeError(msg)
    return result.stdout.strip()


# Query the installed Codex CLI version string (e.g. '0.179.0').
def detect_codex_version(codex_bin: str) -> str:
    raw = _run_exec([codex_bin, "--version"])
    parts = raw.split()
    if not parts:
        msg = f"Unexpected `codex --version` output: {raw!r}"
        raise RuntimeError(msg)
    return parts[-1]


# Invoke `codex app-server generate-json-schema` into target directory.
def export_codex_schema(
    codex_bin: str,
    out_dir: Path,
    *,
    experimental: bool = False,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    argv = [codex_bin, "app-server", "generate-json-schema", "--out", str(out_dir)]
    if experimental:
        argv.append("--experimental")
    _run_exec(argv)


# Generate a Pydantic v2 module from a single JSON Schema bundle via datamodel-codegen.
def generate_pydantic_module(schema_file: Path, output_file: Path) -> None:
    output_file.parent.mkdir(parents=True, exist_ok=True)
    argv = [
        sys.executable,
        "-m",
        "datamodel_code_generator",
        "--input",
        str(schema_file),
        "--input-file-type",
        "jsonschema",
        "--output",
        str(output_file),
        "--output-model-type",
        "pydantic_v2.BaseModel",
        "--target-python-version",
        "3.14",
        "--use-standard-collections",
        "--use-union-operator",
        "--field-constraints",
        "--collapse-root-models",
        "--enum-field-as-literal",
        "all",
        "--disable-timestamp",
        "--reuse-model",
    ]
    _run_exec(argv)


# Update compat.json with the pinned Codex version and computed schema fingerprints.
def update_compat_manifest(
    compat_path: Path,
    codex_version: str,
    schema_fingerprint: str,
    experimental_fingerprint: str,
) -> CompatManifest:
    os_key = platform.system().lower()
    if compat_path.exists():
        raw: object = json.loads(compat_path.read_text(encoding="utf-8"))
        existing = CompatManifest.model_validate(raw)
        verified = dict(existing.codex.verified)
        verified[os_key] = codex_version
        pending = [p for p in existing.codex.pending_platforms if p != os_key]
        manifest = CompatManifest(
            schemaVersion=existing.schema_version,
            python=existing.python,
            codex=CodexCompat(
                pinnedVersion=codex_version,
                schemaFingerprint=schema_fingerprint,
                experimentalSchemaFingerprint=experimental_fingerprint,
                verified=verified,
                pendingPlatforms=pending,
            ),
            git=existing.git,
        )
    else:
        manifest = CompatManifest(
            schemaVersion=1,
            python=PythonCompat(
                minVersion="3.14",
                testedVersions=[platform.python_version()],
            ),
            codex=CodexCompat(
                pinnedVersion=codex_version,
                schemaFingerprint=schema_fingerprint,
                experimentalSchemaFingerprint=experimental_fingerprint,
                verified={os_key: codex_version},
                pendingPlatforms=[p for p in ("linux", "macos", "windows") if p != os_key],
            ),
            git=GitCompat(
                minVersion="2.34.1",
                verified={},
                pendingPlatforms=["linux", "macos", "windows"],
            ),
        )

    compat_path.write_text(
        json.dumps(manifest.model_dump(by_alias=True), indent=2) + "\n",
        encoding="utf-8",
    )
    return manifest


# Generate protocol models, compute schema fingerprints, and write metadata + compat.json.
def run_generation(
    codex_bin: str,
    out_dir: Path,
    compat_path: Path,
    *,
    include_experimental_models: bool = False,
) -> dict[str, object]:
    codex_version = detect_codex_version(codex_bin)
    with tempfile.TemporaryDirectory(prefix="diacheirisi_codex_schema_") as tmp_dir:
        tmp_path = Path(tmp_dir)
        stable_dir = tmp_path / "stable"
        exp_dir = tmp_path / "experimental"

        export_codex_schema(codex_bin, stable_dir, experimental=False)
        export_codex_schema(codex_bin, exp_dir, experimental=True)

        stable_fp = compute_schema_fingerprint(stable_dir)
        exp_fp = compute_schema_fingerprint(exp_dir)

        model_source = exp_dir if include_experimental_models else stable_dir
        generate_pydantic_module(
            model_source / "codex_app_server_protocol.schemas.json",
            out_dir / "protocol.py",
        )
        generate_pydantic_module(
            model_source / "codex_app_server_protocol.v2.schemas.json",
            out_dir / "v2.py",
        )

    init_content = (
        '"""Auto-generated Codex App Server Pydantic v2 models. Do not edit by hand."""\n\n'
        "from diacheirisi.codex_protocol.generated import protocol, v2\n\n"
        '__all__ = ["protocol", "v2"]\n'
    )
    (out_dir / "__init__.py").write_text(init_content, encoding="utf-8")

    metadata: dict[str, object] = {
        "codexVersion": codex_version,
        "schemaFingerprint": stable_fp,
        "experimentalSchemaFingerprint": exp_fp,
        "modelsIncludeExperimental": include_experimental_models,
    }
    (out_dir / "schema_fingerprint.json").write_text(
        json.dumps(metadata, indent=2) + "\n",
        encoding="utf-8",
    )

    update_compat_manifest(compat_path, codex_version, stable_fp, exp_fp)
    return metadata


# Parse CLI flags for tools.codex_gen.
def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate Codex App Server Pydantic v2 models and update compat.json.",
    )
    parser.add_argument("--codex-bin", default="codex", help="Path to codex binary.")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--compat-path", type=Path, default=DEFAULT_COMPAT_PATH)
    parser.add_argument(
        "--include-experimental",
        action="store_true",
        help="Generate models from --experimental schema bundle instead of stable.",
    )
    return parser.parse_args(argv)


# CLI entry point for tools.codex_gen.
def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    metadata = run_generation(
        codex_bin=args.codex_bin,
        out_dir=args.out_dir,
        compat_path=args.compat_path,
        include_experimental_models=bool(args.include_experimental),
    )
    sys.stdout.write(json.dumps(metadata, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
