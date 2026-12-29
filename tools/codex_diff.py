"""Diff two Codex App Server JSON Schema directories or version snapshots."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from diacheirisi.codex_protocol.fingerprint import compute_schema_fingerprint
from tools.codex_gen import detect_codex_version, export_codex_schema

MESSAGE_ENVELOPES = (
    "ClientRequest.json",
    "ClientNotification.json",
    "ServerNotification.json",
    "ServerRequest.json",
)


@dataclass(frozen=True)
class MethodSetDiff:
    """Added and removed JSON-RPC methods for a single message envelope."""

    added: list[str]
    removed: list[str]


@dataclass(frozen=True)
class SchemaFieldDiff:
    """Field-level differences for an individual schema file."""

    schema_path: str
    added_properties: list[str]
    removed_properties: list[str]
    added_required: list[str]
    removed_required: list[str]
    changed_properties: list[str]


@dataclass(frozen=True)
class CodexSchemaDiff:
    """Full structured comparison between two Codex schema snapshots."""

    fingerprint_a: str
    fingerprint_b: str
    method_diffs: dict[str, MethodSetDiff]
    added_schemas: list[str]
    removed_schemas: list[str]
    changed_schemas: list[SchemaFieldDiff]


# Narrow a JSON-loaded object to a string-keyed dictionary when possible.
def _as_dict(value: object) -> dict[str, object] | None:
    if not isinstance(value, dict):
        return None
    mapping = cast(dict[object, object], value)
    return {str(k): v for k, v in mapping.items()}


# Narrow a JSON-loaded object to a list of objects when possible.
def _as_list(value: object) -> list[object] | None:
    if not isinstance(value, list):
        return None
    return cast(list[object], value)


# Extract all literal/enum RPC method names from a JSON Schema oneOf envelope.
def extract_envelope_methods(envelope_path: Path) -> set[str]:
    if not envelope_path.is_file():
        return set()
    raw: object = json.loads(envelope_path.read_text(encoding="utf-8"))
    root = _as_dict(raw)
    if root is None:
        return set()
    variants = _as_list(root.get("oneOf"))
    if variants is None:
        return set()

    methods: set[str] = set()
    for variant in variants:
        variant_dict = _as_dict(variant)
        if variant_dict is None:
            continue
        props = _as_dict(variant_dict.get("properties"))
        if props is None:
            continue
        method_schema = _as_dict(props.get("method"))
        if method_schema is None:
            continue
        const_val = method_schema.get("const")
        if isinstance(const_val, str):
            methods.add(const_val)
        enum_val = _as_list(method_schema.get("enum"))
        if enum_val is not None:
            for entry in enum_val:
                if isinstance(entry, str):
                    methods.add(entry)
    return methods


# Extract string lists and property maps from a schema JSON file.
def _read_schema_fields(path: Path) -> tuple[dict[str, object], set[str]]:
    raw: object = json.loads(path.read_text(encoding="utf-8"))
    root = _as_dict(raw)
    if root is None:
        return {}, set()
    props = _as_dict(root.get("properties")) or {}
    req_raw = _as_list(root.get("required"))
    req: set[str] = set()
    if req_raw is not None:
        for entry in req_raw:
            if isinstance(entry, str):
                req.add(entry)
    return props, req


# Diff two schema directories and return structured method and field changes.
def diff_schema_dirs(dir_a: Path, dir_b: Path) -> CodexSchemaDiff:
    fp_a = compute_schema_fingerprint(dir_a)
    fp_b = compute_schema_fingerprint(dir_b)

    method_diffs: dict[str, MethodSetDiff] = {}
    for envelope in MESSAGE_ENVELOPES:
        methods_a = extract_envelope_methods(dir_a / envelope)
        methods_b = extract_envelope_methods(dir_b / envelope)
        method_diffs[envelope] = MethodSetDiff(
            added=sorted(methods_b - methods_a),
            removed=sorted(methods_a - methods_b),
        )

    files_a = {p.relative_to(dir_a).as_posix(): p for p in dir_a.rglob("*.json") if p.is_file()}
    files_b = {p.relative_to(dir_b).as_posix(): p for p in dir_b.rglob("*.json") if p.is_file()}
    added_schemas = sorted(set(files_b) - set(files_a))
    removed_schemas = sorted(set(files_a) - set(files_b))

    skip_bundles = {
        "codex_app_server_protocol.schemas.json",
        "codex_app_server_protocol.v2.schemas.json",
        *MESSAGE_ENVELOPES,
    }
    changed_schemas: list[SchemaFieldDiff] = []
    for rel_path in sorted(set(files_a) & set(files_b)):
        if rel_path in skip_bundles:
            continue
        props_a, req_a = _read_schema_fields(files_a[rel_path])
        props_b, req_b = _read_schema_fields(files_b[rel_path])
        shared_props = set(props_a) & set(props_b)
        changed_props = sorted(prop for prop in shared_props if props_a[prop] != props_b[prop])
        added_props = sorted(set(props_b) - set(props_a))
        removed_props = sorted(set(props_a) - set(props_b))
        added_req = sorted(req_b - req_a)
        removed_req = sorted(req_a - req_b)
        if added_props or removed_props or added_req or removed_req or changed_props:
            changed_schemas.append(
                SchemaFieldDiff(
                    schema_path=rel_path,
                    added_properties=added_props,
                    removed_properties=removed_props,
                    added_required=added_req,
                    removed_required=removed_req,
                    changed_properties=changed_props,
                )
            )

    return CodexSchemaDiff(
        fingerprint_a=fp_a,
        fingerprint_b=fp_b,
        method_diffs=method_diffs,
        added_schemas=added_schemas,
        removed_schemas=removed_schemas,
        changed_schemas=changed_schemas,
    )


# Resolve a CLI target (directory path, 'stable'/'experimental', or installed version).
def _resolve_target(target: str, codex_bin: str, scratch_root: Path, slot: str) -> Path:
    candidate = Path(target)
    if candidate.is_dir():
        return candidate
    if target == "stable":
        out = scratch_root / slot
        export_codex_schema(codex_bin, out, experimental=False)
        return out
    if target == "experimental":
        out = scratch_root / slot
        export_codex_schema(codex_bin, out, experimental=True)
        return out
    installed = detect_codex_version(codex_bin)
    if target == installed:
        out = scratch_root / slot
        export_codex_schema(codex_bin, out, experimental=False)
        return out
    msg = (
        f"Cannot resolve schema target {target!r}: pass a schema directory path, "
        f"'stable', 'experimental', or installed version {installed!r}."
    )
    raise FileNotFoundError(msg)


# Format a CodexSchemaDiff into a human-readable report string.
def format_diff_report(diff: CodexSchemaDiff, label_a: str, label_b: str) -> str:
    lines: list[str] = [
        f"Codex Schema Diff: {label_a} -> {label_b}",
        f"  Fingerprint A: {diff.fingerprint_a}",
        f"  Fingerprint B: {diff.fingerprint_b}",
    ]
    for envelope, mdiff in diff.method_diffs.items():
        if mdiff.added or mdiff.removed:
            lines.append(f"\n[{envelope}]")
            if mdiff.added:
                lines.append(f"  + added ({len(mdiff.added)}): {', '.join(mdiff.added)}")
            if mdiff.removed:
                lines.append(f"  - removed ({len(mdiff.removed)}): {', '.join(mdiff.removed)}")
    if diff.added_schemas:
        lines.append(f"\n[Schemas Added ({len(diff.added_schemas)})]")
        for item in diff.added_schemas:
            lines.append(f"  + {item}")
    if diff.removed_schemas:
        lines.append(f"\n[Schemas Removed ({len(diff.removed_schemas)})]")
        for item in diff.removed_schemas:
            lines.append(f"  - {item}")
    if diff.changed_schemas:
        lines.append(f"\n[Schemas Changed ({len(diff.changed_schemas)})]")
        for c in diff.changed_schemas:
            parts: list[str] = []
            if c.added_properties:
                parts.append(f"+props={c.added_properties}")
            if c.removed_properties:
                parts.append(f"-props={c.removed_properties}")
            if c.added_required:
                parts.append(f"+req={c.added_required}")
            if c.removed_required:
                parts.append(f"-req={c.removed_required}")
            if c.changed_properties:
                parts.append(f"~props={c.changed_properties}")
            lines.append(f"  ~ {c.schema_path}: {'; '.join(parts)}")
    if (
        diff.fingerprint_a == diff.fingerprint_b
        and not diff.added_schemas
        and not diff.removed_schemas
        and not diff.changed_schemas
    ):
        lines.append("\nNo differences detected.")
    return "\n".join(lines)


# Convert a CodexSchemaDiff into a JSON-serializable dictionary.
def diff_to_dict(diff: CodexSchemaDiff) -> dict[str, object]:
    return {
        "fingerprintA": diff.fingerprint_a,
        "fingerprintB": diff.fingerprint_b,
        "methodDiffs": {
            env: {"added": md.added, "removed": md.removed} for env, md in diff.method_diffs.items()
        },
        "addedSchemas": diff.added_schemas,
        "removedSchemas": diff.removed_schemas,
        "changedSchemas": [
            {
                "schemaPath": c.schema_path,
                "addedProperties": c.added_properties,
                "removedProperties": c.removed_properties,
                "addedRequired": c.added_required,
                "removedRequired": c.removed_required,
                "changedProperties": c.changed_properties,
            }
            for c in diff.changed_schemas
        ],
    }


# Parse CLI flags for tools.codex_diff.
def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Diff two Codex App Server schema directories or versions.",
    )
    parser.add_argument("target_a", help="Schema dir, 'stable', 'experimental', or version.")
    parser.add_argument("target_b", help="Schema dir, 'stable', 'experimental', or version.")
    parser.add_argument("--codex-bin", default="codex", help="Path to codex binary.")
    parser.add_argument("--json", action="store_true", help="Emit JSON output.")
    return parser.parse_args(argv)


# CLI entry point for tools.codex_diff.
def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    with tempfile.TemporaryDirectory(prefix="diacheirisi_codex_diff_") as tmp_dir:
        scratch = Path(tmp_dir)
        dir_a = _resolve_target(args.target_a, args.codex_bin, scratch, "a")
        dir_b = _resolve_target(args.target_b, args.codex_bin, scratch, "b")
        diff = diff_schema_dirs(dir_a, dir_b)

    if args.json:
        sys.stdout.write(json.dumps(diff_to_dict(diff), indent=2) + "\n")
    else:
        sys.stdout.write(format_diff_report(diff, args.target_a, args.target_b) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
