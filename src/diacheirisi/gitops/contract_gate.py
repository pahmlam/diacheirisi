"""Deterministic OpenAPI and JSON-Schema breaking-change diff checker gate."""

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Literal, cast

import yaml

from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import canonicalize_path, resolve_commit_sha
from diacheirisi.schemas.enums import FindingSeverity, GateResult
from diacheirisi.schemas.workflow import ReviewFinding

DEFAULT_CONTRACT_PATHS: tuple[str, ...] = (
    "docs/api/**",
    "**/openapi*.json",
    "**/openapi*.yaml",
    "**/openapi*.yml",
    "**/schema*.json",
)

_HTTP_METHODS: frozenset[str] = frozenset(
    {"get", "put", "post", "delete", "options", "head", "patch", "trace"}
)

_SEVERITY_RANK: dict[FindingSeverity, int] = {
    FindingSeverity.INFO: 0,
    FindingSeverity.LOW: 1,
    FindingSeverity.MEDIUM: 2,
    FindingSeverity.HIGH: 3,
    FindingSeverity.CRITICAL: 4,
}


@dataclass(frozen=True, slots=True)
class ContractGateConfig:
    """Configuration parsed from GateDefinition.config for the contract gate."""

    mode: Literal["schema_diff", "reviewer"] = "schema_diff"
    contract_paths: tuple[str, ...] = DEFAULT_CONTRACT_PATHS
    fail_on_severity: FindingSeverity = FindingSeverity.HIGH

    @classmethod
    def from_dict(cls, raw: Mapping[str, object] | None) -> ContractGateConfig:
        """Build ContractGateConfig safely from GateDefinition.config."""
        if not raw:
            return cls()
        raw_mode = str(raw.get("mode", "schema_diff"))
        mode: Literal["schema_diff", "reviewer"] = (
            "reviewer" if raw_mode == "reviewer" else "schema_diff"
        )
        raw_paths = raw.get("contractPaths")
        paths = DEFAULT_CONTRACT_PATHS
        if isinstance(raw_paths, (list, tuple)) and raw_paths:
            cleaned = tuple(str(p).strip() for p in cast("Sequence[object]", raw_paths) if str(p))
            if cleaned:
                paths = cleaned
        raw_fail = raw.get("failOnSeverity", FindingSeverity.HIGH.value)
        try:
            fail_sev = FindingSeverity(str(raw_fail))
        except ValueError:
            fail_sev = FindingSeverity.HIGH
        return cls(mode=mode, contract_paths=paths, fail_on_severity=fail_sev)


@dataclass(frozen=True, slots=True)
class ContractGateResult:
    """Deterministic outcome and findings from contract schema_diff evaluation."""

    result: GateResult
    findings: tuple[ReviewFinding, ...]
    reason: str
    checked_files: tuple[str, ...]


def _as_dict(value: object) -> dict[str, object]:
    """Narrow an arbitrary parsed JSON/YAML value into a string-keyed dictionary."""
    if not isinstance(value, dict):
        return {}
    typed = cast("dict[object, object]", value)
    return {str(k): v for k, v in typed.items()}


def _as_list(value: object) -> list[object]:
    """Narrow an arbitrary parsed value into a list of objects."""
    if not isinstance(value, list):
        return []
    return list(cast("list[object]", value))


def _matches_contract_path(rel_path: str, patterns: Sequence[str]) -> bool:
    """Return True if repo-relative POSIX path matches any contractPaths glob pattern."""
    posix = PurePosixPath(rel_path)
    for pattern in patterns:
        cleaned = pattern.strip().lstrip("/")
        if not cleaned:
            continue
        if posix.full_match(cleaned):
            return True
        if cleaned.startswith("**/") and posix.full_match(cleaned[3:]):
            return True
    return False


def _parse_contract_document(
    file_path: str,
    raw_text: str,
) -> tuple[dict[str, object] | None, str | None]:
    """Parse JSON or YAML contract text safely without evaluating custom tags."""
    if not raw_text.strip():
        return None, f"Empty contract document '{file_path}'"
    lower = file_path.lower()
    try:
        parsed: object = (
            json.loads(raw_text) if lower.endswith(".json") else yaml.safe_load(raw_text)
        )
    except (json.JSONDecodeError, yaml.YAMLError) as exc:
        return None, f"Invalid JSON/YAML syntax in '{file_path}': {exc}"
    if not isinstance(parsed, dict):
        return None, f"Contract document '{file_path}' must be a JSON/YAML object"
    typed = cast("dict[object, object]", parsed)
    return {str(k): v for k, v in typed.items()}, None


def _resolve_schema(
    schema_obj: object,
    root_doc: dict[str, object],
    *,
    seen_refs: frozenset[str] = frozenset(),
) -> dict[str, object]:
    """Resolve local JSON-pointer `$ref` schemas safely with cycle protection."""
    schema = _as_dict(schema_obj)
    ref = schema.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/") and ref not in seen_refs:
        current: object = root_doc
        for part in ref[2:].split("/"):
            unescaped = part.replace("~1", "/").replace("~0", "~")
            current_dict = _as_dict(current)
            if unescaped not in current_dict:
                return schema
            current = current_dict[unescaped]
        return _resolve_schema(current, root_doc, seen_refs=seen_refs | {ref})
    return schema


def _normalized_types(schema: dict[str, object]) -> set[str]:
    """Extract normalized JSON-Schema type set from `type` or `nullable`."""
    raw_type = schema.get("type")
    types: set[str] = set()
    if isinstance(raw_type, str):
        types.add(raw_type)
    elif isinstance(raw_type, list):
        types.update(str(t) for t in cast("list[object]", raw_type))
    if schema.get("nullable") is True and types:
        types.add("null")
    return types


def _is_type_narrowed(old_types: set[str], new_types: set[str]) -> bool:
    """Return True if new_types drops accepted types or narrows number -> integer."""
    if not old_types or not new_types or old_types == new_types:
        return False
    for old_t in old_types:
        if old_t in new_types:
            continue
        # Allowing number -> integer is narrowing; integer -> number is widening.
        if old_t == "integer" and "number" in new_types:
            continue
        return True
    return False


def _diff_json_schema(
    *,
    file_path: str,
    context: str,
    old_schema_raw: object,
    new_schema_raw: object,
    old_root: dict[str, object],
    new_root: dict[str, object],
    direction: Literal["schema", "request", "response"],
    findings: list[ReviewFinding],
    depth: int = 0,
) -> None:
    """Compare two JSON Schema objects for breaking constraints, required fields, or types."""
    if depth > 12:
        return
    old_s = _resolve_schema(old_schema_raw, old_root)
    new_s = _resolve_schema(new_schema_raw, new_root)
    if not old_s and not new_s:
        return

    old_types = _normalized_types(old_s)
    new_types = _normalized_types(new_s)
    if _is_type_narrowed(old_types, new_types):
        findings.append(
            ReviewFinding(
                id=f"contract:narrowed_type:{len(findings) + 1}",
                severity=FindingSeverity.HIGH,
                file=file_path,
                description=(
                    f"Narrowed type on '{context}': {sorted(old_types)} -> {sorted(new_types)}"
                ),
                impact="Consumers or producers relying on prior type may fail validation",
                recommendation="Keep backward-compatible type or bump contract version.",
                confidence="high",
            )
        )

    old_enum = _as_list(old_s.get("enum"))
    new_enum = _as_list(new_s.get("enum"))
    if old_enum and new_enum:
        removed_enum = [v for v in old_enum if v not in new_enum]
        if removed_enum:
            findings.append(
                ReviewFinding(
                    id=f"contract:removed_enum:{len(findings) + 1}",
                    severity=FindingSeverity.HIGH,
                    file=file_path,
                    description=f"Removed enum value(s) {removed_enum} from '{context}'",
                    impact="Existing payloads using removed enum values become invalid",
                    confidence="high",
                )
            )

    old_req = {str(x) for x in _as_list(old_s.get("required"))}
    new_req = {str(x) for x in _as_list(new_s.get("required"))}
    old_props = _as_dict(old_s.get("properties"))
    new_props = _as_dict(new_s.get("properties"))

    for req_field in sorted(new_req - old_req):
        if direction in {"request", "schema"}:
            findings.append(
                ReviewFinding(
                    id=f"contract:new_required:{len(findings) + 1}",
                    severity=FindingSeverity.HIGH,
                    file=file_path,
                    description=f"Added mandatory field '{req_field}' in '{context}'",
                    impact="Existing clients omitting this field will be rejected",
                    confidence="high",
                )
            )

    for dropped_req in sorted(old_req - new_req):
        if direction in {"response", "schema"}:
            findings.append(
                ReviewFinding(
                    id=f"contract:removed_required:{len(findings) + 1}",
                    severity=FindingSeverity.HIGH,
                    file=file_path,
                    description=f"Removed required field '{dropped_req}' in '{context}'",
                    impact="Consumers expecting required response field may break",
                    confidence="high",
                )
            )

    for prop in sorted(set(old_props) - set(new_props)):
        if prop in old_req:
            if direction == "request":
                findings.append(
                    ReviewFinding(
                        id=f"contract:removed_required_prop:{len(findings) + 1}",
                        severity=FindingSeverity.HIGH,
                        file=file_path,
                        description=f"Removed required property '{prop}' from '{context}'",
                        confidence="high",
                    )
                )
        elif direction == "response":
            findings.append(
                ReviewFinding(
                    id=f"contract:removed_property:{len(findings) + 1}",
                    severity=FindingSeverity.HIGH,
                    file=file_path,
                    description=f"Removed response property '{prop}' from '{context}'",
                    confidence="high",
                )
            )

    for prop in sorted(set(new_props) - set(old_props)):
        if prop not in new_req:
            findings.append(
                ReviewFinding(
                    id=f"contract:added_optional:{len(findings) + 1}",
                    severity=FindingSeverity.INFO,
                    file=file_path,
                    description=f"Added optional property '{prop}' in '{context}'",
                    confidence="high",
                )
            )

    for prop in sorted(set(old_props) & set(new_props)):
        _diff_json_schema(
            file_path=file_path,
            context=f"{context}.{prop}",
            old_schema_raw=old_props[prop],
            new_schema_raw=new_props[prop],
            old_root=old_root,
            new_root=new_root,
            direction=direction,
            findings=findings,
            depth=depth + 1,
        )

    if "items" in old_s and "items" in new_s:
        _diff_json_schema(
            file_path=file_path,
            context=f"{context}[]",
            old_schema_raw=old_s["items"],
            new_schema_raw=new_s["items"],
            old_root=old_root,
            new_root=new_root,
            direction=direction,
            findings=findings,
            depth=depth + 1,
        )


def _collect_parameters(
    path_item: dict[str, object],
    operation: dict[str, object],
) -> dict[tuple[str, str], dict[str, object]]:
    """Merge path-level and operation-level OpenAPI parameters keyed by (name, in)."""
    merged: dict[tuple[str, str], dict[str, object]] = {}
    for source in (_as_list(path_item.get("parameters")), _as_list(operation.get("parameters"))):
        for raw_param in source:
            param = _as_dict(raw_param)
            name = str(param.get("name", ""))
            loc = str(param.get("in", ""))
            if name:
                merged[(name, loc)] = param
    return merged


def _diff_openapi_operations(
    *,
    file_path: str,
    old_doc: dict[str, object],
    new_doc: dict[str, object],
    findings: list[ReviewFinding],
) -> None:
    """Compare OpenAPI paths, operations, parameters, request bodies, and responses."""
    old_paths = _as_dict(old_doc.get("paths"))
    new_paths = _as_dict(new_doc.get("paths"))

    for path_key in sorted(set(old_paths) - set(new_paths)):
        findings.append(
            ReviewFinding(
                id=f"contract:removed_endpoint:{len(findings) + 1}",
                severity=FindingSeverity.HIGH,
                file=file_path,
                description=f"Removed API endpoint '{path_key}'",
                impact="Clients calling this endpoint will receive 404/405",
                confidence="high",
            )
        )

    for path_key in sorted(set(new_paths) - set(old_paths)):
        findings.append(
            ReviewFinding(
                id=f"contract:added_endpoint:{len(findings) + 1}",
                severity=FindingSeverity.INFO,
                file=file_path,
                description=f"Added API endpoint '{path_key}'",
                confidence="high",
            )
        )

    for path_key in sorted(set(old_paths) & set(new_paths)):
        old_item = _as_dict(old_paths[path_key])
        new_item = _as_dict(new_paths[path_key])
        old_ops = {m: _as_dict(v) for m, v in old_item.items() if m.lower() in _HTTP_METHODS}
        new_ops = {m: _as_dict(v) for m, v in new_item.items() if m.lower() in _HTTP_METHODS}

        for method in sorted(set(old_ops) - set(new_ops)):
            findings.append(
                ReviewFinding(
                    id=f"contract:removed_operation:{len(findings) + 1}",
                    severity=FindingSeverity.HIGH,
                    file=file_path,
                    description=f"Removed operation '{method.upper()} {path_key}'",
                    confidence="high",
                )
            )
        for method in sorted(set(new_ops) - set(old_ops)):
            findings.append(
                ReviewFinding(
                    id=f"contract:added_operation:{len(findings) + 1}",
                    severity=FindingSeverity.INFO,
                    file=file_path,
                    description=f"Added operation '{method.upper()} {path_key}'",
                    confidence="high",
                )
            )

        for method in sorted(set(old_ops) & set(new_ops)):
            old_op = old_ops[method]
            new_op = new_ops[method]
            op_label = f"{method.upper()} {path_key}"
            old_params = _collect_parameters(old_item, old_op)
            new_params = _collect_parameters(new_item, new_op)

            for pkey, new_param in sorted(new_params.items()):
                pname, ploc = pkey
                is_req_now = bool(new_param.get("required", False))
                old_param = old_params.get(pkey)
                if old_param is None:
                    sev = FindingSeverity.HIGH if is_req_now else FindingSeverity.INFO
                    kind = "mandatory" if is_req_now else "optional"
                    findings.append(
                        ReviewFinding(
                            id=f"contract:param_{kind}:{len(findings) + 1}",
                            severity=sev,
                            file=file_path,
                            description=(
                                f"Added {kind} parameter '{pname}' ({ploc}) on '{op_label}'"
                            ),
                            confidence="high",
                        )
                    )
                else:
                    was_req = bool(old_param.get("required", False))
                    if is_req_now and not was_req:
                        findings.append(
                            ReviewFinding(
                                id=f"contract:param_required:{len(findings) + 1}",
                                severity=FindingSeverity.HIGH,
                                file=file_path,
                                description=(
                                    f"Parameter '{pname}' ({ploc}) became required on '{op_label}'"
                                ),
                                confidence="high",
                            )
                        )
                    _diff_json_schema(
                        file_path=file_path,
                        context=f"{op_label} param {pname}",
                        old_schema_raw=old_param.get("schema", {}),
                        new_schema_raw=new_param.get("schema", {}),
                        old_root=old_doc,
                        new_root=new_doc,
                        direction="request",
                        findings=findings,
                    )

            old_body = _as_dict(old_op.get("requestBody"))
            new_body = _as_dict(new_op.get("requestBody"))
            if bool(new_body.get("required", False)) and not bool(old_body.get("required", False)):
                findings.append(
                    ReviewFinding(
                        id=f"contract:request_body_required:{len(findings) + 1}",
                        severity=FindingSeverity.HIGH,
                        file=file_path,
                        description=f"Request body became mandatory on '{op_label}'",
                        confidence="high",
                    )
                )
            old_content = _as_dict(old_body.get("content"))
            new_content = _as_dict(new_body.get("content"))
            for media in sorted(set(old_content) & set(new_content)):
                _diff_json_schema(
                    file_path=file_path,
                    context=f"{op_label} requestBody[{media}]",
                    old_schema_raw=_as_dict(old_content[media]).get("schema", {}),
                    new_schema_raw=_as_dict(new_content[media]).get("schema", {}),
                    old_root=old_doc,
                    new_root=new_doc,
                    direction="request",
                    findings=findings,
                )

            old_resps = _as_dict(old_op.get("responses"))
            new_resps = _as_dict(new_op.get("responses"))
            for code in sorted(set(old_resps) & set(new_resps)):
                old_rc = _as_dict(_as_dict(old_resps[code]).get("content"))
                new_rc = _as_dict(_as_dict(new_resps[code]).get("content"))
                for media in sorted(set(old_rc) & set(new_rc)):
                    _diff_json_schema(
                        file_path=file_path,
                        context=f"{op_label} response[{code}][{media}]",
                        old_schema_raw=_as_dict(old_rc[media]).get("schema", {}),
                        new_schema_raw=_as_dict(new_rc[media]).get("schema", {}),
                        old_root=old_doc,
                        new_root=new_doc,
                        direction="response",
                        findings=findings,
                    )


def diff_contract_documents(
    file_path: str,
    old_doc: dict[str, object],
    new_doc: dict[str, object],
) -> list[ReviewFinding]:
    """Compare parsed OpenAPI or JSON-Schema documents and emit ReviewFindings."""
    findings: list[ReviewFinding] = []
    if "paths" in old_doc or "paths" in new_doc:
        _diff_openapi_operations(
            file_path=file_path,
            old_doc=old_doc,
            new_doc=new_doc,
            findings=findings,
        )

    for container_key in ("$defs", "definitions"):
        old_defs = _as_dict(old_doc.get(container_key))
        new_defs = _as_dict(new_doc.get(container_key))
        for name in sorted(set(old_defs) - set(new_defs)):
            findings.append(
                ReviewFinding(
                    id=f"contract:removed_schema:{len(findings) + 1}",
                    severity=FindingSeverity.HIGH,
                    file=file_path,
                    description=f"Removed schema '{name}' from {container_key}",
                    confidence="high",
                )
            )
        for name in sorted(set(old_defs) & set(new_defs)):
            _diff_json_schema(
                file_path=file_path,
                context=name,
                old_schema_raw=old_defs[name],
                new_schema_raw=new_defs[name],
                old_root=old_doc,
                new_root=new_doc,
                direction="schema",
                findings=findings,
            )

    old_comp_schemas = _as_dict(_as_dict(old_doc.get("components")).get("schemas"))
    new_comp_schemas = _as_dict(_as_dict(new_doc.get("components")).get("schemas"))
    for name in sorted(set(old_comp_schemas) - set(new_comp_schemas)):
        findings.append(
            ReviewFinding(
                id=f"contract:removed_component_schema:{len(findings) + 1}",
                severity=FindingSeverity.HIGH,
                file=file_path,
                description=f"Removed schema '{name}' from components.schemas",
                confidence="high",
            )
        )
    for name in sorted(set(old_comp_schemas) & set(new_comp_schemas)):
        _diff_json_schema(
            file_path=file_path,
            context=f"components.schemas.{name}",
            old_schema_raw=old_comp_schemas[name],
            new_schema_raw=new_comp_schemas[name],
            old_root=old_doc,
            new_root=new_doc,
            direction="schema",
            findings=findings,
        )

    if any(k in old_doc or k in new_doc for k in ("properties", "required", "type")):
        _diff_json_schema(
            file_path=file_path,
            context=file_path,
            old_schema_raw=old_doc,
            new_schema_raw=new_doc,
            old_root=old_doc,
            new_root=new_doc,
            direction="schema",
            findings=findings,
        )
    return findings


async def evaluate_contract_gate(
    git: GitCli,
    *,
    repo_path: Path,
    base_sha: str,
    candidate_sha: str,
    config: ContractGateConfig | Mapping[str, object] | None = None,
) -> ContractGateResult:
    """Evaluate changed OpenAPI/JSON-Schema contract files between base_sha and candidate_sha."""
    cfg = config if isinstance(config, ContractGateConfig) else ContractGateConfig.from_dict(config)
    canonical = canonicalize_path(repo_path)
    resolved_base = await resolve_commit_sha(git, canonical, base_sha)
    resolved_cand = await resolve_commit_sha(git, canonical, candidate_sha)
    if resolved_base == resolved_cand:
        return ContractGateResult(
            result=GateResult.PASS,
            findings=(),
            reason="Contract gate passed: zero diff between base and candidate",
            checked_files=(),
        )

    diff_res = await git.run(
        canonical,
        ("diff", "--name-status", "--no-renames", "-z", f"{resolved_base}..{resolved_cand}"),
    )
    tokens = [t.decode("utf-8", errors="replace") for t in diff_res.stdout.split(b"\x00") if t]
    changed_contracts: list[tuple[str, str]] = []
    idx = 0
    while idx + 1 < len(tokens):
        status = tokens[idx]
        path = tokens[idx + 1]
        idx += 2
        if _matches_contract_path(path, cfg.contract_paths):
            changed_contracts.append((status, path))

    if not changed_contracts:
        return ContractGateResult(
            result=GateResult.PASS,
            findings=(),
            reason="Contract gate passed: no matching contract files changed",
            checked_files=(),
        )

    findings: list[ReviewFinding] = []
    checked_files: list[str] = []
    for status, rel_path in changed_contracts:
        checked_files.append(rel_path)
        if status.startswith("D"):
            findings.append(
                ReviewFinding(
                    id=f"contract:deleted_file:{len(findings) + 1}",
                    severity=FindingSeverity.HIGH,
                    file=rel_path,
                    description=f"Deleted contract specification '{rel_path}'",
                    confidence="high",
                )
            )
            continue

        new_res = await git.run(canonical, ("show", f"{resolved_cand}:{rel_path}"), check=False)
        if new_res.returncode != 0:
            findings.append(
                ReviewFinding(
                    id=f"contract:unreadable:{len(findings) + 1}",
                    severity=FindingSeverity.CRITICAL,
                    file=rel_path,
                    description=f"Cannot read contract file '{rel_path}' at candidate SHA",
                    confidence="high",
                )
            )
            continue

        new_doc, parse_err = _parse_contract_document(rel_path, new_res.stdout_text)
        if new_doc is None:
            findings.append(
                ReviewFinding(
                    id=f"contract:invalid_syntax:{len(findings) + 1}",
                    severity=FindingSeverity.CRITICAL,
                    file=rel_path,
                    description=parse_err or f"Invalid JSON/YAML in '{rel_path}'",
                    confidence="high",
                )
            )
            continue

        if status.startswith("A"):
            findings.append(
                ReviewFinding(
                    id=f"contract:added_file:{len(findings) + 1}",
                    severity=FindingSeverity.INFO,
                    file=rel_path,
                    description=f"Added valid contract specification '{rel_path}'",
                    confidence="high",
                )
            )
            continue

        old_res = await git.run(canonical, ("show", f"{resolved_base}:{rel_path}"), check=False)
        if old_res.returncode != 0:
            continue
        old_doc, _old_err = _parse_contract_document(rel_path, old_res.stdout_text)
        if old_doc is None:
            continue
        findings.extend(diff_contract_documents(rel_path, old_doc, new_doc))

    fail_rank = _SEVERITY_RANK[cfg.fail_on_severity]
    blocking = [f for f in findings if _SEVERITY_RANK[f.severity] >= fail_rank]
    gate_result = GateResult.FAIL if blocking else GateResult.PASS
    if blocking:
        reason = (
            f"Contract gate failed: {len(blocking)} breaking/invalid contract finding(s) "
            f"at or above {cfg.fail_on_severity.value}"
        )
    elif findings:
        reason = f"Contract gate passed with {len(findings)} non-breaking finding(s)"
    else:
        reason = "Contract gate passed: no breaking contract changes detected"

    return ContractGateResult(
        result=gate_result,
        findings=tuple(findings),
        reason=reason,
        checked_files=tuple(checked_files),
    )
