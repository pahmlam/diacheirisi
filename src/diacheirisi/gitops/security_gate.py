"""Deterministic secret and credential scanner gate over Git diffs and untracked text."""

import math
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast

from diacheirisi.core.redaction import redact_text
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import canonicalize_path, resolve_commit_sha
from diacheirisi.schemas.enums import FindingSeverity, GateResult
from diacheirisi.schemas.workflow import ReviewFinding

_SEVERITY_RANK: dict[FindingSeverity, int] = {
    FindingSeverity.INFO: 0,
    FindingSeverity.LOW: 1,
    FindingSeverity.MEDIUM: 2,
    FindingSeverity.HIGH: 3,
    FindingSeverity.CRITICAL: 4,
}

_PLACEHOLDER_LITERALS: frozenset[str] = frozenset(
    {
        "[redacted]",
        "redacted",
        "changeme",
        "placeholder",
        "example",
        "dummy",
        "test",
        "none",
        "null",
        "undefined",
        "xxxxxxxx",
        "********",
    }
)


@dataclass(frozen=True, slots=True)
class _SecretRule:
    """Single regex secret detection rule with default severity."""

    rule_id: str
    severity: FindingSeverity
    pattern: re.Pattern[str]
    description: str
    secret_group: int = 0


_SECRET_RULES: tuple[_SecretRule, ...] = (
    _SecretRule(
        rule_id="pem_private_key",
        severity=FindingSeverity.CRITICAL,
        pattern=re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----"),
        description="PEM private key header detected",
    ),
    _SecretRule(
        rule_id="openai_anthropic_key",
        severity=FindingSeverity.CRITICAL,
        pattern=re.compile(r"\bsk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_\-]{16,}\b"),
        description="API secret key (sk-...) detected",
    ),
    _SecretRule(
        rule_id="github_pat",
        severity=FindingSeverity.CRITICAL,
        pattern=re.compile(
            r"\b(?:(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b"
        ),
        description="GitHub personal access token detected",
    ),
    _SecretRule(
        rule_id="aws_access_key",
        severity=FindingSeverity.CRITICAL,
        pattern=re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
        description="AWS access key ID detected",
    ),
    _SecretRule(
        rule_id="jwt_token",
        severity=FindingSeverity.HIGH,
        pattern=re.compile(r"\beyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\b"),
        description="JSON Web Token (JWT) detected",
    ),
    _SecretRule(
        rule_id="url_credentials",
        severity=FindingSeverity.HIGH,
        pattern=re.compile(
            r"(?:^|(?<=[\s\"'(=,]))[a-zA-Z][a-zA-Z0-9+.-]{0,31}://([^\s/:@]+:[^\s/@]+)@"
        ),
        description="Embedded URL credentials detected",
        secret_group=1,
    ),
    _SecretRule(
        rule_id="secret_assignment",
        severity=FindingSeverity.HIGH,
        pattern=re.compile(
            r"(?i)\b(?:password|passwd|secret|api_key|apikey|access_token|"
            r"client_secret|private_key|auth_token|token)\b\s*[:=]\s*"
            r"[\"']([^\"'\r\n]{8,})[\"']"
        ),
        description="Explicit secret assignment detected",
        secret_group=1,
    ),
)

_QUOTED_LITERAL_RE = re.compile(r"[\"']([A-Za-z0-9+/=_\-!@#$%^&*~]{20,})[\"']")
_DIFF_FILE_RE = re.compile(r"^\+\+\+ b/(.+)$")
_DIFF_HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")
_MAX_UNTRACKED_BYTES = 1_048_576


@dataclass(frozen=True, slots=True)
class SecurityGateConfig:
    """Configuration options parsed from GateDefinition.config for security gate."""

    entropy_threshold: float = 4.5
    min_entropy_length: int = 20
    fail_on_severity: FindingSeverity = FindingSeverity.HIGH
    allow_patterns: tuple[str, ...] = ()
    severity_policy: Mapping[str, FindingSeverity] = ()  # type: ignore[assignment]
    scan_untracked: bool = False

    @classmethod
    def from_dict(cls, raw: Mapping[str, object] | None) -> SecurityGateConfig:
        """Build SecurityGateConfig safely from GateDefinition.config."""
        if not raw:
            return cls(severity_policy={})
        raw_thresh = raw.get("entropyThreshold", 4.5)
        threshold = float(raw_thresh) if isinstance(raw_thresh, (int, float)) else 4.5
        raw_len = raw.get("minEntropyLength", 20)
        min_len = int(raw_len) if isinstance(raw_len, int) and raw_len >= 8 else 20
        raw_fail = raw.get("failOnSeverity", FindingSeverity.HIGH.value)
        try:
            fail_sev = FindingSeverity(str(raw_fail))
        except ValueError:
            fail_sev = FindingSeverity.HIGH
        raw_allow = raw.get("allowPatterns", ())
        allow: tuple[str, ...] = ()
        if isinstance(raw_allow, (list, tuple)):
            allow = tuple(str(x) for x in cast("Sequence[object]", raw_allow) if str(x))
        sev_map: dict[str, FindingSeverity] = {}
        raw_sev_policy = raw.get("severityPolicy")
        if isinstance(raw_sev_policy, dict):
            for k, v in cast("dict[object, object]", raw_sev_policy).items():
                try:
                    sev_map[str(k)] = FindingSeverity(str(v))
                except ValueError:
                    continue
        scan_untracked = bool(raw.get("scanUntracked", False))
        return cls(
            entropy_threshold=threshold,
            min_entropy_length=min_len,
            fail_on_severity=fail_sev,
            allow_patterns=allow,
            severity_policy=sev_map,
            scan_untracked=scan_untracked,
        )


@dataclass(frozen=True, slots=True)
class SecurityGateResult:
    """Deterministic outcome and redacted findings from the security gate."""

    result: GateResult
    findings: tuple[ReviewFinding, ...]
    reason: str
    scanned_files: tuple[str, ...]


def shannon_entropy(text: str) -> float:
    """Compute Shannon entropy in bits per character for a non-empty string."""
    if not text:
        return 0.0
    counts = Counter(text)
    length = len(text)
    return -sum((count / length) * math.log2(count / length) for count in counts.values())


def _is_placeholder(value: str) -> bool:
    """Return True if value looks like an obvious template/redacted placeholder."""
    lowered = value.strip().lower()
    if lowered in _PLACEHOLDER_LITERALS:
        return True
    if lowered.startswith("<") and lowered.endswith(">"):
        return True
    if lowered.startswith("${") and lowered.endswith("}"):
        return True
    return len(set(lowered)) <= 2


def _mask_spans(line: str, spans: Sequence[tuple[int, int]]) -> str:
    """Mask all secret spans in line and apply redact_text before truncating."""
    if not spans:
        return redact_text(line).strip()[:200]
    merged: list[tuple[int, int]] = []
    for start, end in sorted(spans):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    parts: list[str] = []
    cursor = 0
    for start, end in merged:
        parts.append(line[cursor:start])
        parts.append("[REDACTED]")
        cursor = end
    parts.append(line[cursor:])
    return redact_text("".join(parts)).strip()[:200]


def _compile_allow_patterns(patterns: Sequence[str]) -> tuple[re.Pattern[str], ...]:
    """Compile allowPatterns safely, escaping any invalid regex literal."""
    compiled: list[re.Pattern[str]] = []
    for pat in patterns:
        try:
            compiled.append(re.compile(pat))
        except re.error:
            compiled.append(re.compile(re.escape(pat)))
    return tuple(compiled)


def _is_allowed(
    file_path: str,
    matched_text: str,
    allow_res: Sequence[re.Pattern[str]],
) -> bool:
    """Return True if either the file path or matched token matches allowPatterns."""
    return any(
        r.search(file_path) is not None or r.search(matched_text) is not None for r in allow_res
    )


@dataclass(frozen=True, slots=True)
class _PendingFinding:
    """Intermediate finding metadata collected before line-level evidence masking."""

    rule_id: str
    severity: FindingSeverity
    description: str
    impact: str
    recommendation: str
    confidence: Literal["high", "medium", "low"]


def _scan_line(
    *,
    file_path: str,
    line_no: int,
    line_text: str,
    config: SecurityGateConfig,
    allow_res: Sequence[re.Pattern[str]],
    findings: list[ReviewFinding],
) -> None:
    """Scan a single added or untracked line for secret patterns and high-entropy tokens."""
    matched_spans: list[tuple[int, int]] = []
    pending: list[_PendingFinding] = []
    for rule in _SECRET_RULES:
        # Guard url_credentials so lines without a scheme separator never invoke regex matching.
        if rule.rule_id == "url_credentials" and "://" not in line_text:
            continue
        for match in rule.pattern.finditer(line_text):
            start, end = match.span(rule.secret_group)
            secret_val = match.group(rule.secret_group)
            if _is_placeholder(secret_val) or _is_allowed(file_path, secret_val, allow_res):
                continue
            matched_spans.append((start, end))
            sev = config.severity_policy.get(rule.rule_id, rule.severity)
            pending.append(
                _PendingFinding(
                    rule_id=rule.rule_id,
                    severity=sev,
                    description=f"[{rule.rule_id}] {rule.description}",
                    impact="Credential or secret exposure in repository diff",
                    recommendation="Remove the secret and rotate any exposed credential.",
                    confidence="high",
                )
            )

    for qmatch in _QUOTED_LITERAL_RE.finditer(line_text):
        qstart, qend = qmatch.span(1)
        token = qmatch.group(1)
        if len(token) < config.min_entropy_length:
            continue
        if any(not (qend <= ms or qstart >= me) for ms, me in matched_spans):
            continue
        if _is_placeholder(token) or _is_allowed(file_path, token, allow_res):
            continue
        # Skip obvious repo paths or sha256 prefixes to prevent false positives.
        if token.startswith(("./", "../", "/")) or ("/" in token and token.count("/") >= 2):
            continue
        if shannon_entropy(token) < config.entropy_threshold:
            continue
        matched_spans.append((qstart, qend))
        sev = config.severity_policy.get("high_entropy_secret", FindingSeverity.MEDIUM)
        pending.append(
            _PendingFinding(
                rule_id="high_entropy_secret",
                severity=sev,
                description="[high_entropy_secret] High-entropy string literal detected",
                impact="Potential hardcoded secret or API token",
                recommendation="Verify literal is non-secret or move it to runtime configuration.",
                confidence="medium",
            )
        )

    if not pending:
        return

    # Mask every secret span on the line together so one finding never leaks another secret.
    evidence = _mask_spans(line_text, matched_spans)
    clamped_line = max(1, line_no)
    for item in pending:
        findings.append(
            ReviewFinding(
                id=f"sec:{item.rule_id}:{len(findings) + 1}",
                severity=item.severity,
                file=file_path,
                line=clamped_line,
                description=item.description,
                evidence=evidence,
                impact=item.impact,
                recommendation=item.recommendation,
                confidence=item.confidence,
            )
        )


def scan_unified_diff_text(
    diff_text: str,
    *,
    config: SecurityGateConfig | None = None,
) -> tuple[list[ReviewFinding], tuple[str, ...]]:
    """Scan `git diff -U0 --no-color` text for secrets without leaking matched tokens."""
    cfg = SecurityGateConfig(severity_policy={}) if config is None else config
    allow_res = _compile_allow_patterns(cfg.allow_patterns)
    findings: list[ReviewFinding] = []
    scanned_files: list[str] = []
    seen_files: set[str] = set()

    current_file: str | None = None
    current_line = 1
    skip_binary = False

    for raw_line in diff_text.splitlines():
        if raw_line.startswith("diff --git "):
            current_file = None
            skip_binary = False
            continue
        if raw_line.startswith("Binary files ") or raw_line.startswith("GIT binary patch"):
            skip_binary = True
            continue
        file_match = _DIFF_FILE_RE.match(raw_line)
        if file_match is not None:
            matched_file = str(file_match.group(1))
            current_file = matched_file
            if matched_file not in seen_files:
                seen_files.add(matched_file)
                scanned_files.append(matched_file)
            continue
        if raw_line.startswith("+++ /dev/null"):
            current_file = None
            continue
        hunk_match = _DIFF_HUNK_RE.match(raw_line)
        if hunk_match is not None:
            current_line = int(hunk_match.group(1))
            continue
        if skip_binary or current_file is None:
            continue
        if raw_line.startswith("+") and not raw_line.startswith("+++"):
            _scan_line(
                file_path=current_file,
                line_no=current_line,
                line_text=raw_line[1:],
                config=cfg,
                allow_res=allow_res,
                findings=findings,
            )
            current_line += 1
        elif raw_line.startswith(" "):
            current_line += 1

    return findings, tuple(scanned_files)


def _is_binary_bytes(sample: bytes) -> bool:
    """Return True if raw file bytes contain NUL bytes indicating binary content."""
    return b"\x00" in sample[:8192]


async def evaluate_security_gate(
    git: GitCli,
    *,
    repo_path: Path,
    base_sha: str,
    candidate_sha: str | None = None,
    config: SecurityGateConfig | Mapping[str, object] | None = None,
    scan_untracked: bool | None = None,
) -> SecurityGateResult:
    """Run deterministic secret scan over base_sha..candidate_sha (and optional untracked)."""
    cfg = config if isinstance(config, SecurityGateConfig) else SecurityGateConfig.from_dict(config)
    effective_untracked = cfg.scan_untracked if scan_untracked is None else scan_untracked
    canonical = canonicalize_path(repo_path)
    resolved_base = await resolve_commit_sha(git, canonical, base_sha)

    if candidate_sha is not None:
        resolved_cand = await resolve_commit_sha(git, canonical, candidate_sha)
        if resolved_base == resolved_cand:
            diff_text = ""
        else:
            diff_res = await git.run(
                canonical,
                ("diff", "-U0", "--no-color", f"{resolved_base}..{resolved_cand}"),
            )
            diff_text = diff_res.stdout_text
    else:
        diff_res = await git.run(
            canonical,
            ("diff", "-U0", "--no-color", resolved_base),
        )
        diff_text = diff_res.stdout_text

    findings, diff_files = scan_unified_diff_text(diff_text, config=cfg)
    scanned: list[str] = list(diff_files)
    seen_files = set(scanned)

    if effective_untracked:
        allow_res = _compile_allow_patterns(cfg.allow_patterns)
        ls_res = await git.run(
            canonical,
            ("ls-files", "--others", "--exclude-standard", "-z"),
        )
        for token in ls_res.stdout.split(b"\x00"):
            if not token:
                continue
            rel = token.decode("utf-8", errors="replace")
            file_path = canonical / rel
            if not file_path.is_file() or file_path.is_symlink():
                continue
            if file_path.stat().st_size > _MAX_UNTRACKED_BYTES:
                continue
            raw_bytes = file_path.read_bytes()
            if _is_binary_bytes(raw_bytes):
                continue
            if rel not in seen_files:
                seen_files.add(rel)
                scanned.append(rel)
            text = raw_bytes.decode("utf-8", errors="replace")
            for idx, line_text in enumerate(text.splitlines(), start=1):
                _scan_line(
                    file_path=rel,
                    line_no=idx,
                    line_text=line_text,
                    config=cfg,
                    allow_res=allow_res,
                    findings=findings,
                )

    fail_rank = _SEVERITY_RANK[cfg.fail_on_severity]
    blocking = [f for f in findings if _SEVERITY_RANK[f.severity] >= fail_rank]
    gate_result = GateResult.FAIL if blocking else GateResult.PASS
    if blocking:
        reason = (
            f"Security gate failed: {len(blocking)} secret/credential finding(s) "
            f"at or above {cfg.fail_on_severity.value}"
        )
    elif findings:
        reason = (
            f"Security gate passed with {len(findings)} advisory finding(s) "
            f"below {cfg.fail_on_severity.value}"
        )
    else:
        reason = "Security gate passed: no secrets or credentials detected"

    return SecurityGateResult(
        result=gate_result,
        findings=tuple(findings),
        reason=redact_text(reason),
        scanned_files=tuple(scanned),
    )
