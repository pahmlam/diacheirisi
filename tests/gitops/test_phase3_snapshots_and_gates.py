"""GitOps tests for integration snapshots, security secret scan, and contract schema_diff gates."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

from diacheirisi.gitops.contract_gate import evaluate_contract_gate
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.integration import TaskCandidateInput
from diacheirisi.gitops.security_gate import evaluate_security_gate
from diacheirisi.gitops.snapshots import build_integration_snapshot, compute_upstream_set_hash
from diacheirisi.schemas.enums import FindingSeverity, GateResult


# Run a git command inside repo_path and return trimmed stdout.
def _git(repo_path: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo_path), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


# Initialize a clean local Git repo with an initial commit and return HEAD SHA.
def _init_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    _git(repo_path, "init", "-b", "main")
    _git(repo_path, "config", "user.name", "Diacheirisi GitOps")
    _git(repo_path, "config", "user.email", "gitops@diacheirisi.local")
    (repo_path / "README.md").write_text("# Fixture\n", encoding="utf-8")
    _git(repo_path, "add", ".")
    _git(repo_path, "commit", "-m", "init")
    return _git(repo_path, "rev-parse", "HEAD")


# Create a branch commit from base_sha modifying files and return commit SHA.
def _commit_on_branch(
    repo_path: Path,
    branch: str,
    base_sha: str,
    files: dict[str, str],
    message: str,
) -> str:
    _git(repo_path, "checkout", "-b", branch, base_sha)
    for rel, content in files.items():
        target = repo_path / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    _git(repo_path, "add", ".")
    _git(repo_path, "commit", "-m", message)
    sha = _git(repo_path, "rev-parse", "HEAD")
    _git(repo_path, "checkout", "main")
    return sha


# Verify build_integration_snapshot applies topo candidates cleanly and detects conflicts.
async def test_build_integration_snapshot_topo_order_and_conflict(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    wt_root = tmp_path / "worktrees"
    base_sha = _init_repo(repo_path)

    sha_db = _commit_on_branch(
        repo_path,
        "cand-db",
        base_sha,
        {"db/schema.sql": "CREATE TABLE users(id TEXT PRIMARY KEY);\n"},
        "db schema",
    )
    sha_auth = _commit_on_branch(
        repo_path,
        "cand-auth",
        base_sha,
        {"src/auth.py": "def verify() -> bool:\n    return True\n"},
        "auth helper",
    )
    sha_conflict = _commit_on_branch(
        repo_path,
        "cand-conflict",
        base_sha,
        {"db/schema.sql": "CREATE TABLE users(id INTEGER PRIMARY KEY);\n"},
        "conflicting schema",
    )

    hash_a = compute_upstream_set_hash(base_sha, [("t_db", sha_db), ("t_auth", sha_auth)])
    hash_b = compute_upstream_set_hash(base_sha, [("t_auth", sha_auth), ("t_db", sha_db)])
    assert hash_a == hash_b

    git = GitCli()
    ready = await build_integration_snapshot(
        git,
        repo_path=repo_path,
        worktrees_root=wt_root,
        workspace_id="ws_snap_1",
        run_id="run_snap_test",
        snapshot_seq=1,
        base_sha=base_sha,
        tasks=(
            TaskCandidateInput("t_db", "DB", "refs/heads/cand-db", base_sha, sha_db),
            TaskCandidateInput("t_auth", "Auth", "refs/heads/cand-auth", base_sha, sha_auth),
        ),
    )
    assert ready.status == "READY"
    assert ready.snapshot_sha is not None
    assert (Path(ready.worktree_path) / "db" / "schema.sql").is_file()
    assert (Path(ready.worktree_path) / "src" / "auth.py").is_file()
    assert len(ready.commit_mapping) == 2

    conflict = await build_integration_snapshot(
        git,
        repo_path=repo_path,
        worktrees_root=wt_root,
        workspace_id="ws_snap_2",
        run_id="run_snap_test",
        snapshot_seq=2,
        base_sha=base_sha,
        tasks=(
            TaskCandidateInput("t_db", "DB", "refs/heads/cand-db", base_sha, sha_db),
            TaskCandidateInput(
                "t_conflict", "Conflict", "refs/heads/cand-conflict", base_sha, sha_conflict
            ),
        ),
    )
    assert conflict.status == "CONFLICT"
    assert conflict.snapshot_sha is None
    assert any(item.path == "db/schema.sql" for item in conflict.conflict_details)
    # Main repo remains clean at base_sha.
    assert _git(repo_path, "rev-parse", "HEAD") == base_sha
    assert _git(repo_path, "status", "--porcelain") == ""


# Verify security_gate catches secrets and high-entropy literals with zero raw secret leakage.
async def test_security_gate_detects_secrets_and_redacts_findings(tmp_path: Path) -> None:
    repo_path = tmp_path / "sec_repo"
    base_sha = _init_repo(repo_path)

    raw_openai = "sk-proj-RealSecretValue9876543210ABCDEF"
    raw_gh = "ghp_AbCdEfGhIjKlMnOpQrStUvWxYz123456"
    raw_entropy = "Qz9!mK2#pL8$vR4%wX7^yT6&uN3*bC5@"
    cand_sha = _commit_on_branch(
        repo_path,
        "cand-leak",
        base_sha,
        {"src/config.py": (f'OPENAI = "{raw_openai}"\nGH = "{raw_gh}"\nSALT = "{raw_entropy}"\n')},
        "add leaked credentials",
    )

    git = GitCli()
    res = await evaluate_security_gate(
        git,
        repo_path=repo_path,
        base_sha=base_sha,
        candidate_sha=cand_sha,
        config={"entropyThreshold": 4.0, "failOnSeverity": "high"},
    )
    assert res.result is GateResult.FAIL
    assert len(res.findings) >= 3
    serialized = json.dumps([f.model_dump(by_alias=True) for f in res.findings]) + res.reason
    for secret in (raw_openai, raw_gh, raw_entropy):
        assert secret not in serialized

    clean_sha = _commit_on_branch(
        repo_path,
        "cand-clean",
        base_sha,
        {"src/ok.py": 'TOKEN = "<placeholder>"\n'},
        "safe placeholder",
    )
    clean_res = await evaluate_security_gate(
        git, repo_path=repo_path, base_sha=base_sha, candidate_sha=clean_sha
    )
    assert clean_res.result is GateResult.PASS
    assert clean_res.findings == ()


# Verify contract_gate distinguishes additive OpenAPI changes (PASS) from breaking changes (FAIL).
async def test_contract_gate_schema_diff_breaking_vs_additive(tmp_path: Path) -> None:
    repo_path = tmp_path / "contract_repo"
    base_sha = _init_repo(repo_path)

    openapi_v1 = {
        "openapi": "3.0.3",
        "paths": {
            "/users": {
                "get": {
                    "responses": {
                        "200": {
                            "description": "OK",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "required": ["id"],
                                        "properties": {"id": {"type": "string"}},
                                    }
                                }
                            },
                        }
                    }
                }
            }
        },
    }
    base_with_api = _commit_on_branch(
        repo_path,
        "api-v1",
        base_sha,
        {"docs/api/openapi.json": json.dumps(openapi_v1, indent=2)},
        "initial openapi",
    )

    additive_doc = json.loads(json.dumps(openapi_v1))
    additive_doc["paths"]["/users"]["get"]["responses"]["200"]["content"]["application/json"][
        "schema"
    ]["properties"]["displayName"] = {"type": "string"}
    additive_doc["paths"]["/health"] = {"get": {"responses": {"200": {"description": "OK"}}}}
    additive_sha = _commit_on_branch(
        repo_path,
        "api-additive",
        base_with_api,
        {"docs/api/openapi.json": json.dumps(additive_doc, indent=2)},
        "additive endpoint and optional prop",
    )

    git = GitCli()
    additive_res = await evaluate_contract_gate(
        git,
        repo_path=repo_path,
        base_sha=base_with_api,
        candidate_sha=additive_sha,
    )
    assert additive_res.result is GateResult.PASS
    assert all(f.severity is FindingSeverity.INFO for f in additive_res.findings)

    breaking_doc = json.loads(json.dumps(openapi_v1))
    breaking_doc["paths"]["/users"]["get"]["responses"]["200"]["content"]["application/json"][
        "schema"
    ] = {
        "type": "object",
        "required": [],
        "properties": {},
    }
    breaking_sha = _commit_on_branch(
        repo_path,
        "api-breaking",
        base_with_api,
        {"docs/api/openapi.json": json.dumps(breaking_doc, indent=2)},
        "drop required response field",
    )
    breaking_res = await evaluate_contract_gate(
        git,
        repo_path=repo_path,
        base_sha=base_with_api,
        candidate_sha=breaking_sha,
    )
    assert breaking_res.result is GateResult.FAIL
    assert any(f.severity is FindingSeverity.HIGH for f in breaking_res.findings)
