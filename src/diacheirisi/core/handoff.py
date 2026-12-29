"""Pure immutable handoff bundle hashing and remaining budget transfer (Spec §11.4, AC-40)."""

import hashlib
import json

from diacheirisi.schemas.domain import TaskBudget
from diacheirisi.schemas.errors import BudgetExceededError
from diacheirisi.schemas.handoff import HandoffBundlePayload, RemainingBudgetSnapshot


def compute_handoff_hash(bundle: HandoffBundlePayload) -> str:
    """Compute a deterministic SHA-256 digest of a canonical HandoffBundlePayload."""
    payload = bundle.model_dump(by_alias=True, mode="json")
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return f"sha256:{hashlib.sha256(encoded).hexdigest()}"


def compute_remaining_budget(
    budget: TaskBudget,
    *,
    attempts_used: int,
    turns_used: int = 0,
    tokens_consumed: int,
    elapsed_wall_seconds: int,
) -> RemainingBudgetSnapshot:
    """Compute remaining task budget for a handoff attempt, raising if exhausted."""
    if attempts_used >= budget.max_attempts:
        raise BudgetExceededError(
            "Task attempt budget exhausted; cannot perform handoff",
            details={"attemptsUsed": attempts_used, "maxAttempts": budget.max_attempts},
        )
    if elapsed_wall_seconds >= budget.max_wall_time_seconds:
        raise BudgetExceededError(
            "Task wall-time budget exhausted; cannot perform handoff",
            details={
                "elapsedWallSeconds": elapsed_wall_seconds,
                "maxWallTimeSeconds": budget.max_wall_time_seconds,
            },
        )
    if budget.soft_token_limit is not None and tokens_consumed >= budget.soft_token_limit:
        raise BudgetExceededError(
            "Task soft token budget exhausted; cannot perform handoff",
            details={
                "tokensConsumed": tokens_consumed,
                "softTokenLimit": budget.soft_token_limit,
            },
        )

    attempts_remaining = budget.max_attempts - attempts_used
    # Spec §11.4: new handoff attempt begins a fresh turn budget bounded by max_turns_per_attempt.
    turns_remaining = (
        max(1, budget.max_turns_per_attempt)
        if turns_used == 0
        else max(0, budget.max_turns_per_attempt - turns_used)
    )
    wall_time_remaining = max(0, budget.max_wall_time_seconds - elapsed_wall_seconds)
    tokens_remaining = (
        None
        if budget.soft_token_limit is None
        else max(0, budget.soft_token_limit - tokens_consumed)
    )
    return RemainingBudgetSnapshot(
        attempts_remaining=attempts_remaining,
        turns_remaining=turns_remaining,
        wall_time_remaining_seconds=wall_time_remaining,
        tokens_remaining=tokens_remaining,
    )
