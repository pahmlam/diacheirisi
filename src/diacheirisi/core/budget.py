"""Pure hierarchical budget admission headroom and threshold checks (Spec §16.2)."""

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import assert_never

from diacheirisi.schemas.enums import BlockingReason, BudgetDimension, BudgetScopeType


@dataclass(frozen=True, slots=True)
class BudgetLedgerRecord:
    """Immutable snapshot of a budget ledger row across scope and dimension."""

    id: str
    scope_type: BudgetScopeType
    scope_id: str
    dimension: BudgetDimension
    limit_value: int | None
    reserved: int
    consumed: int
    unknown_amount: int
    warned_at_ms: int | None
    halted_at_ms: int | None
    freshness_ms: int
    version: int
    updated_at_ms: int


@dataclass(frozen=True, slots=True)
class BudgetAdmissionResult:
    """Outcome of checking budget headroom and tolerances before admitting work."""

    allowed: bool
    blocking_reason: BlockingReason | None = None
    reason_code: str | None = None
    detail: str | None = None


@dataclass(frozen=True, slots=True)
class BudgetThresholdUpdate:
    """Threshold transition flags computed after updating consumed usage."""

    scope_type: BudgetScopeType
    scope_id: str
    dimension: BudgetDimension
    should_warn: bool
    should_halt: bool
    is_overshoot: bool
    consumed: int
    limit_value: int | None


def compute_token_headroom(limit_value: int, admission_headroom_percent: int) -> int:
    """Compute required remaining token headroom before admitting a new turn."""
    if limit_value < 0:
        raise ValueError("limit_value must be non-negative")
    if admission_headroom_percent < 0 or admission_headroom_percent > 100:
        raise ValueError("admission_headroom_percent must be between 0 and 100")
    return math.ceil(limit_value * admission_headroom_percent / 100)


def evaluate_budget_admission(
    ledgers: Sequence[BudgetLedgerRecord],
    *,
    admission_headroom_percent: int = 10,
    unknown_usage_tolerance: int = 0,
) -> BudgetAdmissionResult:
    """Evaluate all applicable scope ledgers and block with BUDGET if headroom is insufficient."""
    # Spec §16.2 / AC-64: check unknown usage tolerance across all TOKENS ledgers before
    # headroom checks so unattributed usage is reported deterministically across scopes.
    for ledger in ledgers:
        if (
            ledger.dimension is BudgetDimension.TOKENS
            and ledger.unknown_amount > unknown_usage_tolerance
        ):
            return BudgetAdmissionResult(
                allowed=False,
                blocking_reason=BlockingReason.BUDGET,
                reason_code="unknown_usage_exceeds_tolerance",
                detail=(
                    f"{ledger.scope_type.value}:{ledger.scope_id} unknown usage "
                    f"{ledger.unknown_amount} exceeds tolerance {unknown_usage_tolerance}"
                ),
            )

    for ledger in ledgers:
        match ledger.dimension:
            case BudgetDimension.TOKENS:
                if ledger.limit_value is not None:
                    headroom = compute_token_headroom(
                        ledger.limit_value, admission_headroom_percent
                    )
                    remaining = ledger.limit_value - ledger.consumed
                    if remaining < headroom:
                        return BudgetAdmissionResult(
                            allowed=False,
                            blocking_reason=BlockingReason.BUDGET,
                            reason_code="insufficient_token_headroom",
                            detail=(
                                f"{ledger.scope_type.value}:{ledger.scope_id} remaining tokens "
                                f"{remaining} below required headroom {headroom}"
                            ),
                        )
            case (
                BudgetDimension.SLOTS
                | BudgetDimension.ATTEMPTS
                | BudgetDimension.TURNS
                | BudgetDimension.WALL_TIME_SECONDS
            ):
                if (
                    ledger.limit_value is not None
                    and (ledger.reserved + ledger.consumed) >= ledger.limit_value
                ):
                    return BudgetAdmissionResult(
                        allowed=False,
                        blocking_reason=BlockingReason.BUDGET,
                        reason_code=f"{ledger.dimension.value}_exhausted",
                        detail=(
                            f"{ledger.scope_type.value}:{ledger.scope_id} "
                            f"{ledger.dimension.value} exhausted"
                        ),
                    )
            case _ as unreachable:
                assert_never(unreachable)
    return BudgetAdmissionResult(allowed=True)


def evaluate_budget_thresholds(
    ledger: BudgetLedgerRecord,
    *,
    warn_percent: int = 80,
) -> BudgetThresholdUpdate:
    """Compute warning, soft-halt, and actual overshoot flags after usage update (AC-29)."""
    if ledger.limit_value is None:
        return BudgetThresholdUpdate(
            scope_type=ledger.scope_type,
            scope_id=ledger.scope_id,
            dimension=ledger.dimension,
            should_warn=False,
            should_halt=False,
            is_overshoot=False,
            consumed=ledger.consumed,
            limit_value=None,
        )

    should_warn = (
        ledger.warned_at_ms is None and ledger.consumed * 100 >= ledger.limit_value * warn_percent
    )
    should_halt = ledger.halted_at_ms is None and ledger.consumed >= ledger.limit_value
    is_overshoot = ledger.consumed > ledger.limit_value
    return BudgetThresholdUpdate(
        scope_type=ledger.scope_type,
        scope_id=ledger.scope_id,
        dimension=ledger.dimension,
        should_warn=should_warn,
        should_halt=should_halt,
        is_overshoot=is_overshoot,
        consumed=ledger.consumed,
        limit_value=ledger.limit_value,
    )
