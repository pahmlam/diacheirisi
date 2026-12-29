"""State machine transition table and Hypothesis stateful tests (AC-63)."""

from collections.abc import Callable
from enum import StrEnum

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule, run_state_machine_as_test

from diacheirisi.core.state_machines import (
    APPROVAL_TRANSITIONS,
    ATTEMPT_TRANSITIONS,
    RUN_TRANSITIONS,
    TASK_TRANSITIONS,
    TURN_TRANSITIONS,
    WORKSPACE_TRANSITIONS,
    transition_approval,
    transition_attempt,
    transition_run,
    transition_task,
    transition_turn,
    transition_workspace,
)
from diacheirisi.schemas.enums import (
    ApprovalState,
    AttemptState,
    RunStatus,
    TaskStatus,
    TurnStatus,
    WorkspaceState,
)
from diacheirisi.schemas.errors import StateConflictError


# Verify every transition table covers all enum states and permits only valid targets.
def test_transition_tables_cover_all_states_and_reject_illegal_edges() -> None:
    specs: list[
        tuple[
            type[StrEnum],
            dict[StrEnum, frozenset[StrEnum]],
            Callable[[StrEnum, StrEnum], StrEnum],
        ]
    ] = [
        (RunStatus, RUN_TRANSITIONS, transition_run),  # type: ignore[list-item]
        (TaskStatus, TASK_TRANSITIONS, transition_task),  # type: ignore[list-item]
        (AttemptState, ATTEMPT_TRANSITIONS, transition_attempt),  # type: ignore[list-item]
        (TurnStatus, TURN_TRANSITIONS, transition_turn),  # type: ignore[list-item]
        (ApprovalState, APPROVAL_TRANSITIONS, transition_approval),  # type: ignore[list-item]
        (WorkspaceState, WORKSPACE_TRANSITIONS, transition_workspace),  # type: ignore[list-item]
    ]

    for enum_cls, table, transition_fn in specs:
        all_states = set(enum_cls)
        assert set(table.keys()) == all_states
        for src in enum_cls:
            allowed = table[src]
            assert allowed.issubset(all_states)
            for dst in enum_cls:
                if dst in allowed:
                    assert transition_fn(src, dst) is dst
                else:
                    with pytest.raises(StateConflictError) as exc_info:
                        transition_fn(src, dst)
                    assert exc_info.value.code == "INVALID_STATE_TRANSITION"
                    assert exc_info.value.http_status == 409
                    assert exc_info.value.details["currentState"] == src.value
                    assert exc_info.value.details["targetState"] == dst.value


class LifecycleStateMachine(RuleBasedStateMachine):
    """Hypothesis stateful model exercising all six Diacheirisi lifecycle state machines."""

    def __init__(self) -> None:
        """Initialize each domain entity in its canonical starting state."""
        super().__init__()
        self.run_state: RunStatus = RunStatus.DRAFT
        self.task_state: TaskStatus = TaskStatus.PENDING
        self.attempt_state: AttemptState = AttemptState.CREATED
        self.turn_state: TurnStatus = TurnStatus.START_REQUESTED
        self.approval_state: ApprovalState = ApprovalState.PENDING
        self.workspace_state: WorkspaceState = WorkspaceState.ALLOCATING

    @rule(next_state=st.sampled_from(list(RunStatus)))
    def step_run(self, next_state: RunStatus) -> None:
        """Attempt an arbitrary RunStatus transition and enforce table invariants."""
        if next_state in RUN_TRANSITIONS[self.run_state]:
            self.run_state = transition_run(self.run_state, next_state)
            assert self.run_state is next_state
        else:
            with pytest.raises(StateConflictError):
                transition_run(self.run_state, next_state)

    @rule(next_state=st.sampled_from(list(TaskStatus)))
    def step_task(self, next_state: TaskStatus) -> None:
        """Attempt an arbitrary TaskStatus transition and enforce table invariants."""
        if next_state in TASK_TRANSITIONS[self.task_state]:
            self.task_state = transition_task(self.task_state, next_state)
            assert self.task_state is next_state
        else:
            with pytest.raises(StateConflictError):
                transition_task(self.task_state, next_state)

    @rule(next_state=st.sampled_from(list(AttemptState)))
    def step_attempt(self, next_state: AttemptState) -> None:
        """Attempt an arbitrary AttemptState transition and enforce table invariants."""
        if next_state in ATTEMPT_TRANSITIONS[self.attempt_state]:
            self.attempt_state = transition_attempt(self.attempt_state, next_state)
            assert self.attempt_state is next_state
        else:
            with pytest.raises(StateConflictError):
                transition_attempt(self.attempt_state, next_state)

    @rule(next_state=st.sampled_from(list(TurnStatus)))
    def step_turn(self, next_state: TurnStatus) -> None:
        """Attempt an arbitrary TurnStatus transition and enforce table invariants."""
        if next_state in TURN_TRANSITIONS[self.turn_state]:
            self.turn_state = transition_turn(self.turn_state, next_state)
            assert self.turn_state is next_state
        else:
            with pytest.raises(StateConflictError):
                transition_turn(self.turn_state, next_state)

    @rule(next_state=st.sampled_from(list(ApprovalState)))
    def step_approval(self, next_state: ApprovalState) -> None:
        """Attempt an arbitrary ApprovalState transition and enforce table invariants."""
        if next_state in APPROVAL_TRANSITIONS[self.approval_state]:
            self.approval_state = transition_approval(self.approval_state, next_state)
            assert self.approval_state is next_state
        else:
            with pytest.raises(StateConflictError):
                transition_approval(self.approval_state, next_state)

    @rule(next_state=st.sampled_from(list(WorkspaceState)))
    def step_workspace(self, next_state: WorkspaceState) -> None:
        """Attempt an arbitrary WorkspaceState transition and enforce table invariants."""
        if next_state in WORKSPACE_TRANSITIONS[self.workspace_state]:
            self.workspace_state = transition_workspace(self.workspace_state, next_state)
            assert self.workspace_state is next_state
        else:
            with pytest.raises(StateConflictError):
                transition_workspace(self.workspace_state, next_state)

    @invariant()
    def states_remain_within_transition_tables(self) -> None:
        """Verify all entity states remain valid table keys across arbitrary event sequences."""
        assert self.run_state in RUN_TRANSITIONS
        assert self.task_state in TASK_TRANSITIONS
        assert self.attempt_state in ATTEMPT_TRANSITIONS
        assert self.turn_state in TURN_TRANSITIONS
        assert self.approval_state in APPROVAL_TRANSITIONS
        assert self.workspace_state in WORKSPACE_TRANSITIONS


# Verify AC-63 random event sequences never produce states outside the transition tables.
def test_ac63_random_event_sequences_stay_within_transition_tables() -> None:
    run_state_machine_as_test(
        LifecycleStateMachine,
        settings=settings(max_examples=80, stateful_step_count=40),
    )
