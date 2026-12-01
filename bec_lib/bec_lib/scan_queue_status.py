"""Shared execution and operating states for scan queues."""

from __future__ import annotations

from enum import Enum


class InstructionQueueStatus(Enum):
    """Execution states of an instruction queue entry and its worker."""

    STOPPED = -1
    PENDING = 0
    IDLE = 1
    PAUSED = 2
    DEFERRED_PAUSE = 3
    RUNNING = 4
    COMPLETED = 5
    CANCELLED = 6


# Queue messages carry enum names, so shared groups use names for direct comparison.
FAILED_INSTRUCTION_QUEUE_STATUS_NAMES = frozenset(
    {InstructionQueueStatus.STOPPED.name, InstructionQueueStatus.CANCELLED.name}
)
TERMINAL_INSTRUCTION_QUEUE_STATUS_NAMES = FAILED_INSTRUCTION_QUEUE_STATUS_NAMES | {
    InstructionQueueStatus.COMPLETED.name
}
# These entries have not produced results; keep their history separate from results.
NON_RESULT_INSTRUCTION_QUEUE_STATUS_NAMES = frozenset(
    {InstructionQueueStatus.PENDING.name, InstructionQueueStatus.CANCELLED.name}
)


class ScanQueueStatus(Enum):
    """Operating states of a scan queue."""

    PAUSED = 0
    RUNNING = 1
    LOCKED = 2
