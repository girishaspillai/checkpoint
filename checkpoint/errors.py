"""Exceptions raised by Checkpoint."""


class CheckpointError(Exception):
    """Base class for every Checkpoint error."""


class StepFailed(CheckpointError):
    """A step kept failing after all its retries."""

    def __init__(self, step: str, attempts: int, cause: BaseException):
        super().__init__(f"step {step!r} failed after {attempts} attempt(s): {cause!r}")
        self.step = step
        self.attempts = attempts
        self.cause = cause


class NonDeterminismError(CheckpointError):
    """On resume, the workflow called a different step than the one recorded at that position.

    This happens when workflow code changes while runs are in flight, or when the workflow
    branches on something that isn't recorded (the clock, random numbers, an API call made
    outside a step). Replay can't line the history up with the code, so it stops instead of guessing.
    """


class LeaseLost(CheckpointError):
    """This worker no longer owns the workflow (its lease expired and another worker took over,
    or the workflow was cancelled). The worker must stop touching it."""


class WorkflowFailed(CheckpointError):
    """Raised by `Checkpoint.run` / `Checkpoint.result` when the workflow ended in FAILED or CANCELLED."""

    def __init__(self, workflow_id: str, status: str, error: str | None):
        super().__init__(f"workflow {workflow_id!r} {status}: {error}")
        self.workflow_id = workflow_id
        self.status = status
        self.error = error


class Suspend(BaseException):  # noqa: N818 - control flow signal, not an error
    """Internal: unwinds a workflow that is waiting on a durable timer.

    It derives from BaseException so a broad `except Exception` in user code can't swallow it.
    """

    def __init__(self, wake_at: float):
        super().__init__(wake_at)
        self.wake_at = wake_at
