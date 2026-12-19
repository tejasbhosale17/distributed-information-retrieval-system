class WorkerError(Exception):
    def __init__(self, stage: str, code: str, message: str, retryable: bool = False):
        super().__init__(message)
        self.stage = stage
        self.code = code
        self.retryable = retryable


class LeaseLost(Exception):
    """The worker may no longer commit side effects for the claimed job."""


class EventValidationError(WorkerError):
    def __init__(self, code: str, message: str):
        super().__init__("EVENT_VALIDATION", code, message)
