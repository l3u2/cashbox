"""Public-safe errors for the SDK boundary."""


class SdkError(RuntimeError):
    """Base class for errors that can be exposed without SDK internals."""


class SdkUnavailableError(SdkError):
    """Raised when SDK work cannot be accepted."""


class SdkAuthenticationError(SdkError):
    """Raised when configured SDK authentication cannot succeed."""


class SdkTimeoutError(SdkError):
    """Raised when an SDK call exceeds its wait timeout."""


class SdkUpstreamError(SdkError):
    """Raised when the SDK returns an unusable result or raises an error."""
