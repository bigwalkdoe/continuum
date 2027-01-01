"""Exception hierarchy for the Continuum Python SDK.

Transport failures (network, timeout, invalid success-body JSON) are
``TransportError`` and are distinct from HTTP error responses, which are
``ApiError`` carrying the status, API message, and raw body.
"""

from __future__ import annotations

from typing import Optional


class ContinuumError(Exception):
    """Base class for all Continuum SDK errors."""


class ConfigurationError(ContinuumError):
    """Raised when the client is missing a required setting (base URL/token)."""


class ApiError(ContinuumError):
    """An admin API error response (HTTP status >= 400).

    Attributes:
        status: HTTP status code.
        message: The API's ``error`` message when available, else a short
            description of the body/status.
        body: The raw response body (or ``None`` when empty).
    """

    def __init__(self, status: int, message: str, body: Optional[str] = None):
        self.status = status
        self.message = message
        self.body = body
        super().__init__(f"HTTP {status}: {message}")


class TransportError(ContinuumError):
    """A transport-level failure: connection error, timeout, or invalid JSON.

    This is distinct from :class:`ApiError`: the server did not (or did not
    completely) produce a meaningful HTTP response, so no API status/message
    exists.
    """

    def __init__(self, message: str, cause: Optional[BaseException] = None):
        self.cause = cause
        super().__init__(message)