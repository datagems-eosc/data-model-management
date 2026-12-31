"""The one body of every error response, and the codes it can carry.

The body follows the DataGEMS common error format (datagems-eosc/dg-feature-tracking#9),
so that the Gateway, the UI and the other services read this service's errors
as they read everyone else's. Error responses leave the platform: a message
names what went wrong as the caller sees it, and everything internal, such as
exception text, a database, a host or a path, goes to the log instead.
"""

from collections.abc import Iterable, Sequence
from enum import Enum
from typing import Any

from fastapi import HTTPException
from pydantic import BaseModel, Field

from dmm_api.logging_config import get_correlation_id

SERVICE_SOURCE = "data-model-management"


class ErrorCode(Enum):
    """Each code's HTTP status and who its message is written for.

    Callers build logic on the names: never rename one or reuse it for
    something else. `docs/docs/error-codes.md` lists them all, and a test
    keeps the two equal.
    """

    INVALID_PARAMETER = 400, "system"
    INVALID_BODY = 400, "system"
    INVALID_AP = 400, "system"
    INVALID_DATASET_LOCATION = 400, "system"
    AP_ALREADY_STORED = 400, "system"
    QUERY_REFUSED = 400, "user"
    TOKEN_MISSING = 401, "system"
    TOKEN_INVALID = 401, "system"
    TOKEN_AUDIENCE_MISSING = 403, "system"
    ROLE_MISSING = 403, "user"
    ROUTE_NOT_FOUND = 404, "system"
    DATASET_NOT_FOUND = 404, "user"
    DATASET_FILES_NOT_FOUND = 404, "system"
    QUERY_SOURCE_NOT_FOUND = 404, "user"
    QUERY_RESULT_NOT_FOUND = 404, "user"
    AP_LOG_NOT_FOUND = 404, "user"
    METHOD_NOT_ALLOWED = 405, "system"
    DATASET_ALREADY_REGISTERED = 409, "user"
    DATASET_ALREADY_LOADED = 409, "user"
    ENDPOINT_GONE = 410, "system"
    PAYLOAD_TOO_LARGE = 413, "user"
    VALIDATION_ERROR = 422, "user"
    REQUEST_REFUSED = 400, "system"
    UPSTREAM_REFUSED = 424, "system"
    AP_EXECUTION_FAILED = 424, "user"
    INTERNAL_ERROR = 500, "system"
    UPSTREAM_FAILED = 502, "system"
    DATASET_NOT_CONVERTIBLE = 502, "system"
    UPSTREAM_UNREACHABLE = 503, "system"
    TOKEN_KEYS_UNAVAILABLE = 503, "system"
    SERVICE_NOT_READY = 503, "system"
    UPSTREAM_TIMEOUT = 504, "system"

    def __new__(cls, status: int, visibility: str):
        # Codes share a status and a visibility, and Enum would make those
        # with equal values one member: number them instead.
        member = object.__new__(cls)
        member._value_ = len(cls.__members__)
        member.status = status
        member.visibility = visibility
        return member


class ErrorBody(BaseModel):
    """The body of every error response, for the OpenAPI document."""

    source: str = Field(description="The component that failed: this service.")
    code: str = Field(description="A stable code; the documentation lists them.")
    visibility: str = Field(
        description=(
            "`user`: the message is written for end users. "
            "`system`: it is written for integrators and operators."
        )
    )
    message: str = Field(description="What went wrong.")
    context: dict[str, Any] | None = Field(
        None, description="Details that help the caller handle the error."
    )
    correlationId: str | None = Field(
        None, description="Finds the request in the service's logs."
    )
    causes: list[dict[str, Any]] | None = Field(
        None,
        description=(
            "The errors received from the services this one called, closest "
            "first, the last being the initial cause."
        ),
    )
    error: str = Field(description="The same text as `message`.")
    details: dict[str, Any] | None = Field(
        None, description="The same object as `context`."
    )
    detail: list[dict[str, Any]] | None = Field(
        None, description="On `VALIDATION_ERROR` only: the framework's own error list."
    )


# For FastAPI's `responses`: documents the body for every error status, and
# replaces the 422 body that FastAPI documents by default.
ERROR_RESPONSES = {
    "default": {"model": ErrorBody, "description": "An error, in the common format."}
}


def error_body(
    code: ErrorCode,
    message: str,
    *,
    context: dict[str, Any] | None = None,
    causes: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build an error body, under the correlation ID of the current request."""
    body: dict[str, Any] = {
        "source": SERVICE_SOURCE,
        "code": code.name,
        "visibility": code.visibility,
        "message": message,
        # What clients read before the common format; kept beside it.
        "error": message,
        "correlationId": get_correlation_id(),
    }
    if context:
        body["context"] = body["details"] = context
    if causes:
        body["causes"] = causes
    return body


class ApiError(HTTPException):
    """An error response: its code gives the status, `detail` is the message."""

    def __init__(
        self,
        code: ErrorCode,
        message: str,
        *,
        context: dict[str, Any] | None = None,
        causes: list[dict[str, Any]] | None = None,
    ):
        super().__init__(status_code=code.status, detail=message)
        self.code = code
        self.context = context
        self.causes = causes

    def body(self) -> dict[str, Any]:
        return error_body(
            self.code, self.detail, context=self.context, causes=self.causes
        )

    def error_object(self) -> dict[str, Any]:
        """The error as another body or a log holds it: with its status, and
        without the names kept for clients from before the common format."""
        body = self.body()
        del body["error"]
        body.pop("details", None)
        return {"statusCode": self.status_code, **body}


# What the framework raises itself. Its own texts are not passed on: they can
# hold a parser's message.
_FRAMEWORK_ERRORS = {
    400: (ErrorCode.INVALID_BODY, "The request body could not be read."),
    401: (ErrorCode.TOKEN_MISSING, "Missing bearer token"),
    404: (ErrorCode.ROUTE_NOT_FOUND, "No endpoint matches this path."),
    405: (ErrorCode.METHOD_NOT_ALLOWED, "This endpoint does not accept this method."),
}


def framework_error_body(status_code: int) -> dict[str, Any]:
    """The body of an HTTP error raised by the framework, not by this service."""
    if status_code in _FRAMEWORK_ERRORS:
        code, message = _FRAMEWORK_ERRORS[status_code]
    elif status_code < 500:
        code, message = ErrorCode.REQUEST_REFUSED, "The request was refused."
    else:
        code, message = ErrorCode.INTERNAL_ERROR, "Internal server error"
    return error_body(code, message)


def field_errors(errors: Iterable[dict[str, Any]]) -> list[dict[str, str]]:
    """Pydantic's errors as the common format's `[{field, message}]`."""
    return [{"field": _field(e["loc"]), "message": e["msg"]} for e in errors]


def _field(location: Sequence[str | int]) -> str:
    """A location as a path, such as `datasets[3].id`."""
    path = ""
    for part in location:
        if isinstance(part, int):
            path += f"[{part}]"
        else:
            path += f".{part}" if path else part
    return path
