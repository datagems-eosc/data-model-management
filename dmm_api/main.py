import asyncio
import os
import time
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, RedirectResponse
import httpx
from starlette.exceptions import HTTPException
import structlog
import uvicorn

from dmm_api.config import APP_VERSION, require_configuration
from dmm_api.errors import (
    ERROR_RESPONSES,
    ApiError,
    ErrorCode,
    error_body,
    field_errors,
    framework_error_body,
)
from dmm_api.logging_config import (
    CORRELATION_HEADER,
    close_log_files,
    configure_logging,
    correlation_id_from_header,
    request_context,
)
from dmm_api.uploads import BodyLimitMiddleware
from dmm_api.tools.AP import log_AP
from dmm_api.resources.dataset import router as dataset_router
from dmm_api.resources.converter import router as converter_router
from dmm_api.resources.security import router as security_router

configure_logging()
require_configuration()

logger = structlog.get_logger(__name__)

# Short enough that a readiness probe gets its answer before its own timeout,
# which it must set above this.
GRAFEO_READY_TIMEOUT_SECONDS = 4.0

# Kubernetes probes call these every few seconds; a summary entry for each
# successful call would bury the real requests in the logs. A failed call is
# still logged. Matched as suffixes, so the path is the same with or without
# the proxy's ROOT_PATH prefix.
HEALTH_PATHS = ("/api/v1/health", "/api/v1/health/ready")


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    # Kubernetes stops the pod; write what is still queued before it goes.
    await asyncio.to_thread(close_log_files)


app = FastAPI(
    title="Dataset API",
    description="API for data and model management",
    version=APP_VERSION,
    openapi_url="/api/v1/openapi.json",
    docs_url="/api/v1/swagger",
    redoc_url="/api/v1/redoc",
    root_path=os.getenv("ROOT_PATH", ""),
    lifespan=lifespan,
    responses=ERROR_RESPONSES,
)


# TODO: check if we need to change the API path prefix or not
app.include_router(dataset_router, prefix="/api/v1")
app.include_router(converter_router, prefix="/api/v1")
app.include_router(security_router, prefix="/api/v1")

# Added before log_request, so that it runs inside it: its 413 then carries
# the correlation ID and gets a request summary entry.
app.add_middleware(BodyLimitMiddleware)


@app.middleware("http")
async def log_request(request: Request, call_next):
    """Give the request a correlation ID and log one summary entry for it."""
    correlation_id = correlation_id_from_header(request.headers.get(CORRELATION_HEADER))
    started = time.perf_counter()
    with request_context(correlation_id):
        try:
            response = await call_next(request)
        except Exception:
            logger.exception("unhandled exception")
            response = JSONResponse(
                status_code=500,
                content=error_body(ErrorCode.INTERNAL_ERROR, "Internal server error"),
            )
        status_code = response.status_code
        # 424 means a downstream service failed, not the caller.
        if status_code >= 500 or status_code == 424:
            outcome, log = "server_error", logger.error
        elif status_code >= 400:
            outcome, log = "client_error", logger.warning
        else:
            outcome, log = "success", logger.info
        path = request.url.path
        if not (outcome == "success" and path.endswith(HEALTH_PATHS)):
            log(
                "request finished",
                method=request.method,
                path=path,
                status_code=status_code,
                duration_ms=round((time.perf_counter() - started) * 1000, 1),
                outcome=outcome,
            )
    response.headers[CORRELATION_HEADER] = correlation_id
    return response


@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    """Answer an HTTP error, the framework's own included, in the common format."""
    # Error bodies carry no exception text, so that nothing internal reaches the
    # caller. A server error raised while handling an exception logs it here,
    # with its traceback, under the request's correlation ID.
    if exc.status_code >= 500 and exc.__context__ is not None:
        logger.error(
            "request failed with an exception",
            status_code=exc.status_code,
            exc_info=exc.__context__,
        )
    body = (
        exc.body()
        if isinstance(exc, ApiError)
        else framework_error_body(exc.status_code)
    )
    # The framework's headers say what to do next, such as `Allow` on a 405.
    return JSONResponse(status_code=exc.status_code, content=body, headers=exc.headers)


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    """Answer a request that does not match the endpoint's schema."""
    errors = exc.errors()
    # A location starts with where the value was sent, such as `query`.
    fields = [{**e, "loc": e["loc"][1:] or e["loc"]} for e in errors]
    body = error_body(
        ErrorCode.VALIDATION_ERROR,
        "The request is not valid.",
        context={"errors": field_errors(fields)},
    )
    # FastAPI's own list, which clients read before the common format.
    body["detail"] = jsonable_encoder(errors)
    return JSONResponse(status_code=ErrorCode.VALIDATION_ERROR.status, content=body)


# Root
@app.get("/", include_in_schema=False)
async def home():
    """Root endpoint to redirect to the API home"""
    return RedirectResponse(url="/api/v1")


@app.get("/api/v1/health")
async def health():
    """Liveness: answers while the process serves requests, calling nothing else."""
    return {"status": "ok", "version": APP_VERSION}


async def _grafeo_check() -> str:
    """Ask Grafeo for one row; return "ok", "unreachable" or "error"."""
    # Read through log_AP, not copied here, so the Grafeo upgrade check's
    # rebinding of the settings reaches this call too.
    try:
        async with httpx.AsyncClient(timeout=GRAFEO_READY_TIMEOUT_SECONDS) as client:
            response = await client.post(
                f"{log_AP.GRAFEO_URL}/cypher",
                json={"query": "RETURN 1 AS ok"},
                headers=log_AP.GRAFEO_HEADERS,
            )
    except httpx.HTTPError as exc:
        logger.warning(
            "readiness: Grafeo did not answer", error_type=type(exc).__name__
        )
        return "unreachable"
    if response.status_code != 200:
        # A 401 here means the service's Grafeo token is refused, which breaks
        # every Grafeo read and write as surely as Grafeo being down.
        logger.warning("readiness: Grafeo refused", status_code=response.status_code)
        return "error"
    return "ok"


@app.get(
    "/api/v1/health/ready",
    responses={503: {"description": "A check failed: the service cannot serve data."}},
)
async def health_ready():
    """Readiness: whether Grafeo answers. The other services are not checked.

    A called service that is down is not this pod's fault, and failing
    readiness for it would take the pod out of the Service for no gain.
    """
    grafeo = await _grafeo_check()
    content = {"version": APP_VERSION, "checks": {"grafeo": grafeo}}
    if grafeo == "ok":
        return {"status": "ok", **content}
    code = ErrorCode.SERVICE_NOT_READY
    return JSONResponse(
        status_code=code.status,
        content={
            "status": "unavailable",
            **content,
            **error_body(code, "The service cannot serve data."),
        },
    )


# API
@app.get("/api/v1")
async def api_home():
    """API root endpoint showing available endpoints"""
    return {
        "message": f"API V1 is running (version: {APP_VERSION})",
        "endpoints": {
            "health": {
                "description": "Liveness, with the running version",
                "methods": ["GET"],
                "url": "/api/v1/health",
            },
            "health/ready": {
                "description": "Readiness: whether Grafeo answers",
                "methods": ["GET"],
                "url": "/api/v1/health/ready",
            },
            "dataset": {
                "description": "Get information about dataset endpoints",
                "methods": ["GET"],
                "url": "/api/v1/dataset",
            },
            "dataset_search": {
                "description": "Search and filter datasets",
                "methods": ["GET"],
                "url": "/api/v1/dataset/search",
            },
            "dataset_get": {
                "description": "Get a specific dataset by ID",
                "methods": ["GET"],
                "url": "/api/v1/dataset/get/{dataset_id}",
            },
            "dataset_register": {
                "description": "Register a new dataset",
                "methods": ["POST"],
                "url": "/api/v1/dataset/register",
            },
            "dataset_load": {
                "description": "Move a dataset from the scratchpad or the staging folder",
                "methods": ["PUT"],
                "url": "/api/v1/dataset/load",
            },
            "dataset_update": {
                "description": "Update an existing dataset after light profiling",
                "methods": ["PUT"],
                "url": "/api/v1/dataset/update",
            },
            "polyglot_query": {
                "description": "Execute queries on datasets",
                "methods": ["POST"],
                "url": "/api/v1/polyglot/query",
            },
            "swagger": {
                "description": "Interactive API documentation (Swagger UI)",
                "methods": ["GET"],
                "url": "/api/v1/swagger",
            },
            "cross-dataset-discovery/search": {
                "description": "Forward AP to CDD search endpoint using",
                "methods": ["POST"],
                "url": "/api/v1/cross-dataset-discovery/search",
            },
            "in-dataset-discovery/text2sql": {
                "description": "Forward AP to IDD text2sql endpoint",
                "methods": ["POST"],
                "url": "/api/v1/in-dataset-discovery/text2sql",
            },
            "in-dataset-discovery/explore": {
                "description": "Forward AP to IDD explore endpoint",
                "methods": ["POST"],
                "url": "/api/v1/in-dataset-discovery/explore",
            },
            "query-disambiguation": {
                "description": "Forward AP to query disambiguation endpoint",
                "methods": ["POST"],
                "url": "/api/v1/query-disambiguation",
            },
            "dataset-recsys/recommend": {
                "description": "Forward AP to REC_SYS recommendation endpoint",
                "methods": ["POST"],
                "url": "/api/v1/dataset-recsys/recommend",
            },
            "authtest": {
                "description": "Test endpoint requiring a valid bearer token",
                "methods": ["POST"],
                "url": "/api/v1/authtest",
            },
            "polyglot/query/result": {
                "description": "Get the result of a polyglot query",
                "methods": ["GET"],
                "url": "/api/v1/polyglot/query/result/{dataset_id}",
            },
            "grafeo/test": {
                "description": "Test endpoint for Grafeo integration",
                "methods": ["GET"],
                "url": "/api/v1/grafeo/test",
            },
            "grafeo/query": {
                "description": "Query endpoint for Grafeo integration",
                "methods": ["POST"],
                "url": "/api/v1/grafeo/query",
            },
            "aplog/store": {
                "description": "Store AP in Grafeo",
                "methods": ["POST"],
                "url": "/api/v1/aplog/store",
            },
            "aplog/search": {
                "description": "Get APs from Grafeo",
                "methods": ["GET"],
                "url": "/api/v1/aplog/search",
            },
            "aplog/get": {
                "description": "Get a specific AP by ID",
                "methods": ["GET"],
                "url": "/api/v1/aplog/get/{ap_id}",
            },
            "aplog/delete": {
                "description": "Delete a specific AP by ID",
                "methods": ["DELETE"],
                "url": "/api/v1/aplog/delete/{ap_id}",
            },
            "dataset-linking/register": {
                "description": "Register a new dataset linking",
                "methods": ["POST"],
                "url": "/api/v1/dataset-linking/register",
            },
            "dataset-linking/get": {
                "description": "Get a specific dataset linking by ID",
                "methods": ["GET"],
                "url": "/api/v1/dataset-linking/get/{dataset_linking_id}",
            },
            # "dataset-linking/delete": {
            #     "description": "Delete a specific dataset linking by ID",
            #     "methods": ["DELETE"],
            #     "url": "/api/v1/dataset-linking/{id}",
            # },
            "dataset-linking/list": {
                "description": "Get dataset linking elements for a specific dataset",
                "methods": ["GET"],
                "url": "/api/v1/dataset-linking/list/{dataset_id}",
            },
        },
    }


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=5000)
