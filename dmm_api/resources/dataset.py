import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from enum import Enum, IntEnum
import json
import os
import re
import tempfile
import threading
import time
import uuid
from pathlib import Path
import shutil
from dmm_api.config import CDD_URL, IDD_URL, MOMA_URL, QD_URL, REC_SYS_URL
from dmm_api.logging_config import CORRELATION_HEADER, get_correlation_id
from dmm_api.resources.converter import convertProfile
from dmm_api.tools.PG2Croissant.mapper import NoDatasetNodeError
from dmm_api.uploads import read_upload
import requests
import sqlglot
from sqlglot.errors import SqlglotError
from sqlglot.optimizer import optimize
from sqlglot.optimizer.scope import traverse_scope
from sqlglot import expressions as exp

from dmm_api.tools.AP.log_AP import (
    GRAFEO_HEADERS,
    Grafeo_to_AP,
    Grafeo_to_AP_node,
    store_AP_in_grafeo,
    add_dataset_user_connection,
    escape_cypher_string,
    grafeo_begin,
    grafeo_execute,
    grafeo_commit,
    grafeo_rollback,
    get_datasets_by_user,
)

import duckdb
import structlog
from fastapi import (
    APIRouter,
    Body,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    UploadFile,
    status,
    Depends,
)
import httpx
from pydantic import BaseModel, ValidationError
from typing import Dict, Any, List, Literal, Optional

import dmm_api.resources.security as security

# TODO: remove unused imports and functions
from ..tools.AP.parse_AP import (
    extract_from_AP,
    extract_user_id_from_ap,
    APRequest,
    json_to_graph,
)

from ..tools.AP.update_AP import (
    update_dataset_archivedAt,
    add_sql_operators_to_ap,
    generate_dataset_node,
    update_AP_after_query,
)
from ..tools.S3.scratchpad import upload_dataset_to_scratchpad

from ..tools.S3.results import (
    upload_csv_to_results,
    upload_ap_to_results,
    get_results_uuid,
)
from ..tools.S3.catalogue import upload_dataset_to_catalogue

logger = structlog.get_logger(__name__)


def _service_headers(token: str | None) -> dict[str, str]:
    """Headers for a call to another DataGEMS service.

    The correlation ID goes along, so that the called service logs the request
    under the same ID.
    """
    headers = {"Authorization": f"Bearer {token}"}
    correlation_id = get_correlation_id()
    if correlation_id:
        headers[CORRELATION_HEADER] = correlation_id
    return headers


class WrappedAPRequest(BaseModel):
    ap: APRequest


class APSuccessEnvelope(BaseModel):
    code: int
    message: str
    ap: Dict[str, Any]
    metadata: Optional[Dict[str, Any]] = None


class APResponseSuccessEnvelope(BaseModel):
    code: int
    message: str
    content: Dict[str, Any]


class DatasetSuccessEnvelope(BaseModel):
    code: int
    message: str
    dataset: Dict[str, Any]


class DatasetsSuccessEnvelope(BaseModel):
    code: int
    message: str
    datasets: List[Dict[str, Any]]
    offset: Optional[int] = None
    count: Optional[int] = None
    total: Optional[int] = None


class DatasetLinkingSuccessEnvelope(BaseModel):
    code: int
    message: str
    linked_elements: List[Dict[str, Any]]
    offset: Optional[int] = None
    count: Optional[int] = None
    total: Optional[int] = None


class APlogSuccessEnvelope(BaseModel):
    code: int
    message: str
    aplogs: List[Dict[str, Any]]
    count: Optional[int] = None
    total: Optional[int] = None


SERVICE_SOURCE = "data-model-management"


class ErrorEnvelope(BaseModel):
    code: int
    error: str
    details: Optional[Dict[str, Any]] = None
    # The platform's common error format (datagems-eosc/dg-feature-tracking#9),
    # so far on the errors of called services only. `code` keeps the HTTP
    # status that clients already read.
    source: str | None = None
    visibility: str | None = None
    message: str | None = None
    causes: list[dict[str, Any]] | None = None


# A called service that answers one of these refused the request: the
# caller's fault, so a 4xx. Any other error status means it broke or could
# not be used (its 401 is for a token this service already accepted): a 5xx.
_REFUSALS = {
    status.HTTP_400_BAD_REQUEST,
    status.HTTP_403_FORBIDDEN,
    status.HTTP_409_CONFLICT,
    status.HTTP_422_UNPROCESSABLE_ENTITY,
}


def _error_object(response: httpx.Response) -> dict[str, Any] | None:
    """The called service's error, if its body is one in the common format."""
    try:
        body = response.json()
    except ValueError:
        return None
    if not isinstance(body, dict):
        return None
    code = body.get("code")
    if not (
        isinstance(body.get("source"), str)
        and isinstance(code, (str, int))
        and not isinstance(code, bool)
        and body.get("visibility") in ("user", "system")
        and isinstance(body.get("message"), str)
    ):
        return None
    return body


def _causes(
    response: httpx.Response, error: dict[str, Any] | None, source: str
) -> list[dict[str, Any]]:
    """The errors received from a called service, closest first.

    Its error object, with the status of its response and without its own
    causes, then those causes unchanged. A body that is not an error object
    may carry internal details, so only what is known about it is kept.
    """
    if error is None:
        return [
            {
                "statusCode": response.status_code,
                "source": source,
                "code": "UPSTREAM_ERROR",
                "visibility": "system",
                "message": f"{source} answered {response.status_code}.",
            }
        ]
    entry = {k: v for k, v in error.items() if k != "causes"}
    # The status is the one observed on the response, whatever the body says.
    entry["statusCode"] = response.status_code
    received = error.get("causes")
    received = (
        [c for c in received if isinstance(c, dict)]
        if isinstance(received, list)
        else []
    )
    return [entry, *received]


def _upstream_http_error(
    response: httpx.Response,
    service_name: str,
    source: str,
    *,
    dataset_id: str | None = None,
    item_route: bool = False,
) -> HTTPException:
    """Map a called service's error answer to this API's status and body.

    `item_route`: the request names an item the service stores, so a 404
    in the service's own error format means the item does not exist. Any
    other 404 means a wrong service URL: on any other route, MoMa's
    ROUTE_NOT_FOUND, or a body not in that format, which may come from a
    proxy in front of the service rather than from the service.
    """
    upstream_status = response.status_code
    error = _error_object(response)
    refused = upstream_status in _REFUSALS or (
        upstream_status == status.HTTP_404_NOT_FOUND
        and item_route
        and error is not None
        and error["code"] != "ROUTE_NOT_FOUND"
    )
    if refused:
        api_status = status.HTTP_424_FAILED_DEPENDENCY
        message = f"{service_name} refused the request."
    else:
        api_status = status.HTTP_502_BAD_GATEWAY
        message = f"{service_name} failed to answer the request."

    context = {"dataset_id": dataset_id} if dataset_id is not None else {}
    logger.error(
        f"Error from {service_name}",
        status_code=upstream_status,
        response_text=response.text,
        **context,
    )
    return HTTPException(
        status_code=api_status,
        detail=ErrorEnvelope(
            code=api_status,
            error=message,
            details={"source": service_name, "statusCode": upstream_status, **context},
            source=SERVICE_SOURCE,
            visibility="system",
            message=message,
            causes=_causes(response, error, source),
        ).model_dump(exclude_none=True),
    )


# The service answered, but with something that is not an HTTP response this
# service can use: a broken reply, a body it cannot decode, a redirect loop.
_UNUSABLE_ANSWERS = (
    httpx.RemoteProtocolError,
    httpx.DecodingError,
    httpx.TooManyRedirects,
)


def _unreachable_error(
    exc: httpx.RequestError,
    service_name: str,
    *,
    dataset_id: str | None = None,
) -> HTTPException:
    """Map a call that got no usable answer to this API's status and body.

    No answer in time is a 504, an unusable answer a 502, and no answer at
    all a 503. Nothing was received, so there are no causes, and the
    exception, which can name the host, stays in the log.
    """
    if isinstance(exc, httpx.TimeoutException):
        api_status = status.HTTP_504_GATEWAY_TIMEOUT
        message = f"{service_name} did not answer in time."
    elif isinstance(exc, _UNUSABLE_ANSWERS):
        api_status = status.HTTP_502_BAD_GATEWAY
        message = f"{service_name} failed to answer the request."
    else:
        api_status = status.HTTP_503_SERVICE_UNAVAILABLE
        message = f"{service_name} could not be reached."

    context = {"dataset_id": dataset_id} if dataset_id is not None else {}
    logger.error(f"No usable answer from {service_name}", exc_info=True, **context)
    return HTTPException(
        status_code=api_status,
        detail=ErrorEnvelope(
            code=api_status,
            error=message,
            details={"source": service_name, **context},
            source=SERVICE_SOURCE,
            visibility="system",
            message=message,
        ).model_dump(exclude_none=True),
    )


class DatasetType(str, Enum):
    FileObject = "cr:FileObject"  # Special value
    FileSet = "cr:FileSet"  # Special value
    Field = "cr:Field"
    TextSet = "TextSet"
    ImageSet = "ImageSet"
    CSV = "CSV"
    Table = "Table"
    RelationalDatabase = "RelationalDatabase"
    PDF = "PDF"
    Column = "Column"


class MimeType(str, Enum):
    application_vnd_ms_excel = "application/vnd.ms-excel"
    application_x_ipynb_json = "application/x-ipynb+json"
    application_docx = "application/docx"
    application_pptx = "application/pptx"
    application_pdf = "application/pdf"
    application_xlsx = (
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )
    application_docx_ooxml = (
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    )
    application_json = "application/json"
    application_jsonl = "application/jsonl"
    application_pptx_ooxml = (
        "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    )
    application_xml = "application/xml"
    image_jpeg = "image/jpeg"
    image_png = "image/png"
    image_gif = "image/gif"
    image_webp = "image/webp"
    image_bmp = "image/bmp"
    image_tiff = "image/tiff"
    text_csv = "text/csv"
    text_sql = "text/sql"
    text_html = "text/html"
    text_markdown = "text/markdown"
    text_plain = "text/plain"


class OPERATOR_LABELS(str, Enum):
    SQL_OPERATOR = "SQL_Operator"
    NLQ_OPERATOR = "NLQ_Operator"
    QUERY_OPERATOR = "Query_Operator"
    CDD_OPERATOR = "CDD_Operator"
    QUERY_DISAMBIGUATION_OPERATOR = "Query_Disambiguation_Operator"
    DATASET_RECOMMENDER_OPERATOR = "DatasetRecommender_Operator"


class DatasetProperty(str, Enum):
    type = "type"
    name = "name"
    archivedAt = "archivedAt"
    description = "description"
    conformsTo = "conformsTo"
    citeAs = "citeAs"
    license = "license"
    url = "url"
    doi = "doi"
    version = "version"
    headline = "headline"
    keywords = "keywords"
    fieldOfScience = "fieldOfScience"
    inLanguage = "inLanguage"
    country = "country"
    datePublished = "datePublished"
    access = "access"
    uploadedBy = "uploadedBy"
    status = "status"
    size = "size"
    encodingFormat = "encodingFormat"
    distribution = "distribution"  # Special value
    recordSet = "recordSet"  # Special value


class DatasetOrderBy(str, Enum):
    id = "id"
    name = "name"
    headline = "headline"
    size = "size"
    version = "version"
    datePublished = "datePublished"
    uploadedBy = "uploadedBy"
    status = "status"


# MoMa serves the dataset search in pages of at most 100; 25 is this
# service's own default page size, and also MoMa's.
SEARCH_MAX_COUNT = 100
SEARCH_DEFAULT_COUNT = 25


class SortDirection(IntEnum):
    ascending = 1
    descending = -1


class DatasetState(str, Enum):
    Ready = "ready"
    Loaded = "loaded"
    Staged = "staged"


router = APIRouter()


MOMA_REQUEST_TIMEOUT_SECONDS = 300.0
REQUEST_TIMEOUT_SECONDS = 300.0
GRAFEO_URL = os.getenv("GRAFEO_URL", "http://localhost:7474")

# The service runs as a user that cannot write to the image. DuckDB spills to
# the temp folder rather than to `.tmp` in the working directory, and a query
# never downloads an extension: the image installs the postgres one at build
# time.
DUCKDB_CONFIG = {
    "temp_directory": os.path.join(tempfile.gettempdir(), "duckdb"),
    "autoinstall_known_extensions": False,
}

# Where the bucket's `s3://dataset/` folder is mounted. A query over CSV files
# reads files only below it.
DATASET_MOUNT = "/s3/dataset/"

# Where the bucket is mounted: `s3://<folder>/...` is `/s3/<folder>/...`.
S3_MOUNT = Path("/s3")


class _QueryRefused(ValueError):
    """A query, or one of its sources, that the service will not run.

    Its message says what to change, and reaches the caller.
    """


# `source` is the service's repository name, as the platform's error format
# names a component.
EXTERNAL_SERVICES = {
    "/cross-dataset-discovery/search": {
        "url": f"{CDD_URL}search-ap/",
        "name": "Cross-Dataset Discovery",
        "source": "cross-dataset-discovery",
    },
    "/in-dataset-discovery/text2sql": {
        "url": f"{IDD_URL}text2sql4ap",
        "name": "In-Dataset Discovery (text2sql)",
        "source": "in-dataset-discovery",
    },
    "/in-dataset-discovery/explore": {
        "url": f"{IDD_URL}explore4ap",
        "name": "In-Dataset Discovery (explore)",
        "source": "in-dataset-discovery",
    },
    "/dataset-recsys/recommend": {
        "url": f"{REC_SYS_URL}recommend/ap",
        "name": "Dataset Recommendation System",
        "source": "dataset-recsys",
    },
    "/query-disambiguation": {
        "url": f"{QD_URL}query_disambiguation4ap",
        "name": "Query Disambiguation",
        "source": "dg-query-disambiguation",
    },
}
MOMA_SOURCE = "moma-management"


async def get_dataset_metadata(
    dataset_id: str,
    token: str,
    dataset_status: Optional[str] = None,
    client: Optional[httpx.AsyncClient] = None,
) -> tuple[bool, dict]:
    """
    Get dataset metadata from Neo4j via MoMa API with optional status filter.

    Args:
        dataset_id: The UUID of the dataset to retrieve
        token: The authorization token for the MoMa API
        dataset_status: Optional status filter (e.g., 'staged', 'loaded', 'ready') for Dataset nodes
        client: Optional httpx client to reuse. If None, creates a new one.

    Returns:
        Tuple of (exists: bool, metadata: dict with 'nodes' and 'edges')
    """
    url = f"{MOMA_URL}datasets/{dataset_id}"
    params = {"status": dataset_status} if dataset_status else {}
    logger.info(
        "Requesting dataset metadata from MoMa",
        dataset_id=dataset_id,
        dataset_status=dataset_status,
        timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
    )

    should_close = client is None
    if client is None:
        client = httpx.AsyncClient(
            timeout=MOMA_REQUEST_TIMEOUT_SECONDS,
            follow_redirects=True,
        )

    try:
        response = await client.get(url, params=params, headers=_service_headers(token))
        logger.info(
            "Received dataset metadata response from MoMa",
            dataset_id=dataset_id,
            status_code=response.status_code,
        )

        if response.status_code == 404:
            return (False, {"nodes": [], "edges": []})

        response.raise_for_status()
        data = response.json()

        nodes = data.get("nodes", [])
        edges = data.get("edges", [])
        dataset_exists = any(node.get("id") == dataset_id for node in nodes)

        return (dataset_exists, {"nodes": nodes, "edges": edges})

    except httpx.HTTPStatusError as e:
        logger.error(
            "MoMa API HTTP error while fetching dataset metadata",
            dataset_id=dataset_id,
            status_code=e.response.status_code,
            response_text=e.response.text,
        )
        raise
    except httpx.RequestError as e:
        logger.error(
            "MoMa API request error while fetching dataset metadata",
            dataset_id=dataset_id,
            error_type=type(e).__name__,
            error=str(e),
            timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
        )
        raise
    except Exception as e:
        logger.error(f"Unexpected error in get_dataset_metadata: {e}", exc_info=True)
        raise
    finally:
        if should_close:
            await client.aclose()


# Endpoints
# Temporary router to upload the dataset to S3/scratchpad
@router.post("/data-workflow", response_model=DatasetSuccessEnvelope)
async def data_workflow(
    file: UploadFile = File(...),
    file_name: str = Form(...),
    dataset_id: str = Form(...),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    """Handle data workflow by uploading files and assigning metadata."""
    # Both become parts of the file's path under the scratchpad.
    try:
        uuid.UUID(dataset_id)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error="dataset_id must be a UUID.",
            ).model_dump(exclude_none=True),
        )
    if file_name in ("", ".", "..") or Path(file_name).name != file_name:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error="file_name must be a file name, without a folder.",
            ).model_dump(exclude_none=True),
        )

    file_bytes = await read_upload(file)
    try:
        s3path = upload_dataset_to_scratchpad(file_bytes, file_name, dataset_id)
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ErrorEnvelope(
                code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                error="Failed to upload dataset to scratchpad",
            ).model_dump(exclude_none=True),
        )

    return DatasetSuccessEnvelope(
        code=status.HTTP_201_CREATED,
        message=f"Dataset {file_name} uploaded successfully with ID {dataset_id} at {s3path}",
        dataset={"id": dataset_id, "name": file_name, "archivedAt": s3path},
    )


@router.get("/dataset")
async def dataset_home():
    return {
        "endpoints": {
            "search": "/dataset/search",
            "by_id": "/dataset/get/{dataset_id}",
        },
        "description": "Endpoints to retrieve and search datasets stored in MoMa",
    }


@router.get("/dataset/search", response_model=DatasetsSuccessEnvelope)
async def search_datasets(
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
    nodeIds: Optional[List[str]] = Query(
        None, description="Filter datasets by their UUIDs."
    ),
    properties: Optional[List[DatasetProperty]] = Query(
        None,
        description=(
            "List of Dataset properties to include. `size` is the total size "
            "of the dataset's files in bytes; `encodingFormat` is the list of "
            "their distinct MIME types."
        ),
    ),
    types: Optional[List[DatasetType]] = Query(
        None, description="Filter datasets based on their types."
    ),
    orderBy: Optional[List[DatasetOrderBy]] = Query(
        None, description="List of Dataset properties to sort results."
    ),
    publishedDateFrom: Optional[date] = Query(
        None,
        description="Minimum published date (YYYY-MM-DD).",
        alias="publishedFrom",
        format="YYYY-MM-DD",
    ),
    publishedDateTo: Optional[date] = Query(
        None,
        description="Maximum published date (YYYY-MM-DD).",
        alias="publishedTo",
        format="YYYY-MM-DD",
    ),
    direction: SortDirection = Query(
        SortDirection.ascending,
        description="Direction for sorting: 1 for ascending, -1 for descending.",
    ),
    dataset_status: Optional[DatasetState] = Query(
        None, description="Optional dataset status to filter on.", alias="status"
    ),
    like: Optional[str] = Query(
        None,
        description=(
            "Free-text search over name, headline, keywords and description. "
            "All words must match, each as a case-insensitive prefix "
            "(`clim` matches `Climate`). `*` and `?` are wildcards. "
            "Results are ordered by relevance unless `orderBy` is set."
        ),
    ),
    license_filter: Optional[str] = Query(
        None,
        description="Filter datasets whose license contains this text (case-insensitive).",
        alias="license",
    ),
    uploadedBy: Optional[str] = Query(
        None, description="Filter datasets by the user who uploaded them."
    ),
    fieldsOfScience: Optional[List[str]] = Query(
        None,
        description="Filter datasets having at least one of these fields of science (case-insensitive).",
    ),
    offset: Optional[int] = Query(
        None,
        description=(
            "Number of results to skip, 0 by default. It must be a multiple of "
            f"`count` (of {SEARCH_DEFAULT_COUNT} when `count` is not given), "
            "since results come in pages of `count`; any other offset is "
            "refused with 400."
        ),
        ge=0,
    ),
    count: Optional[int] = Query(
        None,
        description=(
            f"Maximum number of results to return, {SEARCH_DEFAULT_COUNT} by "
            f"default and at most {SEARCH_MAX_COUNT}; a larger value is refused "
            "with 422."
        ),
        ge=1,
        le=SEARCH_MAX_COUNT,
    ),
    mimeTypes: Optional[List[MimeType]] = Query(
        None,
        description="Filter datasets by file MIME types.",
    ),
    minSizeBytes: Optional[int] = Query(
        None,
        description=(
            "Inclusive lower bound on the dataset `size`, in bytes. "
            "Datasets without a size never match. A minimum above "
            "`maxSizeBytes` is refused with 400."
        ),
        ge=0,
    ),
    maxSizeBytes: Optional[int] = Query(
        None,
        description=(
            "Inclusive upper bound on the dataset `size`, in bytes. "
            "Datasets without a size never match. A maximum below "
            "`minSizeBytes` is refused with 400."
        ),
        ge=0,
    ),
    # A list, so that a repeated user_id can be refused rather than all but
    # one silently dropped.
    user_id: Optional[List[str]] = Query(
        None,
        description="Filter datasets by the user who owns them. One user only.",
    ),
):
    """
    Search datasets using MoMa API.

    Results come in pages of `count`, so `offset` must be a multiple of
    `count`: the reply then starts exactly at `offset`.
    """
    url = f"{MOMA_URL}datasets/"

    # MoMa pages by page number and size, so only an offset on a page boundary
    # can be served exactly; any other is refused rather than silently moved.
    page_size = count if count is not None else SEARCH_DEFAULT_COUNT
    start = offset or 0
    if start % page_size:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error=(
                    f"offset must be a multiple of count ({page_size}): "
                    "results come in pages of count."
                ),
            ).model_dump(exclude_none=True),
        )

    if (
        minSizeBytes is not None
        and maxSizeBytes is not None
        and minSizeBytes > maxSizeBytes
    ):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error="minSizeBytes must not be greater than maxSizeBytes.",
            ).model_dump(exclude_none=True),
        )

    # Build params as list of tuples to correctly handle repeated keys (e.g. nodeIds)
    params: list[tuple[str, Any]] = []
    if user_id:
        if len(user_id) > 1:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error="Only one user_id is allowed for filtering datasets.",
                ).model_dump(exclude_none=True),
            )
        datasetsUser = get_datasets_by_user(user_id[0])
        if nodeIds:
            # Intersect nodeIds with datasetsUser
            nodeIds = list(set(nodeIds) & set(datasetsUser))
        else:
            nodeIds = datasetsUser
        if not nodeIds:
            # MoMa returns every dataset when no nodeIds are given, so a user
            # filter that leaves none must not reach it.
            return DatasetsSuccessEnvelope(
                code=status.HTTP_200_OK,
                message="No datasets found matching the search criteria",
                datasets=[],
                offset=offset or 0,
                count=0,
                total=0,
            )

    if nodeIds:
        params += [("nodeIds", nid) for nid in nodeIds]

    if properties:
        params += [("properties", p.value) for p in properties]

    if types:
        params += [("types", t.value) for t in types]

    if orderBy:
        params += [("orderBy", o.value) for o in orderBy]

    if publishedDateFrom:
        params.append(("publishedFrom", publishedDateFrom.strftime("%Y-%m-%d")))

    if publishedDateTo:
        params.append(("publishedTo", publishedDateTo.strftime("%Y-%m-%d")))

    if dataset_status is not None:
        params.append(("status", dataset_status.value))

    if like:
        params.append(("like", like))

    if license_filter:
        params.append(("license", license_filter))

    if uploadedBy:
        params.append(("uploadedBy", uploadedBy))

    if fieldsOfScience:
        params += [("fieldsOfScience", f) for f in fieldsOfScience]

    if minSizeBytes is not None:
        params.append(("minSizeBytes", minSizeBytes))

    if maxSizeBytes is not None:
        params.append(("maxSizeBytes", maxSizeBytes))

    params.append(("pageSize", page_size))
    params.append(("page", start // page_size + 1))

    # Direction: MoMa expects 'asc' or 'desc'
    params.append(
        ("direction", "asc" if direction is SortDirection.ascending else "desc")
    )

    if mimeTypes:
        params += [("mimeTypes", m.value) for m in mimeTypes]

    logger.info(
        "Searching datasets in MoMa",
        node_ids_count=len(nodeIds) if nodeIds else 0,
        page_size=page_size,
        offset=offset,
        dataset_status=dataset_status.value if dataset_status else None,
        like=like,
        license_filter=license_filter,
        fieldsOfScience=fieldsOfScience,
        min_size_bytes=minSizeBytes,
        max_size_bytes=maxSizeBytes,
        timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
    )

    async with httpx.AsyncClient(
        timeout=MOMA_REQUEST_TIMEOUT_SECONDS,
        follow_redirects=True,
    ) as client:
        try:
            response = await client.get(
                url, params=params, headers=_service_headers(token)
            )
            response.raise_for_status()

            data = response.json()

            datasets = data.get("datasets", [])
            response_page = data.get("page", 1)
            response_page_size = data.get("pageSize", page_size)
            response_total = data.get("total", len(datasets))
            response_offset = (response_page - 1) * response_page_size
            logger.info(
                "Dataset search completed",
                status_code=response.status_code,
                returned_count=len(datasets),
                total=response_total,
                page=response_page,
                page_size=response_page_size,
            )

            return DatasetsSuccessEnvelope(
                code=status.HTTP_200_OK,
                message=(
                    "No datasets found matching the search criteria"
                    if not datasets
                    else f"{len(datasets)} datasets retrieved successfully"
                ),
                datasets=datasets,
                offset=response_offset,
                count=len(datasets),
                total=response_total,
            )

        except httpx.HTTPStatusError as e:
            logger.error(
                "MoMa API HTTP error during dataset search",
                status_code=e.response.status_code,
                response_text=e.response.text,
            )

            if e.response.status_code == status.HTTP_404_NOT_FOUND:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=ErrorEnvelope(
                        code=status.HTTP_404_NOT_FOUND,
                        error="Dataset search target not found in MoMa",
                        details={
                            "source": "MoMa",
                            "statusCode": e.response.status_code,
                        },
                    ).model_dump(exclude_none=True),
                )

            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=ErrorEnvelope(
                    code=status.HTTP_502_BAD_GATEWAY,
                    error=f"Error from MoMa API: {e.response.status_code}",
                    details={
                        "source": "MoMa",
                        "statusCode": e.response.status_code,
                    },
                ).model_dump(exclude_none=True),
            )
        except httpx.RequestError as e:
            logger.error(
                "MoMa API request error during dataset search",
                error_type=type(e).__name__,
                error=str(e),
                timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=ErrorEnvelope(
                    code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    error="Failed to connect to MoMa API",
                    details={
                        "source": "MoMa",
                        "request_error_type": type(e).__name__,
                    },
                ).model_dump(exclude_none=True),
            )


# This endpoint for now does not support filtering
# TODO: implement filtering by dataset state
@router.get("/dataset/get/{dataset_id}", response_model=DatasetSuccessEnvelope)
async def get_dataset(
    dataset_id: str,
    format: str = Query(
        None,
        alias="format",
        description=(
            "`croissant` returns the dataset as Croissant JSON-LD, with the "
            "dataset profiler's context; the dataset's `size` is then a "
            "QuantitativeValue in bytes (unitCode AD), left out when unknown."
        ),
    ),
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    """Return the dataset with a specific ID, as stored in MoMa."""
    logger.info(
        "Fetching dataset from MoMa",
        dataset_id=dataset_id,
        output_format=format,
        timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
    )
    async with httpx.AsyncClient(
        timeout=MOMA_REQUEST_TIMEOUT_SECONDS,
        follow_redirects=True,
    ) as client:
        try:
            response = await client.get(
                f"{MOMA_URL}datasets/{dataset_id}",
                headers=_service_headers(token),
            )

            if response.status_code == status.HTTP_404_NOT_FOUND:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=ErrorEnvelope(
                        code=status.HTTP_404_NOT_FOUND,
                        error=f"Dataset with ID {dataset_id} not found",
                    ).model_dump(exclude_none=True),
                )

            response.raise_for_status()
            metadata = response.json()
            logger.info(
                "Dataset fetch completed",
                dataset_id=dataset_id,
                status_code=response.status_code,
                nodes_count=len(metadata.get("nodes", []))
                if isinstance(metadata, dict)
                else None,
            )

            if format == "croissant":
                try:
                    croissant_jsonld = convertProfile(pgjson=metadata)
                except NoDatasetNodeError:
                    logger.error(
                        "MoMa reply has no Dataset node to convert",
                        dataset_id=dataset_id,
                        nodes_count=len(metadata.get("nodes", [])),
                    )
                    raise HTTPException(
                        status_code=status.HTTP_502_BAD_GATEWAY,
                        detail=ErrorEnvelope(
                            code=status.HTTP_502_BAD_GATEWAY,
                            error=(
                                f"The metadata of dataset {dataset_id} has no "
                                "Dataset node, so it cannot be converted to "
                                "Croissant."
                            ),
                            details={"dataset_id": dataset_id, "source": "MoMa"},
                        ).model_dump(exclude_none=True),
                    )
                metadata = json.loads(croissant_jsonld)

            return DatasetSuccessEnvelope(
                code=status.HTTP_200_OK,
                message=f"Dataset with ID {dataset_id} retrieved successfully",
                dataset=metadata,
            )

        except HTTPException:
            raise
        except httpx.HTTPStatusError as e:
            logger.error(
                "MoMa API HTTP error during dataset fetch",
                dataset_id=dataset_id,
                status_code=e.response.status_code,
                response_text=e.response.text,
            )
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=ErrorEnvelope(
                    code=status.HTTP_502_BAD_GATEWAY,
                    error=f"Error from MoMa API: {e.response.status_code}",
                    details={
                        "dataset_id": dataset_id,
                        "source": "MoMa",
                        "statusCode": e.response.status_code,
                    },
                ).model_dump(exclude_none=True),
            )
        except httpx.RequestError as e:
            logger.error(
                "MoMa API request error during dataset fetch",
                dataset_id=dataset_id,
                timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
                exc_info=True,
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=ErrorEnvelope(
                    code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    error="Failed to connect to MoMa API",
                    details={
                        "dataset_id": dataset_id,
                        "source": "MoMa",
                        "request_error_type": type(e).__name__,
                    },
                ).model_dump(exclude_none=True),
            )
        except Exception:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=ErrorEnvelope(
                    code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    error="Unexpected Internal Server error",
                ).model_dump(exclude_none=True),
            )


@router.post(
    "/dataset/register",
    response_model=APSuccessEnvelope,
    response_model_exclude_none=True,
)
async def register_dataset(
    wrapped: WrappedAPRequest,
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    """
    Register a new dataset in Neo4j by:
    1. Extracting the Dataset node from the AP
    2. Checking it does not already exist → 409 if it does
    3. Creating it via POST /datasets
    """
    ap_payload = wrapped.ap
    logger.info(
        "Register dataset request received",
        timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
    )

    try:
        # Extract only Dataset nodes
        filtered_nodes, filtered_edges = extract_from_AP(
            ap_payload, target_labels={"sc:Dataset"}
        )

        if not filtered_nodes:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error="No Dataset node found in AP",
                ).model_dump(exclude_none=True),
            )

        if len(filtered_nodes) != 1:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error="Register AP must contain exactly one Dataset node.",
                ).model_dump(exclude_none=True),
            )

        dataset_node = filtered_nodes[0]
        dataset_id = dataset_node.get("id")
        logger.info("Parsed dataset registration payload", dataset_id=dataset_id)

    # TODO: Validate that the file referenced in dataset's 'archivedAt' property actually exists
    # at the specified S3 path before registering the dataset. This should check that the path
    # is valid and the file is accessible to prevent registering datasets with missing files.

    except HTTPException:
        raise
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ErrorEnvelope(
                code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                error="Unexpected error during the dataset extraction",
            ).model_dump(exclude_none=True),
        )

    async with httpx.AsyncClient(
        timeout=MOMA_REQUEST_TIMEOUT_SECONDS,
        follow_redirects=True,
    ) as client:
        # Check if dataset already exists
        try:
            exists, _ = await get_dataset_metadata(
                dataset_id, token=token, client=client
            )

            if exists:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=ErrorEnvelope(
                        code=status.HTTP_409_CONFLICT,
                        error=f"Dataset with ID {dataset_id} already exists in Neo4j",
                    ).model_dump(exclude_none=True),
                )
        except HTTPException:
            raise
        except httpx.HTTPStatusError as e:
            logger.error(
                "MoMa API HTTP error while checking dataset existence during register",
                dataset_id=dataset_id,
                status_code=e.response.status_code,
                response_text=e.response.text,
            )
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=ErrorEnvelope(
                    code=status.HTTP_502_BAD_GATEWAY,
                    error="MoMa API error while checking dataset existence",
                    details={
                        "dataset_id": dataset_id,
                        "source": "MoMa",
                        "statusCode": e.response.status_code,
                    },
                ).model_dump(exclude_none=True),
            )
        except httpx.RequestError as e:
            logger.error(
                "MoMa API request error while checking dataset existence during register",
                dataset_id=dataset_id,
                error_type=type(e).__name__,
                error=str(e),
                timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=ErrorEnvelope(
                    code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    error="Failed to connect to MoMa API while checking dataset existence",
                    details={
                        "dataset_id": dataset_id,
                        "source": "MoMa",
                        "request_error_type": type(e).__name__,
                    },
                ).model_dump(exclude_none=True),
            )
        except Exception:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=ErrorEnvelope(
                    code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    error="Unexpected error while checking dataset existence",
                ).model_dump(exclude_none=True),
            )

        # Create the dataset node via POST /datasets
        try:
            post_url = f"{MOMA_URL}datasets/"
            post_data = {"nodes": filtered_nodes, "edges": filtered_edges}
            logger.info(
                "Creating dataset in MoMa",
                dataset_id=dataset_id,
                nodes_count=len(filtered_nodes),
                edges_count=len(filtered_edges),
            )

            response = await client.post(
                post_url, json=post_data, headers=_service_headers(token)
            )

            response.raise_for_status()
            logger.info(
                "Dataset created in MoMa",
                dataset_id=dataset_id,
                status_code=response.status_code,
            )

            # Fake forward AP to AP Storage API
            logger.info("AP be sent to AP Storage API")

            return APSuccessEnvelope(
                code=status.HTTP_201_CREATED,
                message=f"Dataset with ID {dataset_id} registered successfully in Neo4j",
                ap=ap_payload.model_dump(by_alias=True, exclude_defaults=True),
            )

        except HTTPException:
            raise
        except httpx.HTTPStatusError as e:
            logger.error(
                "MoMa API HTTP error during dataset register",
                dataset_id=dataset_id,
                status_code=e.response.status_code,
                response_text=e.response.text,
            )
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=ErrorEnvelope(
                    code=status.HTTP_502_BAD_GATEWAY,
                    error=f"Error from MoMa API (Status: {e.response.status_code})",
                    details={
                        "dataset_id": dataset_id,
                        "source": "MoMa",
                        "statusCode": e.response.status_code,
                    },
                ).model_dump(exclude_none=True),
            )
        except httpx.RequestError as e:
            logger.error(
                "MoMa API request error during dataset register",
                dataset_id=dataset_id,
                error_type=type(e).__name__,
                error=str(e),
                timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=ErrorEnvelope(
                    code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    error="Failed to connect to MoMa API",
                    details={
                        "dataset_id": dataset_id,
                        "source": "MoMa",
                        "request_error_type": type(e).__name__,
                    },
                ).model_dump(exclude_none=True),
            )
        except Exception as e:
            logger.error(
                "Unexpected error during dataset register",
                dataset_id=dataset_id,
                error_type=type(e).__name__,
                error=str(e),
                exc_info=True,
            )
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=ErrorEnvelope(
                    code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    error="Unexpected error",
                ).model_dump(exclude_none=True),
            )


# TODO: check if dataset with such ID is already registered and is in "loaded" state
@router.put(
    "/dataset/load", response_model=APSuccessEnvelope, response_model_exclude_none=True
)
async def load_dataset(
    wrapped: WrappedAPRequest,
    force: bool = Query(False),
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    """Move dataset files from scratchpad to permanent storage and update Neo4j"""
    DATASET_DIR = os.getenv("DATASET_DIR")
    ap_payload = wrapped.ap
    logger.info(
        "Load dataset request received",
        force=force,
        timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
    )

    try:
        filtered_nodes, _ = extract_from_AP(ap_payload, target_labels={"sc:Dataset"})

        if not filtered_nodes:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error="No Dataset node found in AP",
                ).model_dump(exclude_none=True),
            )

        if len(filtered_nodes) != 1:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error=f"Expected exactly 1 Dataset node, found {len(filtered_nodes)}",
                ).model_dump(exclude_none=True),
            )

        dataset_node = filtered_nodes[0]
        dataset_id = dataset_node.get("id")
        dataset_props = dataset_node.get("properties", {})
        dataset_path = dataset_props.get("archivedAt")
        dataset_status = dataset_props.get("status")
        logger.info(
            "Parsed dataset load payload",
            dataset_id=dataset_id,
            dataset_status=dataset_status,
            archived_at=dataset_path,
        )

        if not dataset_path:
            raise ValueError("Dataset 'archivedAt' property is missing")

    except HTTPException:
        raise
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ErrorEnvelope(
                code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                error="Unexpected error during dataset extraction",
            ).model_dump(exclude_none=True),
        )

    # Pre-check: Verify dataset exists in Neo4j with the provided status (fallback to 'staged')
    try:
        # Use enum-backed default if not provided
        effective_status = (
            str(dataset_status).lower()
            if dataset_status
            else DatasetState.Staged.value.lower()
        )

        exists, _ = await get_dataset_metadata(
            dataset_id, token=token, dataset_status=effective_status
        )
        logger.info(
            "Dataset existence check completed",
            dataset_id=dataset_id,
            effective_status=effective_status,
            exists=exists,
        )

        if not exists:
            msg = (
                f"Dataset with ID {dataset_id} does not exist in Neo4j"
                + (f" with status '{effective_status}'." if effective_status else ".")
                + " Please register the dataset first using /dataset/register endpoint."
            )
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=ErrorEnvelope(
                    code=status.HTTP_404_NOT_FOUND,
                    error=msg,
                ).model_dump(exclude_none=True),
            )
    except HTTPException:
        raise
    except httpx.HTTPStatusError as e:
        logger.error(
            "MoMa API HTTP error while checking dataset existence during load",
            dataset_id=dataset_id,
            status_code=e.response.status_code,
            response_text=e.response.text,
        )
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=ErrorEnvelope(
                code=status.HTTP_502_BAD_GATEWAY,
                error="MoMa API error while verifying dataset existence",
                details={
                    "dataset_id": dataset_id,
                    "source": "MoMa",
                    "statusCode": e.response.status_code,
                },
            ).model_dump(exclude_none=True),
        )
    except httpx.RequestError as e:
        logger.error(
            "MoMa API request error while checking dataset existence during load",
            dataset_id=dataset_id,
            error_type=type(e).__name__,
            error=str(e),
            timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=ErrorEnvelope(
                code=status.HTTP_503_SERVICE_UNAVAILABLE,
                error="Failed to connect to MoMa API while verifying dataset existence",
                details={
                    "dataset_id": dataset_id,
                    "source": "MoMa",
                    "request_error_type": type(e).__name__,
                },
            ).model_dump(exclude_none=True),
        )
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ErrorEnvelope(
                code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                error="Failed to verify dataset existence in Neo4j",
            ).model_dump(exclude_none=True),
        )

    # Validate and move the dataset files
    try:
        if not dataset_path.startswith("s3://"):
            raise ValueError(
                f"Invalid S3 URI. Found '{dataset_path}'. Must start with s3://"
            )

        # Both paths come from the request. The dataset ID names one folder,
        # here and in the catalogue. Only a folder inside the scratchpad (our
        # uploads) or the staging folder (the onboarding's) moves, into a
        # folder inside DATASET_DIR; with `force`, a dataset already in place
        # may name its own folder.
        if not re.fullmatch(r"[A-Za-z0-9_-]+", str(dataset_id)):
            raise ValueError("The dataset ID may hold only letters, digits, - and _")
        path_without_s3_prefix = dataset_path.split("s3://", 1)[1]
        source_path = S3_MOUNT / path_without_s3_prefix
        target_path = Path(DATASET_DIR) / str(dataset_id)

        source_folders = [
            Path(os.getenv("SCRATCHPAD_DIR", "/s3/scratchpad")).resolve(),
            Path(os.getenv("DATASET_STAGING_DIR", "/s3/dataset_staging")).resolve(),
        ]
        source, target = source_path.resolve(), target_path.resolve()
        if Path(DATASET_DIR).resolve() not in target.parents:
            raise ValueError("The dataset ID must not name a path")
        in_a_source_folder = any(folder in source.parents for folder in source_folders)
        if not in_a_source_folder and not (force and source == target):
            raise ValueError(
                "'archivedAt' must name a folder in s3://scratchpad/ "
                "or s3://dataset_staging/"
            )

        # Error messages name what the caller sent, never the mount paths.
        if not source_path.exists():
            raise FileNotFoundError(f"No folder at {dataset_path}")
        if not source_path.is_dir():
            raise ValueError("'archivedAt' must name a folder, not a file")

        if target_path.exists():
            # If force is True and source and target resolve to the same path, skip the move
            if force and source_path.resolve() == target_path.resolve():
                pass
            else:
                raise FileExistsError(f"Dataset {dataset_id} is already loaded")
        else:
            shutil.move(str(source_path), str(target_path))
        new_path = f"s3://dataset/{dataset_id}"

    except FileNotFoundError as e:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=ErrorEnvelope(
                code=status.HTTP_404_NOT_FOUND,
                error=f"{str(e)}",
            ).model_dump(exclude_none=True),
        )
    except FileExistsError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=ErrorEnvelope(
                code=status.HTTP_409_CONFLICT,
                error=f"{str(e)}",
            ).model_dump(exclude_none=True),
        )
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error=f"Invalid input format: {str(e)}",
            ).model_dump(exclude_none=True),
        )
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ErrorEnvelope(
                code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                error="Unexpected error during file move",
            ).model_dump(exclude_none=True),
        )

    # Update the dataset metadata in Neo4j via PATCH /nodes/{id}
    async with httpx.AsyncClient(
        timeout=MOMA_REQUEST_TIMEOUT_SECONDS,
        follow_redirects=True,
    ) as client:
        try:
            logger.info(
                "Updating dataset node in MoMa",
                dataset_id=dataset_id,
                new_archived_at=new_path,
                new_status=DatasetState.Loaded.value,
            )
            response = await client.patch(
                f"{MOMA_URL}nodes/{dataset_id}",
                json={
                    "archivedAt": new_path,
                    "status": DatasetState.Loaded.value,
                },
                headers=_service_headers(token),
            )
            response.raise_for_status()
            logger.info(
                "Dataset node updated in MoMa",
                dataset_id=dataset_id,
                status_code=response.status_code,
            )

            # # Update the ap_payload's dataset node with new values
            # for node in filtered_nodes:
            #     if node.get("id") == dataset_id:
            #         node["properties"]["archivedAt"] = new_path
            #         node["properties"]["status"] = DatasetState.Loaded.value
            #         break

        except HTTPException:
            raise
        except httpx.HTTPStatusError as e:
            # Rollback: Move file back to original location
            rollback_error = None
            try:
                if target_path.exists():
                    shutil.move(str(target_path), str(source_path))
            except Exception as rollback_exc:
                rollback_error = rollback_exc

            error_msg = f"Error from MoMa API (Status: {e.response.status_code})"
            if rollback_error:
                error_msg += (
                    " [ROLLBACK FAILED: the file may be left at its new location]"
                )

            logger.error(
                "MoMa API HTTP error during dataset load",
                dataset_id=dataset_id,
                status_code=e.response.status_code,
                response_text=e.response.text,
                rollback_failed=rollback_error is not None,
                rollback_error=str(rollback_error) if rollback_error else None,
                target_path=str(target_path),
            )

            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=ErrorEnvelope(
                    code=status.HTTP_502_BAD_GATEWAY,
                    error=f"Dataset load failed during Neo4j update (file rolled back to {dataset_path}): {error_msg}",
                    details={
                        "dataset_id": dataset_id,
                        "source": "MoMa",
                        "statusCode": e.response.status_code,
                        "rollback_failed": rollback_error is not None,
                    },
                ).model_dump(exclude_none=True),
            )
        except httpx.RequestError as e:
            rollback_error = None
            try:
                if target_path.exists():
                    shutil.move(str(target_path), str(source_path))
            except Exception as rollback_exc:
                rollback_error = rollback_exc

            logger.error(
                "MoMa API request error during dataset load",
                dataset_id=dataset_id,
                error_type=type(e).__name__,
                error=str(e),
                timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
                rollback_failed=rollback_error is not None,
                rollback_error=str(rollback_error) if rollback_error else None,
                target_path=str(target_path),
            )

            error_msg = "Failed to connect to MoMa API"
            if rollback_error:
                error_msg += (
                    " [ROLLBACK FAILED: the file may be left at its new location]"
                )

            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=ErrorEnvelope(
                    code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    error=f"Dataset load failed during Neo4j update (file rolled back to {dataset_path}): {error_msg}",
                    details={
                        "dataset_id": dataset_id,
                        "source": "MoMa",
                        "request_error_type": type(e).__name__,
                        "rollback_failed": rollback_error is not None,
                    },
                ).model_dump(exclude_none=True),
            )
        except Exception as e:
            # Rollback: Move file back to original location
            rollback_error = None
            try:
                if target_path.exists():
                    shutil.move(str(target_path), str(source_path))
            except Exception as rollback_exc:
                rollback_error = rollback_exc

            error_msg = "Unexpected error"
            if rollback_error:
                error_msg += (
                    " [ROLLBACK FAILED: the file may be left at its new location]"
                )

            logger.error(
                "Unexpected error during dataset load MoMa update",
                dataset_id=dataset_id,
                error_type=type(e).__name__,
                error=str(e),
                rollback_failed=rollback_error is not None,
                rollback_error=str(rollback_error) if rollback_error else None,
                target_path=str(target_path),
                exc_info=True,
            )

            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=ErrorEnvelope(
                    code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    error=f"Dataset load failed during Neo4j update (file rolled back to {dataset_path}): {error_msg}",
                ).model_dump(exclude_none=True),
            )

    # Upload dataset to catalogue
    try:
        ap_payload = update_dataset_archivedAt(ap_payload, dataset_id, new_path)

        # Reconstruct dataset for catalogue
        dataset_for_catalogue = {
            "id": dataset_id,
            "archivedAt": new_path,
            **dataset_props,
        }

        json_dataset = json.dumps(dataset_for_catalogue, indent=2)
        upload_dataset_to_catalogue(json_dataset, dataset_id)

    except HTTPException:
        raise
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ErrorEnvelope(
                code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                error="Dataset updated in Neo4j but failed to upload to catalogue",
            ).model_dump(exclude_none=True),
        )

    return APSuccessEnvelope(
        code=status.HTTP_200_OK,
        message=f"Dataset moved from {dataset_path} to {new_path}",
        ap=ap_payload.model_dump(by_alias=True, exclude_defaults=True),
    )


@router.put(
    "/dataset/update",
    response_model=APSuccessEnvelope,
    response_model_exclude_none=True,
)
async def update_dataset(
    wrapped: WrappedAPRequest,
    profile_stage: Optional[Literal["light", "heavy"]] = Query(
        None,
        description=(
            "Profiling stage of this update. 'heavy' marks the dataset ready even "
            "without RecordSets; 'light' never does. If omitted, the dataset is "
            "marked ready only when the AP contains a cr:RecordSet."
        ),
    ),
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    """
    Updates datasets in MoMa. After extracting the dataset's nodes and edges
    from the AP, it:
    1. verifies that each Dataset node exists (lightweight check);
    2. drops every node property whose value is null: a property sent as
       null keeps its stored value. An empty string blanks a text property
       such as `citeAs`; a list or `status` cannot be blanked, nor most
       likely `datePublished`, which MoMa types as a date;
    3. marks the dataset ready when `profile_stage` is `heavy`, or, without
       `profile_stage`, when the AP holds a cr:RecordSet;
    4. sends everything to MoMa via POST /datasets/ (MoMa handles upsert).
    """
    ap_payload = wrapped.ap
    logger.info(
        "Update dataset request received",
        timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
    )

    try:
        # Extract all nodes and edges
        filtered_nodes, filtered_edges = extract_from_AP(ap_payload)
        user_id = extract_user_id_from_ap(ap_payload)

        if not filtered_nodes:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error="No Dataset/FileObject/RecordSet nodes found in AP",
                ).model_dump(exclude_none=True),
            )

        # Get Dataset node IDs for existence check
        dataset_ids = [
            node["id"]
            for node in filtered_nodes
            if "sc:Dataset" in node.get("labels", [])
        ]

        if not dataset_ids:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error="No Dataset nodes found in AP",
                ).model_dump(exclude_none=True),
            )

        logger.info(
            "Parsed dataset update payload",
            dataset_ids=dataset_ids,
            nodes_count=len(filtered_nodes),
            edges_count=len(filtered_edges),
        )

    except HTTPException:
        raise
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ErrorEnvelope(
                code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                error="Failed to parse AP",
            ).model_dump(exclude_none=True),
        )

    async with httpx.AsyncClient(
        timeout=MOMA_REQUEST_TIMEOUT_SECONDS,
        follow_redirects=True,
    ) as client:
        # Step 1: Check if each Dataset exists (lightweight search)
        try:
            for dataset_id in dataset_ids:
                search_url = f"{MOMA_URL}datasets/"
                search_params = {
                    "nodeIds": dataset_id,
                    "pageSize": 1,
                    "properties": "id",
                }

                response = await client.get(
                    search_url,
                    params=search_params,
                    headers=_service_headers(token),
                )
                response.raise_for_status()

                data = response.json()
                datasets = data.get("datasets", [])
                exists = len(datasets) > 0

                logger.info(
                    "Verified dataset exists before update",
                    dataset_id=dataset_id,
                    exists=exists,
                )

                if not exists:
                    raise HTTPException(
                        status_code=status.HTTP_404_NOT_FOUND,
                        detail=ErrorEnvelope(
                            code=status.HTTP_404_NOT_FOUND,
                            error=(
                                f"Dataset with ID {dataset_id} not found. "
                                "Please register it first using /dataset/register."
                            ),
                        ).model_dump(exclude_none=True),
                    )

        except HTTPException:
            raise
        except httpx.HTTPStatusError as e:
            logger.error(
                "MoMa API HTTP error while verifying dataset existence during update",
                dataset_ids=dataset_ids,
                status_code=e.response.status_code,
                response_text=e.response.text,
            )
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=ErrorEnvelope(
                    code=status.HTTP_502_BAD_GATEWAY,
                    error="MoMa API error while verifying dataset existence",
                    details={
                        "dataset_ids": dataset_ids,
                        "source": "MoMa",
                        "statusCode": e.response.status_code,
                    },
                ).model_dump(exclude_none=True),
            )
        except httpx.RequestError as e:
            logger.error(
                "MoMa API request error while verifying dataset existence during update",
                dataset_ids=dataset_ids,
                error_type=type(e).__name__,
                error=str(e),
                timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=ErrorEnvelope(
                    code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    error="Failed to connect to MoMa API while verifying dataset existence",
                    details={
                        "dataset_ids": dataset_ids,
                        "source": "MoMa",
                        "request_error_type": type(e).__name__,
                    },
                ).model_dump(exclude_none=True),
            )
        except Exception:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=ErrorEnvelope(
                    code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    error="Failed to verify dataset existence",
                ).model_dump(exclude_none=True),
            )

        # Step 2: Ensure every node has a properties field (required by MoMa),
        # and drop the properties whose value is null.
        # TODO(#122): temporary. MoMa's schema refuses null, so a null sent on
        # answered 502; dropped, the stored value is kept. Replace once DMM and
        # MoMa agree on how a client removes a property. Until then each drop
        # is logged as a warning, so the log collector shows which clients
        # still send nulls.
        for node in filtered_nodes:
            properties = node.get("properties") or {}
            null_keys = sorted(
                key for key, value in properties.items() if value is None
            )
            if null_keys:
                logger.warning(
                    "Dropped null properties from a dataset update",
                    dataset_ids=dataset_ids,
                    node_id=node.get("id"),
                    labels=node.get("labels"),
                    dropped_properties=null_keys,
                )
            node["properties"] = {
                key: value for key, value in properties.items() if value is not None
            }

        # Step 3: Decide whether this update completes profiling
        has_record_set = any(
            "cr:RecordSet" in node.get("labels", []) for node in filtered_nodes
        )
        mark_ready = (
            has_record_set if profile_stage is None else profile_stage == "heavy"
        )

        logger.info(
            "Resolved dataset readiness",
            dataset_ids=dataset_ids,
            profile_stage=profile_stage,
            has_record_set=has_record_set,
            mark_ready=mark_ready,
        )

        if mark_ready:
            for node in filtered_nodes:
                if "sc:Dataset" in node.get("labels", []):
                    node.setdefault("properties", {})["status"] = (
                        DatasetState.Ready.value
                    )
            add_dataset_user_connection(user_id, dataset_ids[0])

        # Step 4: Send everything to MoMa (upsert)
        try:
            logger.info(
                "Upserting datasets in MoMa",
                dataset_ids=dataset_ids,
                nodes_count=len(filtered_nodes),
                edges_count=len(filtered_edges),
            )

            response = await client.post(
                f"{MOMA_URL}datasets/",
                json={"nodes": filtered_nodes, "edges": filtered_edges},
                headers=_service_headers(token),
            )
            response.raise_for_status()

            logger.info(
                "Datasets upsert completed in MoMa",
                status_code=response.status_code,
                dataset_ids=dataset_ids,
            )

        except HTTPException:
            raise
        except httpx.HTTPStatusError as e:
            logger.error(
                "Failed to upsert dataset",
                dataset_ids=dataset_ids,
                status_code=e.response.status_code,
                response_body=e.response.text,
            )
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=ErrorEnvelope(
                    code=status.HTTP_502_BAD_GATEWAY,
                    error=f"Failed to upsert dataset: HTTP {e.response.status_code}",
                    details={
                        "dataset_ids": dataset_ids,
                        "source": "MoMa",
                        "statusCode": e.response.status_code,
                    },
                ).model_dump(exclude_none=True),
            )
        except httpx.RequestError as e:
            logger.error(
                "MoMa API request error during dataset update",
                dataset_ids=dataset_ids,
                error_type=type(e).__name__,
                error=str(e),
                timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=ErrorEnvelope(
                    code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    error="Failed to connect to MoMa API",
                    details={
                        "dataset_ids": dataset_ids,
                        "source": "MoMa",
                        "request_error_type": type(e).__name__,
                    },
                ).model_dump(exclude_none=True),
            )
        except Exception as e:
            logger.error(
                "Unexpected error during dataset update",
                dataset_ids=dataset_ids,
                error_type=type(e).__name__,
                error=str(e),
                exc_info=True,
            )
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=ErrorEnvelope(
                    code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    error="Unexpected error during upsert",
                ).model_dump(exclude_none=True),
            )

    return APSuccessEnvelope(
        code=status.HTTP_200_OK,
        message="Dataset update completed",
        ap=ap_payload.model_dump(by_alias=True, exclude_defaults=True),
    )


def _store_reply_ap(
    service_name: str, response: httpx.Response, reply: Any
) -> APRequest | None:
    """Store the AP of a called service's successful reply in Grafeo.

    The AP log records analyses that ran, so a failed call, or a reply without
    an AP, stores nothing. Returns the reply's AP once validated, even if
    storing it failed, or None.
    """
    if not response.is_success or not isinstance(reply, dict) or "ap" not in reply:
        return None
    try:
        ap = APRequest.model_validate(reply["ap"])
    except ValidationError as e:
        logger.warning("AP storage failed", service=service_name, error=str(e))
        return None
    try:
        store_AP_in_grafeo(ap)
    except Exception as e:
        logger.warning("AP storage failed", service=service_name, error=str(e))
    return ap


@router.post(
    "/cross-dataset-discovery/search", response_model=APResponseSuccessEnvelope
)
async def execute_and_store(
    request: Request,
    file: Optional[UploadFile] = File(None),
    body: Optional[WrappedAPRequest] = Body(None),
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
) -> APResponseSuccessEnvelope:
    """Generic handler: forward AP to the appropriate service, store it, return full response.

    Accepts AP in either format:
    - Multipart form with file upload: file=@path/to/file.json
    - JSON body: {"ap": {...}}
    """
    # Strip the API prefix to get the route path
    route_path = request.url.path.replace("/api/v1", "", 1)
    if route_path not in EXTERNAL_SERVICES:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=ErrorEnvelope(
                code=status.HTTP_404_NOT_FOUND,
                error=f"Unknown endpoint: {route_path}",
            ).model_dump(exclude_none=True),
        )
    service = EXTERNAL_SERVICES[route_path]

    # Parse payload from either file or JSON body
    payload_data = None

    if file:
        # Read and parse the uploaded JSON file
        content = await read_upload(file)
        try:
            payload_data = json.loads(content)
        except json.JSONDecodeError as e:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error=f"Invalid JSON in uploaded file: {str(e)}",
                ).model_dump(exclude_none=True),
            )
    elif body:
        # Use JSON body directly (automatic FastAPI parsing)
        payload_data = {"ap": body.ap.model_dump(exclude_none=True)}
    else:
        # Fallback: manually try to parse JSON body if automatic parsing didn't work
        try:
            body_content = await request.body()
            if body_content:
                payload_data = json.loads(body_content)
        except (json.JSONDecodeError, ValueError):
            pass

    if not payload_data or "ap" not in payload_data:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error="Request must include either a JSON file upload or JSON body with 'ap' field",
            ).model_dump(exclude_none=True),
        )
    ap_obj = APRequest.model_validate(payload_data["ap"])
    payload_data["ap"] = ap_obj.model_dump(by_alias=True, exclude_defaults=True)
    try:
        async with httpx.AsyncClient(
            timeout=REQUEST_TIMEOUT_SECONDS, follow_redirects=True
        ) as client:
            response = await client.post(
                service["url"],
                headers=_service_headers(token),
                json=payload_data,
            )
    except httpx.RequestError as e:
        raise _unreachable_error(e, service["name"])

    if not response.is_success:
        raise _upstream_http_error(response, service["name"], service["source"])

    try:
        response_payload = response.json()
    except ValueError:
        response_payload = {
            "status_code": response.status_code,
            "content": response.text,
        }
    ap_obj = _store_reply_ap(service["name"], response, response_payload)
    if ap_obj is not None:
        response_payload["ap"] = ap_obj.model_dump(by_alias=True, exclude_defaults=True)

    return APResponseSuccessEnvelope(
        code=response.status_code,
        message=f"{service['name']} completed successfully",
        content=response_payload,
    )


@router.post("/query-disambiguation", response_model=APResponseSuccessEnvelope)
async def execute_and_store_query_disambiguation(
    request: Request,
    file: Optional[UploadFile] = File(None),
    body: Optional[WrappedAPRequest] = Body(None),
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
) -> APResponseSuccessEnvelope:
    """Generic handler: forward AP to the appropriate service, store it, return full response.
    Accepts AP in either format:
    - Multipart form with file upload: file=@path/to/file.json
    - JSON body: {"ap": {...}}
    """
    # Strip the API prefix to get the route path
    route_path = request.url.path.replace("/api/v1", "", 1)
    if route_path not in EXTERNAL_SERVICES:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=ErrorEnvelope(
                code=status.HTTP_404_NOT_FOUND,
                error=f"Unknown endpoint: {route_path}",
            ).model_dump(exclude_none=True),
        )
    service = EXTERNAL_SERVICES[route_path]

    # Parse payload from either file or JSON body
    payload_data = None

    if file:
        # Read and parse the uploaded JSON file
        content = await read_upload(file)
        try:
            payload_data = json.loads(content)
        except json.JSONDecodeError as e:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error=f"Invalid JSON in uploaded file: {str(e)}",
                ).model_dump(exclude_none=True),
            )
    elif body:
        # Use JSON body directly (automatic FastAPI parsing)
        payload_data = {"ap": body.ap.model_dump(exclude_none=True)}
    else:
        # Fallback: manually try to parse JSON body if automatic parsing didn't work
        try:
            body_content = await request.body()
            if body_content:
                payload_data = json.loads(body_content)
        except (json.JSONDecodeError, ValueError):
            pass

    if not payload_data or "ap" not in payload_data:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error="Request must include either a JSON file upload or JSON body with 'ap' field",
            ).model_dump(exclude_none=True),
        )
    ap_obj = APRequest.model_validate(payload_data["ap"])

    payload_data["ap"] = ap_obj.model_dump(by_alias=True, exclude_defaults=True)
    try:
        async with httpx.AsyncClient(
            timeout=REQUEST_TIMEOUT_SECONDS, follow_redirects=True
        ) as client:
            response = await client.post(
                service["url"],
                headers=_service_headers(token),
                json=payload_data,
            )
    except httpx.RequestError as e:
        raise _unreachable_error(e, service["name"])

    if not response.is_success:
        raise _upstream_http_error(response, service["name"], service["source"])

    try:
        response_payload = response.json()
    except ValueError:
        response_payload = {
            "status_code": response.status_code,
            "content": response.text,
        }
    ap_obj = _store_reply_ap(service["name"], response, response_payload)
    if ap_obj is not None:
        response_payload["ap"] = ap_obj.model_dump(by_alias=True, exclude_defaults=True)

    return APResponseSuccessEnvelope(
        code=response.status_code,
        message=f"{service['name']} completed successfully",
        content=response_payload,
    )


@router.post("/dataset-recsys/recommend", response_model=APResponseSuccessEnvelope)
async def execute_and_store_dataset_recommendations(
    request: Request,
    file: Optional[UploadFile] = File(None),
    body: Optional[WrappedAPRequest] = Body(None),
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
) -> APResponseSuccessEnvelope:
    """Generic handler: forward AP to the appropriate service, store it, return full response.

    Accepts AP in either format:
    - Multipart form with file upload: file=@path/to/file.json
    - JSON body: {"ap": {...}}
    """
    # Strip the API prefix to get the route path
    route_path = request.url.path.replace("/api/v1", "", 1)
    if route_path not in EXTERNAL_SERVICES:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=ErrorEnvelope(
                code=status.HTTP_404_NOT_FOUND,
                error=f"Unknown endpoint: {route_path}",
            ).model_dump(exclude_none=True),
        )
    service = EXTERNAL_SERVICES[route_path]

    # Parse payload from either file or JSON body
    payload_data = None

    if file:
        # Read and parse the uploaded JSON file
        content = await read_upload(file)
        try:
            payload_data = json.loads(content)
        except json.JSONDecodeError as e:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error=f"Invalid JSON in uploaded file: {str(e)}",
                ).model_dump(exclude_none=True),
            )
    elif body:
        # Use JSON body directly (automatic FastAPI parsing)
        payload_data = {"ap": body.ap.model_dump(exclude_none=True)}
    else:
        # Fallback: manually try to parse JSON body if automatic parsing didn't work
        try:
            body_content = await request.body()
            if body_content:
                payload_data = json.loads(body_content)
        except (json.JSONDecodeError, ValueError):
            pass

    if not payload_data or "ap" not in payload_data:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error="Request must include either a JSON file upload or JSON body with 'ap' field",
            ).model_dump(exclude_none=True),
        )

    try:
        async with httpx.AsyncClient(
            timeout=REQUEST_TIMEOUT_SECONDS, follow_redirects=True
        ) as client:
            response = await client.post(
                service["url"],
                headers=_service_headers(token),
                json=payload_data,
            )
    except httpx.RequestError as e:
        raise _unreachable_error(e, service["name"])

    if not response.is_success:
        raise _upstream_http_error(response, service["name"], service["source"])

    try:
        response_payload = response.json()
    except ValueError:
        response_payload = {
            "status_code": response.status_code,
            "content": response.text,
        }
    _store_reply_ap(service["name"], response, response_payload)

    return APResponseSuccessEnvelope(
        code=response.status_code,
        message=f"{service['name']} completed successfully",
        content=response_payload,
    )


def _mask_password(error: Exception) -> str:
    """The error's message with the PostgreSQL reader's password masked.

    DuckDB's connection errors repeat the whole connection string, password
    included.
    """
    message = str(error)
    password = os.getenv("DS_READER_PS")
    return message.replace(password, "***") if password else message


def _execute_duckdb_query(connection, query, parameters=None, *, has_csv_source=False):
    """Run the query, refusing what is wrong with it as _refused_query_errors does."""
    with _refused_query_errors(has_csv_source=has_csv_source):
        return connection.execute(query, parameters).fetchdf()


@contextmanager
def _refused_query_errors(*, has_csv_source: bool = False) -> Iterator[None]:
    """Turn DuckDB's errors about the query into refusals with a safe reason.

    Wraps the steps that bind the query's own SQL: running it, and creating
    the views that hold its pushed filters. Connection and setup errors pass
    unchanged.
    """
    try:
        yield
    except duckdb.ParserException:
        raise _QueryRefused("The SQL query has invalid syntax.") from None
    except (duckdb.BinderException, duckdb.CatalogException) as e:
        # DuckDB reports symbolic operators as functions in these diagnostics.
        # Inspect the diagnostic prefix and return only a fixed public message.
        # The pattern follows DuckDB's message text, which is not a stable
        # interface: after a DuckDB upgrade, recheck it. If it stops matching,
        # an operator error falls back to the generic binder or catalog reason.
        # Only the binder case runs against real DuckDB in the tests
        # (test_a_refused_mixed_query_answers_400_with_its_reason); the catalog
        # case is checked against a hand-written message.
        if re.match(
            r"""(?:Binder Error: (?:No function matches the given name and argument types """
            r"""|Could not choose a best candidate function for the function call )"""
            r"""['"][!#%&*+./:<=>?@^|~-]+\("""
            r"""|Catalog Error: Scalar Function with name [!#%&*+./:<=>?@^|~-]+ does not exist!)""",
            str(e),
        ):
            reason = (
                "The SQL query uses an unsupported operator or operand types "
                "that the operator does not accept."
            )
        elif isinstance(e, duckdb.BinderException):
            reason = "The SQL query contains an unresolved name or incompatible types."
        else:
            reason = "The SQL query references a table, view, or function that is unavailable."
        raise _QueryRefused(reason) from None
    except duckdb.ConversionException:
        if has_csv_source:
            raise _QueryRefused(
                "A value in the query or CSV data cannot be converted to the required type."
            ) from None
        raise


def execute_query_postgres(query_builder):
    """Execute query on PostgreSQL via DuckDB"""
    duckdb_connection = duckdb.connect(database=":memory:", config=DUCKDB_CONFIG)
    t0 = time.perf_counter()
    try:
        db_name = ""
        for argname, arg_info in query_builder.get("args_map", {}).items():
            if arg_info.get("mimeType") == "text/sql":
                db_name = _postgres_db_name(
                    (arg_info.get("dbConnection") or {}).get("name", "")
                )
        if not db_name:
            raise _QueryRefused("The query must specify a database connection name.")

        # Attach PostgreSQL database
        db_host = os.getenv("DATAGEMS_POSTGRES_HOST")
        db_port = os.getenv("DATAGEMS_POSTGRES_PORT")
        db_user = os.getenv("DS_READER_USER")
        db_password = os.getenv("DS_READER_PS")

        # Check if required environment variables are set
        missing_vars = []
        if not db_host:
            missing_vars.append("DATAGEMS_POSTGRES_HOST")
        if not db_port:
            missing_vars.append("DATAGEMS_POSTGRES_PORT")
        if not db_user:
            missing_vars.append("DS_READER_USER")
        if not db_password:
            missing_vars.append("DS_READER_PS")

        if missing_vars:
            raise ValueError(
                f"Missing PostgreSQL environment variables: {', '.join(missing_vars)}. "
                f"Please ensure these are set in your docker run command or environment."
            )

        duckdb_connection.sql("INSTALL postgres;")
        duckdb_connection.sql("LOAD postgres;")
        connection_string = (
            f"dbname={db_name} user={db_user} password={db_password} "
            f"host={db_host} port={db_port}"
        )
        logger.info(f"[TIMER] DuckDB connection: {time.perf_counter() - t0:.4f}s")

        query = query_builder.get("query", "")
        query = query_rewriting(query_builder)
        duckdb_connection.sql(f"ATTACH '{connection_string}' AS pg_db (TYPE postgres);")
        t1 = time.perf_counter()
        result_df = _execute_duckdb_query(
            duckdb_connection, "SELECT * FROM postgres_query('pg_db', ?)", [query]
        )
        logger.info(f"[TIMER] Query execution: {time.perf_counter() - t1:.4f}s")
        return result_df

    except _QueryRefused:
        raise
    except Exception as e:
        # `from None` keeps the original error, which can carry the password,
        # out of this one's traceback, and so out of the log.
        raise Exception(f"PostgreSQL connection failed: {_mask_password(e)}.") from None
    finally:
        duckdb_connection.close()


def _require_one_query(sql: str) -> exp.Query:
    """Refuse anything but one query: DuckDB runs the SQL as it is.

    A statement such as COPY or ATTACH would write files where the query may
    only read them.
    """
    try:
        statements = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
    except SqlglotError:
        raise _QueryRefused("The SQL query has invalid syntax.") from None
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        raise _QueryRefused(
            "Only a single SELECT query is supported for mixed sources."
        )
    return statements[0]


def _postgres_db_name(name: object) -> str:
    """A PostgreSQL database name, checked before it goes into DuckDB SQL."""
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise _QueryRefused(
            "A database connection name must start with a letter or underscore "
            "and contain only letters, digits, or underscores."
        )
    return name


def _source_db_name(arg_info: dict) -> str:
    """The database of a text/sql source in a mixed query.

    It is the name of the source's connection node, or, when the AP has none,
    the first part of its contentUrl (`<db>.<schema>.<table>`). The database is
    attached under this name, and the source's view reads it by this name.
    """
    name = (arg_info.get("dbConnection") or {}).get("name") or arg_info.get(
        "contentUrl", ""
    ).split(".")[0]
    return _postgres_db_name(name)


def _restrict_to_datasets(con: duckdb.DuckDBPyConnection) -> None:
    """Let the connection read files only under DATASET_MOUNT, for good.

    Called once the PostgreSQL attachments are in place, before the views and
    the query, which carry parts of the request. With external access off,
    DuckDB opens no other file and loads no extension; the locked
    configuration keeps the query from turning it back on.
    """
    con.sql(f"SET allowed_directories = ['{DATASET_MOUNT}']")
    con.sql("SET enable_external_access = false")
    con.sql("SET lock_configuration = true")


def execute_query_mixed(query_builder):
    """Execute query with mixed CSV and PostgreSQL sources via DuckDB"""
    con = duckdb.connect(database=":memory:", config=DUCKDB_CONFIG)
    try:
        db_connections = []
        has_csv_source = False
        view_map = {}
        # View names are numbered: an argument's name comes from the request
        # and never goes into SQL.
        for index, (argname, arg_info) in enumerate(
            query_builder.get("args_map", {}).items()
        ):
            if arg_info.get("mimeType") == "text/sql":
                db_connection = _source_db_name(arg_info)
                if db_connection not in db_connections:
                    db_connections.append(db_connection)
                view_name = f"pg_{index}"
                view_map[argname] = view_name
                arg_info["view_name"] = view_name
            elif arg_info.get("mimeType") == "text/csv":
                has_csv_source = True
                # The caller can fix a query on a missing file only by knowing
                # which one it is: name it as the request does, and log where
                # it was looked for. The path is quoted for SQL; unquote it to
                # look.
                local_path = _dataset_csv_path(arg_info.get("contentUrl", ""))
                if not os.path.isfile(local_path.replace("''", "'")):
                    logger.warning(
                        "CSV file not found",
                        argument=argname,
                        file_object_id=arg_info.get("id"),
                        path=local_path,
                    )
                    raise _QueryRefused(
                        f"The file of argument {argname}, FileObject "
                        f"{arg_info.get('id')} ({arg_info.get('name')}), "
                        "does not exist."
                    )
                view_name = f"csv_{index}"
                view_map[argname] = view_name
                arg_info["view_name"] = view_name

            else:
                logger.error(
                    f"Argument '{argname}' has unsupported mimeType: {arg_info.get('mimeType')}"
                )

        query = query_builder["query"]
        processed_query = query_rewriting_views(query, view_map)
        parsed_query = _require_one_query(processed_query)
        args_map = query_builder.get("args_map", {})
        references = [table.name for table in parsed_query.find_all(exp.Table)]
        read_twice = any(references.count(view) > 1 for view in view_map.values())
        # A filter in a view runs before the join. That keeps the rows of an
        # inner, cross or semi join only; it changes those of an outer (LEFT,
        # RIGHT, FULL), ANTI or ASOF join, so any other join reads whole views.
        other_join = any(
            join.side or join.method or join.kind not in ("", "INNER", "CROSS", "SEMI")
            for join in parsed_query.find_all(exp.Join)
        )
        # A shared view cannot carry filters from several scopes, nor from
        # both sides of a self-join.
        push_filters = not (
            len(traverse_scope(parsed_query)) > 1 or read_twice or other_join
        )
        if push_filters:
            try:
                args_map = extract_alias(processed_query, args_map)
                args_map, query_executable = write_views_minimal_extraction(
                    processed_query, args_map
                )
            except SqlglotError as e:
                # sqlglot's optimizer refuses queries DuckDB runs, such as
                # unqualified columns (it resolves them only from a schema) and
                # SELECT *. DuckDB runs them unchanged.
                logger.warning("Filter pushdown skipped", error=str(e))
                push_filters = False
        if not push_filters:
            # Qualify source references so a CTE cannot shadow a generated
            # view name.
            processed_query = query_rewriting_views(query, view_map, schema="main")
            args_map, query_executable = write_views_minimal_extraction(
                processed_query, args_map, push_filters=False
            )
        _require_one_query(query_executable)

        if db_connections:
            con.sql("INSTALL postgres;")
            con.sql("LOAD postgres;")
            con.sql("SET pg_experimental_filter_pushdown = true;")
            con.sql("SET pg_use_binary_copy = true;")
            con.sql("SET pg_use_ctid_scan = true;")
            db_host = os.getenv("DATAGEMS_POSTGRES_HOST")
            db_port = os.getenv("DATAGEMS_POSTGRES_PORT")
            db_user = os.getenv("DS_READER_USER")
            db_password = os.getenv("DS_READER_PS")
            missing_vars = []
            if not db_host:
                missing_vars.append("DATAGEMS_POSTGRES_HOST")
            if not db_port:
                missing_vars.append("DATAGEMS_POSTGRES_PORT")
            if not db_user:
                missing_vars.append("DS_READER_USER")
            if not db_password:
                missing_vars.append("DS_READER_PS")

            if missing_vars:
                raise ValueError(
                    f"Missing PostgreSQL environment variables: {', '.join(missing_vars)}"
                )
            for db_connection in db_connections:
                db_name = db_connection
                connection_string = (
                    f"dbname={db_name} user={db_user} password={db_password} "
                    f"host={db_host} port={db_port}"
                )
                con.sql(f"ATTACH '{connection_string}' AS {db_name} (TYPE postgres);")

        _restrict_to_datasets(con)
        # DuckDB binds a view when it creates it, so an error in a filter
        # pushed into the view shows here, not when the query runs.
        with _refused_query_errors(has_csv_source=has_csv_source):
            for argname, arg_info in query_builder.get("args_map", {}).items():
                view = arg_info.get("view")
                if view:
                    con.sql(view)

        return _execute_duckdb_query(
            con, query_executable, has_csv_source=has_csv_source
        )

    except _QueryRefused:
        raise
    except Exception as e:
        # As in execute_query_postgres: the password stays out of the log.
        raise Exception(_mask_password(e)) from None
    finally:
        con.close()


def query_rewriting_views(query, view_map, *, schema: str | None = None):
    rewritten_query = query
    for argname, view_name in view_map.items():
        argument = re.escape(argname)
        reference = f"{schema}.{view_name}" if schema else view_name
        for placeholder in (
            rf"\{{\{{\s*{argument}\s*\}}\}}",
            rf"\{{\s*{argument}\s*\}}",
        ):
            if schema:
                # Qualify the view even when the caller quoted its placeholder.
                rewritten_query = re.sub(
                    f'"{placeholder}"', f'{schema}."{view_name}"', rewritten_query
                )
            rewritten_query = re.sub(placeholder, reference, rewritten_query)
    return rewritten_query


def query_rewriting(query_builder: Dict[str, Any]) -> str:
    """
    Rewrite query placeholders with actual values.
    For PostgreSQL tables: {{arg1}} -> table_name (without quotes)
    For CSV files: {{arg1}} -> 's3://dataset/path/file.csv' (with quotes)
    """

    rewritten_query = query_builder.get("query", "")
    for arg_name, arg_value in query_builder.get("args_map", {}).items():
        if arg_value.get("mimeType") == "text/sql":
            replacement = arg_value.get(
                "contentUrl", ""
            )  # Extract table name from contentUrl
            rewritten_query = re.sub(
                r"\{\{\s*" + re.escape(arg_name) + r"\s*\}\}",
                replacement,
                rewritten_query,
            )
            rewritten_query = re.sub(
                r"\{\s*" + re.escape(arg_name) + r"\s*\}",
                replacement,
                rewritten_query,
            )
        elif arg_value["mimeType"] == "text/csv":
            # For CSV sources, we expect the arg_value to be the S3 path
            replacement = "'" + arg_value.get("contentUrl", "") + "'"
            rewritten_query = re.sub(
                r"\{\{\s*" + re.escape(arg_name) + r"\s*\}\}",
                replacement,
                rewritten_query,
            )
            rewritten_query = re.sub(
                r"\{\s*" + re.escape(arg_name) + r"\s*\}",
                replacement,
                rewritten_query,
            )

    return rewritten_query


async def extract_query_from_AP(ap_payload, token) -> Dict[str, Any]:
    """
    The query builder returns a dictionary containing:
    - query: the SQL query with placeholders (e.g. {{arg1}})
    - type: mixed or postgres
    - software: the software to execute the query (e.g. duckdb, ontop)
    - args_map: a mapping of argument names to their values and metadata, e.g.:
        {
            "arg1": {
                "mimeType": "",
                "contentUrl": "",
                "dbConnection": {
                    "host": "...",
                    "port": "...",
                    ...
                }
            },
            ...
    """
    try:
        if isinstance(ap_payload, APRequest):
            request = ap_payload
        else:
            data = json.loads(ap_payload)
            ap_data = data.get("ap", data)
            request = APRequest(**ap_data)
        G = json_to_graph(request)
    except (TypeError, ValueError):
        raise _QueryRefused("The Analytical Pattern could not be parsed.") from None

    (
        AP_nodes,
        operator_nodes,
        dataset_nodes,
        file_object_nodes,
        user_nodes,
        db_connection_nodes,
    ) = [], [], [], [], [], []

    ## CHECKS about the AP
    for node_id, attributes in G.nodes(data=True):
        labels = attributes.get("labels", [])
        if "Analytical_Pattern" in labels:
            AP_nodes.append(node_id)
        elif "SQL_Operator" in labels:
            operator_nodes.append(node_id)
        elif "sc:Dataset" in labels:
            dataset_nodes.append(node_id)
        elif "User" in labels:
            user_nodes.append(node_id)
        elif "cr:FileObject" in labels:
            file_object_nodes.append(node_id)
        elif "dg:DatabaseConnection" in labels:
            db_connection_nodes.append(node_id)

    ## Get the query
    if not operator_nodes:
        raise _QueryRefused("The Analytical Pattern must include a SQL operator.")
    query_builder = {}
    query = G.nodes[operator_nodes[0]].get("properties", {}).get("query")
    if not isinstance(query, str) or not query.strip():
        raise _QueryRefused("The SQL operator must include a non-empty query.")
    query_builder["query"] = query

    ## Get the software
    query_builder["software"] = (
        G.nodes[operator_nodes[0]].get("properties", {}).get("name", "Unknown Software")
    )

    ## Get the arg_map
    args_map = {
        data.get("properties", {}).get("argname"): u
        for u, v, data in G.edges(data=True)
        if "argname" in data.get("properties", {})
    }
    mimeTypes = set()
    for argname in args_map.keys():
        node_id = args_map[argname]
        file_object_properties = await get_node_properties(node_id, token=token)
        mimeType = file_object_properties.get("encodingFormat", "")
        args_map[argname] = {
            "id": node_id,
            "mimeType": mimeType,
            "contentUrl": file_object_properties.get("contentUrl", ""),
            "name": file_object_properties.get("name", ""),
        }
        mimeTypes.add(mimeType)
        db_connection_properties = None
        for u, v, data in G.edges(node_id, data=True):
            if "contained_in" in data.get("labels", []):
                db_connection_node_id = v
                db_connection_properties = await get_node_properties(
                    db_connection_node_id, token=token
                )
        args_map[argname]["dbConnection"] = db_connection_properties
    query_builder["args_map"] = args_map
    if db_connection_nodes and len(db_connection_nodes) == 1:
        if any(m != "text/sql" for m in mimeTypes):
            query_builder["type"] = "mixed"
        else:
            query_builder["type"] = "postgres"
    else:
        query_builder["type"] = "mixed"
    return query_builder


# To be implemented
def execute_query_xml(csv_name, query, software, xml_path):
    return {"message": "XML query execution not implemented yet"}, 501


# Get the properties of a node from MoMa given its ID. This is needed to get the contentUrl of the datasets, which is required to execute the query
async def get_node_properties(node_id, token: Optional[str] = None) -> Dict[str, Any]:
    """Fetch node properties from MoMa2 API"""
    endpoint = f"{MOMA_URL}nodes/{node_id}"
    try:
        async with httpx.AsyncClient(
            timeout=MOMA_REQUEST_TIMEOUT_SECONDS, follow_redirects=True
        ) as client:
            response = await client.get(
                endpoint,
                headers=_service_headers(token if token else "NO_TOKEN"),
            )

        # Check if node was not found
        if response.status_code == 404:
            logger.error(
                f"Node with ID '{node_id}' not found in MoMa2. Response: {response.text}"
            )
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"The fileObject/databaseConnection have not been found in MoMa (node ID: '{node_id}'). Please make sure that the dataset is well onboarded.",
            )

        # Check for other HTTP errors
        if not response.is_success:
            logger.error(
                "MoMa API error while fetching node properties",
                node_id=node_id,
                status_code=response.status_code,
                response_text=response.text,
            )
            raise HTTPException(
                status_code=response.status_code,
                detail=ErrorEnvelope(
                    code=response.status_code,
                    error=f"MoMa2 API error {response.status_code} for node '{node_id}'",
                    details={"source": "MoMa", "statusCode": response.status_code},
                ).model_dump(exclude_none=True),
            )

        try:
            response_payload = response.json()
        except ValueError:
            response_payload = {
                "status_code": response.status_code,
                "content": response.text,
            }

        properties = response_payload.get("properties", {})
        return properties

    except httpx.ConnectError:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Cannot reach MoMa2 API",
        )
    except httpx.TimeoutException:
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail=f"MoMa2 API request timed out. Node: {node_id}",
        )
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Error fetching node properties from MoMa2",
        )


@router.post(
    "/polyglot/query",
    response_model=APSuccessEnvelope,
    response_model_exclude_none=True,
)
async def polyglot_query(
    wrapped: WrappedAPRequest,
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    """Execute a SQL query on a dataset based on an Analytical Pattern"""
    try:
        executed_ap, upload_path = await execute_query(wrapped, token=token)
        try:
            store_AP_in_grafeo(executed_ap)
        except Exception as e:
            logger.warning("AP storage failed", error=str(e))
        return APSuccessEnvelope(
            code=status.HTTP_200_OK,
            message=f"Query executed successfully, results stored at {upload_path}",
            ap=executed_ap.model_dump(by_alias=True, exclude_defaults=True),
        )

    except HTTPException:
        raise
    except _QueryRefused as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to execute query",
        )


# Queries run one at a time, as they did when they ran on the event loop:
# each DuckDB connection sizes its memory from what it detects, so two at
# once could exceed the pod's limit. A thread waits here, not the event loop.
_QUERY_SLOT = threading.Semaphore(1)


def _one_query_at_a_time(run, query_builder):
    with _QUERY_SLOT:
        return run(query_builder)


async def execute_query(wrapped: WrappedAPRequest, token: str):
    ap_payload = wrapped.ap
    query_builder = await extract_query_from_AP(ap_payload, token=token)
    if query_builder["software"].split(" ")[0].lower() == "duckdb":
        # DuckDB runs for as long as the query takes: in a worker thread, so
        # the service answers other requests meanwhile, its health checks
        # included.
        if query_builder["type"] == "postgres":
            result = await asyncio.to_thread(
                _one_query_at_a_time, execute_query_postgres, query_builder
            )
        elif query_builder["type"] == "mixed":
            result = await asyncio.to_thread(
                _one_query_at_a_time, execute_query_mixed, query_builder
            )
        elif query_builder["type"] == "unknown":
            raise _QueryRefused(
                "Could not determine the MIME type of one or more FileObjects in the AP. "
                "Please ensure all FileObjects have a valid encodingFormat."
            )
        else:
            raise _QueryRefused(
                "Unsupported query type. Expected 'postgres' or 'mixed'."
            )
    else:
        raise _QueryRefused(
            "Unsupported query software. Only DuckDB-based operators are supported."
        )

    ap_payload, dataset_id = generate_dataset_node(ap_payload)
    t2 = time.perf_counter()
    csv_bytes = result.to_csv(index=False).encode("utf-8")
    upload_path, dataset_id = upload_csv_to_results(csv_bytes, dataset_id)
    logger.info(f"[TIMER] Results printed in s3: {time.perf_counter() - t2:.4f}s")
    AP_query_after = update_AP_after_query(ap_payload, dataset_id, upload_path)
    logger.info(
        f"AP updated with new dataset ID and properties after query execution. Dataset ID: {dataset_id}"
    )
    t3 = time.perf_counter()
    upload_ap_to_results(
        json.dumps(
            AP_query_after.model_dump(by_alias=True, exclude_defaults=True),
            ensure_ascii=False,
            indent=2,
        ),
        dataset_id,
    )
    logger.info(f"[TIMER] AP uploaded: {time.perf_counter() - t3:.4f}s")
    logger.info(f"Updated AP uploaded to results storage for dataset ID: {dataset_id}")

    return AP_query_after, upload_path


@router.get("/polyglot/query/result/{dataset_id}")
async def get_query_result(
    dataset_id: str,
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
    lines: Optional[int] = Query(None, alias="lines"),
):
    """Endpoint to retrieve query results by dataset ID"""
    try:
        results = get_results_uuid(dataset_id, line=lines)
        return results
    except FileNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Result for dataset ID '{dataset_id}' not found.",
        )
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to retrieve query result",
        )


@router.post("/in-dataset-discovery/text2sql", response_model=APResponseSuccessEnvelope)
@router.post("/in-dataset-discovery/explore", response_model=APResponseSuccessEnvelope)
async def execute_and_store_idd(
    request: Request,
    file: Optional[UploadFile] = File(None),
    body: Optional[Dict[str, Any]] = Body(None),
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
) -> APResponseSuccessEnvelope:
    """Generic handler: forward AP to the appropriate service, store it, return full response.
    Accepts AP in either format:
    - Multipart form with file upload: file=@path/to/file.json
    - JSON body: {"ap": {...}}
    """
    # Strip the API prefix to get the route path
    route_path = request.url.path.replace("/api/v1", "", 1)
    if route_path not in EXTERNAL_SERVICES:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=ErrorEnvelope(
                code=status.HTTP_404_NOT_FOUND,
                error=f"Unknown endpoint: {route_path}",
            ).model_dump(exclude_none=True),
        )
    service = EXTERNAL_SERVICES[route_path]

    # Parse payload from either file or JSON body
    payload_data = None

    if file:
        # Read and parse the uploaded JSON file
        content = await read_upload(file)
        try:
            payload_data = json.loads(content)
        except json.JSONDecodeError as e:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error=f"Invalid JSON in uploaded file: {str(e)}",
                ).model_dump(exclude_none=True),
            )
    elif body:
        # Keep full JSON body so we preserve optional metadata keys if present.
        payload_data = body
    else:
        # Fallback: manually try to parse JSON body if automatic parsing didn't work
        try:
            body_content = await request.body()
            if body_content:
                payload_data = json.loads(body_content)
        except (json.JSONDecodeError, ValueError):
            pass

    if not isinstance(payload_data, dict) or not payload_data:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error="Request must include a valid JSON payload as file upload or request body.",
            ).model_dump(exclude_none=True),
        )

    # Accept both wrapped payloads ({"ap": {...}}) and raw AP JSON payloads.
    has_ap_wrapper = "ap" in payload_data
    ap_payload = payload_data.get("ap") if has_ap_wrapper else payload_data
    if not isinstance(ap_payload, dict):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error="The AP payload must be a JSON object.",
            ).model_dump(exclude_none=True),
        )

    logger.info(
        f"Received AP for {service['name']}",
        ap=ap_payload,
    )

    try:
        APRequest.model_validate(ap_payload)
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error=f"Invalid AP payload: {str(e)}",
            ).model_dump(exclude_none=True),
        )

    ap = add_sql_operators_to_ap(ap_payload)
    logger.info(
        "Updated AP",
        ap=ap,
    )
    normalized_ap = ap.model_dump(by_alias=True, exclude_defaults=True)
    if has_ap_wrapper:
        payload_data["ap"] = normalized_ap
    else:
        payload_data = {"ap": normalized_ap}

    try:
        async with httpx.AsyncClient(
            timeout=REQUEST_TIMEOUT_SECONDS, follow_redirects=True
        ) as client:
            response = await client.post(
                service["url"],
                headers=_service_headers(token),
                json=payload_data,
            )
    except httpx.RequestError as e:
        raise _unreachable_error(e, service["name"])

    if not response.is_success:
        raise _upstream_http_error(response, service["name"], service["source"])

    try:
        response_payload = response.json()
    except ValueError:
        response_payload = {
            "status_code": response.status_code,
            "content": response.text,
        }

    ## Query execution
    try:
        executed_ap, upload_path = await execute_query(
            WrappedAPRequest(
                ap=APRequest.model_validate(response_payload.get("ap", {}))
            ),
            token=token,
        )
    except Exception as e:
        # As in polyglot_query: the query's own errors tell the caller what
        # to fix; any other error, such as a failed PostgreSQL connection,
        # can name internal hosts or accounts, so it stays in the log.
        logger.error("query execution failed after in-dataset discovery", exc_info=True)
        if isinstance(e, _QueryRefused):
            query_error = str(e)
        elif isinstance(e, HTTPException) and 400 <= e.status_code < 500:
            query_error = str(e.detail)
        else:
            query_error = "Failed to execute query"
        # As /polyglot/query does, store no AP: an AP has no field that records
        # a failure, so a stored one would read as a query that ran. The error
        # log entry above records the attempt under the correlation ID.
        # TODO: once the AP format has a status for the task or the pattern,
        # agreed with the other DataGEMS partners, store the AP marked failed.
        # Build a partial success envelope
        return APResponseSuccessEnvelope(
            code=status.HTTP_207_MULTI_STATUS,  # or 200 if you prefer
            message=f"In-Dataset executed successfully, but query execution failed: {query_error}",
            content={
                "ap": response_payload.get("ap", {}),
                "metadata": response_payload.get("metadata", {}),
                "query_error": query_error,
            },
        )

    # As /polyglot/query does: the AP log records the query that ran.
    try:
        store_AP_in_grafeo(executed_ap)
    except Exception as e:
        logger.warning("AP storage failed", service=service["name"], error=str(e))
    return APResponseSuccessEnvelope(
        code=status.HTTP_200_OK,
        message=f"In-Dataset and query executed successfully, results stored at {upload_path}",
        content={
            "ap": executed_ap.model_dump(by_alias=True, exclude_defaults=True),
            "metadata": response_payload.get("metadata", {}),
        },
    )


@router.get("/grafeo/test")
async def grafeo_test():
    return run_grafeo_query("RETURN 1 as ok")


def run_grafeo_query(query: str):
    url = f"{GRAFEO_URL}/cypher"
    payload = {"query": query}
    headers = {"Content-Type": "application/json", **GRAFEO_HEADERS}
    resp = requests.post(url, json=payload, headers=headers)
    resp.raise_for_status()
    data = resp.json()
    if "columns" in data and "rows" in data:
        return [dict(zip(data["columns"], row)) for row in data["rows"]]
    else:
        return data.get("rows", data)


def _run_grafeo_query_in_tx(txId, query: str):
    """Run a Cypher query inside an existing transaction and parse the columnar result."""
    data = grafeo_execute(txId, query)
    if "columns" in data and "rows" in data:
        return [dict(zip(data["columns"], row)) for row in data["rows"]]
    return data.get("rows", data)


@router.post("/grafeo/query")
async def grafeo_query(
    body: dict,
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    query = body["query"]
    return run_grafeo_query(query)


@router.post(
    "/aplog/store",
    status_code=status.HTTP_201_CREATED,
)
async def ap_storage(
    body: str | None = Form(None),
    file: UploadFile | None = File(None),
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    parsed_request: Optional[WrappedAPRequest] = None

    # Ensure at least one input is provided
    if body is None and file is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error="You must provide either 'body' or 'file'.",
            ).model_dump(exclude_none=True),
        )

    if body is not None:
        try:
            ap_dict = json.loads(body)
            parsed_request = WrappedAPRequest.model_validate(ap_dict)
        except Exception as e:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error=f"Invalid JSON: {e}",
                ).model_dump(exclude_none=True),
            )
    elif file is not None:
        content = await read_upload(file)
        try:
            ap_dict = json.loads(content)
            parsed_request = WrappedAPRequest.model_validate(ap_dict)
        except Exception as e:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error=f"Invalid file content: {e}",
                ).model_dump(exclude_none=True),
            )

    if parsed_request is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error="Unable to parse request payload.",
            ).model_dump(exclude_none=True),
        )

    payload_data = parsed_request.ap
    try:
        store_AP_in_grafeo(payload_data)
        return {
            "code": status.HTTP_201_CREATED,
            "message": "AP successfully stored in Grafeo",
        }
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ErrorEnvelope(
                code=status.HTTP_400_BAD_REQUEST,
                error=str(e),
            ).model_dump(exclude_none=True),
        )
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ErrorEnvelope(
                code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                error="Failed to store AP in Grafeo",
            ).model_dump(exclude_none=True),
        )


@router.get("/aplog/get/{ap_id}")
async def get_aplog(
    ap_id: str,
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    ap_graph = get_full_aplog(ap_id, token=token)
    return APResponseSuccessEnvelope(code=200, message="success", content=ap_graph)


def get_full_aplogs(ap_ids: List[str], txId) -> Dict[str, dict]:
    """Fetch the full graph of several APs with a few queries anchored on the AP ids."""
    if not ap_ids:
        return {}
    ids = "[" + ", ".join(f'"{escape_cypher_string(i)}"' for i in ap_ids) + "]"
    anchor = f"WHERE ap.id IN {ids}"
    queries = [
        f"MATCH (n:User)-[r:request]->(t:Task)-[:is_accomplished_by]->(ap:Analytical_Pattern) {anchor} RETURN ap.id AS apId, n, r",
        f"MATCH (u:User)-[:request]->(n:Task)-[r:is_accomplished_by]->(ap:Analytical_Pattern) {anchor} RETURN ap.id AS apId, n, r",
        f"MATCH (ap:Analytical_Pattern)-[r:consist_of]->(n) {anchor} RETURN ap.id AS apId, n, r",
        f"MATCH (ap:Analytical_Pattern)-[:consist_of]->(op)-[r:input|output]->(n) {anchor} RETURN ap.id AS apId, n, r",
        f"MATCH (ap:Analytical_Pattern)-[:consist_of]->(op)-[r:follows]-(n) {anchor} RETURN ap.id AS apId, n, r",
        f"MATCH (ap:Analytical_Pattern)-[:consist_of]->(op)-[:input|output]->(x)<-[r:distribution]-(n) {anchor} RETURN ap.id AS apId, n, r",
        f"MATCH (ap:Analytical_Pattern)-[:consist_of]->(op)-[:input|output]->(x)-[r:contained_in]->(n) {anchor} RETURN ap.id AS apId, n, r",
    ]
    ap_nodes_q = f"MATCH (ap:Analytical_Pattern) {anchor} RETURN ap.id AS apId, ap AS n"

    graphs: Dict[str, dict] = {i: {"nodes": {}, "edges": {}} for i in ap_ids}
    for row in _run_grafeo_query_in_tx(txId, ap_nodes_q):
        graphs[row["apId"]]["nodes"][row["n"]["_id"]] = row["n"]
    for q in queries:
        for row in _run_grafeo_query_in_tx(txId, q):
            g = graphs[row["apId"]]
            g["nodes"][row["n"]["_id"]] = row["n"]
            g["edges"][row["r"]["_id"]] = row["r"]
    return {
        i: Grafeo_to_AP({"ap": {"nodes": g["nodes"], "edges": g["edges"]}})
        for i, g in graphs.items()
    }


def get_full_aplog(ap_id: str, token, txId=None):
    owns_tx = txId is None
    if owns_tx:
        txId = grafeo_begin()
    try:
        graphs = get_full_aplogs([ap_id], txId)
        graph = graphs[ap_id]
        if not graph["ap"]["nodes"]:
            raise HTTPException(
                status_code=404, detail=f"AP with id '{ap_id}' not found in Grafeo."
            )
        return graph
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve AP log '{ap_id}' from Grafeo",
        )
    finally:
        if owns_tx and txId is not None:
            grafeo_rollback(txId)


@router.get("/aplog/search")
async def search_APs(
    userId: Optional[List[str]] = Query(None),
    startDate: Optional[List[str]] = Query(None),
    endDate: Optional[List[str]] = Query(None),
    operator: Optional[List[str]] = Query(None),
    datasetId: Optional[List[str]] = Query(None),
    fileObjectId: Optional[List[str]] = Query(None),
    limit: Optional[int] = Query(20),
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    ## Check of the parameters added
    if startDate and len(startDate) > 1:
        raise HTTPException(
            status_code=400, detail="Only one startDate value is allowed"
        )
    if endDate and len(endDate) > 1:
        raise HTTPException(status_code=400, detail="Only one endDate value is allowed")
    for name, values in (("startDate", startDate), ("endDate", endDate)):
        if values and not _is_date(values[0]):
            raise HTTPException(
                status_code=400, detail=f"{name} must be a date, YYYY-MM-DD"
            )
    if operator:
        allowed = [e.value for e in OPERATOR_LABELS]

        for op in operator:
            if op not in allowed:
                raise HTTPException(
                    status_code=400,
                    detail={
                        "code": 400,
                        "message": f"Invalid operator value: '{op}'",
                        "allowed_values": allowed,
                    },
                )
    gql_query = get_aps(
        userId=userId,
        startDate=startDate,
        endDate=endDate,
        operator=operator,
        datasetId=datasetId,
        fileObjectId=fileObjectId,
    )
    full_graphs = any([operator, datasetId, fileObjectId])
    txId = grafeo_begin()
    try:
        rows = _run_grafeo_query_in_tx(txId, gql_query)
        if full_graphs:
            ## Get the full AP logs in bulk
            ap_ids = [row["ap"]["id"] for row in rows[:limit]]
            graphs = get_full_aplogs(ap_ids, txId)
    finally:
        grafeo_rollback(txId)
    total = len(rows)
    nb = 0
    if full_graphs:
        response = [graphs[i] for i in ap_ids]

    else:
        ## Return only User -> Task -> AP
        response = []
        for row in rows:
            nb += 1
            if nb > limit:
                break
            edges = []

            nodes = [
                Grafeo_to_AP_node(row["ap"]),
                Grafeo_to_AP_node(row["u"]),
                Grafeo_to_AP_node(row["t"]),
            ]
            edges.append(
                {
                    "from": row["u"].get("id"),
                    "to": row["t"].get("id"),
                    "labels": ["request"],
                }
            )
            edges.append(
                {
                    "from": row["t"].get("id"),
                    "to": row["ap"].get("id"),
                    "labels": ["is_accomplished_by"],
                }
            )
            ap_graph = {"ap": {"nodes": nodes, "edges": edges}}
            response.append(ap_graph)
    if len(response) == 0:
        raise HTTPException(
            status_code=404, detail="No AP logs found with the input parameters."
        )
    return APlogSuccessEnvelope(
        code=200,
        message="APlogs retrieved successfully with the input parameters.",
        aplogs=response,
        count=len(response),
        total=total,
    )
    # return Grafeo_to_AP(result)


def _is_date(value: str) -> bool:
    """Whether value is a calendar date written YYYY-MM-DD."""
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def _cypher_strings(values: List[str]) -> str:
    """A Cypher list literal of values, each a double-quoted, escaped string."""
    return "[" + ", ".join(f'"{escape_cypher_string(v)}"' for v in values) + "]"


def get_aps(
    userId: Optional[List[str]] = None,
    startDate: Optional[List[str]] = None,
    endDate: Optional[List[str]] = None,
    operator: Optional[List[str]] = None,
    datasetId: Optional[List[str]] = None,
    fileObjectId: Optional[List[str]] = None,
    limit: Optional[int] = 20,
    max_depth: int = 5,
) -> str:
    """
    Return a Grafeo-compatible Cypher query that:
      - matches upstream User->Task->AP chains (optionally filtered by userId, startDate and endDate)
      -
    """

    where_clauses = []
    extended_query = []
    cypher = """ MATCH (u:User)-[:request]->(t:Task)-[:is_accomplished_by]->(ap:Analytical_Pattern) """
    if userId:
        where_clauses.append(f"u.id IN {_cypher_strings(userId)}")
    # A Task's startTime is the string the client sent, in whatever format, and
    # Grafeo compares a string with date() as null. So the filters compare
    # the date part as text, both ends included, of startTimes that begin
    # with a date; the dates are checked by search_APs.
    if startDate or endDate:
        where_clauses.append("t.startTime =~ '[0-9]{4}-[0-9]{2}-[0-9]{2}.*'")
    if startDate:
        where_clauses.append(f"substring(t.startTime, 0, 10) >= '{startDate[0]}'")
    if endDate:
        where_clauses.append(f"substring(t.startTime, 0, 10) <= '{endDate[0]}'")
    if operator:
        extended_query.append(f"""
            MATCH (ap)-[:consist_of]->(op:Operator)
            WHERE ANY(label IN labels(op) WHERE label IN {operator})
        """)

    if fileObjectId:
        ## A FileObject is an input or an output of an Operator
        extended_query.append(f"""
            MATCH (ap)-[:consist_of]->()-[:input|output]->(fo:FileObject)
            WHERE fo.id IN {_cypher_strings(fileObjectId)}
        """)

    if datasetId:
        ## A Dataset is an input/output of an Operator, or it's connected to a FileObject that is an input/output of an Operator
        extended_query.append(f"""
            MATCH (ap)-[:consist_of]->(op:Operator)
            WHERE
                EXISTS {{
                    MATCH (op)-[:input|output]->(ds:Dataset)
                    WHERE ds.id IN {_cypher_strings(datasetId)}
                }}
                OR EXISTS {{
                    MATCH (op)-[:input|output]->(fo:FileObject)<-[:distribution]-(ds:Dataset)
                    WHERE ds.id IN {_cypher_strings(datasetId)}
                }}
        """)

    cypher = (
        cypher + "WHERE " + " AND ".join(where_clauses) + " "
        if where_clauses
        else cypher
    )
    cypher = cypher + " ".join(extended_query) + " " if extended_query else cypher
    cypher = cypher + "RETURN DISTINCT ap, u, t ORDER BY ap.startTime DESC"

    return cypher


def fetch_nodes_by_ids(node_ids: List[int], txId=None) -> Dict[int, dict]:
    if not node_ids:
        return {}
    ids_str = ", ".join(str(i) for i in node_ids)
    query = f"MATCH (n) WHERE id(n) IN [{ids_str}] RETURN id(n) AS internal_id, n"
    result = (
        _run_grafeo_query_in_tx(txId, query)
        if txId is not None
        else run_grafeo_query(query)
    )
    return {row["internal_id"]: row["n"] for row in result}


def fetch_rels_by_ids(rel_ids: List[int], txId=None) -> Dict[int, dict]:
    if not rel_ids:
        return {}
    ids_str = ", ".join(str(i) for i in rel_ids)
    query = f"MATCH ()-[r]-() WHERE id(r) IN [{ids_str}] RETURN id(r) AS internal_id, r"
    result = (
        _run_grafeo_query_in_tx(txId, query)
        if txId is not None
        else run_grafeo_query(query)
    )
    return {row["internal_id"]: row["r"] for row in result}


def extract_alias(sql, args_map):
    args_map = args_map

    parsed = sqlglot.parse_one(sql, read="duckdb")

    # Reverse view_map for quick lookup: view_name → argname
    reverse_view_map = {}
    for argname, info in args_map.items():
        view_name = info.get("view_name", "")
        if view_name:
            reverse_view_map[view_name] = argname

    # Find all table references in the SQL
    for table in parsed.find_all(exp.Table):
        view_name = table.name  # e.g. "pg_arg2"
        alias = table.alias  # e.g. "p"

        if alias and view_name in reverse_view_map:
            argname = reverse_view_map[view_name]
            args_map[argname]["alias"] = alias

    return args_map


def _dataset_csv_path(content_url: str) -> str:
    """The mounted path of a CSV file in `s3://dataset/`, quoted for SQL.

    `contentUrl` comes from the dataset's metadata, and DuckDB opens any file
    the process can read, so only a file under `s3://dataset/` is accepted
    (since v0.3.0), and the connection is limited to DATASET_MOUNT as well
    (`_restrict_to_datasets`).

    The file may be named by its URL, the expected form, or by its path under
    the mount, which the profiler stores instead and which the service read
    as it was before v0.3.0. Both name the same folder, and a `..` segment is
    refused in either.
    """
    # TODO: accept only the `s3://dataset/` URL again, as v0.3.0 to v0.4.4 did,
    # once the profiler writes contentUrl in that form and the datasets it
    # profiled with the mounted path have been updated. Their queries fail
    # without it.
    for prefix in ("s3://dataset/", DATASET_MOUNT):
        if content_url.startswith(prefix) and ".." not in content_url.split("/"):
            return (DATASET_MOUNT + content_url[len(prefix) :]).replace("'", "''")
    raise _QueryRefused("A CSV contentUrl must be a file under s3://dataset/")


def write_views_minimal_extraction(
    query: str, args_maps: dict[str, dict], *, push_filters: bool = True
):
    filters_by_table = {}
    optimized = None
    if push_filters:
        # The query is DuckDB SQL. Only parsing and writing name the dialect:
        # optimizing with DuckDB's would lowercase quoted identifiers, which
        # PostgreSQL reads as written.
        optimized = optimize(sqlglot.parse_one(query, read="duckdb"))
        filters_by_table = extract_filters_per_tables(optimized)

    for argname, arg_info in args_maps.items():
        alias = arg_info.get("alias", argname)
        view_name = arg_info.get("view_name", argname)
        conds = filters_by_table.get(alias, [])
        # Each filter is written in the SQL of the source it is pushed to.
        dialect = "postgres" if arg_info.get("mimeType") == "text/sql" else "duckdb"
        where = ""
        if conds:
            # The view reads the source alone: its columns lose the alias in
            # the expression tree, where a string literal cannot be touched.
            unqualified = [c.copy() for c in conds]
            for cond in unqualified:
                for column in cond.find_all(exp.Column):
                    column.set("table", None)
            where_clause = " AND ".join(c.sql(dialect=dialect) for c in unqualified)
            where = f" WHERE {where_clause}"

        if arg_info.get("mimeType") == "text/sql":
            db_connection = _source_db_name(arg_info)
            pg_sql = f"SELECT * FROM {arg_info.get('contentUrl', '')}{where}"
            pg_sql_escaped = pg_sql.replace("'", "''")
            view = f"""CREATE OR REPLACE VIEW {view_name} AS
                SELECT *
                FROM postgres_query(
                    '{db_connection}',
                    '{pg_sql_escaped}'
                );"""
            # PostgreSQL's semantics decide a filter on its table, such as
            # text compared by the database's collation, where DuckDB
            # compares bytes: DuckDB must not apply it again. Filters are
            # pushed only from one scope whose joins keep no unmatched rows
            # (execute_query_mixed), where the view gives the same rows.
            for cond in conds:
                cond.replace(exp.true())
        elif arg_info.get("mimeType") == "text/csv":
            local_path = _dataset_csv_path(arg_info.get("contentUrl", ""))
            view = f"""CREATE OR REPLACE VIEW {view_name} AS
                SELECT *
                FROM read_csv_auto('{local_path}'){where};"""
        else:
            continue
        args_maps[argname]["view"] = view
    if optimized is not None:
        query = optimized.sql(dialect="duckdb")
    return args_maps, query


def extract_filters_per_tables(tree):
    filters = {}
    for where in tree.find_all(exp.Where):
        for condition in split_conditions(where.this):
            tables = {col.table for col in condition.find_all(exp.Column)}
            if len(tables) == 1:
                for table in tables:
                    if table not in filters:
                        filters[table] = []
                    logger.debug(
                        "SQL condition", condition=condition.sql(), table=table
                    )
                    filters[table].append(condition)
    # JOIN filters
    for join in tree.find_all(exp.Join):
        on = join.args.get("on")
        if on:
            for cond in split_conditions(on):
                tables = {col.table for col in cond.find_all(exp.Column)}
                if len(tables) == 1:
                    for t in tables:
                        if t not in filters:
                            filters[t] = []
                        logger.debug(
                            "SQL join condition", condition=cond.sql(), table=t
                        )
                        filters[t].append(cond)
    return filters


def split_conditions(expr):
    if isinstance(expr, exp.And):
        yield from split_conditions(expr.left)
        yield from split_conditions(expr.right)
    else:
        yield expr


_APLOG_PROTECTED_LABELS = {
    "User",
    "sc__Dataset",
    "cr__FileObject",
    "dg__DatabaseConnection",
}
_APLOG_COMPONENT_LINKS = {
    "consist_of",
    "distribution",
    "input",
    "output",
    "follows",
    "contained_in",
}


def _aplog_internal_id(value: object) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("Grafeo returned an invalid internal ID for AP deletion")
    return value


def _aplog_labels(value: object) -> set[str]:
    if not isinstance(value, list) or not all(
        isinstance(label, str) for label in value
    ):
        raise ValueError("Grafeo returned invalid node labels for AP deletion")
    return set(value)


def _aplog_reachable_nodes(
    roots: set[int], neighbors: dict[int, set[int]], allowed: set[int]
) -> set[int]:
    reached = set()
    pending = list(roots & allowed)
    while pending:
        node_id = pending.pop()
        if node_id not in reached:
            reached.add(node_id)
            pending.extend((neighbors[node_id] & allowed) - reached)
    return reached


def _aplog_delete_node_ids(tx_id, ap_id: int, candidates: list[dict]) -> list[int]:
    """Find the AP's private nodes without traversing shared nodes."""
    eligible = set()
    for row in candidates:
        if _aplog_internal_id(row["ap_id"]) != ap_id:
            raise ValueError("Grafeo returned more than one matching AP")
        node_id = _aplog_internal_id(row["node_id"])
        labels = _aplog_labels(row["labels"])
        if _APLOG_PROTECTED_LABELS & labels:
            continue
        if node_id == ap_id or "Analytical_Pattern" not in labels:
            eligible.add(node_id)
    if ap_id not in eligible:
        raise ValueError("Grafeo did not return a deletable AP")

    ids = ", ".join(str(node_id) for node_id in sorted(eligible))
    relationships = _run_grafeo_query_in_tx(
        tx_id,
        f"""
        MATCH (a)-[r]->(b)
        WHERE id(a) IN [{ids}] OR id(b) IN [{ids}]
        RETURN r, labels(a) AS source_labels, labels(b) AS target_labels
        """,
    )
    neighbors: dict[int, set[int]] = {node_id: set() for node_id in eligible}
    owned = set()
    shared = set()
    for row in relationships:
        relationship = row["r"]
        source = _aplog_internal_id(relationship["_source"])
        target = _aplog_internal_id(relationship["_target"])
        kind = relationship["_type"]
        if not isinstance(kind, str):
            raise ValueError(
                "Grafeo returned an invalid relationship type for AP deletion"
            )
        if kind == "consist_of":
            if source == ap_id:
                owned.add(target)
            elif target != ap_id and "Analytical_Pattern" in _aplog_labels(
                row["source_labels"]
            ):
                shared.add(target)
        if kind == "is_accomplished_by":
            if target == ap_id:
                owned.add(source)
            elif source != ap_id and "Analytical_Pattern" in _aplog_labels(
                row["target_labels"]
            ):
                shared.add(source)

        if (
            source in neighbors
            and target in neighbors
            and (
                kind in _APLOG_COMPONENT_LINKS
                or (kind == "is_accomplished_by" and target == ap_id)
            )
        ):
            neighbors[source].add(target)
            neighbors[target].add(source)

    # Keep components reachable from another AP's nodes. The requested AP
    # and its exclusively owned nodes form the boundary of that traversal.
    shared_scope = eligible - {ap_id} - (owned - shared)
    shared = _aplog_reachable_nodes(shared, neighbors, shared_scope)
    return sorted(_aplog_reachable_nodes({ap_id}, neighbors, eligible - shared))


@router.delete("/aplog/delete/{ap_id}", status_code=status.HTTP_200_OK)
async def delete_aplog(
    ap_id: str,
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    links = "|".join(sorted(_APLOG_COMPONENT_LINKS))
    fetch_query = f"""
        MATCH (ap:Analytical_Pattern)
        WHERE ap.id = "{escape_cypher_string(ap_id)}"
        OPTIONAL MATCH (t:Task)-[:is_accomplished_by]->(ap)
        WITH ap, COLLECT(DISTINCT t) AS tasks
        OPTIONAL MATCH (ap)-[:{links}*0..5]-(n)
        WITH ap, tasks, COLLECT(DISTINCT n) AS downstream
        WITH ap, tasks + downstream + [ap] AS candidates
        UNWIND candidates AS candidate
        RETURN DISTINCT id(ap) AS ap_id, id(candidate) AS node_id, labels(candidate) AS labels
    """
    tx_id = None
    try:
        tx_id = grafeo_begin()
        if tx_id is None:
            raise RuntimeError("Grafeo transactions are required to delete AP logs")
        rows = _run_grafeo_query_in_tx(tx_id, fetch_query)
        if not rows:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"AP with id '{ap_id}' not found in Grafeo.",
            )

        ap_internal_id = _aplog_internal_id(rows[0]["ap_id"])
        for node_id in _aplog_delete_node_ids(tx_id, ap_internal_id, rows):
            _run_grafeo_query_in_tx(
                tx_id, f"MATCH (n) WHERE id(n) = {node_id} DETACH DELETE n"
            )

        grafeo_commit(tx_id)
        tx_id = None

    except HTTPException:
        raise
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to delete AP log with id '{ap_id}'",
        )
    finally:
        if tx_id is not None:
            try:
                grafeo_rollback(tx_id)
            except Exception:
                logger.exception("AP log delete rollback failed")

    return {
        "code": 200,
        "message": f"AP log with id '{ap_id}' deleted successfully.",
    }


@router.post(
    "/dataset-linking/register",
    status_code=status.HTTP_200_OK,
    response_model=APResponseSuccessEnvelope,
)
async def register_dataset_linking(
    request: Request,
    file: Optional[UploadFile] = File(None),
    body: Optional[WrappedAPRequest] = Body(None),
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
) -> APResponseSuccessEnvelope:
    """
    Register Dataset Linking elements in MoMa.
    """
    url = f"{MOMA_URL}datasets/relationships/"
    payload_data = None

    if file:
        # Read and parse the uploaded JSON file
        content = await read_upload(file)
        try:
            payload_data = json.loads(content)
        except json.JSONDecodeError as e:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=ErrorEnvelope(
                    code=status.HTTP_400_BAD_REQUEST,
                    error=f"Invalid JSON in uploaded file: {str(e)}",
                ).model_dump(exclude_none=True),
            )
    elif body:
        # Use JSON body directly (automatic FastAPI parsing)
        payload_data = body.ap.model_dump(exclude_none=True)
    else:
        # Fallback: manually try to parse JSON body if automatic parsing didn't work
        try:
            body_content = await request.body()
            if body_content:
                payload_data = json.loads(body_content)
        except (json.JSONDecodeError, ValueError):
            pass

    ap_obj = APRequest.model_validate(payload_data)
    payload_data = ap_obj.model_dump(by_alias=True)
    try:
        async with httpx.AsyncClient(
            timeout=REQUEST_TIMEOUT_SECONDS, follow_redirects=True
        ) as client:
            response = await client.post(
                url,
                headers=_service_headers(token),
                json=payload_data,
            )
    except httpx.RequestError as e:
        raise _unreachable_error(e, "MoMa")

    if not response.is_success:
        raise _upstream_http_error(response, "MoMa", MOMA_SOURCE, item_route=True)

    try:
        response_payload = response.json()
        ap_obj = APRequest.model_validate(response_payload.get("ap", {}))
        response_payload["ap"] = ap_obj.model_dump(by_alias=True)

    except ValueError:
        response_payload = {
            "status_code": response.status_code,
            "content": response.text,
        }

    return APResponseSuccessEnvelope(
        code=response.status_code,
        message="Dataset linking elements storage completed successfully",
        content=response_payload,
    )


@router.get(
    "/dataset-linking/{id}",
    status_code=status.HTTP_200_OK,
    response_model=DatasetSuccessEnvelope,
)
async def get_dataset_linking(
    id: str,
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
) -> DatasetSuccessEnvelope:
    """
    Get Dataset Linking elements in MoMa.
    """
    url = f"{MOMA_URL}datasets/relationships/{id}"

    try:
        async with httpx.AsyncClient(
            timeout=REQUEST_TIMEOUT_SECONDS, follow_redirects=True
        ) as client:
            response = await client.get(
                url,
                headers=_service_headers(token),
            )
    except httpx.RequestError as e:
        raise _unreachable_error(e, "MoMa")

    if not response.is_success:
        raise _upstream_http_error(response, "MoMa", MOMA_SOURCE, item_route=True)

    try:
        response_payload = response.json()

    except ValueError:
        response_payload = {
            "status_code": response.status_code,
            "content": response.text,
        }

    return DatasetSuccessEnvelope(
        code=response.status_code,
        message="Dataset linking elements retrieved successfully",
        dataset=response_payload,
    )


@router.delete(
    "/dataset-linking/{id}",
    status_code=status.HTTP_200_OK,
    response_model=DatasetSuccessEnvelope,
)
async def delete_dataset_linking_elt(
    id: str,
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
) -> Dict[str, Any]:
    """
    Delete a Dataset Linking element in MoMa.
    """
    url = f"{MOMA_URL}datasets/relationships/{id}"

    try:
        async with httpx.AsyncClient(
            timeout=REQUEST_TIMEOUT_SECONDS, follow_redirects=True
        ) as client:
            response = await client.delete(
                url,
                headers=_service_headers(token),
            )
    except httpx.RequestError as e:
        raise _unreachable_error(e, "MoMa")

    if not response.is_success:
        raise _upstream_http_error(response, "MoMa", MOMA_SOURCE, item_route=True)

    return {
        "code": response.status_code,
        "message": f"Dataset linking element with ID {id} deleted successfully",
    }


@router.get(
    "/dataset-linking/list/{dataset_id}", response_model=DatasetLinkingSuccessEnvelope
)
async def list_dataset_linking(
    dataset_id: str,
    format: str = Query(None, alias="format"),
    token: str = Depends(security.oauth2_scheme),
    token_payload: dict[str, Any] = Depends(security.require_app_scope),
):
    """Return dataset linking elements of a dataset with a specific ID from Neo4j via MoMa API"""
    logger.info(
        "Fetching dataset linking elements from MoMa",
        dataset_id=dataset_id,
        output_format=format,
        timeout_seconds=MOMA_REQUEST_TIMEOUT_SECONDS,
    )
    async with httpx.AsyncClient(
        timeout=MOMA_REQUEST_TIMEOUT_SECONDS,
        follow_redirects=True,
    ) as client:
        try:
            response = await client.get(
                f"{MOMA_URL}datasets/{dataset_id}/relationships",
                headers=_service_headers(token),
            )

            response.raise_for_status()
            dlelements = response.json()
            logger.info(
                "Dataset linking fetch completed",
                dataset_id=dataset_id,
                status_code=response.status_code,
                nodes_count=len(dlelements.get("nodes", []))
                if isinstance(dlelements, dict)
                else None,
            )

            return DatasetLinkingSuccessEnvelope(
                code=status.HTTP_200_OK,
                message=f"Dataset Linking elements of dataset with ID {dataset_id} retrieved successfully from Neo4j",
                linked_elements=dlelements,
            )

        except httpx.HTTPStatusError as e:
            raise _upstream_http_error(
                e.response,
                "MoMa",
                MOMA_SOURCE,
                dataset_id=dataset_id,
                item_route=True,
            )
        except httpx.RequestError as e:
            raise _unreachable_error(e, "MoMa", dataset_id=dataset_id)
        except Exception:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=ErrorEnvelope(
                    code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    error="Unexpected Internal Server error",
                ).model_dump(exclude_none=True),
            )
