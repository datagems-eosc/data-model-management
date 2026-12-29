# Status & Error Codes

The [OpenAPI Reference](openapi.md) gives the responses of each endpoint. This page describes the status codes the service uses and the body of an unsuccessful response.

## Status codes

| Status | When |
| - | - |
| 200 | The request succeeded |
| 400 | The request is invalid, for example a malformed Analytical Pattern or a missing field |
| 401 | The token is missing or invalid |
| 403 | The token's audience does not include this service, or the token lacks a [role the endpoint needs](security.md#authorization) |
| 404 | The dataset, query result or AP log does not exist, or no endpoint matches the path |
| 405 | The endpoint does not accept the method; the `Allow` header lists those it does |
| 409 | The dataset already exists, or its files have already been moved |
| 410 | `POST /convert`, deprecated since v0.3.1 |
| 413 | The request body or an uploaded file is larger than the service accepts |
| 422 | The request does not match the endpoint's schema |
| 424 | A service the API called refused the request: the item does not exist or is not accessible, or the input is invalid. `causes` says why. Also when in-dataset discovery succeeds and [its query fails](#runs-that-do-not-complete) |
| 500 | The service, or one of its data stores, failed |
| 502 | A service the API called failed, or answered in a way the API cannot use |
| 503 | A service the API called, or the keys that validate tokens, could not be reached |
| 504 | A service the API called did not answer in time |

## Errors of the services the API calls

Cross-dataset discovery, in-dataset discovery, query disambiguation, dataset
recommendation and dataset linking call another DataGEMS service. When that
service answers with an error, or does not answer, the API never passes its
status through: it answers by whose fault the service says it is, or by what
went wrong.

| The called service answered | The API answers |
| - | - |
| `400`, `403`, `409` or `422`, or MoMa's own `404` on a dataset-linking route: it refused the request | `424` |
| `401`, for a token the API already accepted | `502` |
| Any other `404`: on any other route, MoMa's `ROUTE_NOT_FOUND`, or a body not in the DataGEMS error format, which may come from a proxy in front of the service | `502` |
| `5xx` | `502` |
| A final `3xx`, after following redirects | `502` |
| A reply that is not a usable HTTP response, such as a broken reply, a body that cannot be decoded, or too many redirects | `502` |
| Nothing: it could not be reached | `503` |
| Nothing in time | `504` |

A `424` is a client error: change the request, since repeating it will not
succeed. A `502` is a server error: the request was fine, and a retry may
succeed. The two classes follow HTTP ([RFC 9110](https://www.rfc-editor.org/rfc/rfc9110#section-15.5),
sections 15.5 and 15.6), and the DataGEMS error format, which also answers
`424` when a called service fails.

`details.source` names the called service and `details.statusCode` gives its
status. `causes` carries its error, as the next section describes; its body
otherwise stays in the API logs. When it sent no status, both are left out.

The API follows redirects and accepts only a final `2xx` from a called service.
A final `3xx` answers `502 Bad Gateway`, with that status in `details.statusCode`.

The `/dataset/*` endpoints also call MoMa, and tell less apart: any error MoMa answers with gives `502`, and no answer, in time or at all, gives `503`.
`causes` carries MoMa's error there too, so it says whether the request was refused and why.

`POST /polyglot/query` returns `400` with a reason when it refuses query input.
Examples include invalid SQL syntax, unsupported SQL operators or operand types, multiple SQL statements in a mixed query, a disallowed CSV path, a CSV file that does not exist, an invalid database name, and a value that cannot be converted to the required type during a CSV query.
Missing PostgreSQL configuration and connection failures return a generic `500`.

## Runs that do not complete

The query, discovery, query disambiguation and recommendation endpoints run the steps of an Analytical Pattern (AP), its operators.
When one fails, the error's `context.execution` gives the outcome of every step:

| Field | Content |
| - | - |
| `apId` | The AP's ID, to [find it in the AP log](ap-logs.md#outcome-of-a-run) |
| `executionId` | The correlation ID of the request that ran it |
| `status` | `failed` |
| `nodes` | Each step's `id`, `labels` and `status`: `succeeded`, `failed`, or `skipped` when an earlier one failed. A step that succeeded has its `response`, and one that failed its `error`: the error object, with its `statusCode` and `causes` |

In-dataset discovery has two steps: the called service writes the SQL query, then the API runs it.
When the first fails, the response is the one of the section above.
When the second fails, it is a `424` with the code `AP_EXECUTION_FAILED`, whatever the reason:

```json
{
    "source": "data-model-management",
    "code": "AP_EXECUTION_FAILED",
    "visibility": "user",
    "message": "The analysis could not be completed.",
    "context": {
        "execution": {
            "apId": "4ecb7e5b-eb82-4ae6-8354-5a2943702fcd",
            "executionId": "5b1e0c9a-3f4d-4e2b-9a71-0c2d8e6f1a33",
            "status": "failed",
            "nodes": [
                {
                    "id": "69ce4693-e71e-4616-9320-037c90a88859",
                    "labels": ["Query_Operator", "NLQ_Operator", "Operator"],
                    "status": "succeeded",
                    "response": {"ap": {...}, "metadata": {...}}
                },
                {
                    "id": "29a79838-adae-43e4-8e20-8d08c523445d",
                    "labels": ["Query_Operator", "SQL_Operator", "Operator"],
                    "status": "failed",
                    "error": {"statusCode": 400, "code": "QUERY_REFUSED", "message": "The SQL query has invalid syntax.", ...}
                }
            ]
        }
    },
    "causes": [
        {"statusCode": 400, "code": "QUERY_REFUSED", "message": "The SQL query has invalid syntax.", ...}
    ],
    ...
}
```

The generated SQL is in the `ap` of the first step's `response`, as the `query` of its SQL operator.
The query's error is also the first of `causes`, although the API ran the query itself, so that a user interface finds the message to show where it looks for it.

## Error body

Every unsuccessful response carries a JSON body in the DataGEMS common error format, like this one from `GET /api/v1/dataset/get/{dataset_id}`:

```json
{
    "source": "data-model-management",
    "code": "DATASET_NOT_FOUND",
    "visibility": "user",
    "message": "Dataset with ID 729f8932-8300-4ac5-a71e-b41904ca7433 not found",
    "context": {"dataset_id": "729f8932-8300-4ac5-a71e-b41904ca7433"},
    "correlationId": "5b1e0c9a-3f4d-4e2b-9a71-0c2d8e6f1a33",
    "error": "Dataset with ID 729f8932-8300-4ac5-a71e-b41904ca7433 not found",
    "details": {"dataset_id": "729f8932-8300-4ac5-a71e-b41904ca7433"}
}
```

| Field | Content |
| - | - |
| `source` | The component that produced the error: `data-model-management` |
| `code` | What went wrong, as one of the [codes below](#error-codes). It is stable, so a client can act on it. The HTTP status is the response's own |
| `visibility` | `user`: the message is written for end users. `system`: it is written for integrators and operators |
| `message` | What went wrong. It carries no internal detail, which stays in the service's logs |
| `context` | Details that help handle the error, when there are any, such as the dataset ID. When a service the API called failed: `source`, that service, and `statusCode`, the status it answered with, if it answered. When an AP's run failed: [`execution`](#runs-that-do-not-complete) |
| `correlationId` | The request's correlation ID, also returned in the `x-tracking-correlation` header |
| `causes` | The errors received from the services the API called, closest first, the last being the initial cause. First the called service's error, with its status in `statusCode`; then the errors it received, unchanged. A service that did not answer with an error in the common format appears with what is known: `statusCode`, `source`, `code` `UPSTREAM_ERROR` and a `system` message. Left out when nothing was received |
| `error`, `details` | The same as `message` and `context`, under the names they had before v0.6 |

A user interface shows the last entry of `causes` whose `visibility` is `user`, or `message` when the error itself is for the user and has no such cause.
Otherwise it shows a generic message with the correlation ID.

A `422` lists in `context.errors` each field that does not match the endpoint's schema, as `field`, such as `ap.nodes[1].labels`, and `message`.
It also keeps `detail`, the framework's own list.
An AP refused with `INVALID_AP` because it does not match the schema has the same `context.errors`.

A `503` of `GET /api/v1/health/ready` has `status`, `version` and `checks` beside these fields.

When you report a problem, give the correlation ID: it finds the request in the logs, as [Logging](logging.md) describes.

## Error codes

| Code | Status | Visibility | Meaning | What to do |
| - | - | - | - | - |
| `INVALID_PARAMETER` | 400 | system | A parameter's value, or a combination of them, is not accepted | Correct the parameter the message names |
| `INVALID_BODY` | 400 | system | The body or uploaded file is missing, is not JSON or has no AP | Send a JSON body or file as the endpoint describes |
| `INVALID_AP` | 400 | system | The AP does not match the schema, or lacks a node the endpoint needs | Correct the AP; `context.errors`, when present, lists the fields |
| `INVALID_DATASET_LOCATION` | 400 | system | `PUT /dataset/load` does not accept the dataset ID or `archivedAt` | Name a folder in `s3://scratchpad/` or `s3://dataset_staging/` |
| `AP_ALREADY_STORED` | 400 | system | An AP log with the ID of the AP, its task or an operator exists | Give the AP and its nodes new IDs |
| `QUERY_REFUSED` | 400 | user | The query, or a source it reads, is not accepted | Correct what the message names |
| `TOKEN_MISSING` | 401 | system | The request has no bearer token | Send one |
| `TOKEN_INVALID` | 401 | system | The token is expired, or its signature or issuer is not accepted | Get a new token |
| `TOKEN_AUDIENCE_MISSING` | 403 | system | The token's audience does not include this service | Get a token [for this service](security.md) |
| `ROLE_MISSING` | 403 | user | The token has none of the roles the endpoint needs | Ask for one of the roles the message lists |
| `ROUTE_NOT_FOUND` | 404 | system | No endpoint matches the path | Correct the path |
| `DATASET_NOT_FOUND` | 404 | user | The dataset does not exist, or not with the given status | Check the ID, or register the dataset first |
| `DATASET_FILES_NOT_FOUND` | 404 | system | There is no folder at the dataset's `archivedAt` | Upload the files first, or correct `archivedAt` |
| `QUERY_SOURCE_NOT_FOUND` | 404 | user | A file or database connection the query reads is not registered | Check that the dataset is onboarded |
| `QUERY_RESULT_NOT_FOUND` | 404 | user | There is no query result with this ID | Check the ID, or run the query again |
| `AP_LOG_NOT_FOUND` | 404 | user | No AP log has this ID, or none matches the search | Check the ID or the filters |
| `METHOD_NOT_ALLOWED` | 405 | system | The endpoint does not accept this method | Use one the `Allow` header lists |
| `DATASET_ALREADY_REGISTERED` | 409 | user | A dataset with this ID is already registered | Update it, or use another ID |
| `DATASET_ALREADY_LOADED` | 409 | user | The dataset's files have already been moved | Nothing, or load under another ID |
| `ENDPOINT_GONE` | 410 | system | The endpoint no longer does its work | Use the one the message names |
| `PAYLOAD_TOO_LARGE` | 413 | user | The body or file is over the size limit | Send a smaller one |
| `VALIDATION_ERROR` | 422 | user | The request does not match the endpoint's schema | Correct the fields in `context.errors` |
| `REQUEST_REFUSED` | 400 | system | The framework refused the request for a reason without a code of its own. The response's status can be another `4xx` | Check the request against the [OpenAPI Reference](openapi.md) |
| `UPSTREAM_REFUSED` | 424 | system | A service the API called refused the request | Change what `causes` says is wrong |
| `AP_EXECUTION_FAILED` | 424 | user | In-dataset discovery wrote a query, and running it failed | Read the last `user` entry of `causes`; `context.execution` has [every step's outcome](#runs-that-do-not-complete) |
| `INTERNAL_ERROR` | 500 | system | The service, or one of its data stores, failed | Report it with the correlation ID |
| `UPSTREAM_FAILED` | 502 | system | A service the API called failed, or gave an answer the API cannot use | Read `causes`; otherwise try again later |
| `DATASET_NOT_CONVERTIBLE` | 502 | system | The dataset's stored metadata has no Dataset node, so it has no Croissant form | Read it without `format=croissant`, and report it |
| `UPSTREAM_UNREACHABLE` | 503 | system | A service the API called could not be reached | Try again later |
| `TOKEN_KEYS_UNAVAILABLE` | 503 | system | The keys that validate tokens could not be fetched | Try again later |
| `SERVICE_NOT_READY` | 503 | system | A readiness check failed | Wait until `GET /api/v1/health/ready` answers `200` |
| `UPSTREAM_TIMEOUT` | 504 | system | A service the API called did not answer in time | Try again later |
