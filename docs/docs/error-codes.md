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
| 409 | The dataset already exists, or its files have already been moved |
| 410 | `POST /convert`, deprecated since v0.3.1 |
| 413 | The request body or an uploaded file is larger than the service accepts |
| 422 | The request does not match the endpoint's schema |
| 424 | A service the API called refused the request: the item does not exist or is not accessible, or the input is invalid. `causes` says why |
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

`POST /polyglot/query` returns `400` with a reason when it refuses query input.
Examples include invalid SQL syntax, unsupported SQL operators or operand types, multiple SQL statements in a mixed query, a disallowed CSV path, a CSV file that does not exist, an invalid database name, and a value that cannot be converted to the required type during a CSV query.
Missing PostgreSQL configuration and connection failures return a generic `500`.
When text2sql discovery succeeds and the SQL query fails, its partial-success body (`code: 207`) reports the reason in `content.query_error`.

## Error body

An unsuccessful response carries a JSON body like this one, from
`GET /api/v1/polyglot/query/result/{id}`:

```json
{
    "code": 404,
    "error": "Result for dataset ID '729f8932-8300-4ac5-a71e-b41904ca7433' not found.",
    "correlationId": "5b1e0c9a-3f4d-4e2b-9a71-0c2d8e6f1a33"
}
```

| Field | Content |
| - | - |
| `code` | The HTTP status, repeated |
| `error` | What went wrong. For a server error it carries no internal detail, which stays in the service's logs |
| `details` | When a service the API called failed: `source`, that service, and `statusCode`, the status it answered with, if it answered. Some errors add more fields, such as the dataset ID |
| `correlationId` | The request's correlation ID, also returned in the `x-tracking-correlation` header |

An error of a service the API called (`424`, `502`, `503` or `504` in the
section above) also carries the fields of the DataGEMS common error format:

| Field | Content |
| - | - |
| `source` | `data-model-management` |
| `visibility` | `system`: the message is for integrators, not for end users |
| `message` | The same text as `error` |
| `causes` | The errors received, closest first, the last being the initial cause. First the called service's error, with its status in `statusCode`; then the errors it received, unchanged. A service that did not answer with an error in the common format appears with what is known: `statusCode`, `source`, `code` `UPSTREAM_ERROR` and a `system` message. Left out on a `503` or `504`, when nothing was received |

A user interface shows the last entry of `causes` whose `visibility` is
`user`: it tells the user what to change. The API's other errors move to
this format with [#102](https://github.com/datagems-eosc/data-model-management/issues/102).

Two kinds of response keep the framework's body, `{"detail": ...}`, with the correlation ID in the header only: `422`, whose `detail` lists what does not match the schema, and `404` for a path that matches no endpoint.

When you report a problem, give the correlation ID: it finds the request in the logs, as [Logging](logging.md) describes.
