# AP logs Usage Examples

The API is available at:
`https://datagems-dev.scayle.es/dmm/api/v1/ap`

You can interact with it using curl commands, going into the `tests` folder:

```bash
cd tests
```

> Prerequisite: all steps below require a valid access token. Complete [0) Access Token Setup](api-usage.md#auth-test-bearer-token-required) before running any command.

## Table of Contents


- [1) Get an AP](#1-get-an-ap)
- [2) Search an AP](#2-search-an-ap)
- [3) Store an AP](#3-store-an-ap)
- [4) Delete an AP](#4-delete-an-ap)

## Outcome of a run

The API stores an AP each time it runs one: a query, a discovery, a query disambiguation or a recommendation, whether it succeeds or fails.
A request it refuses before running anything is not stored, and neither is an AP whose ID is already in the log.

The stored AP says what became of the run, in the `properties` of its nodes:

| Node | Property | Content |
| - | - | - |
| Task | `status` | `succeeded` or `failed` |
| Operator | `status` | `succeeded`, `failed`, or `skipped` when an earlier operator failed |
| Operator that failed | `error` | Its [error object](error-codes.md#runs-that-do-not-complete), with its `statusCode` and `causes`, as JSON text |

The API sets these itself, in place of any the caller sent.
An operator without a `status` was not part of the run.
An AP whose Task has no `status` was stored before v0.6, when only runs that succeeded were stored, or with `POST /aplog/store`, which keeps the AP as sent.

## 1) Get an AP

You can retrieve an AP that are stored in Grafeo by its id.

```bash
curl -X 'GET' \
  'https://datagems-dev.scayle.es/dmm/api/v1/aplog/get/fe00ff20-07fe-4cb9-ac99-16a161d95280' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN" | python -m json.tool
```

The API returns:
```json
{
    "code": 200,
    "message": "success",
    "content": {
        "ap": {
            "nodes": [
                {
                    "labels": [
                        "Analytical_Pattern"
                    ],
                    "id": "a51f3e82-ca74-4ef6-8d1e-2bb08f4df6cf",
                    "properties": {
                        ...
                    }
                },
                {
                    "labels": [
                        "Operator",
                        "SQL_Operator",
                        "Query_Operator"
                    ],
                    "id": "437e473a-bc17-46ce-8b36-a8b48cb2ef75",
                    "properties": {
                        ...
                    }
                },
                ...
            ],
            "edges": [
                {
                    "from": "a51f3e82-ca74-4ef6-8d1e-2bb08f4df6cf",
                    "to": "437e473a-bc17-46ce-8b36-a8b48cb2ef75",
                    "labels": [
                        "consist_of"
                    ]
                },
                {
                    "from": "474c2c12-4185-42a0-9e79-38af377bdcad",
                    "to": "a51f3e82-ca74-4ef6-8d1e-2bb08f4df6cf",
                    "labels": [
                        "is_accomplished"
                    ]
                },
                ...
            ]
        }
    }
}

```

## 2) Search an AP

You can retrieve Analytical Pattern (AP) logs stored in Grafeo.
All parameters are optional.
The endpoint supports **two retrieval modes** depending on the filters used.
Both return failed runs too: read the Task's [`status`](#outcome-of-a-run) to tell them apart.

### Shallow AP Log (default)

Returned when **no deep filters** are provided, or when only these parameters are used:

- userID: Filter by User id.
- startDate/endDate: Filter by the date the AP's Task started, both ends
  included, each written `YYYY-MM-DD` (anything else answers 400). The date
  is the first ten characters of the Task's `startTime`, as the client sent
  it; a Task whose `startTime` does not begin with a date, or has none, is
  never found by these filters.
- limit: The number of returned AP logs, default is 20

In this mode, each AP log contains only:
- **User** node, **Task** node, and **Analytical_Pattern** node
- Connected nodes:
    - `User -request-> Task`
    - `Task -is_accomplished-> Analytical_Pattern`

```bash
curl -X 'GET' \
  'https://datagems-dev.scayle.es/dmm/api/v1/aplog/search' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN" | python -m json.tool
```

The API returns:
```json
{
    "code": 200,
    "message": "APlogs retrieved successfully with the input parameters.",
    "aplogs": [
        {
            "ap": {
                "nodes": [
                    {
                        "labels": [
                            "Analytical_Pattern"
                        ],
                        "id": "fe00ff20-07fe-4cb9-ac99-16a161d95280",
                        "properties": {
                            ...
                        }
                    },
                    {
                        "labels": [
                            "User"
                        ],
                        "id": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                        "properties": {
                            ...
                        }
                    },
                    {
                        "labels": [
                            "Task"
                        ],
                        "id": "bd2bb468-9999-4c09-b9af-fc836c2f6c73",
                        "properties": {
                            ...
                        }
                    }
                ],
                "edges": [
                    {
                        "from": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                        "to": "bd2bb468-9999-4c09-b9af-fc836c2f6c73",
                        "labels": [
                            "request"
                        ]
                    },
                    {
                        "from": "bd2bb468-9999-4c09-b9af-fc836c2f6c73",
                        "to": "fe00ff20-07fe-4cb9-ac99-16a161d95280",
                        "labels": [
                            "is_accomplished"
                        ]
                    }
                ]
            }
        }
    ],
    "count": 1,
    "total": 1
}
```

### Full AP Graph (deep filters)

Returned when *any* of the following parameters are provided:
- `operator`
- `fileObjectId`
- `datasetId`

In this mode, each full AP log will be returned.

```bash
curl -X 'GET' \
  'https://datagems-dev.scayle.es/dmm/api/v1/aplog/search?operator=Query_Disambiguation_Operator' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN" | python -m json.tool
```

The API returns:
```json
{
    "code": 200,
    "message": "APlogs retrieved successfully with the input parameters.",
    "aplogs": [
        {
            "ap": {
                "nodes": [
                    {
                        "labels": [
                            "Analytical_Pattern"
                        ],
                        "id": "fe00ff20-07fe-4cb9-ac99-16a161d95280",
                        "properties": {
                            ...
                        }
                    },
                    {
                        "labels": [
                            "Operator",
                            "Query_Disambiguation_Operator"
                        ],
                        "id": "505580d9-4147-49a3-b0df-e103593388be",
                        "properties": {
                            ...
                        }
                    },
                    ...
                ],
                "edges": [
                    {
                        "from": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                        "to": "bd2bb468-9999-4c09-b9af-fc836c2f6c73",
                        "labels": [
                            "request"
                        ]
                    },
                    {
                        "from": "bd2bb468-9999-4c09-b9af-fc836c2f6c73",
                        "to": "fe00ff20-07fe-4cb9-ac99-16a161d95280",
                        "labels": [
                            "is_accomplished"
                        ]
                    },
                    {
                        "from": "fe00ff20-07fe-4cb9-ac99-16a161d95280",
                        "to": "505580d9-4147-49a3-b0df-e103593388be",
                        "labels": [
                            "consist_of"
                        ]
                    },
                    ...
                ]
            }
        }
    ],
    "count": 1,
    "total": 1
}
```

## 3) Store an AP

This endpoint is only used for tests. The AP logs should be stored after they are executed. The endpoint allows to store an AP in the database Grafeo.

It needs one of [these roles](security.md#authorization).

```bash
curl -X 'POST' \
  'https://datagems-dev.scayle.es/dmm/api/v1/aplog/store' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  -F "file=@query-disambiguation/query-disambiguation-response.json" | python -m json.tool
```
Example data file: [query-disambiguation/query-disambiguation-response.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/query-disambiguation/query-disambiguation-response.json) (command path when running from `tests`: `query-disambiguation/query-disambiguation-response.json`).

When the AP is successfully loaded in Grafeo, the API returns :
```json
{
    {
    "message": "AP successfully stored in Grafeo"
    }
}
```

When the AP, its task or one of its operators is already stored, the API returns `400` with the code [`AP_ALREADY_STORED`](error-codes.md#error-codes).

## 4) Delete an AP

The endpoint deletes the AP, its tasks, its operators and their `ResultType` outputs, with their relationships.
A task, operator or result that another AP uses is kept.
Everything else the AP refers to is kept: users, datasets, files (its output files included) and database connections.
Either all of it is deleted or nothing is.
An unknown AP returns `404`.
The endpoint needs one of [these roles](security.md#authorization).

```bash
curl -X 'DELETE' \
  'https://datagems-dev.scayle.es/dmm/api/v1/aplog/delete/fe00ff20-07fe-4cb9-ac99-16a161d95280' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN" | python -m json.tool
```

The API returns:
```json
{
    "code": 200,
    "message": "AP log with id 'fe00ff20-07fe-4cb9-ac99-16a161d95280' deleted successfully."
}
```
