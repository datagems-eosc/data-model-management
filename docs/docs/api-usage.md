# API Usage Examples

The API is available at:
`https://datagems-dev.scayle.es/dmm/api/v1`

You can interact with it using curl commands, going into the `tests` folder:

```bash
cd tests
```

> Prerequisite: all steps below require a valid access token. Complete [0) Access Token Setup](#auth-test-bearer-token-required) before running any command.

> Request bodies, uploaded files (`-F "file=@..."`) included, are limited to 64 MB, or `MAX_UPLOAD_MB` where the deployment sets it. A larger request gets a `413` response; when it declares its size, the service answers without reading its body.
>
> [Status & Error Codes](error-codes.md) describes the body of this and every other error.

## Table of Contents

- [1) Upload a Dataset to s3](#1-upload-a-dataset-to-s3)
- [2) Register a Dataset](#2-register-a-dataset)
- [3) Load a Dataset](#3-load-a-dataset)
- [4) Update a Dataset](#4-update-a-dataset)
- [5) Get one or all Datasets](#5-get-one-or-all-datasets)
- [6) Filter the Datasets](#6-filter-the-datasets)
- [7) Query a Dataset](#7-query-a-dataset)
- [8) Converter](#8-converter)
- [9) Cross-dataset Discovery Search](#9-cross-dataset-discovery-search)
- [10) In-dataset Discovery text2sql](#10-in-dataset-discovery-text2sql)
- [11) In-dataset Discovery explore](#11-in-dataset-discovery-explore)
- [12) Query Disambiguation](#12-query-disambiguation)
- [13) Dataset Recommender](#13-dataset-recommender)
- [14) Get Query Result](#14-get-query-result)
- [15) Dataset Linking](#15-dataset-linking)
- [Auth Test (Bearer token required)](#auth-test-bearer-token-required)

## 1) Upload a Dataset to s3

Before registering a dataset, the file should already be present on S3. This method uploads the actual data file using the data-workflow endpoint:

### POST a file to data-workflow
```bash
curl -X POST "https://datagems-dev.scayle.es/dmm/api/v1/data-workflow" \
 -F "file=@data/zoo/zoo-2024.csv" \
 -F "file_name=zoo.csv" \
 -F "dataset_id=c893daaf-680f-4947-88e5-03fd61900795" | python -m json.tool
```
Example data file: [tests/data/zoo/zoo-2024.csv](https://github.com/datagems-eosc/data-model-management/blob/main/tests/data/zoo/zoo-2024.csv) (command path when running from `tests`: `data/zoo/zoo-2024.csv`).

The API returns:
```json
{
    "code": 201,
    "message": "Dataset zoo.csv uploaded successfully with ID c893daaf-680f-4947-88e5-03fd61900795 at /s3/scratchpad/c893daaf-680f-4947-88e5-03fd61900795",
    "dataset": {
        "id": "c893daaf-680f-4947-88e5-03fd61900795",
        "name": "zoo.csv",
        "archivedAt": "/s3/scratchpad/c893daaf-680f-4947-88e5-03fd61900795"
    }
}
```

The file is initially uploaded to the scratchpad location.

> NOTE: This method is intended only for internal testing. It may be removed in the future.


## 2) Register a Dataset

To register a new dataset in the system:

### POST a dataset registration AP
```bash
curl -X POST \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  --data @register/zoo.json \
  https://datagems-dev.scayle.es/dmm/api/v1/dataset/register \
  | python -m json.tool
```
Example payload: [tests/register/zoo.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/register/zoo.json) (command path when running from `tests`: `register/zoo.json`).


This registers a new dataset using the JSON payload. The API returns:
```json
{
    "code": 201,
    "message": "Dataset with ID c893daaf-680f-4947-88e5-03fd61900795 registered successfully in Neo4j",
    "ap": {
        "nodes": [
            {
                "id": "4ecb7e5b-eb82-4ae6-8354-5a2943702fcd",
                "labels": [
                    "Analytical_Pattern"
                ],
                "properties": {
                    "description": "Analytical Pattern to register a dataset",
                    ...
                }
            },
            {
                "id": "69ce4693-e71e-4616-9320-037c90a88858",
                "labels": [
                    "DataModelManagement_Operator"
                ],
                "properties": {
                    "command": "create",
                    ...
                }
            },
            {
                "id": "c893daaf-680f-4947-88e5-03fd61900795",
                "labels": [
                    "sc:Dataset"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                "labels": [
                    "User"
                ]
            },
            {
                "id": "dca293c0-e20c-47de-be58-acad8b8c423c",
                "labels": [
                    "Task"
                ],
                "properties": {
                    "description": "Task to register a dataset",
                    ...
                }
            }
        ],
        "edges": [
            {
                "from": "4ecb7e5b-eb82-4ae6-8354-5a2943702fcd",
                "to": "69ce4693-e71e-4616-9320-037c90a88858",
                "labels": [
                    "consist_of"
                ]
            },
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "69ce4693-e71e-4616-9320-037c90a88858",
                "labels": [
                    "input"
                ]
            },
            {
                "from": "dca293c0-e20c-47de-be58-acad8b8c423c",
                "to": "4ecb7e5b-eb82-4ae6-8354-5a2943702fcd",
                "labels": [
                    "is_accomplished"
                ]
            },
            {
                "from": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                "to": "dca293c0-e20c-47de-be58-acad8b8c423c",
                "labels": [
                    "request"
                ]
            }
        ]
    }
}
```

The response includes the dataset ID and the analytical pattern graph structure showing the registration process.

The register workflow may decide to change the ID of the uploaded dataset. If that is the case the returned AP will have a different value for `id` in the `sc:Dataset` node.
The `archivedAt` attribute will still point to the current folder in the S3 scratchpad.


## 3) Load a Dataset

To move a dataset from the scratchpad to the permanent storage location:

### PUT a dataset load request
```bash
curl -X PUT \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  --data @load/zoo.json \
  https://datagems-dev.scayle.es/dmm/api/v1/dataset/load \
  | python3 -m json.tool
```
Example payload: [tests/load/zoo.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/load/zoo.json) (command path when running from `tests`: `load/zoo.json`).

The Dataset node's `archivedAt` must name a folder in `s3://scratchpad/` (files uploaded here) or `s3://dataset_staging/` (files collected by the onboarding), and its ID may hold only letters, digits, `-` and `_`; anything else gets `400`.

Optional query parameter:
- `force` (bool, default `false`): set to `true` when source and target paths are already the same.
```bash
curl -X PUT \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  --data @load/zoo.json \
  https://datagems-dev.scayle.es/dmm/api/v1/dataset/load?force=true \
  | python3 -m json.tool
```

This moves the dataset from `s3://scratchpad/` to `s3://dataset/`. The API returns:
```json
{
    "code": 200,
    "message": "Dataset moved from s3://scratchpad/c893daaf-680f-4947-88e5-03fd61900795 to s3://dataset/c893daaf-680f-4947-88e5-03fd61900795",
    "ap": {
        "nodes": [
            {
                "id": "c401292a-4c7a-4e7c-9856-682f626ee1ef",
                "labels": [
                    "Analytical_Pattern"
                ],
                "properties": {
                    "description": "Analytical Pattern to load a dataset",
                    ...
                }
            },
            {
                "id": "1c1373cc-2abb-4f1e-b1e7-43befbb6130b",
                "labels": [
                    "DataModelManagement_Operator"
                ],
                "properties": {
                    "command": "update",
                    ...
                }
            },
            {
                "id": "c893daaf-680f-4947-88e5-03fd61900795",
                "labels": [
                    "sc:Dataset"
                ],
                "properties": {
                    "status": "staged",
                    "archivedAt": "s3://dataset/c893daaf-680f-4947-88e5-03fd61900795"
                }
            },
            {
                "id": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                "labels": [
                    "User"
                ]
            },
            {
                "id": "a75097be-cd64-4942-bd2d-b2b6b399f7cd",
                "labels": [
                    "Task"
                ],
                "properties": {
                    "description": "Task to change storage location of a dataset",
                    ...
                }
            }
        ],
        "edges": [
            {
                "from": "c401292a-4c7a-4e7c-9856-682f626ee1ef",
                "to": "1c1373cc-2abb-4f1e-b1e7-43befbb6130b",
                "labels": [
                    "consist_of"
                ]
            },
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "1c1373cc-2abb-4f1e-b1e7-43befbb6130b",
                "labels": [
                    "input"
                ]
            },
            {
                "from": "a75097be-cd64-4942-bd2d-b2b6b399f7cd",
                "to": "c401292a-4c7a-4e7c-9856-682f626ee1ef",
                "labels": [
                    "is_accomplished"
                ]
            },
            {
                "from": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                "to": "a75097be-cd64-4942-bd2d-b2b6b399f7cd",
                "labels": [
                    "request"
                ]
            }
        ]
    }
}
```

>  Note: the endpoint will return an AP with the same `DataModelManagement_Operator` as received in input with an updated `archivedAt` attribute of the dataset node pointing to the new location.

## 4) Update a Dataset

To update an existing dataset with additional metadata or file information:

### PUT a dataset update
```bash
curl -X PUT \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  --data @update/dataset_profile/zoo_light.json \
  https://datagems-dev.scayle.es/dmm/api/v1/dataset/update \
  | python3 -m json.tool
```
Example payload: [tests/update/dataset_profile/zoo_light.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/update/dataset_profile/zoo_light.json) (command path when running from `tests`: `update/dataset_profile/zoo_light.json`).

Optional query parameter:
- `profile_stage` (`light` or `heavy`): `heavy` marks the dataset `ready` even without a `cr:RecordSet`, and `light` never does.
  Without it, the dataset is marked `ready` only when the AP holds a `cr:RecordSet`.

A node property sent as `null` is dropped, and keeps its stored value.
There is no way to remove a property yet.
An empty string (`""`) blanks a text property such as `citeAs`, `url` or `description`.
A list (`keywords`, `inLanguage`, `fieldOfScience`, `encodingFormat`) or `status` cannot be blanked, nor most likely `datePublished`, which MoMa types as a date.

The example above updates the dataset with the light profile. The API returns:
```json
{
    "code": 200,
    "message": "Dataset update completed: 2 node(s) created, 2 edge(s) added",
    "ap": {
        "nodes": [
            {
                "id": "a8bbe300-c7f2-429c-83fd-ecafda705c90",
                "labels": [
                    "Analytical_Pattern"
                ],
                "properties": {
                    "description": "Analytical Pattern to update a dataset",
                    ...
                }
            },
            {
                "id": "24a62ae9-41a9-472d-9a8a-438f35937980",
                "labels": [
                    "DataModelManagement_Operator"
                ],
                "properties": {
                    "command": "update",
                    ...
                }
            },
            {
                "id": "c893daaf-680f-4947-88e5-03fd61900795",
                "labels": [
                    "sc:Dataset"
                ]
            },
            {
                "id": "883b5c9b-408a-4dd8-8619-e34e664b9920",
                "labels": [
                    "Data",
                    "CSV",
                    "cr:FileObject"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "f5234567-890a-bcde-f012-3456789abcde",
                "labels": [
                    "Data",
                    "CSV",
                    "cr:FileObject"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                "labels": [
                    "User"
                ]
            },
            {
                "id": "efb6e907-52ba-47c0-b1ca-fdbffd8616d6",
                "labels": [
                    "Task"
                ],
                "properties": {
                    "description": "Task to update a dataset",
                    ...
                }
            }
        ],
        "edges": [
            {
                "from": "a8bbe300-c7f2-429c-83fd-ecafda705c90",
                "to": "24a62ae9-41a9-472d-9a8a-438f35937980",
                "labels": [
                    "consist_of"
                ]
            },
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "24a62ae9-41a9-472d-9a8a-438f35937980",
                "labels": [
                    "input"
                ]
            },
            {
                "from": "efb6e907-52ba-47c0-b1ca-fdbffd8616d6",
                "to": "a8bbe300-c7f2-429c-83fd-ecafda705c90",
                "labels": [
                    "is_accomplished"
                ]
            },
            {
                "from": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                "to": "efb6e907-52ba-47c0-b1ca-fdbffd8616d6",
                "labels": [
                    "request"
                ]
            },
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "883b5c9b-408a-4dd8-8619-e34e664b9920",
                "labels": [
                    "distribution"
                ]
            },
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "f5234567-890a-bcde-f012-3456789abcde",
                "labels": [
                    "distribution"
                ]
            }
        ]
    },
    "metadata": {
        "summary": {
            "nodes_created": 2,
            "nodes_updated": 0,
            "edges_added": 2,
            "record_set_detected": false,
            "datasets_processed": [
                "c893daaf-680f-4947-88e5-03fd61900795"
            ]
        }
    }
}
```

```bash
curl -X PUT \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  --data @update/dataset_profile/zoo_heavy.json \
  https://datagems-dev.scayle.es/dmm/api/v1/dataset/update \
  | python3 -m json.tool
```
Example payload: [tests/update/dataset_profile/zoo_heavy.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/update/dataset_profile/zoo_heavy.json) (command path when running from `tests`: `update/dataset_profile/zoo_heavy.json`).

This updates the dataset with the heavy profile. The API returns:
```json
{
    "code": 200,
    "message": "Dataset update completed: 3 node(s) created, 4 edge(s) added, dataset status set to 'ready'",
    "ap": {
        "nodes": [
            {
                "id": "a8bbe300-c7f2-429c-83fd-ecafda705c90",
                "labels": [
                    "Analytical_Pattern"
                ],
                "properties": {
                    "description": "Analytical Pattern to update a dataset",
                    ...
                }
            },
            {
                "id": "24a62ae9-41a9-472d-9a8a-438f35937980",
                "labels": [
                    "DataModelManagement_Operator"
                ],
                "properties": {
                    "command": "update",
                    ...
                }
            },
            {
                "id": "c893daaf-680f-4947-88e5-03fd61900795",
                "labels": [
                    "sc:Dataset"
                ]
            },
            {
                "id": "883b5c9b-408a-4dd8-8619-e34e664b9920",
                "labels": [
                    "Data",
                    "CSV",
                    "cr:FileObject"
                ]
            },
            {
                "id": "f5234567-890a-bcde-f012-3456789abcde",
                "labels": [
                    "Data",
                    "CSV",
                    "cr:FileObject"
                ]
            },
            {
                "id": "eb87b0f3-fb8a-4a24-8234-3da28b7398a0",
                "labels": [
                    "cr:RecordSet"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                "labels": [
                    "cr:Field",
                    "Column"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "6bc80891-81bf-4890-9e47-44f6ee72a6c1",
                "labels": [
                    "Statistics",
                    "dg:ColumnStatistics"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                "labels": [
                    "User"
                ]
            },
            {
                "id": "efb6e907-52ba-47c0-b1ca-fdbffd8616d6",
                "labels": [
                    "Task"
                ],
                "properties": {
                    "description": "Task to update a dataset",
                    ...
                }
            }
        ],
        "edges": [
            {
                "from": "a8bbe300-c7f2-429c-83fd-ecafda705c90",
                "to": "24a62ae9-41a9-472d-9a8a-438f35937980",
                "labels": [
                    "consist_of"
                ]
            },
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "24a62ae9-41a9-472d-9a8a-438f35937980",
                "labels": [
                    "input"
                ]
            },
            {
                "from": "efb6e907-52ba-47c0-b1ca-fdbffd8616d6",
                "to": "a8bbe300-c7f2-429c-83fd-ecafda705c90",
                "labels": [
                    "is_accomplished"
                ]
            },
            {
                "from": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                "to": "efb6e907-52ba-47c0-b1ca-fdbffd8616d6",
                "labels": [
                    "request"
                ]
            },
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "883b5c9b-408a-4dd8-8619-e34e664b9920",
                "labels": [
                    "distribution"
                ]
            },
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "f5234567-890a-bcde-f012-3456789abcde",
                "labels": [
                    "distribution"
                ]
            },
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "eb87b0f3-fb8a-4a24-8234-3da28b7398a0",
                "labels": [
                    "recordSet"
                ]
            },
            {
                "from": "eb87b0f3-fb8a-4a24-8234-3da28b7398a0",
                "to": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                "labels": [
                    "field"
                ]
            },
            {
                "from": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                "to": "f5234567-890a-bcde-f012-3456789abcde",
                "labels": [
                    "source/fileObject"
                ]
            },
            {
                "from": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                "to": "6bc80891-81bf-4890-9e47-44f6ee72a6c1",
                "labels": [
                    "statistics"
                ]
            }
        ]
    },
    "metadata": {
        "summary": {
            "nodes_created": 3,
            "nodes_updated": 0,
            "edges_added": 4,
            "record_set_detected": true,
            "datasets_processed": [
                "c893daaf-680f-4947-88e5-03fd61900795"
            ]
        }
    }
}
```


## 5) Get one or all Datasets

Retrieve one or all ready datasets.

### GET one or all datasets
```bash
curl -X 'GET' \
  'https://datagems-dev.scayle.es/dmm/api/v1/dataset/search' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  | python3 -m json.tool

curl -X 'GET' \
  'https://datagems-dev.scayle.es/dmm/api/v1/dataset/get/c893daaf-680f-4947-88e5-03fd61900795' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  | python3 -m json.tool
```

Optional query parameter:
- `format` (str, default `None`): if `croissant`, the output will be given in Croissant format.
  It uses the dataset profiler's JSON-LD context.
  The dataset's `size` is given as `{"@type": "QuantitativeValue", "value": <bytes>, "unitCode": "AD"}`, `AD` being the UN/CEFACT code for bytes, and is left out when unknown.

```bash
curl -X 'GET' \
  'https://datagems-dev.scayle.es/dmm/api/v1/dataset/get/c893daaf-680f-4947-88e5-03fd61900795?format=croissant' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  | python3 -m json.tool
```


The API returns:
```json
{
    "code": 200,
    "message": "5 datasets retrieved successfully",
    "datasets": [
        {
            "nodes": [
                {
                    "id": "056ff7ea-ac5a-4496-abc5-ad254ddf58fa",
                    "labels": [
                        "sc:Dataset"
                    ],
                    "properties": {
                        ...
                    }
                },
                {
                    "id": "38d53b0e-c88f-4509-aeea-f9cfa189eab2",
                    "labels": [
                        "Data",
                        "cr:FileObject",
                        "CSV"
                    ],
                    "properties": {
                        ...
                    }
                }
            ],
            "edges": [
                {
                    "from": "056ff7ea-ac5a-4496-abc5-ad254ddf58fa",
                    "to": "38d53b0e-c88f-4509-aeea-f9cfa189eab2",
                    "labels": [
                        "distribution"
                    ],
                    "properties": {}
                }
            ]
        },
        {
            "nodes": [
                {
                    "id": "c893daaf-680f-4947-88e5-03fd61900795",
                    "labels": [
                        "sc:Dataset"
                    ],
                    "properties": {
                        ...
                    }
                },
                {
                    "id": "eb87b0f3-fb8a-4a24-8234-3da28b7398a0",
                    "labels": [
                        "cr:RecordSet"
                    ],
                    "properties": {
                        ...
                    }
                },
                {
                    "id": "f5234567-890a-bcde-f012-3456789abcde",
                    "labels": [
                        "Data",
                        "cr:FileObject",
                        "CSV"
                    ],
                    "properties": {
                        ...
                    }
                },
                {
                    "id": "883b5c9b-408a-4dd8-8619-e34e664b9920",
                    "labels": [
                        "Data",
                        "cr:FileObject",
                        "CSV"
                    ],
                    "properties": {
                        ...
                    }
                },
                {
                    "id": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                    "labels": [
                        "Column",
                        "cr:Field"
                    ],
                    "properties": {
                        ...
                    }
                },
                {
                    "id": "6bc80891-81bf-4890-9e47-44f6ee72a6c1",
                    "labels": [
                        "Statistics",
                        "dg:ColumnStatistics"
                    ],
                    "properties": {
                       ...
                    }
                }
            ],
            "edges": [
                {
                    "from": "c893daaf-680f-4947-88e5-03fd61900795",
                    "to": "eb87b0f3-fb8a-4a24-8234-3da28b7398a0",
                    "labels": [
                        "recordSet"
                    ],
                    "properties": {}
                },
                {
                    "from": "c893daaf-680f-4947-88e5-03fd61900795",
                    "to": "f5234567-890a-bcde-f012-3456789abcde",
                    "labels": [
                        "distribution"
                    ],
                    "properties": {}
                },
                {
                    "from": "c893daaf-680f-4947-88e5-03fd61900795",
                    "to": "883b5c9b-408a-4dd8-8619-e34e664b9920",
                    "labels": [
                        "distribution"
                    ],
                    "properties": {}
                },
                {
                    "from": "eb87b0f3-fb8a-4a24-8234-3da28b7398a0",
                    "to": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                    "labels": [
                        "field"
                    ],
                    "properties": {}
                },
                {
                    "from": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                    "to": "f5234567-890a-bcde-f012-3456789abcde",
                    "labels": [
                        "source/fileObject"
                    ],
                    "properties": {}
                },
                {
                    "from": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                    "to": "6bc80891-81bf-4890-9e47-44f6ee72a6c1",
                    "labels": [
                        "statistics"
                    ],
                    "properties": {}
                }
            ]
        },
        ...
    ],
    "offset": 0,
    "count": 5,
    "total": 5
}

{
    "code": 200,
    "message": "Dataset with ID c893daaf-680f-4947-88e5-03fd61900795 retrieved successfully",
    "dataset": {
        "nodes": [
            {
                "id": "c893daaf-680f-4947-88e5-03fd61900795",
                "labels": [
                    "sc:Dataset"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "883b5c9b-408a-4dd8-8619-e34e664b9920",
                "labels": [
                    "Data",
                    "cr:FileObject",
                    "CSV"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "f5234567-890a-bcde-f012-3456789abcde",
                "labels": [
                    "Data",
                    "cr:FileObject",
                    "CSV"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                "labels": [
                    "Column",
                    "cr:Field"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "eb87b0f3-fb8a-4a24-8234-3da28b7398a0",
                "labels": [
                    "cr:RecordSet"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "6bc80891-81bf-4890-9e47-44f6ee72a6c1",
                "labels": [
                    "Statistics",
                    "dg:ColumnStatistics"
                ],
                "properties": {
                   ...
                }
            }
        ],
        "edges": [
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "883b5c9b-408a-4dd8-8619-e34e664b9920",
                "labels": [
                    "distribution"
                ],
                "properties": {}
            },
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "f5234567-890a-bcde-f012-3456789abcde",
                "labels": [
                    "distribution"
                ],
                "properties": {}
            },
            {
                "from": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                "to": "f5234567-890a-bcde-f012-3456789abcde",
                "labels": [
                    "source/fileObject"
                ],
                "properties": {}
            },
            {
                "from": "eb87b0f3-fb8a-4a24-8234-3da28b7398a0",
                "to": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                "labels": [
                    "field"
                ],
                "properties": {}
            },
            {
                "from": "c893daaf-680f-4947-88e5-03fd61900795",
                "to": "eb87b0f3-fb8a-4a24-8234-3da28b7398a0",
                "labels": [
                    "recordSet"
                ],
                "properties": {}
            },
            {
                "from": "c5f7c053-4aa5-4c3f-9d7f-9a2d58a3b6e1",
                "to": "6bc80891-81bf-4890-9e47-44f6ee72a6c1",
                "labels": [
                    "statistics"
                ],
                "properties": {}
            }
        ]
    }
}
```


## 6) Filter the Datasets

You can filter the dataset, selecting the properties and sorting the results. All parameters are optional.

### GET one or more datasets after filtering

Parameters:
- nodeIds: UUID(s) to fetch.
- properties: Which dataset properties to include (e.g. url, country, name, archivedAt, datePublished, size, encodingFormat).
  `size` is the total size of the dataset's files in bytes, and `encodingFormat` the list of their distinct MIME types.
- types: Filter by DatasetType (CSV, TextSet, ImageSet, ...).
- orderBy: Field(s) to sort by: id, name, headline, size, version, datePublished, uploadedBy, status.
- direction (int): 1 = ascending (default), -1 = descending; any other value is refused with `422`.
- publishedFrom (date YYYY-MM-DD): Minimum datePublished.
- publishedTo (date YYYY-MM-DD): Maximum datePublished.
- status (str, optional): Filter datasets based on their status: `ready`, `loaded` or `staged`; any other value is refused with `422`.
- like (str): Free-text search over name, headline, keywords and description.
  All words must match, each as a case-insensitive prefix (`clim` matches `Climate`); `*` and `?` are wildcards.
  Results are ordered by relevance unless `orderBy` is set.
- license (str): Datasets whose license contains this text, case-insensitive.
- uploadedBy (str): Datasets uploaded by this user.
- fieldsOfScience: Datasets having at least one of these fields of science, case-insensitive.
- mimeTypes: Datasets with files of these MIME types (e.g. text/csv, application/pdf).
- user_id (str): Datasets owned by this user; one user only.
- offset (int, 0 or more): Number of results to skip, 0 by default.
  Results come in pages of `count`, so `offset` must be a multiple of `count` (of 25 when `count` is not given); any other offset is refused with `400`.
  The reply then starts exactly at `offset`.
- count (int, 1 to 100): Maximum number of results to return, 25 by default; a larger value is refused with `422`.
  The reply's `count` is the number of datasets it holds, fewer than asked on the last page, and `total` the number of datasets matching the search.
- minSizeBytes (int, 0 or more): Minimum `size`, in bytes, inclusive.
- maxSizeBytes (int, 0 or more): Maximum `size`, in bytes, inclusive.
  Datasets without a size never match either bound; a minimum above the maximum is refused with `400`.

To page through all results, keep `count` fixed and step `offset` by `count`: `offset=0&count=50`, then `offset=50&count=50`, and so on until `offset` reaches `total`.

```bash
curl -X 'GET' \
  'https://datagems-dev.scayle.es/dmm/api/v1/dataset/search?properties=archivedAt' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  | python3 -m json.tool
```

The API returns:
```json
{
    "code": 200,
    "message": "5 datasets retrieved successfully",
    "datasets": [
        {
            "nodes": [
                {
                    "id": "056ff7ea-ac5a-4496-abc5-ad254ddf58fa",
                    "labels": [
                        "sc:Dataset"
                    ],
                    "properties": {
                        "archivedAt": "s3://dataset/056ff7ea-ac5a-4496-abc5-ad254ddf58fa"
                    }
                }
            ],
            "edges": null
        },
        ...
    ],
    "offset": 0,
    "count": 5,
    "total": 5
}
```

The datasets between 1 MB and 50 MB, with their name, size and file types:

```bash
curl -X 'GET' \
  'https://datagems-dev.scayle.es/dmm/api/v1/dataset/search?minSizeBytes=1000000&maxSizeBytes=50000000&properties=name&properties=size&properties=encodingFormat' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN" \
  | python3 -m json.tool
```

## 7) Query a Dataset

The polyglot/query endpoint allows you to execute SQL queries across different data sources (supported: PostgreSQL tables, CSV files).

In the following example, the SQL query could reference a CSV file and a PostgreSQL table. It also support querying two CSV files (even if they are not from the same dataset), or two PostgreSQL tables.
```sql
SELECT t1.a, t2.b FROM {{arg1}} as t1 JOIN {{arg2}} as t2 ON t1.c = t2.d
```
The FileObjects are given as inputs of the SQL_Operator in the AP, and we use placeholders like `{{arg1}}`, `{{arg2}}` as properties of the input edge to reference the fileObjects (CSV file, table) you want to query.

The output is filled in the AP by adding a path to the generated CSV file in S3, represented as a `FileObject` node (e.g., `s3://data-model-management/results/{result_id}/output.csv`)

A query whose sources are all tables of one PostgreSQL database runs in that database.
Any other query, over CSV files or over tables of several databases, runs in DuckDB, which reads each source through a view.
Write such a query in DuckDB's SQL.
A filter on a single source, in `WHERE` or `ON`, goes into that source's view, so PostgreSQL sends only the rows that match.
A filter that goes into a PostgreSQL table's view is translated into PostgreSQL's SQL, and PostgreSQL alone applies it, by its own rules.
Text, for instance, compares by the database's collation in PostgreSQL and by bytes in DuckDB: with `en_US.utf8`, `'apple' < 'Banana'` is true in PostgreSQL and false in DuckDB.
A filter does not go into its view when the query has more than one scope (a subquery, `UNION` or `WITH`), reads the same source twice, as a self-join does, or has a join other than an inner, cross or semi join, such as `LEFT`, `RIGHT`, `FULL`, `ANTI` or `ASOF`.
Nor does it when a column is not prefixed with its table or alias, or when the query selects `*`.
Each PostgreSQL table in such a query is then copied whole into DuckDB, which is slow for a large table.
DuckDB then applies the filter by its own rules, so a comparison of text can return other rows than when PostgreSQL applies it.

### POST a query
```bash
curl -X POST -H "Content-Type: application/json" \
--data @query/query_db.json https://datagems-dev.scayle.es/dmm/api/v1/polyglot/query \
-H "Authorization: Bearer $TOKEN" \
| python -m json.tool
```
Example payload: [tests/query/query_db.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/query/query_db.json) (command path when running from `tests`: `query/query_db.json`).


This query retrieves data from two datasets and creates a new dataset from the output. The API returns:

```json
{
    "code": 200,
    "message": "Query executed successfully, results stored at /s3/data-model-management/results/888f7ce1-6405-4c73-9b3a-fb11b8eb40a1",
    "ap": {
        "nodes": [
            {
                "id": "a51f3e82-ca74-4ef6-8d1e-2bb08f4df6cf",
                "labels": [
                    "Analytical_Pattern"
                ],
                "properties": {
                    ...
                }
            },
            {
                "id": "437e473a-bc17-46ce-8b36-a8b48cb2ef75",
                "labels": [
                    "SQL_Operator",
                    "Query_Operator"
                ],
                "properties": {
                    "query": "SELECT t1.time, t1.latitude, t1.longitude, t1.tmin, t2.tmean FROM {{arg1}} as t1 JOIN {{arg2}} as t2 ON t1.time = t2.time and t1.longitude = t2.longitude and t1.latitude = t2.latitude WHERE t1.time >= '1991-01-01' AND t1.time < '1991-02-01' LIMIT 100;",
                    ...
                }
            },
            {
                "id": "7c4d20a0-33e8-471e-8a3f-a7a54aa09f68",
                "labels": [
                    "sc:Dataset"
                ]
            },
            {
                "id": "888f7ce1-6405-4c73-9b3a-fb11b8eb40a1",
                "labels": [
                    "sc:Dataset"
                ],
                "properties": {
                    "sc:archivedAt": "s3://data-model-management/results/888f7ce1-6405-4c73-9b3a-fb11b8eb40a1"
                }
            },
            {
                "id": "b1eef6e4-a3a4-4721-ba86-5f99ed52e2c4",
                "labels": [
                    "dg:DatabaseConnection"
                ]
            },
            {
                "id": "11890253-bc36-4a23-8e3a-d81b83177f84",
                "labels": [
                    "cr:FileObject"
                ]
            },
            {
                "id": "9bd99e2b-97b4-4fb3-858a-6229df4df73f",
                "labels": [
                    "cr:FileObject"
                ]
            },
            {
                "id": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                "labels": [
                    "User"
                ]
            },
            {
                "id": "474c2c12-4185-42a0-9e79-38af377bdcad",
                "labels": [
                    "Task"
                ],
                "properties": {
                    "description": "Task to query a dataset",
                    "name": "Dataset Querying Task"
                }
            },
            {
                "id": "f90042fe-95e2-4774-88ed-7ece926a9888",
                "labels": [
                    "cr:FileObject",
                    "CSV"
                ],
                "properties": {
                    "@type": "cr:FileObject",
                    "contentUrl": "s3://data-model-management/results/888f7ce1-6405-4c73-9b3a-fb11b8eb40a1/output.csv",
                    ...
                }
            }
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
                "from": "11890253-bc36-4a23-8e3a-d81b83177f84",
                "to": "437e473a-bc17-46ce-8b36-a8b48cb2ef75",
                "labels": [
                    "input"
                ],
                "properties": {
                    "argname": "arg1"
                }
            },
            {
                "from": "11890253-bc36-4a23-8e3a-d81b83177f84",
                "to": "b1eef6e4-a3a4-4721-ba86-5f99ed52e2c4",
                "labels": [
                    "contained_in"
                ]
            },
            {
                "from": "7c4d20a0-33e8-471e-8a3f-a7a54aa09f68",
                "to": "b1eef6e4-a3a4-4721-ba86-5f99ed52e2c4",
                "labels": [
                    "distribution"
                ]
            },
            {
                "from": "9bd99e2b-97b4-4fb3-858a-6229df4df73f",
                "to": "b1eef6e4-a3a4-4721-ba86-5f99ed52e2c4",
                "labels": [
                    "contained_in"
                ]
            },
            {
                "from": "9bd99e2b-97b4-4fb3-858a-6229df4df73f",
                "to": "437e473a-bc17-46ce-8b36-a8b48cb2ef75",
                "labels": [
                    "input"
                ],
                "properties": {
                    "argname": "arg2"
                }
            },
            {
                "from": "437e473a-bc17-46ce-8b36-a8b48cb2ef75",
                "to": "888f7ce1-6405-4c73-9b3a-fb11b8eb40a1",
                "labels": [
                    "output"
                ]
            },
            {
                "from": "474c2c12-4185-42a0-9e79-38af377bdcad",
                "to": "a51f3e82-ca74-4ef6-8d1e-2bb08f4df6cf",
                "labels": [
                    "is_accomplished"
                ]
            },
            {
                "from": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                "to": "474c2c12-4185-42a0-9e79-38af377bdcad",
                "labels": [
                    "request"
                ]
            },
            {
                "from": "7c4d20a0-33e8-471e-8a3f-a7a54aa09f68",
                "to": "11890253-bc36-4a23-8e3a-d81b83177f84",
                "labels": [
                    "distribution"
                ]
            },
            {
                "from": "7c4d20a0-33e8-471e-8a3f-a7a54aa09f68",
                "to": "9bd99e2b-97b4-4fb3-858a-6229df4df73f",
                "labels": [
                    "distribution"
                ]
            },
            {
                "from": "888f7ce1-6405-4c73-9b3a-fb11b8eb40a1",
                "to": "f90042fe-95e2-4774-88ed-7ece926a9888",
                "labels": [
                    "distribution"
                ]
            }
        ]
    }
}
```

This creates a new dataset with the query results and links it to the input datasets and files.
The output dataset is stored in a temporary location in S3 (`s3://data-model-management/results/`) and can be retrieved with the GET endpoints.


## 8) Converter

`POST /convert` is deprecated since v0.3.1 and answers `410 Gone`. To get a dataset in Croissant JSON-LD, call `GET /dataset/get/{dataset_id}` with `format=croissant`, as [section 5](#5-get-one-or-all-datasets) shows.

## 9) Cross-dataset Discovery Search


The `POST /cross-dataset-discovery/search` endpoint requires a valid bearer token.

```bash
curl -X POST --location "https://datagems-dev.scayle.es/dmm/api/v1/cross-dataset-discovery/search" \
-H "Authorization: Bearer $TOKEN" \
-F "file=@cross-dataset/cdd-search-ap-request.json" | python3 -m json.tool
```
Example payload file: [tests/cross-dataset/cdd-search-ap-request.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/cross-dataset/cdd-search-ap-request.json) (command path when running from `tests`: `cross-dataset/cdd-search-ap-request.json`).

This endpoint forwards the JSON file to the `cross-dataset-discovery/search` endpoint, and store the AP logs. The API returns:
```json
{
    "code": 200,
    "message": "Cross-Dataset Discovery completed successfully",
    "content": {
        "ap": {
            "nodes": [
                {
                    "id": "3f8a2b1c-4d5e-4a6b-9c7d-8e9f0a1b2c3d",
                    "labels": [
                        "User"
                    ]
                },
                {
                    "id": "7a1b2c3d-4e5f-4a6b-9c8d-7e6f5a4b3c2d",
                    "labels": [
                        "Analytical_Pattern"
                    ],
                    "properties": {
                        "description": "Analytical Pattern to retrieve a list of datasets",
                        "name": "Retrieve Datasets AP",
                        "process": "cross_dataset_discovery",
                        "publishedDate": "2025-06-30",
                        "startTime": "10:00:00"
                    }
                },
                {
                    "id": "9b2c3d4e-5f6a-4b7c-8d9e-0f1a2b3c4d5e",
                    "labels": [
                        "Query_Operator",
                        "CDD_Operator"
                    ],
                    "properties": {
                        "description": "Dataset search executed via Cross-Dataset Discovery",
                        "k": 2,
                        "name": "Cross-Dataset Discovery Operator",
                        "publishedDate": "2025-06-30",
                        "query": "Find datasets about the weather in Athens",
                        "startTime": "10:00:00"
                    }
                },
                {
                    "id": "2d4e5f6a-7b8c-4d9e-0f1a-2b3c4d5e6f7a",
                    "labels": [
                        "Task"
                    ],
                    "properties": {
                        "description": "Task to find a dataset",
                        "name": "Dataset Retrieval Task"
                    }
                },
                {
                    "id": "1f6fba0c-9aea-4345-b5a3-457c924f9e0c",
                    "labels": [
                        "sc:Dataset"
                    ]
                },
                {
                    "id": "article_Datenkompression",
                    "labels": [
                        "cr:FileObject"
                    ]
                },
                {
                    "id": "article_Putsch",
                    "labels": [
                        "cr:FileObject"
                    ]
                }
            ],
            "edges": [
                {
                    "from": "7a1b2c3d-4e5f-4a6b-9c8d-7e6f5a4b3c2d",
                    "labels": [
                        "consist_of"
                    ],
                    "to": "9b2c3d4e-5f6a-4b7c-8d9e-0f1a2b3c4d5e"
                },
                {
                    "from": "2d4e5f6a-7b8c-4d9e-0f1a-2b3c4d5e6f7a",
                    "labels": [
                        "is_accomplished"
                    ],
                    "to": "7a1b2c3d-4e5f-4a6b-9c8d-7e6f5a4b3c2d"
                },
                {
                    "from": "3f8a2b1c-4d5e-4a6b-9c7d-8e9f0a1b2c3d",
                    "labels": [
                        "request"
                    ],
                    "to": "2d4e5f6a-7b8c-4d9e-0f1a-2b3c4d5e6f7a"
                },
                {
                    "from": "9b2c3d4e-5f6a-4b7c-8d9e-0f1a2b3c4d5e",
                    "labels": [
                        "output"
                    ],
                    "to": "article_Datenkompression"
                },
                {
                    "from": "1f6fba0c-9aea-4345-b5a3-457c924f9e0c",
                    "labels": [
                        "distribution"
                    ],
                    "to": "article_Datenkompression"
                },
                {
                    "from": "9b2c3d4e-5f6a-4b7c-8d9e-0f1a2b3c4d5e",
                    "labels": [
                        "output"
                    ],
                    "to": "article_Putsch"
                },
                {
                    "from": "1f6fba0c-9aea-4345-b5a3-457c924f9e0c",
                    "labels": [
                        "distribution"
                    ],
                    "to": "article_Putsch"
                }
            ]
        },
        "metadata": {
            "query_time": 149.59,
            "results": [
                {
                    ...
                },
                {
                    ...
                }
            ]
        }
    }
}
```

## 10) In-dataset Discovery text2sql


The `POST /in-dataset-discovery/text2sql` endpoint requires a valid bearer token.

```bash
curl -X POST --location "https://datagems-dev.scayle.es/dmm/api/v1/in-dataset-discovery/text2sql" \
-H "Authorization: Bearer $TOKEN" \
-F "file=@in-dataset/request.json" | python3 -m json.tool
```
Example payload file: [tests/in-dataset/request.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/in-dataset/request.json) (command path when running from `tests`: `in-dataset/request.json`).

This endpoint forwards the JSON file to the `in-dataset-discovery/search` endpoint, runs the SQL query it answers with, and store the AP log.
When the discovery succeeds and its query fails, the API returns a `424` that [still gives the generated SQL](error-codes.md#runs-that-do-not-complete).
When both succeed, it returns:
```json
{
    "code": 200,
    "message": "In-Dataset text2sql and query executed successfully, results stored at /s3/data-model-management/results/cf2b3214-e229-4584-a8a7-9b8b7425c2b4",
    "content": {
        "ap": {
            "nodes": [
                {
                    "id": "08a139fe-dfab-40c7-a5b2-864a7e8107b4",
                    "labels": [
                        "Query_Operator",
                        "SQL_Operator",
                        "Operator"
                    ],
                    "properties": {
                        "description": "",
                        "name": "DuckDB Query Operator",
                        "query": "SELECT\n  AVG(tmean - 273.15) AS mean_daily_temperature_celsius\nFROM {{arg1}} AS meteo_tmean\nWHERE\n  ROUND(CAST(latitude AS DECIMAL), 1) = 47.4\n  AND ROUND(CAST(longitude AS DECIMAL), 1) = 8.4\n  AND EXTRACT(YEAR FROM time) = 2020",
                        "startTime": "2026-06-10T13:42:46.333837Z",
                        "endTime": "2026-06-10T13:43:46.333837Z"
                    }
                },
                {
                    "id": "0a367485-14f2-449f-b76d-e76eecf247c5",
                    "labels": [
                        "Table",
                        "Data",
                        "cr:FileObject"
                    ]
                },
                {
                    "id": "cf2b3214-e229-4584-a8a7-9b8b7425c2b4",
                    "labels": [
                        "sc:Dataset"
                    ],
                    "properties": {
                        "archivedAt": "s3://data-model-management/results/cf2b3214-e229-4584-a8a7-9b8b7425c2b4"
                    }
                }, ...
            ],
            "edges": [
                {
                    "from": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                    "to": "dca293c0-e20c-47de-be58-acad8b8c423c",
                    "labels": [
                        "request"
                    ]
                },
                {
                    "from": "dca293c0-e20c-47de-be58-acad8b8c423c",
                    "to": "4ecb7e5b-eb82-4ae6-8354-5a2943702fcd",
                    "labels": [
                        "is_accomplished_by"
                    ]
                },
                {
                    "from": "4ecb7e5b-eb82-4ae6-8354-5a2943702fcd",
                    "to": "69ce4693-e71e-4616-9320-037c90a88859",
                    "labels": [
                        "consist_of"
                    ]
                },
                ...
            ]
        },
        "metadata": {
            ...
        }
    }
}
```

## 11) In-dataset Discovery explore


The `POST /in-dataset-discovery/explore` endpoint requires a valid bearer token.

```bash
curl -X POST --location "https://datagems-dev.scayle.es/dmm/api/v1/in-dataset-discovery/explore" \
-H "Authorization: Bearer $TOKEN" \
-F "file=@in-dataset/request.json" | python3 -m json.tool
```
Example payload file: [tests/in-dataset/request.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/in-dataset/request.json) (command path when running from `tests`: `in-dataset/request.json`).

This endpoint forwards the JSON file to the `in-dataset-discovery/search` endpoint, runs the SQL query it answers with, and store the AP log.
When the discovery succeeds and its query fails, the API returns a `424` that [still gives the generated SQL](error-codes.md#runs-that-do-not-complete).
When both succeed, it returns:
```json
{
    "code": 200,
    "message": "In-Dataset and query executed successfully, results stored at /s3/data-model-management/results/f1806fe7-7ed3-4a71-898b-6df8bb917d20",
    "content": {
        "ap": {
            "nodes": [
                {
                    "id": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                    "labels": [
                        "User"
                    ]
                },
                {
                    "id": "a0f94d92-5596-43bb-9b2c-1bc425ab9c4c",
                    "labels": [
                        "Task"
                    ],
                    "properties": {
                        "description": "Task to find the the mean daily temperature in Zurich for 2020",
                        "name": "Temperature Task"
                    }
                },
                {
                    "id": "9593a87a-b361-4f56-aed5-df53e0fb5a3f",
                    "labels": [
                        "Analytical_Pattern"
                    ],
                    "properties": {
                        ...
                    }
                },
                {
                    "id": "d62e1c6c-5350-4153-834b-3af34d80f943",
                    "labels": [
                        "Query_Operator",
                        "NLQ_Operator",
                        "Operator"
                    ],
                    "properties": {
                        ...
                    }
                },
                {
                    "id": "da70868b-9464-4415-8a11-e1af8f919179",
                    "labels": [
                        "sc:Dataset"
                    ]
                },
                {
                    "id": "a40057d2-0144-4a96-9b35-df55dd88811d",
                    "labels": [
                        "dg:DatabaseConnection",
                        "RelationalDatabase"
                    ]
                },
                {
                    "id": "f50e8195-cac9-4e07-85cc-a376eae20062",
                    "labels": [
                        "cr:FileObject",
                        "Data"
                    ],
                    "properties": {
                        "contentUrl": "s3://data-model-management/results/f1806fe7-7ed3-4a71-898b-6df8bb917d20/output.csv",
                        ...
                    }
                },
                {
                    "id": "baf1f7c5-7558-4441-bb75-fa2382fb9712",
                    "labels": [
                        "Query_Operator",
                        "SQL_Operator",
                        "Operator"
                    ],
                    "properties": {
                        "description": "",
                        "name": "DuckDB Query Operator",
                        "query": "SELECT\n  AVG(tmean - 273.15) AS mean_daily_temperature_celsius\nFROM {{arg1}} AS meteo_tmean\nWHERE\n  (ROUND(CAST(longitude AS DECIMAL), 1), ROUND(CAST(latitude AS DECIMAL), 1)) IN ((8.5, 47.4))\n  AND EXTRACT(YEAR FROM time) = 2020",
                        "startTime": "2026-07-08T14:21:41.587252Z",
                        "endTime": "2026-07-08T14:22:41.587252Z"
                    }
                },
                {
                    "id": "0a367485-14f2-449f-b76d-e76eecf247c5",
                    "labels": [
                        "Table",
                        "Data",
                        "cr:FileObject"
                    ]
                },
                {
                    "id": "f1806fe7-7ed3-4a71-898b-6df8bb917d20",
                    "labels": [
                        "sc:Dataset"
                    ],
                    "properties": {
                        "archivedAt": "s3://data-model-management/results/f1806fe7-7ed3-4a71-898b-6df8bb917d20"
                    }
                }
            ],
            "edges": [
                {
                    "from": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                    "to": "a0f94d92-5596-43bb-9b2c-1bc425ab9c4c",
                    "labels": [
                        "request"
                    ]
                },
                {
                    "from": "a0f94d92-5596-43bb-9b2c-1bc425ab9c4c",
                    "to": "9593a87a-b361-4f56-aed5-df53e0fb5a3f",
                    "labels": [
                        "is_accomplished_by"
                    ]
                },
                {
                    "from": "9593a87a-b361-4f56-aed5-df53e0fb5a3f",
                    "to": "d62e1c6c-5350-4153-834b-3af34d80f943",
                    "labels": [
                        "consist_of"
                    ]
                },
                {
                    "from": "da70868b-9464-4415-8a11-e1af8f919179",
                    "to": "a40057d2-0144-4a96-9b35-df55dd88811d",
                    "labels": [
                        "distribution"
                    ]
                },
                {
                    "from": "a40057d2-0144-4a96-9b35-df55dd88811d",
                    "to": "d62e1c6c-5350-4153-834b-3af34d80f943",
                    "labels": [
                        "input"
                    ]
                },
                {
                    "from": "baf1f7c5-7558-4441-bb75-fa2382fb9712",
                    "to": "f50e8195-cac9-4e07-85cc-a376eae20062",
                    "labels": [
                        "output"
                    ]
                },
                {
                    "from": "baf1f7c5-7558-4441-bb75-fa2382fb9712",
                    "to": "d62e1c6c-5350-4153-834b-3af34d80f943",
                    "labels": [
                        "follows"
                    ]
                },
                {
                    "from": "9593a87a-b361-4f56-aed5-df53e0fb5a3f",
                    "to": "baf1f7c5-7558-4441-bb75-fa2382fb9712",
                    "labels": [
                        "consist_of"
                    ]
                },
                {
                    "from": "da70868b-9464-4415-8a11-e1af8f919179",
                    "to": "0a367485-14f2-449f-b76d-e76eecf247c5",
                    "labels": [
                        "distribution"
                    ]
                },
                {
                    "from": "0a367485-14f2-449f-b76d-e76eecf247c5",
                    "to": "a40057d2-0144-4a96-9b35-df55dd88811d",
                    "labels": [
                        "contained_in"
                    ]
                },
                {
                    "from": "0a367485-14f2-449f-b76d-e76eecf247c5",
                    "to": "baf1f7c5-7558-4441-bb75-fa2382fb9712",
                    "labels": [
                        "input"
                    ],
                    "properties": {
                        "argname": "arg1"
                    }
                },
                {
                    "from": "f1806fe7-7ed3-4a71-898b-6df8bb917d20",
                    "to": "f50e8195-cac9-4e07-85cc-a376eae20062",
                    "labels": [
                        "distribution"
                    ]
                }
            ]
        },
        "metadata": {
            ...
        }
    }
}
```

## 12) Query Disambiguation


The `POST /query-disambiguation` endpoint requires a valid bearer token.

```bash
curl -X POST --location "https://datagems-dev.scayle.es/dmm/api/v1/query-disambiguation" \
-H "Authorization: Bearer $TOKEN" \
-F "file=@query-disambiguation/query-disambiguation-request.json" | python3 -m json.tool
```
Example payload file: [tests/query-disambiguation/query-disambiguation-request.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/query-disambiguation/query-disambiguation-request.json) (command path when running from `tests`: `query-disambiguation/query-disambiguation-request.json`).

This forwards the JSON file to the `query-disambiguation` endpoint, and store the AP log. The API returns:
```json
{
    "code": 200,
    "message": "Query Disambiguation completed successfully",
    "content": {
        "ap": {
            "nodes": [

                {
                    "id": "99154e4e-acc8-4d07-95a7-f19c6f582f44",
                    "labels": [
                        "Analytical_Pattern"
                    ],
                    "properties": {
                        "description": "Analytical Pattern about disambiguation of a heatwave in Europe recently?",
                        "name": "Disambiguation heatwave europe recently",
                        "startTime": "2026-03-17T10:43:17.829Z",
                        "endTime": "2026-06-10T12:44:32.622973Z"
                    }
                },
                {
                    "id": "69ce4693-e71e-4616-9320-037c90a88859",
                    "labels": [
                        "Query_Disambiguation_Operator",
                        "Operator"
                    ],
                    "properties": {
                        "description": "Disambiguation of the NL query",
                        "name": "Query-Disambiguation",
                        "process": "Query Disambiguation",
                        "query": "Was there a heatwave in Europe recently?",
                        "startTime": "2026-03-17T10:43:17.829Z",
                        "endTime": "2026-06-10T12:44:32.622973Z"
                    }
                },
                {
                    "id": "aaa0e474-dec0-4c72-a8e8-3b96f876609f",
                    "labels": [
                        "ResultType"
                    ],
                    "properties": {
                        "suggested_query": "Was there a heatwave in Switzerland 2026-03-11 to 2026-03-17?"
                    },
                    ...
                }
            ],
            "edges": [
                {
                    "from": "38b5aafb-184d-4b1e-9e9e-5541afca2c96",
                    "to": "c16253f9-9189-4a6c-bd96-d7818548dc4b",
                    "labels": [
                        "request"
                    ]
                },
                {
                    "from": "c16253f9-9189-4a6c-bd96-d7818548dc4b",
                    "to": "99154e4e-acc8-4d07-95a7-f19c6f582f44",
                    "labels": [
                        "is_accomplished_by"
                    ]
                },
                ...
            ]
        },
        "metadata": {
            ...
        }
    }
}

```

## 13) Dataset Recommender

The `POST /dataset-recsys/recommend` endpoint requires a valid bearer token.

```bash
curl -X POST --location "https://datagems-dev.scayle.es/dmm/api/v1/dataset-recsys/recommend" \
-H "Authorization: Bearer $TOKEN" \
-F "file=@dataset-recommendation/dataset-recommender-request.json" | python3 -m json.tool
```
Example payload file: [tests/dataset-recommendation/dataset-recommender-request.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/dataset-recommendation/dataset-recommender-request.json) (command path when running from `tests`: `dataset-recommendation/dataset-recommender-request.json`).

This forwards the JSON file to the `/dataset-recsys/recommend` endpoint, and store the AP log. The API returns:
```json
{
    "code": 200,
    "message": "Dataset Recommendation System completed successfully",
    "content": {
        "ap": {
            "nodes": [
                {
                    "id": "c5a1c4b1-65a0-4a07-9d2f-9f7b6a0c1c1e",
                    "labels": [
                        "User"
                    ],
                    "properties": {}
                },
                {
                    "id": "a2a7d7a7-47e2-4b0e-9e3a-9b2e9c1a5b20",
                    "labels": [
                        "Task"
                    ],
                    "properties": {
                        ...
                    }
                },
                {
                    "id": "0d7c4d9c-2c18-4c6d-9b7b-48b5fdf7c9a7",
                    "labels": [
                        "Analytical_Pattern"
                    ],
                    "properties": {
                        ...
                    }
                },
                {
                    "id": "4b3a8f2e-5d7a-4a0b-9fb1-3c4c0f3a8f10",
                    "labels": [
                        "DatasetRecommender_Operator",
                        "Operator"
                    ],
                    "properties": {
                        "name": "GetRecommendations Operator",
                        "description": "Dataset-to-Dataset recommender operator.",
                        "command": "get_recommendations",
                        "n": 2,
                        ...
                    }
                },
                {
                    "id": "9b25bc46-8bd3-4f7f-94b4-52dbc38c130f",
                    "labels": [
                        "sc:Dataset"
                    ],
                    "properties": {
                        "description": "The seed dataset used as the basis for recommendations."
                    }
                },
                {
                    "id": "8930240b-a0e8-46e7-ace8-aab2b42fcc01",
                    "labels": [
                        "sc:Dataset"
                    ],
                    "properties": {
                        "name": "Recommended Entity 1"
                    }
                },
                {
                    "id": "629bed3a-c1f1-421b-858a-f0f685bb8275",
                    "labels": [
                        "sc:Dataset"
                    ],
                    "properties": {
                        "name": "Recommended Entity 2"
                    }
                }
            ],
            "edges": [
                {
                    "from": "c5a1c4b1-65a0-4a07-9d2f-9f7b6a0c1c1e",
                    "to": "a2a7d7a7-47e2-4b0e-9e3a-9b2e9c1a5b20",
                    "labels": [
                        "request"
                    ]
                },
                {
                    "from": "a2a7d7a7-47e2-4b0e-9e3a-9b2e9c1a5b20",
                    "to": "0d7c4d9c-2c18-4c6d-9b7b-48b5fdf7c9a7",
                    "labels": [
                        "is_accomplished_by"
                    ]
                },
                {
                    "from": "0d7c4d9c-2c18-4c6d-9b7b-48b5fdf7c9a7",
                    "to": "4b3a8f2e-5d7a-4a0b-9fb1-3c4c0f3a8f10",
                    "labels": [
                        "consist_of"
                    ]
                },
                {
                    "from": "9b25bc46-8bd3-4f7f-94b4-52dbc38c130f",
                    "to": "4b3a8f2e-5d7a-4a0b-9fb1-3c4c0f3a8f10",
                    "labels": [
                        "input"
                    ]
                },
                {
                    "from": "4b3a8f2e-5d7a-4a0b-9fb1-3c4c0f3a8f10",
                    "to": "8930240b-a0e8-46e7-ace8-aab2b42fcc01",
                    "labels": [
                        "output"
                    ],
                    "properties": {
                        "rank": 1
                    }
                },
                {
                    "from": "4b3a8f2e-5d7a-4a0b-9fb1-3c4c0f3a8f10",
                    "to": "629bed3a-c1f1-421b-858a-f0f685bb8275",
                    "labels": [
                        "output"
                    ],
                    "properties": {
                        "rank": 2
                    }
                }
            ]
        }
    }
}

```

## 14) Get Query Result

The `polyglot/query/results/{dataset-uuid}` endpoint allows you to get results obtain from a query execution giving the generated dataset uuid.

### GET the result of a query
```bash
curl -X 'GET' \
  'https://datagems-dev.scayle.es/dmm/api/v1/polyglot/query/result/c0ab5594-58ac-41d3-9c90-dd9d34a659ad' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN"
```

Optional query parameter:
- `lines` (int, default `None`): if lines = 10, the first 10 lines of the output csv file will be returned; by default the full file content will be returned
```bash
curl -X 'GET' \
  'https://datagems-dev.scayle.es/dmm/api/v1/polyglot/query/result/c0ab5594-58ac-41d3-9c90-dd9d34a659ad?lines=10' \
  -H 'accept: application/json' \
  -H "Authorization: Bearer $TOKEN"
```

This will return :

```json
"mean_daily_temperature_celsius\n10.613293907290553\n"
```
## 15) Dataset linking

### 15.1) Register a dataset linking element

The `dataset-linking/register` endpoint allows to register dataset linking elements into MoMa.
The relationship's root *BasicDLElement* must directly reference, via *HAS_TARGET* edges, exactly two existing *sc:Dataset* nodes. At most one relationship may exist for a given dataset pair.

Required role: dg_admin / dg_dataset-curator / system.

```bash
curl -X POST --location "https://datagems-dev.scayle.es/dmm/api/v1/dataset-linking/register" \
-H "Authorization: Bearer $TOKEN" \
-F "file=@dataset-linking/dataset-linking.json" | python3 -m json.tool
```

Example payload file: [tests/dataset-linking/dataset-linking.json](https://github.com/datagems-eosc/data-model-management/blob/main/tests/dataset-linking/dataset-linking.json) (command path when running from `tests`: `dataset-linking/dataset-linking.json`).

This register the dataset-linking elements:

### 15.2) Get a dataset linking element

The `dataset-linking/get{id}` endpoint allows to get a dataset linking elements from its id.

```bash
curl -X GET --location "https://datagems-dev.scayle.es/dmm/api/v1/dataset-linking/get/8f8c3a7c-dde6-4906-b253-0f005b261ad8" \
-H "Authorization: Bearer $TOKEN" \
-F "file=@dataset-linking/dataset-linking.json" | python3 -m json.tool
```

The API return:

```bash
{
    "code": 200,
    "message": "Dataset linking elements retrieved successfully",
    "dataset": {
        "nodes": [
            {
                "id": "8f8c3a7c-dde6-4906-b253-0f005b261ad8",
                "labels": [
                    "BasicDLElement"
                ],
                "properties": {
                    "date": "2026-05-16",
                    "usesMetrics": "avg",
                    "similarityScore": 85.07
                }
            },
            {
                "id": "a36dde9d-7f95-40ff-8a9b-f687d0a72318",
                "labels": [
                    "sc:Dataset"
                ],
                "properties": {}
            },
            {
                "id": "f076fae4-1c5d-4585-b278-42683f4eab47",
                "labels": [
                    "PropertyComparison"
                ],
                "properties": {
                    "usesMetrics": "all-mpnet-base-v2",
                    "targetProperty": "descriptions",
                    "similarityScore": 66.6
                }
            },
            {
                "id": "5399d73b-b106-4eef-b5dd-ff5246061770",
                "labels": [
                    "TextEvidence"
                ],
                "properties": {
                    "similarityScore": 100.0
                }
            },
            {
                "id": "9b25bc46-8bd3-4f7f-94b4-52dbc38c130f",
                "labels": [
                    "sc:Dataset"
                ],
                "properties": {}
            },
            [...]

        ],
        "edges": [
            {
                "from": "8f8c3a7c-dde6-4906-b253-0f005b261ad8",
                "to": "a36dde9d-7f95-40ff-8a9b-f687d0a72318",
                "labels": [
                    "HAS_TARGET"
                ],
                "properties": {}
            },
            {
                "from": "8f8c3a7c-dde6-4906-b253-0f005b261ad8",
                "to": "f076fae4-1c5d-4585-b278-42683f4eab47",
                "labels": [
                    "HAS_COMPARISON"
                ],
                "properties": {
                    "weight": 0.3
                }
            },
            {
                "from": "f076fae4-1c5d-4585-b278-42683f4eab47",
                "to": "5399d73b-b106-4eef-b5dd-ff5246061770",
                "labels": [
                    "HAS_EVIDENCE"
                ],
                "properties": {
                    "rank": 1
                }
            },
            [...]
        ]
    }
}
```

### 15.3) Get dataset linking elements from a dataset uuid

The `dataset-linking/list/{dataset_id}` endpoint allows to get all the dataset linking elements from its a dataset uuid.

```bash
curl -X 'GET'   'https://datagems-dev.scayle.es/dmm/api/v1/dataset-linking/list/d5c34990-9acf-4349-91d4-924f58565922' \
-H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

The API return:

```json
{
    "code": 200,
    "message": "Dataset Linking elements of dataset with ID d5c34990-9acf-4349-91d4-924f58565922 retrieved successfully from Neo4j",
    "linked_elements": [
        {
            "nodes": [
                {
                    "id": "a36f97eb-3e79-4aa2-96fb-2a2f589a43d0",
                    "labels": [
                        "BasicDLElement"
                    ],
                    "properties": {
                        "date": "2026-10-03T13:32:05.570015+00:00",
                        "usesMetrics": "avg",
                        "similarityScore": 85.08
                    }
                },
                {
                    "id": "86534ab1-1cb7-4d78-b290-9749d6373d4c",
                    "labels": [
                        "PropertyComparison"
                    ],
                    "properties": {
                        "usesMetrics": "all-mpnet-base-v2",
                        "targetProperty": "headlines",
                        "similarityScore": 55.17
                    }
                },
                {
                    "id": "d5c34990-9acf-4349-91d4-924f58565922",
                    "labels": [
                        "sc:Dataset"
                    ],
                    "properties": {}
                },
                ...
            ],
            "edges": [
                {
                    "from": "a36f97eb-3e79-4aa2-96fb-2a2f589a43d0",
                    "to": "86534ab1-1cb7-4d78-b290-9749d6373d4c",
                    "labels": [
                        "HAS_COMPARISON"
                    ],
                    "properties": {
                        "weight": 0.1
                    }
                },
                ...
            ]
        }
    ],
    "offset": null,
    "count": null,
    "total": null
}
```

## Auth Test (Bearer token required)

The `POST /authtest` endpoint requires a valid bearer token: signed by the
DataGEMS login server, from its realm, and not expired. The other endpoints
also require `data-model-management-api` in the token's audience (`aud`).
The authorized party (`azp`) is not checked.

### 0) Get an access token (Keycloak dev realm)
```bash
TOKEN=$(curl --silent --location 'https://datagems-dev.scayle.es/oauth/realms/dev/protocol/openid-connect/token' \
--header 'Content-Type: application/x-www-form-urlencoded' \
--data-urlencode 'grant_type=password' \
--data-urlencode 'client_id=swagger-client' \
--data-urlencode 'username=<CLIENT_ID>' \
--data-urlencode 'password=<CLIENT_SECRET>' \
--data-urlencode 'scope=<SCOPE>' \
| jq -r '.access_token')
```

### 0.1) Call auth test endpoint
```bash
curl --location 'https://datagems-dev.scayle.es/dmm/api/v1/authtest' \
    --header "Authorization: Bearer $TOKEN" \
    --header 'Content-Type: application/json' \
    --data '{"query":"healthcheck","k":1}' | python -m json.tool
```
