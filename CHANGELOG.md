# Changelog

Notable changes to the service, for its API clients and its deployments. The
format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
versions follow [semantic versioning](https://semver.org/). How to add an
entry: "Changelog" in `CONTRIBUTING.md`.

## [Unreleased]

### Added

- `GET /dataset/search` filters on the dataset's size with `minSizeBytes` and `maxSizeBytes`, in bytes, both inclusive and passed on to MoMa.
  Datasets without a size never match either bound.
  A minimum above the maximum answers `400`, a negative bound `422`.
  `properties` also accepts `size`, the total size of the dataset's files in bytes, and `encodingFormat`, the list of their distinct MIME types.
  No environment variable changes (#123).

### Changed

- In-dataset discovery answers `424` with the code `AP_EXECUTION_FAILED` when it writes a query that then fails, where it answered `200` with `code: 207` and the reason in `content.query_error`.
  The reason is in `causes`, and the generated SQL in the response of the first step, in `context.execution.nodes`.
  A discovery that answers without a query gives `502`.
  "Status & Error Codes" in the documentation shows the body.
  No environment variable changes (#126).
- The errors of a query, a discovery, a query disambiguation or a recommendation give the outcome of every step of the AP in `context.execution`: `succeeded`, `failed` or `skipped`, with the response or the error of each.
  No environment variable changes (#126).
- The AP log records the runs that fail too, where it held only those that succeeded.
  The AP's Task has a `status`, `succeeded` or `failed`, and so has each operator, with the `error` on the one that failed.
  `GET /aplog/search` returns failed runs with the others: a client that wants only those that succeeded reads the Task's `status`, which an AP stored earlier does not have.
  No environment variable changes (#126).
- Every error answers in the DataGEMS common error format, with `source`, `code`, `visibility`, `message` and `correlationId`, and `context` and `causes` when there are any.
  `code` is a stable name such as `DATASET_NOT_FOUND`, where it repeated the HTTP status as a number: a client that reads it as a number reads the status of the response instead.
  `error` and `details` stay, with the same content as `message` and `context`.
  "Status & Error Codes" in the documentation lists every code, and the OpenAPI document describes the body.
  No environment variable changes (#126).
- Errors that the framework made in a body of its own have the common format too.
  A `422` keeps `detail` beside it, and lists the same fields in `context.errors`; the `404` for an unknown path, the `405` and the `401` for a missing token no longer have `detail`.
  The `503` of `GET /api/v1/health/ready` keeps `status`, `version` and `checks`.
  No environment variable changes (#126).
- An error of MoMa on a `/dataset/*` endpoint is passed on in `causes`, so a client sees why MoMa refused an update.
  `details` no longer has `request_error_type`.
  `GET /dataset/search` answers `502` when MoMa answers `404`, where it answered `404`.
  No environment variable changes (#126).
- `POST /polyglot/query` no longer passes on the status MoMa answers with when it looks up a file or connection: a refusal gives `424` and a failure `502`, as on the discovery endpoints.
  An unknown file or connection still gives `404`.
  No environment variable changes (#126).
- `GET /aplog/search` lists the operators it accepts in `context.allowed_values` when it refuses one, where they were in `allowed_values`.
  No environment variable changes (#126).
- `POST /aplog/store` and `DELETE /aplog/delete/{ap_id}` need one of the realm roles `dg_dataset-uploader`, `dg_system` and `dg_admin` in the token's `realm_access.roles`, and answer `403` without.
  Until now any token with this service in its audience was enough.
  The AP logs the service stores itself, after a query or a discovery call, need no role.
  No environment variable changes (#126).
- `GET /dataset/search` refuses with `422` a `status` other than `ready`, `loaded` or `staged`, and a `direction` other than `1` or `-1`.
  Until now it passed any `status` on to MoMa and took `direction=0` as ascending.
  A client sending `direction=0` sends `1` instead, and one sending another `status` leaves it out.
  The OpenAPI document lists the accepted values.
  No environment variable changes (#123).
- `GET /dataset/search` serves `offset` and `count` exactly or refuses them.
  An `offset` that is not a multiple of `count` (of 25 when `count` is not given) answers `400`, where the reply silently started at the page boundary before it.
  A `count` above 100 answers `422`, where it was cut to 100.
  A client that keeps `count` fixed and steps `offset` by `count` sees no change; one that does not changes to that.
  No environment variable changes (#123).
- `GET /dataset/get/{dataset_id}?format=croissant` uses the dataset profiler's JSON-LD context, and gives the dataset's `size` as a `QuantitativeValue` in bytes (`unitCode` `AD`), as the profiler does; it is left out when unknown.
  The `dg` prefix now expands to `https://datagems.eu/ns/`, where it was `http://datagems.eu/TBD/`, and relative IDs resolve against `https://datagems.eu/id/`, where it was `http://datagems.eu/example/`.
  `examples` is no longer typed `@json`, and 30 profiler terms are added, among them `encodingFormat` and `unitCode`.
  A client reading the dataset's `size` takes `size.value`, and one matching `dg:` terms by their full IRI uses the new namespace.
  No environment variable changes (#123).

### Fixed

- While a query from `POST /polyglot/query` or in-dataset discovery runs,
  the service answers other requests, the health routes included: the
  query runs in a worker thread, where it held up the whole process.
  Queries still run one at a time. Deployments can now give the pod a
  liveness probe on `GET /api/v1/health` without a long query getting it
  restarted. No environment variable changes (#121).
- `POST /polyglot/query` on a CSV file that does not exist answers `400`
  with the argument, the FileObject's ID and its name, such as `The file of
  argument arg1, FileObject <id> (data.csv), does not exist.`, where it
  answered `500`. In-dataset discovery reports the same reason in
  `causes`. The file's path is only logged (#121).
- `PUT /dataset/update` drops every node property sent as `null` before writing the update, where it answered `502` because the metadata store refuses `null`.
  A property sent as `null` keeps its stored value: there is no way to remove a property yet.
  An empty string (`""`) blanks a text property such as `citeAs`; a list or `status` cannot be blanked, nor most likely `datePublished`.
  Each drop is logged as a warning, `Dropped null properties from a dataset update`, with the node and the property keys.
  This is temporary, until how a client removes a property is agreed.
  The `404` for an unknown dataset no longer names the graph database.
  No environment variable changes (#123).
- `GET /dataset/get/{dataset_id}?format=croissant` answers `502` when the dataset's metadata in MoMa has no Dataset node, where it answered `500`.
  The `404` for an unknown dataset reads `Dataset with ID {id} not found`, and the success message `Dataset with ID {id} retrieved successfully`: neither names the graph database any more.
  No environment variable changes (#123).
- Storing an AP log, or a user's link to a dataset, writes all of it or nothing: the writes go to Grafeo in one transaction, where each was sent on its own and a failure left the earlier ones behind.
  Grafeo must serve its `/tx` API, as 0.5.44 and 0.6.3 do; without it, the AP log routes fail instead of writing without a transaction.
  No environment variable changes (#126).
- `DELETE /aplog/delete/{ap_id}` deletes the AP, its tasks, its operators and their `ResultType` outputs, where it answered `500` and deleted nothing.
  What another AP uses is kept, and so are users, datasets, files and database connections.
  An unknown AP answers `404`.
  No environment variable changes (#126).
- `GET /aplog/search` with `datasetId` or `fileObjectId` finds the APs that read or write that dataset or file, where it answered `404` for every ID.
  Those searches, and the one by `operator`, and `GET /aplog/get/{ap_id}` return each operator's inputs, with their datasets and database connections, which were left out.
  No environment variable changes (#126).
- Error messages no longer name the databases behind the service, its folders, its database queries or the text of an exception; the logs keep them.
  One still names DuckDB: the refusal of a SQL operator whose `name` does not start with it, since the caller writes that name.
  No environment variable changes (#126).
- `POST /aplog/store` answers `500` when the AP log cannot be reached or written, where it answered `400` with the failed database query.
  No environment variable changes (#126).
- An uploaded AP that does not match the schema answers `400` with the wrong fields in `context.errors` on `/cross-dataset-discovery/search`, `/query-disambiguation` and `/dataset-linking/register`, where it answered `500`.
  `PUT /dataset/load` without `archivedAt` answers `400`, where it answered `500`, and so does in-dataset discovery for an AP without an `NLQ_Operator` or `Analytical_Pattern` node.
  No environment variable changes (#126).

## [0.5.0] - 2026-12-16

### Added

- `GET /api/v1/health` answers `{"status": "ok", "version": "<version>"}`
  without a token, for a liveness probe and for reading the running version.
  `GET /api/v1/health/ready` answers 200 when Grafeo answers a query within
  4 seconds and 503 otherwise, with which check failed, for a readiness
  probe. Deployments can replace the TCP probe with these two; the readiness
  probe needs a `timeoutSeconds` of 5 or more. A successful health check
  leaves no `request finished` log entry, so the probes do not fill the
  logs; a failed one is logged. No environment variable changes (#112).
- `orderBy` in `GET /dataset/search` also sorts by `headline`, `size`,
  `uploadedBy` and `status` (#119).

### Changed

- Cross-dataset discovery, in-dataset discovery, query disambiguation,
  dataset recommendations and dataset linking no longer pass on the status of
  the service they call when it fails. They answer `424 Failed Dependency`
  when it refused the request (its `400`, `403`, `409` or `422`, or MoMa's own
  `404` for a dataset-linking item), `502` when it failed or answered in a way
  the API cannot use (its `401`, a `5xx`, a final `3xx`, any other `404`),
  `503` when it could not be reached and `504` when it did not answer in time,
  where an unreachable or slow service gave `500`. Clients that acted on a
  `400`, `401`, `403` or `404` from these routes read the called service's
  status in `details.statusCode`, and treat a `424` as a request to change,
  not to retry. No environment variable changes (#114).
- The error bodies of these routes add the fields of the DataGEMS common error
  format: `source`, `visibility`, `message`, and `causes`, the errors the
  called service returned, closest first. Their `error` text changes to
  say what went wrong, such as `MoMa refused the request.` The `503` body of
  `GET /api/v1/dataset-linking/list/{dataset_id}` no longer has
  `details.request_error_type`. "Status & Error Codes" in the documentation
  describes both (#114).
- `POST /polyglot/query` now returns `400` with a safe reason when it rejects
  query input, including mixed-query refusals that previously returned `422`,
  invalid SQL syntax, unsupported SQL operators or operand types, invalid
  database names, and value conversion failures during CSV queries.
  Update clients that check for `422` on these refusals to check for `400`.
  When discovery succeeds and its SQL query fails, in-dataset discovery
  reports the same safe reason in `content.query_error`. Infrastructure
  failures still use a generic error message (#115).

### Removed

- `orderBy=license` in `GET /dataset/search`, which was never a valid sort
  field: a request that sends it now gets a 422. Sort by one of `id`,
  `name`, `headline`, `size`, `version`, `datePublished`, `uploadedBy` or
  `status` instead (#119).

### Fixed

- `GET /api/v1/aplog/search` writes its `userId`, `datasetId` and
  `fileObjectId` values into the query with Cypher's string escaping
  instead of Python's (#113).
- In-dataset discovery no longer stores the AP in Grafeo or runs the query
  when the service it calls gives a final `3xx`; it stores and runs them only
  after a `2xx` (#114).
- Mixed-source queries in `POST /polyglot/query` now support subqueries,
  `UNION`, and `WITH` within a single read-only SQL statement. The filters
  of each scope apply only within it (#115).
- A mixed-source query that reads the same source twice in one `SELECT`,
  such as a self-join, no longer loses rows: a filter on one side was also
  applied to the other (#115).
- A mixed-source query with a `LEFT`, `RIGHT`, `FULL`, `ANTI` or `ASOF`
  join no longer loses rows or returns extra ones: a filter in its `ON` or
  `WHERE` clause was applied to a source before the join (#115).
- A mixed-source query whose filter compares with a string that contains
  its table's alias in quotes, such as `p.s = 'a"p".b'`, no longer loses
  rows or returns others: the alias was also removed from inside the
  string before the filter went into the source (#115).
- A mixed-source query over a PostgreSQL table whose AP gives the table no
  database connection node no longer answers `500`: the table is read from
  the database named by the first part of its `contentUrl`, the one the
  query already connected to (#115).
- A mixed-source query, from `POST /polyglot/query` or from in-dataset
  discovery, no longer fails when a column is not prefixed with its table or
  alias, or when it selects `*`: it runs without pushing its filters into the
  sources (#116, #115).
- A mixed-source query whose filter uses DuckDB syntax, such as
  `list_contains` or `//`, no longer fails: a filter pushed into a source is
  translated into that source's SQL, DuckDB's for a CSV file and
  PostgreSQL's for a table (#115).
- A mixed-source query whose filter on a PostgreSQL table compares text,
  such as `name < 'Banana'`, no longer loses rows: DuckDB applied the
  filter again after PostgreSQL, comparing bytes instead of by the
  database's collation. PostgreSQL alone now applies a filter pushed to it
  (#115).
- In-dataset discovery stores in the AP log the AP of the query it ran, as
  `POST /polyglot/query` does, instead of the request it forwarded. When
  the query fails, it stores no AP, as `POST /polyglot/query` does (#115).

## [0.4.8] - 2026-12-03

### Fixed

- `python -m dmm_api.tools.grafeo_upgrade_check`: the steps that write
  (`writes`, `transactions`, `concurrency`, `benchmark`) now run whenever both
  instances hold the same nodes and relationships, even if another `data/*`
  check fails. `data/two-hop-paths` and the benchmark's `two-hop` query count
  only paths that use two different relationships, so a version that lets
  one relationship fill both hops no longer fails the check, and the
  benchmark times the same paths on both versions (#103).
- `POST /polyglot/query` over CSV files no longer refuses a query because a
  name or a string in it contains `select`, such as a column `selected`. A
  query with a second `SELECT` (a subquery, a `UNION` or a `WITH`) is still
  refused with 422, as before (#106).
- `GET /aplog/search` with `startDate` or `endDate` finds the APs whose Task
  started in the range, both ends included, instead of none. The dates must
  be `YYYY-MM-DD`, otherwise the search answers 400. A Task whose
  `startTime` does not begin with a date is never found by these filters
  (#105).
- `POST /cross-dataset-discovery/search`, `/query-disambiguation`,
  `/dataset-recsys/recommend` and `/in-dataset-discovery/text2sql` and
  `/explore` store an AP in the AP log only once the called service has
  answered with success, so a failed call no longer logs an analysis that
  never ran. A successful reply whose AP is not valid is returned as
  received, instead of being replaced by its raw text (#108).

## [0.4.7] - 2026-11-27

### Fixed

- `python -m dmm_api.tools.grafeo_upgrade_check`: `reads/datasets-by-user`
  and `writes/datasets-by-user` no longer fail when the two Grafeo versions
  return a user's datasets in different orders. A duplicated id still shows
  (#94).

## [0.4.6] - 2026-11-27

### Added

- `GET /dataset/search` can filter datasets by `uploadedBy`. (#98)

## [0.4.5] - 2026-11-24

### Added

- `python -m dmm_api.tools.grafeo_upgrade_check`: checks that a candidate
  Grafeo version can replace the one a deployment runs, on two test instances
  restored from one backup (#87).

### Changed

- A refused mixed query in `POST /polyglot/query` (a CSV source outside
  `s3://dataset/`, or more than one query) answers 422 with the reason,
  instead of 500 (#92).
- The image is built on `python:3.12.16-slim-trixie` instead of
  `python:3.12-slim`, which had moved to Debian 13 without notice (#87).

### Fixed

- `user_id` in `GET /dataset/search` filters by the datasets the user owns.
  It answered 400 for any id longer than one character, and matched no
  dataset the user owned (#91).
- `POST /polyglot/query` reads a CSV file whose `contentUrl` is its mounted
  path, `/s3/dataset/<id>/<file>`, as profiles store it. Refused since 0.3.0
  (#92).

## [0.4.4] - 2026-11-17

Versions 0.4.2 and 0.4.3 were tagged but never published: `v0.4.2` is on a
commit whose version still said 0.4.1, so the image build refused it, and
`0.4.3` has no `v`, so no build ran. Their change is the one below, first
published in 0.4.4.

### Changed

- The service requires `GRAFEO_AUTH_TOKEN`, and sends it to Grafeo as a
  bearer token on every request. It does not start without it.

## [0.4.1] - 2026-11-13

### Added

- `PUT /dataset/load` also moves a dataset from the onboarding's staging
  folder, `s3://dataset_staging/`, set by the new `DATASET_STAGING_DIR`
  (default `/s3/dataset_staging`) (#77).

### Security

- Load errors no longer name server paths (#77).

## [0.4.0] - 2026-11-12

### Changed

- `POST /convert` answers 410 Gone (#72).
- A query's SQL errors reach the caller; the PostgreSQL password never does
  (#72).
- The image leaves out the `dev` dependency group (#72).

### Fixed

- Direct graph queries (`/grafeo/*`) use `GRAFEO_URL` (#72).

### Security

- `PUT /dataset/load` refuses a dataset ID that names a path, and moves only
  a folder from the scratchpad (#74).
- Error bodies no longer carry the text of the called services' errors, 400s
  included (#72).

## [0.3.1] - 2026-11-11

### Added

- Log entries follow the DataGEMS logging service's json-cf-2 format (#70).
- The correlation ID is passed on to the services this one calls, in
  `x-tracking-correlation` (#70).

### Removed

- The unused token exchange, and its settings `CDD_EXCHANGE_SCOPE` and
  `OIDC_CLIENT_SECRET` (#71).

### Security

- `GET /polyglot/query/result/{id}` checks the token, and error bodies no
  longer carry exception text (#71).

## [0.3.0] - 2026-11-07

### Changed

- `POST /data-workflow` requires a login, and answers 400 for a `dataset_id`
  that is not a UUID or a `file_name` with a folder (#67).
- A mixed query in `POST /polyglot/query` is refused when a CSV source is
  outside `s3://dataset/` or its SQL is more than one query (#67).
- `POST /convert` requires a login, and converts uploads in memory (#67).

### Security

- Mixed queries read files only under `/s3/dataset/`, and argument names from
  the request no longer reach DuckDB's SQL (#67).

## Before 0.3.0

Versions up to 0.2.1 have no entries here; their tags and the commit history
record them.

[Unreleased]: https://github.com/datagems-eosc/data-model-management/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/datagems-eosc/data-model-management/compare/v0.4.8...v0.5.0
[0.4.8]: https://github.com/datagems-eosc/data-model-management/compare/v0.4.7...v0.4.8
[0.4.7]: https://github.com/datagems-eosc/data-model-management/compare/v0.4.6...v0.4.7
[0.4.6]: https://github.com/datagems-eosc/data-model-management/compare/v0.4.5...v0.4.6
[0.4.5]: https://github.com/datagems-eosc/data-model-management/compare/v0.4.4...v0.4.5
[0.4.4]: https://github.com/datagems-eosc/data-model-management/compare/v0.4.1...v0.4.4
[0.4.1]: https://github.com/datagems-eosc/data-model-management/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/datagems-eosc/data-model-management/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/datagems-eosc/data-model-management/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/datagems-eosc/data-model-management/compare/v0.2.1...v0.3.0
