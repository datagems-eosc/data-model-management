# Maintenance

## Health

Two routes answer without a token:

- `GET /api/v1/health`, liveness: `200` with `{"status": "ok", "version": "<version>"}` while the service serves requests. It calls nothing else.
- `GET /api/v1/health/ready`, readiness: `200` when Grafeo answers a query within 2 seconds, `503` otherwise, with `checks.grafeo` set to `unreachable` (no answer) or `error` (an error status, such as a refused Grafeo token):

  ```json
  {"status": "unavailable", "version": "<version>", "checks": {"grafeo": "unreachable"}}
  ```

  MoMa and the other services are not checked: when one of them is down, the service still serves the endpoints that do not use it.

[Deployment](deployment.md#health-checks) says how the probes use them.

## Versions

The service follows semantic versioning, `MAJOR.MINOR.PATCH`. Each release is a tag `vX.Y.Z` and the image of the same tag. The running version is in the answers of `GET /api/v1/health` and `GET /api/v1`, in the [OpenAPI Reference](openapi.md) and in every log entry.

## Backups

What the service writes is kept in MoMa, in Grafeo and on S3 storage, as [Data Stores](datastore.md) describes. Back up those.

## Troubleshooting

Ask the caller for the correlation ID of the failed request, from the response's `x-tracking-correlation` header or the error body's `correlationId`, and find the request in the logs as [Logging](logging.md) describes.
