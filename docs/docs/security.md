# Security

## Authentication

Every endpoint requires a bearer token issued by the [DataGEMS AAI service](https://github.com/datagems-eosc/dg-aai), except `GET /api/v1`, `GET /api/v1/health`, `GET /api/v1/health/ready`, `GET /api/v1/dataset`, `GET /api/v1/grafeo/test` and the deprecated `POST /api/v1/convert`, which return no data:

```
Authorization: Bearer <token>
```

The service accepts a token when:

- its signature verifies with the public keys the AAI service publishes, which the service caches for a few minutes;
- its issuer (`iss`) is the configured AAI realm;
- it has not expired (`exp`);
- its audience (`aud`) contains `data-model-management-api`. `POST /api/v1/authtest` does not check the audience.

It does not check the authorized party (`azp`), as the DataGEMS platform intends: any client that the AAI service allows a token with this audience may call the API.

A missing or invalid token gets `401`, a token without the audience `403`. When the public keys cannot be fetched, the answer is `503`.

## Authorization

`POST /api/v1/aplog/store` and `DELETE /api/v1/aplog/delete/{ap_id}` need one of the realm roles `dg_dataset-uploader`, `dg_system` and `dg_admin`, read from the token's `realm_access.roles`.
A token with none of them gets `403`.

A caller with an accepted token can use every other endpoint: the service checks no other role, and no dataset grants.

## Calls to other services

When the service calls MoMa or another DataGEMS service while serving a request, it passes on the caller's token unchanged, with the request's correlation ID, so that service answers according to what the caller may see and do.

A call made outside a request would need a service token, obtained with the service's own client ID and secret. The service makes no such call.

## Secrets

The only secret the service reads is the PostgreSQL reader account, from environment variables that the deployment fills from a secret store. [Configuration](configuration.md) lists them.
