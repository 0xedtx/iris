# Íris Gold API

The read-only API serves aggregated active-establishment Gold rows from PostgreSQL. It does not read Bronze/Silver, calculate business measures, or expose CNPJ14 or establishment-level records. The OpenAPI contract is in [`openapi.yaml`](openapi.yaml).

The interactive Swagger UI is available at `/docs`; the API serves its OpenAPI document at `/openapi.yaml`.

## Run locally with Docker Compose

1. Copy `.env.example` to `.env` and set separate values for `POSTGRES_PASSWORD` and `API_DB_PASSWORD`. Set `API_DATABASE_URL` to the `iris_reader` connection using the same API password. URL-encode reserved characters in the connection URL.
2. Start the API and development PostgreSQL service:

   ```sh
   docker compose --profile dashboard up --build api
   ```

   The API is available at `http://localhost:3000`. The database initialization script provisions `iris_reader` with read-only access and runs on a fresh PostgreSQL volume. On an existing volume, provision that role and its grants before starting the API.

3. Check the contract and service:

   ```sh
   curl -i http://localhost:3000/healthz
   curl -i http://localhost:3000/api/v1/publications/active
   ```

The PostgreSQL service remains under the `gold` profile for pipeline jobs. The API uses its own `API_DATABASE_URL`; batch pipeline credentials are not passed to the API container.

## Endpoints

- `GET /api/v1/publications/active` — most recently activated CNPJ Gold snapshot.
- `GET /api/v1/filters?publication=YYYY-MM` — filter values present in a selected publication.
- `GET /api/v1/establishments/distribution?group_by=uf` — grouped totals with filters and pagination.
- `GET /api/v1/establishments/table` — paginated Gold rows, with allowlisted sorting.
- `GET /api/v1/metadata?publication=YYYY-MM` — measure definition, source, run, schema, and coverage.

All data endpoints accept `publication`; when omitted they select the most recently activated publication. Filter parameters are `uf`, `municipio`, `cnae_section`, `cnae_division`, `cnae`, and `natureza_juridica`. The filters endpoint accepts parent filters and returns option values available within that selected recorte. Filter codes are checked against the selected Gold run. Pagination defaults to 100 rows and is capped at 500. `group_by` and sorting fields are allowlisted; query values are bound as PostgreSQL parameters. Database concurrency is capped at eight requests, with a five-second connection/query timeout.

If no publication is available, data endpoints return structured `404`. Invalid parameters return structured `400`. Database or query-timeout failures return structured `503`; these states are distinct from a valid empty result.

## Current Gold coverage

The current Gold publisher preserves Receita Federal municipality and CNAE codes, but does not populate IBGE municipality codes, CNAE section/division, or descriptions. The API returns those mappings as null or empty options and reports coverage as unavailable; it does not infer names or classifications. The municipality filter uses the stored Receita code. The exposed measure is the Gold count of establishments with active registration status for the published snapshot.

There is no web interface in this milestone. A frontend can consume this same-origin API in a later change.
