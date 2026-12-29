# hypercube-ratelimiter-sql

Implements Hypercube's `ratelimiter.Limiter` for sql with all five algorithms:
fixed window, exact sliding window, approximate sliding-window counter, token
bucket, and GCRA.

Construction: `New(db, dialect, policy, namespace); then Migrate(ctx)`. Constructors return a limiter and error.
Use `Allow(ctx, key, cost)` for immediate weighted admission. A rejection is not
an error. Always supply operation deadlines for shared services. The caller owns
clients and databases. No background workers are started.

See [the contract and usage guide](../go-hypercube/ratelimiter/README.md) for
configuration, retry semantics, middleware, precision, and cleanup details.

Run `go test -race ./...` and `go vet ./...`. SQLite tests run by default. Set `POSTGRES_DSN` or `MYSQL_DSN` for live integration tests.

The local core module replacement is for development; pin a released core version
before publishing this module.

See [backend test commands](../go-hypercube/ratelimiter/README.md#running-the-backend-test-matrix) for the environment-variable setup. Use `-count=1` to force live checks. Unset variables skip the corresponding service; configured unreachable services fail.

## Testing with CI services

Keep this repository beside a `go-hypercube` checkout of `main`, as required by the local `go.mod` replacement. CI checks out both siblings for tests and lint.

Run ordinary tests without service variables:

```sh
go test -race -count=1 -timeout=5m -v ./...
make lint
```

The following variables configure tests only. An unset variable skips its live suite; a configured but unreachable service fails readiness. CI runs the live suites alongside the existing unit tests.

```sh
docker run --rm -d --name hc-test-postgres -p 15432:5432 -e POSTGRES_DB=hypercube_test -e POSTGRES_USER=hypercube -e POSTGRES_PASSWORD=localtest postgres:18
docker run --rm -d --name hc-test-mysql -p 13306:3306 -e MYSQL_DATABASE=hypercube_test -e MYSQL_USER=hypercube -e MYSQL_PASSWORD=localtest -e MYSQL_RANDOM_ROOT_PASSWORD=yes mysql:8.4

# Wait until pg_isready and mysqladmin ping succeed, then:
export POSTGRES_DSN='postgres://hypercube:localtest@127.0.0.1:15432/hypercube_test?sslmode=disable'
export MYSQL_DSN='hypercube:localtest@tcp(127.0.0.1:13306)/hypercube_test?parseTime=true&loc=UTC'
go test -race -count=1 -timeout=5m -v ./...
```

Live suites use unique namespaces or resource names and bounded contexts. Cleanup removes only test-owned resources; shared adapter schema tables remain. To check repeatability, run the same command with `-count=2`. Container checks require Docker-capable execution or GitHub Actions.

Local CI compatibility: run `make ci-check` before pushing changes. See
[local CI checks](docs/local-ci.md) for prerequisites, full tests, and logs.

## SQL row identities during development

Framework and bundled example tables use a database-generated signed 64-bit `id`
primary key. PostgreSQL uses `BIGINT GENERATED ALWAYS AS IDENTITY`, MySQL uses
`BIGINT AUTO_INCREMENT`, and SQLite uses `INTEGER PRIMARY KEY AUTOINCREMENT`.
Public UUIDs and opaque record identifiers remain unique secondary identifiers
(`public_id`); derived hashes use named lookup columns. Internal relationships
use numeric foreign keys. Standalone authorization subjects and notification
recipients remain external strings. Public Go fields, routes, and JSON IDs keep
their existing meaning. Notification pagination still orders by public delivery ID.

These initial schemas replace the development schemas; no backfill is provided.
Before using them with an existing development database, deliberately reset or
recreate that disposable database and reapply migrations and seeders. Back up any
needed data first. Startup does not automatically erase or convert existing data.
Generated IDs increase for successful sequential inserts, but need not be gapless
or reflect transaction commit order. Upserts retain the existing numeric identity.
