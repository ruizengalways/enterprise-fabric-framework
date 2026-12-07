# Manual source connection checks

Every check instantiates a reader and calls its `health()` against the configured source.
[`run.py`](run.py) runs the checks implemented in [`probe.py`](probe.py). The
[framework test suite](../../../docs/architecture/TESTING.md) covers ingestion behavior.

## Run from the repository root

```sh
make -C scripts/dev/source_connections sources                    # List available sources
make -C scripts/dev/source_connections postgres                   # Check PostgreSQL via JdbcReader
make -C scripts/dev/source_connections delta-sharing              # Check the Delta Sharing provider
make -C scripts/dev/source_connections smoke SOURCE=usgs          # Check USGS via UsgsApiReader
make -C scripts/dev/source_connections smoke SOURCE=api           # Check the public APIs
make -C scripts/dev/source_connections smoke SOURCE=citi-bike     # Check one source
make -C scripts/dev/source_connections smoke SOURCE=api-url       # Check your own API
make -C scripts/dev/source_connections smoke SOURCE=all          # Check public sources and PostgreSQL
```

`smoke` defaults to `SOURCE=public`, which includes the public APIs and Delta Sharing. The source
list runs on the host with Python's standard library. Connection checks use a temporary Docker
Compose runner and save `report.json` and `report.md` under `runs/`. Each report returns `PASS` (exit
0) or `BLOCKED` (exit 3). A group with mixed results exits with `PARTIAL` (exit 2). Only the
PostgreSQL check starts Spark, which resolves the PostgreSQL JDBC driver from Maven Central.

## Targets

| Source | Configuration |
| --- | --- |
| `local-postgres` (`postgres`) | Uses the bundled PostgreSQL by default. To check your own server, set `SOURCE_TEST_POSTGRES_JDBC_URL`, `SOURCE_TEST_POSTGRES_USER` and `SOURCE_TEST_POSTGRES_PASSWORD`. A PostgreSQL port published on the host can be reached as `jdbc:postgresql://host.docker.internal:5432/<database>` from the runner. |
| `delta-sharing` | Place a test bearer-token profile under this directory and set `SOURCE_TEST_DELTA_PROFILE=/suite/dev.share` (adjust the filename as needed). The default legacy public profile targets the [retired upstream server](https://github.com/delta-io/delta-sharing/commit/1630b4592ceddbaf3a412ee02b2f18c3cb641cd3). |
| `usgs` | `UsgsApiReader.health()` checks the public USGS version endpoint without a Spark session. |
| `api-url` | Set `SOURCE_TEST_API_URL` to the provider's HTTP(S) health URL reachable from the runner. |

The [reader health contract](../../../docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#capture-policies-and-readers)
describes the reader checks. The catalog shows the health endpoints. SSE and WebSocket checks
close the connection after the handshake. For host Python, install `.[event-readers]` to use
`WikimediaSseReader` or `CoinbaseWebSocketReader`.

```sh
make -C scripts/dev/source_connections stop
make -C scripts/dev/source_connections reset-postgres
```

`stop` keeps the bundled database volume and saved reports. `reset-postgres` removes the bundled
volume. The next PostgreSQL run creates it again.
