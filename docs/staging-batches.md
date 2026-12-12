# Generic staging benchmark

Compared with b956dca1bb962c2dbdca709c9e8b7020d2eb5296 on disposable PostgreSQL 18.6 over Windows loopback, fsync off. One paired run, original first. Timings cover persistRecordStaging through commit, excluding CSV parsing, fixture construction and verification.

| 25,000 prepared rows | Before | After |
| --- | ---: | ---: |
| Wall time, ms | 5,163 | 1,657 |
| Driver calls | 30,005 | 105 |
| Node process peak RSS, KiB | 271,388 | 246,916 |

Each synthetic record has 16 raw fields and a normalized object. Every tenth row produces an error and warning. All 25,000 rows and 5,000 issues committed with the expected FAILED batch status. SHA-256 matched over rows ordered by row number and issues ordered by issue ID, excluding generated IDs and timestamps. A duplicate in the second chunk rolled back the entire attempt and allowed retry.

The process peak includes fixture preparation and rollback. Memory still scales with the prepared input. Each statement carries at most 500 rows or 500 diagnostics. These results cover the standalone package only.

After building, set PGHOST, PGPORT, PGUSER, PGPASSWORD and PGDATABASE for disposable PostgreSQL and run

```sh
STAGING_BENCH=1 node --test --test-name-pattern="wide staging" tests/postgres/live-postgres.test.mjs
```

For comparison with the original writer use the same fixture without the driver-call ceiling. The default test uses 501 rows.
