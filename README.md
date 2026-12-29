# blood-iceberg

A standalone [Apache Iceberg](https://iceberg.apache.org/) REST Catalog client and schema-driven Avro OCF reader written in [Blood](https://blood-lang.org/), with zero Python, zero JVM, and zero DuckDB. Links only audited `libcurl` for outbound HTTPS/TLS and HTTP/2 AWS SigV4 streaming.

> **Experimental:** [Blood](https://github.com/anomalyco/blood) is early pre-alpha (`v0.0.25`). Expect rough edges and breaking changes.

## Features

### 1. Pure sans-I/O Avro OCF reader (`src/avro.blood`)
- Zero capabilities, zero `unsafe`
- Full schema-driven Avro decoder (`null`, `boolean`, `int`, `long`, `float`, `double`, `bytes`, `string`, `fixed`, `enum`, `array`, `map`, `union`, named `record`)
- Block codecs: `null`, `deflate` (`std.compress.deflate`), and `zstandard` (`std.compress.zstd`)
- 16-byte sync marker verification on every block

### 2. Pure sans-I/O Iceberg REST metadata & manifest planner (`src/catalog.blood`)
- `/v1/config` catalog prefix discovery (`overrides.prefix` / `defaults.prefix`)
- `loadTable` metadata parser with vended S3 credentials (`config` and `storage-credentials[0].config`), snapshot pinning (`current-snapshot-id` or explicit override), and snapshot schema field extraction (`id`, `name`, `required`)
- Manifest-list & data-manifest Avro OCF parsers (skips `DELETED` entries, rejects unsupported delete files fail-closed)
- `lower_bounds` / `upper_bounds` range pruning (`prune_data_files_i64_range` for Iceberg `long` / `timestamp` / `timestamptz` microsecond bounds)
- RFC 3986 `s3://` / `s3a://` → path-style HTTPS URL encoding (percent-encodes Hive partition `=` for strict AWS SigV4)

### 3. Audited `libcurl` HTTP/2 SigV4 streaming client (`src/http_s3.blood`, `src/client.blood`, `c/iceberg_curl.c`)
- Requests `X-Iceberg-Access-Delegation: vended-credentials` (works directly with Cloudflare R2 Data Catalog and standard Iceberg REST catalogs)
- 32-way HTTP/2 multiplexed `curl_multi` manifest downloads + parallel CPU Avro decoding via `std.tasks.par_map_dynamic`
- Bounded-wave data file streaming (`stream_data_files`) freeing each Parquet buffer immediately after callback
- Automatic retry on transient network / 429 / 5xx errors and memory zeroing of S3 secret keys & session tokens

## Usage

Add `blood_iceberg` as a pinned git dependency in `package.blood`:

```blood
deps: [
    Dep {
        name: "blood_iceberg"
        git: "https://github.com/vegarsti/blood-iceberg"
        rev: "<commit-sha-or-tag>"
    }
]
```

```blood
let cfg = blood_iceberg.client.CatalogConfig.r2_data_catalog(
    blood_iceberg.client.R2CatalogSpec {
        account_id,
        bucket: "my-warehouse-bucket",
        catalog_namespace: "my_namespace",
        table: "my_table",
        bearer_token: token,
        snapshot_id: .None,
    },
)

// Plan pinned snapshot & prune Parquet data files by microsecond event_timestamp bounds
let snap = blood_iceberg.client.plan_snapshot_i64_range(
    cfg,
    "event_timestamp",
    start_us,
    end_us,
)?

// Stream matching Parquet files in bounded 4-file HTTP/2 waves
blood_iceberg.client.stream_data_files(
    snap.plan.creds,
    snap.data_files.view_of(),
    4u64,
    { entry, bytes =>
        // Decode `bytes` with your Parquet reader (e.g. blood-parquet)
        .Ok(())
    },
)?
```

## Building & Testing

Requires [Blood](https://blood-lang.org/) (`v0.0.25+`), `clang`, and `libcurl` (`libcurl4-openssl-dev` on Ubuntu/Debian; `curl` via Homebrew or Xcode SDK on macOS):

```sh
blood load .
blood check
blood lint
blood test
```

## License

Apache-2.0
