# daily_clickhouse

An incremental MSSQL to ClickHouse loader in Rust. Think of the checkpoint as a bookmark: each table is read from its last successful bookmark up to the current run time, inserted through ADBC in Arrow batches, and bookmarked only after that table succeeds.

## Setup

Install Rust and the ADBC driver manager (`dbc`), then install the drivers:

```powershell
dbc install mssql
dbc install clickhouse
Copy-Item config\pipeline.example.yml config\pipeline.yml
$env:MSSQL_PASSWORD = "<SQL Server password>"
$env:CLICKHOUSE_PASSWORD = "<ClickHouse password>"
```

The connection hosts, databases, and users are already in the example configuration. Passwords stay outside Git through environment variables.

The dependencies can be added to a fresh project with:

```powershell
cargo add adbc_core adbc_driver_manager anyhow arrow-array arrow-schema chrono indicatif regex serde serde_yaml toml url
```

## Run

```powershell
cargo run --release -- config\pipeline.yml
```

The default run-state file is `src\run_state.toml`; set `DAILY_STATE_FILE` to place it elsewhere. It records `running`, `completed`, or `failed`, timestamps, the failed table and error, plus each table's last successful checkpoint. Each configured target table is created with `CREATE TABLE IF NOT EXISTS`, and each Arrow batch is appended with `INSERT ... FORMAT ArrowStream`.

While a table is running, the terminal shows a small spinner and the number of rows appended so far. It changes to `[OK]` only after the checkpoint is saved.

Date groups use `VisitDate` or `UpdateDate` and the configured `initial_from` on their first run. Later runs use the saved timestamp through the current UTC time. The `master` group has no date column and therefore follows its configured `1=1` clause on every run; because the requested mode is append, those tables should be loaded once or given an appropriate incremental predicate if repeated runs would duplicate rows.
