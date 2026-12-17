# daily_clickhouse

An incremental MSSQL to ClickHouse loader in Rust. Think of the checkpoint as a bookmark: each table is read from its last successful bookmark up to the current run time, inserted through ADBC in Arrow batches, and bookmarked only after that table succeeds.

## Setup

Install Rust and the ADBC driver manager (`dbc`), then install the drivers:

```powershell
dbc install mssql
dbc install clickhouse
Copy-Item config\pipeline.example.yml config\pipeline.yml
Copy-Item config\db_connection.example.yml config\db_connection.yml
$env:MSSQL_PASSWORD = "<SQL Server password>"
$env:CLICKHOUSE_PASSWORD = "<ClickHouse password>"
```

Table groups and loading settings live in `config\pipeline.yml`. MSSQL and ClickHouse hosts, databases, users, passwords, and the writable ClickHouse `staging_database` live separately in `config\db_connection.yml`; staging defaults to `sys` and is never created by the loader. Production tables remain in the target `database`, while temporary tables are created and cleaned in `staging_database`. Passwords stay outside Git through environment variables. Set `DAILY_CONNECTION_FILE` if the connection file has another path. For backward compatibility, a combined `databases` section in `pipeline.yml` is used when the separate file does not exist.

The dependencies can be added to a fresh project with:

```powershell
cargo add adbc_core adbc_driver_manager anyhow arrow-array arrow-schema chrono indicatif regex serde serde_yaml toml url uuid
```

## Run

```powershell
cargo run --release -- config\pipeline.yml
```

The default run-state file is `src\run_state.toml`; set `DAILY_STATE_FILE` to place it elsewhere. It records `running`, `completed`, or `failed`, timestamps, the failed table and error, source/target identity, plus each table's last successful checkpoint. If the source or target server/database changes, old checkpoints are cleared and date-based tables start from their configured `initial_from` (currently `2026-01-01`). A separate `src\run_report.toml` file records the latest run; `src\run_history.toml` preserves every completed or failed run, including its source/target database names and duration. Set `DAILY_REPORT_FILE` or `DAILY_HISTORY_FILE` to move these files. Date-based groups append each Arrow batch with `INSERT ... FORMAT ArrowStream`. The `master` group uses `mode: replace`: it loads a temporary table, then drops and renames it into place only after the full load succeeds.

Set `full_load: false` for normal checkpoint-based operation. Set it temporarily to `true` to ignore saved checkpoints and read date-based tables from `full_load_from` through the fixed UTC run cutoff. Use the clear ISO-8601 format `YYYY-MM-DDTHH:MM:SSZ`, for example `2026-01-01T00:00:00Z`, then set it back to `false` after the backfill.

Date-based tables are processed in monthly windows. The live spinner shows the table, exact UTC date range, and rows processed. Each completed month is staged in ClickHouse, published only after the source stream finishes, checkpointed independently, then followed by a five-second pause and a fresh MSSQL connection. Change `month_sleep_seconds` if the source server needs a longer pause. Master tables are processed after the date-based tables and remain full replacements.

While a table is running, the terminal shows a small spinner and the number of rows appended so far. It changes to `[OK]` only after the checkpoint is saved.

Date groups use `VisitDate` or `UpdateDate` and the configured `initial_from` on their first run. Later runs use the saved timestamp through the current UTC time. The `master` group has no date column, follows its configured `1=1` clause, and replaces its ClickHouse tables on every run.
