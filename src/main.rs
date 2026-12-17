use std::{collections::{HashMap, HashSet}, env, fs, path::Path, thread, time::{Duration, Instant}};

use adbc_core::{options::{AdbcVersion, OptionDatabase}, Connection, Database, Driver, Statement, LOAD_FLAG_DEFAULT};
use adbc_driver_manager::ManagedDriver;
use anyhow::{bail, Context, Result};
use arrow_schema::{DataType, Field, Schema};
use chrono::{DateTime, Datelike, TimeZone, Utc};
use indicatif::{ProgressBar, ProgressStyle};
use serde::{Deserialize, Serialize};
use url::Url;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
struct Config {
    databases: Databases,
    #[serde(default)]
    full_load: bool,
    #[serde(default)]
    full_load_from: Option<String>,
    #[serde(default = "default_month_sleep_seconds")]
    month_sleep_seconds: u64,
    table_types: Vec<String>,
    #[serde(flatten)]
    groups: HashMap<String, TableGroup>,
}

#[derive(Debug, Deserialize)]
struct Databases { source: SourceConfig, target: TargetConfig }

#[derive(Debug, Deserialize)]
struct SourceConfig { server: String, database: String, user: String, password: String }

#[derive(Debug, Deserialize)]
struct TargetConfig {
    host: String,
    #[serde(default = "default_port")]
    port: u16,
    database: String,
    #[serde(default = "default_staging_database")]
    staging_database: String,
    user: String,
    password: String,
}

#[derive(Debug, Deserialize)]
struct TableGroup {
    tables: Vec<String>,
    where_clause: Option<String>,
    date_column: Option<String>,
    initial_from: Option<String>,
    #[serde(default)]
    mode: LoadMode,
}

#[derive(Debug, Clone, Copy, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
enum LoadMode {
    #[default]
    Append,
    Replace,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct RunState {
    #[serde(default = "default_status")]
    status: String,
    #[serde(default)]
    started_at: Option<String>,
    #[serde(default)]
    completed_at: Option<String>,
    #[serde(default)]
    failed_table: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    checkpoints: HashMap<String, String>,
    #[serde(default)]
    source_server: Option<String>,
    #[serde(default)]
    source_database: Option<String>,
    #[serde(default)]
    target_server: Option<String>,
    #[serde(default)]
    target_database: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct RunReport {
    #[serde(default = "default_status")]
    status: String,
    #[serde(default)]
    started_at: Option<String>,
    #[serde(default)]
    completed_at: Option<String>,
    #[serde(default)]
    duration_seconds: Option<f64>,
    #[serde(default)]
    duration_minutes: Option<f64>,
    #[serde(default)]
    run_cutoff: Option<String>,
    #[serde(default)]
    failed_table: Option<String>,
    #[serde(default)]
    error: Option<String>,
    source_server: String,
    source_database: String,
    target_server: String,
    target_database: String,
    #[serde(default)]
    full_load: bool,
    #[serde(default)]
    full_load_from: Option<String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct RunHistory {
    #[serde(default)]
    runs: Vec<RunReport>,
}

struct LoadError {
    error: anyhow::Error,
    published: bool,
}

impl LoadError {
    fn before_publish(error: anyhow::Error) -> Self { Self { error, published: false } }
    fn after_publish(error: anyhow::Error) -> Self { Self { error, published: true } }
}

impl From<anyhow::Error> for LoadError {
    fn from(error: anyhow::Error) -> Self { Self::before_publish(error) }
}

impl From<adbc_core::error::Error> for LoadError {
    fn from(error: adbc_core::error::Error) -> Self { Self::before_publish(error.into()) }
}

impl From<arrow_array::error::ArrowError> for LoadError {
    fn from(error: arrow_array::error::ArrowError) -> Self { Self::before_publish(error.into()) }
}

fn default_status() -> String { "never_run".into() }

fn default_port() -> u16 { 8123 }
fn default_staging_database() -> String { "sys".into() }
fn default_month_sleep_seconds() -> u64 { 5 }

fn main() -> Result<()> {
    let config_path = env::args().nth(1).unwrap_or_else(|| "config/pipeline.yml".into());
    let connection_path = env::var("DAILY_CONNECTION_FILE").unwrap_or_else(|_| "config/db_connection.yml".into());
    let state_path = env::var("DAILY_STATE_FILE").unwrap_or_else(|_| "src/run_state.toml".into());
    let report_path = env::var("DAILY_REPORT_FILE").unwrap_or_else(|_| "src/run_report.toml".into());
    let history_path = env::var("DAILY_HISTORY_FILE").unwrap_or_else(|_| "src/run_history.toml".into());
    let raw = fs::read_to_string(&config_path).with_context(|| format!("Reading {config_path}"))?;
    let mut pipeline_yaml: serde_yaml::Value = serde_yaml::from_str(&expand_environment(&raw)?)
        .with_context(|| format!("Parsing {config_path}"))?;
    if Path::new(&connection_path).exists() {
        let connection_raw = fs::read_to_string(&connection_path)
            .with_context(|| format!("Reading {connection_path}"))?;
        let connection_yaml: serde_yaml::Value = serde_yaml::from_str(&expand_environment(&connection_raw)?)
            .with_context(|| format!("Parsing {connection_path}"))?;
        if let Some(databases) = connection_yaml.get("databases") {
            pipeline_yaml["databases"] = databases.clone();
        }
    }
    let config: Config = serde_yaml::from_value(pipeline_yaml)
        .with_context(|| format!("Parsing {config_path}"))?;
    let mut state = load_state(&state_path)?;
    let configured_full_load_from = config.full_load_from
        .as_deref()
        .unwrap_or("2026-01-01T00:00:00Z")
        .parse::<DateTime<Utc>>()
        .with_context(|| "full_load_from must use ISO-8601 UTC format, for example 2026-01-01T00:00:00Z")?;
    let source_server = config.databases.source.server.clone();
    let source_database = config.databases.source.database.clone();
    let target_server = format!("{}:{}", config.databases.target.host, config.databases.target.port);
    let target_database = config.databases.target.database.clone();
    let database_changed = state.source_server.as_deref() != Some(source_server.as_str())
        || state.source_database.as_deref() != Some(source_database.as_str())
        || state.target_server.as_deref() != Some(target_server.as_str())
        || state.target_database.as_deref() != Some(target_database.as_str());
    if database_changed {
        state.checkpoints.clear();
    }

    let mut seen = HashSet::new();
    let mut jobs = Vec::new();
    for group_name in &config.table_types {
        let group = config.groups.get(group_name)
            .with_context(|| format!("Missing table group {group_name:?}"))?;
        for table in &group.tables {
            if !seen.insert(table.to_lowercase()) { bail!("Table {table:?} is listed more than once"); }
            jobs.push((group_name.clone(), table.clone()));
        }
    }
    if jobs.is_empty() { bail!("No tables configured in table_types"); }
    jobs.sort_by_key(|(group_name, _)| config.groups[group_name].date_column.is_none());

    let run_started = Utc::now();
    let run_timer = Instant::now();
    let run_cutoff = Utc::now();
    state.status = "running".into();
    state.started_at = Some(run_started.to_rfc3339());
    state.completed_at = None;
    state.failed_table = None;
    state.error = None;
    state.source_server = Some(source_server.clone());
    state.source_database = Some(source_database.clone());
    state.target_server = Some(target_server.clone());
    state.target_database = Some(target_database.clone());
    save_state(&state_path, &state)?;
    let mut report = RunReport {
        status: "running".into(),
        started_at: Some(run_started.to_rfc3339()),
        completed_at: None,
        duration_seconds: None,
        duration_minutes: None,
        run_cutoff: Some(run_cutoff.to_rfc3339()),
        failed_table: None,
        error: None,
        source_server,
        source_database,
        target_server,
        target_database,
        full_load: config.full_load,
        full_load_from: Some(configured_full_load_from.to_rfc3339()),
    };
    save_report(&report_path, &report)?;

    let mut source_driver = ManagedDriver::load_from_name("mssql", None, AdbcVersion::default(), LOAD_FLAG_DEFAULT, None)
        .context("Loading ADBC MSSQL driver; install it with `dbc install mssql`")?;
    let source_db = source_driver.new_database_with_opts([(OptionDatabase::Uri, mssql_uri(&config.databases.source)?.into())])?;
    let mut target_driver = ManagedDriver::load_from_name("clickhouse", None, AdbcVersion::default(), LOAD_FLAG_DEFAULT, None)
        .context("Loading ADBC ClickHouse driver; install it with `dbc install clickhouse`")?;
    let target_db = target_driver.new_database_with_opts([
        (OptionDatabase::Uri, clickhouse_uri(&config.databases.target)?.into()),
        (OptionDatabase::Username, config.databases.target.user.clone().into()),
        (OptionDatabase::Password, config.databases.target.password.clone().into()),
    ])?;
    let mut target = target_db.new_connection()?;
    let db = quote_ch(&config.databases.target.database);
    execute_update(&mut target, &format!("CREATE DATABASE IF NOT EXISTS {db}"))?;
    println!(
        "MSSQL [{} / {}]\n ->\nClickHouse [{}:{} / {}]\n",
        config.databases.source.server,
        config.databases.source.database,
        config.databases.target.host,
        config.databases.target.port,
        config.databases.target.database,
    );

    let now = run_cutoff;
    for (index, (group_name, table)) in jobs.iter().enumerate() {
        let progress = ProgressBar::new_spinner();
        progress.set_style(ProgressStyle::with_template("{spinner:.cyan} {msg}")?);
        progress.enable_steady_tick(Duration::from_millis(100));
        progress.set_message(format!("[{}/{}] Loading {table} ({group_name})", index + 1, jobs.len()));
        let group = config.groups.get(group_name).unwrap();
        let from = if config.full_load {
            Some(configured_full_load_from)
        } else {
            state.checkpoints.get(table)
                .map(|v| v.parse::<DateTime<Utc>>())
                .transpose()
                .with_context(|| format!("Invalid checkpoint for {table}"))?
                .or_else(|| group.initial_from.as_deref().and_then(|v| v.parse().ok()))
        };
        let windows: Vec<(Option<DateTime<Utc>>, DateTime<Utc>)> = if group.date_column.is_some() {
            month_windows(from.context("date-based group requires a start date")?, now)
                .into_iter()
                .map(|(start, end)| (Some(start), end))
                .collect()
        } else {
            vec![(None, now)]
        };
        for (window_from, window_to) in windows {
            let window_label = match window_from {
                Some(start) => format!("{} to {}", start.format("%Y-%m-%d %H:%M:%S UTC"), window_to.format("%Y-%m-%d %H:%M:%S UTC")),
                None => format!("full table through {}", window_to.format("%Y-%m-%d %H:%M:%S UTC")),
            };
            progress.set_message(format!("[{}/{}] Loading {table}: {window_label}", index + 1, jobs.len()));
            let mut final_error = None;
            let mut loaded = false;
            for attempt in 1..=3 {
                if attempt > 1 {
                    let delay_seconds = 5 * (1 << (attempt - 2));
                    progress.println(format!("Retrying {table} [{window_label}] in {delay_seconds}s (attempt {attempt}/3)"));
                    thread::sleep(Duration::from_secs(delay_seconds));
                }
                let attempt_result = match source_db.new_connection() {
                    Ok(mut source) => load_table(&mut source, &mut target, &config, group, table, window_from, window_to, &progress),
                    Err(error) => Err(LoadError::before_publish(error.into())),
                };
                match attempt_result {
                    Ok(()) => {
                        loaded = true;
                        break;
                    }
                    Err(error) if !error.published && attempt < 3 => {
                        progress.println(format!("Attempt {attempt}/3 failed before publish: {}", error.error));
                        final_error = Some(error);
                    }
                    Err(error) => {
                        final_error = Some(error);
                        break;
                    }
                }
            }
            if !loaded {
                let error = final_error.expect("a failed attempt must have an error");
                state.status = "failed".into();
                state.failed_table = Some(format!("{table} [{window_label}]"));
                state.error = Some(format!("{}", error.error));
                save_state(&state_path, &state)?;
                report.status = "failed".into();
                report.completed_at = Some(Utc::now().to_rfc3339());
                let duration_seconds = run_timer.elapsed().as_secs_f64();
                report.duration_seconds = Some(duration_seconds);
                report.duration_minutes = Some(duration_seconds / 60.0);
                report.failed_table = Some(format!("{table} [{window_label}]"));
                report.error = Some(format!("{}", error.error));
                save_report(&report_path, &report)?;
                append_history(&history_path, &report)?;
                return Err(error.error).with_context(|| format!("Loading {table} for {window_label}"));
            }
            state.checkpoints.insert(table.clone(), window_to.to_rfc3339());
            save_state(&state_path, &state)?;
            progress.println(format!("[OK] {table}: {window_label} checkpoint saved"));
            if window_to < now { thread::sleep(Duration::from_secs(config.month_sleep_seconds)); }
        }
        progress.finish_with_message(format!("[OK] {table}: complete"));
    }
    state.status = "completed".into();
    state.completed_at = Some(Utc::now().to_rfc3339());
    save_state(&state_path, &state)?;
    report.status = "completed".into();
    report.completed_at = Some(Utc::now().to_rfc3339());
    let duration_seconds = run_timer.elapsed().as_secs_f64();
    report.duration_seconds = Some(duration_seconds);
    report.duration_minutes = Some(duration_seconds / 60.0);
    save_report(&report_path, &report)?;
    append_history(&history_path, &report)?;
    Ok(())
}

fn load_table(source: &mut impl Connection, target: &mut impl Connection, config: &Config, group: &TableGroup, table: &str, from: Option<DateTime<Utc>>, to: DateTime<Utc>, progress: &ProgressBar) -> std::result::Result<(), LoadError> {
    let source_table = format!("{}.[dbo].{}", quote_mssql(&config.databases.source.database), quote_mssql(table));
    let where_sql = dynamic_where(group, from, to)?;
    let projection_query = format!("SELECT TOP (0) * FROM {source_table}{where_sql}");
    let mut schema_stmt = source.new_statement()?;
    schema_stmt.set_sql_query(&projection_query)?;
    let schema_reader = schema_stmt.execute()?;
    let projection = source_projection(schema_reader.schema().as_ref());
    drop(schema_reader);

    let create_query = format!("SELECT TOP (0) {projection} FROM {source_table}{where_sql}");
    let mut typed_stmt = source.new_statement()?;
    typed_stmt.set_sql_query(&create_query)?;
    let typed_reader = typed_stmt.execute()?;
    let schema = typed_reader.schema();
    drop(typed_reader);
    let db = quote_ch(&config.databases.target.database);
    let staging_db = quote_ch(&config.databases.target.staging_database);
    let target_table = quote_ch(table);
    let stage_table = quote_ch(&format!("__daily_stage_{}_{}", table, Uuid::new_v4().simple()));
    if matches!(group.mode, LoadMode::Append) {
        execute_update(target, &create_table_sql(&db, &target_table, schema.as_ref())?)?;
    }
    execute_update(target, &create_table_sql(&staging_db, &stage_table, schema.as_ref())?)?;

    let query = format!("SELECT {projection} FROM {source_table}{where_sql}");
    let mut read_stmt = match source.new_statement() {
        Ok(statement) => statement,
        Err(error) => {
            let _ = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}"));
            return Err(error.into());
        }
    };
    if let Err(error) = read_stmt.set_sql_query(&query) {
        let _ = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}"));
        return Err(error.into());
    }
    let mut reader = match read_stmt.execute() {
        Ok(reader) => reader,
        Err(error) => {
            let _ = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}"));
            return Err(error.into());
        }
    };
    let insert_sql = format!("INSERT INTO {staging_db}.{stage_table} FORMAT ArrowStream");
    let mut rows = 0usize;
    let window_label = match from {
        Some(start) => format!("{} -> {}", start.format("%Y-%m-%d %H:%M:%S UTC"), to.format("%Y-%m-%d %H:%M:%S UTC")),
        None => format!("full table -> {}", to.format("%Y-%m-%d %H:%M:%S UTC")),
    };
    progress.println(format!("Appending {table}\n[{window_label}]"));
    while let Some(batch) = reader.next() {
        let batch = match batch {
            Ok(batch) => batch,
            Err(error) => {
                let _ = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}"));
                return Err(error.into());
            }
        };
        rows += batch.num_rows();
        progress.set_message(format!("{rows} rows"));
        let mut insert = match target.new_statement() {
            Ok(insert) => insert,
            Err(error) => {
                let _ = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}"));
                return Err(error.into());
            }
        };
        if let Err(error) = insert.set_sql_query(&insert_sql) {
            let _ = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}"));
            return Err(error.into());
        }
        if let Err(error) = insert.bind(batch) {
            let _ = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}"));
            return Err(error.into());
        }
        if let Err(error) = insert.execute_update() {
            let _ = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}"));
            return Err(error.into());
        }
    }
    if matches!(group.mode, LoadMode::Replace) {
        if let Err(error) = execute_update(target, &format!("DROP TABLE IF EXISTS {db}.{target_table}")) {
            let _ = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}"));
            return Err(LoadError::after_publish(error));
        }
        if let Err(error) = execute_update(target, &format!("RENAME TABLE {staging_db}.{stage_table} TO {db}.{target_table}")) {
            let _ = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}"));
            return Err(LoadError::after_publish(error));
        }
        println!("  replaced {table} with {rows} rows");
    } else {
        if let Err(error) = execute_update(target, &format!("INSERT INTO {db}.{target_table} SELECT * FROM {staging_db}.{stage_table}")) {
            let _ = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}"));
            return Err(LoadError::after_publish(error));
        }
        if let Err(error) = execute_update(target, &format!("DROP TABLE IF EXISTS {staging_db}.{stage_table}")) {
            return Err(LoadError::after_publish(error));
        }
        println!("  appended {rows} rows");
    }
    Ok(())
}

fn month_windows(start: DateTime<Utc>, cutoff: DateTime<Utc>) -> Vec<(DateTime<Utc>, DateTime<Utc>)> {
    let mut windows = Vec::new();
    let mut cursor = start;
    while cursor < cutoff {
        let next_month = next_month_boundary(cursor);
        let end = next_month.min(cutoff);
        windows.push((cursor, end));
        cursor = end;
    }
    windows
}

fn next_month_boundary(value: DateTime<Utc>) -> DateTime<Utc> {
    let (year, month) = if value.month() == 12 { (value.year() + 1, 1) } else { (value.year(), value.month() + 1) };
    Utc.with_ymd_and_hms(year, month, 1, 0, 0, 0).single().expect("valid month boundary")
}

fn dynamic_where(group: &TableGroup, from: Option<DateTime<Utc>>, to: DateTime<Utc>) -> Result<String> {
    if let Some(column) = &group.date_column {
        let start = from.context("date_column requires initial_from or a saved checkpoint")?;
        Ok(format!(" WHERE {} >= CAST('{}' AS datetime2) AND {} < CAST('{}' AS datetime2)", quote_mssql(column), start.format("%Y-%m-%d %H:%M:%S"), quote_mssql(column), to.format("%Y-%m-%d %H:%M:%S")))
    } else {
        Ok(format!(" WHERE {}", group.where_clause.as_deref().unwrap_or("1=1")))
    }
}

fn create_table_sql(database: &str, table: &str, schema: &Schema) -> Result<String> {
    let columns = schema.fields().iter().map(|f| clickhouse_column(f.as_ref())).collect::<Result<Vec<_>>>()?;
    if columns.is_empty() { bail!("Source table has no columns"); }
    Ok(format!("CREATE TABLE IF NOT EXISTS {database}.{table} ({}) ENGINE = MergeTree ORDER BY tuple()", columns.join(", ")))
}

fn source_projection(schema: &Schema) -> String {
    schema.fields().iter().map(|f| match f.data_type() {
        DataType::Time32(_) | DataType::Time64(_) => format!("CONVERT(varchar(32), {}) AS {}", quote_mssql(f.name()), quote_mssql(f.name())),
        _ => quote_mssql(f.name()),
    }).collect::<Vec<_>>().join(", ")
}

fn clickhouse_column(field: &Field) -> Result<String> {
    let mut ty = match field.data_type() {
        DataType::Boolean => "Bool".into(), DataType::Int8 => "Int8".into(), DataType::Int16 => "Int16".into(),
        DataType::Int32 => "Int32".into(), DataType::Int64 => "Int64".into(), DataType::UInt8 => "UInt8".into(),
        DataType::UInt16 => "UInt16".into(), DataType::UInt32 => "UInt32".into(), DataType::UInt64 => "UInt64".into(),
        DataType::Float16 | DataType::Float32 => "Float32".into(), DataType::Float64 => "Float64".into(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => "String".into(),
        DataType::Date32 | DataType::Date64 => "Date32".into(), DataType::Timestamp(_, _) => "DateTime64(6, 'UTC')".into(),
        DataType::Decimal128(p, s) => format!("Decimal({p}, {s})"), other => bail!("Unsupported Arrow type for {:?}: {other:?}", field.name()),
    };
    if field.is_nullable() { ty = format!("Nullable({ty})"); }
    Ok(format!("{} {ty}", quote_ch(field.name())))
}

fn execute_update(connection: &mut impl Connection, sql: &str) -> Result<()> { let mut s = connection.new_statement()?; s.set_sql_query(sql)?; s.execute_update()?; Ok(()) }
fn quote_mssql(value: &str) -> String { format!("[{}]", value.replace(']', "]]")) }
fn quote_ch(value: &str) -> String { format!("`{}`", value.replace('`', "``")) }

fn mssql_uri(source: &SourceConfig) -> Result<String> {
    let (host, port) = source.server.rsplit_once(',').and_then(|(h, p)| p.parse::<u16>().ok().map(|p| (h, p))).map_or((source.server.as_str(), None), |(h, p)| (h, Some(p)));
    let authority = port.map_or_else(|| format!("mssql://{host}"), |p| format!("mssql://{host}:{p}"));
    let mut uri = Url::parse(&authority)?; uri.set_username(&source.user).map_err(|_| anyhow::anyhow!("Invalid MSSQL user"))?; uri.set_password(Some(&source.password)).map_err(|_| anyhow::anyhow!("Invalid MSSQL password"))?; uri.query_pairs_mut().append_pair("database", &source.database); Ok(uri.into())
}
fn clickhouse_uri(target: &TargetConfig) -> Result<String> { Ok(Url::parse(&format!("http://{}:{}/", target.host, target.port))?.into()) }

fn load_state(path: &str) -> Result<RunState> { if !Path::new(path).exists() { return Ok(RunState::default()); } Ok(toml::from_str(&fs::read_to_string(path)?)?) }
fn save_state(path: &str, state: &RunState) -> Result<()> { if let Some(parent) = Path::new(path).parent() { fs::create_dir_all(parent)?; } fs::write(path, toml::to_string_pretty(state)?)?; Ok(()) }
fn save_report(path: &str, report: &RunReport) -> Result<()> { if let Some(parent) = Path::new(path).parent() { fs::create_dir_all(parent)?; } fs::write(path, toml::to_string_pretty(report)?)?; Ok(()) }
fn append_history(path: &str, report: &RunReport) -> Result<()> { let mut history = if Path::new(path).exists() { toml::from_str(&fs::read_to_string(path)?)? } else { RunHistory::default() }; history.runs.push(report.clone()); if let Some(parent) = Path::new(path).parent() { fs::create_dir_all(parent)?; } fs::write(path, toml::to_string_pretty(&history)?)?; Ok(()) }
fn expand_environment(raw: &str) -> Result<String> { let pattern = regex::Regex::new(r"\$\{([A-Z0-9_]+)\}")?; let mut out = raw.to_owned(); for c in pattern.captures_iter(raw) { out = out.replace(&c[0], &env::var(&c[1]).with_context(|| format!("Required environment variable {} is not set", &c[1]))?); } Ok(out) }
