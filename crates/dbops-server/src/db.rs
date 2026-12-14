//! SQLite 元数据层（元数据用 SQLite，数据处理链路 DuckDB/Parquet——两库分工）。
//!
//! 表结构：pipeline（管道定义）、run（执行历史）、run_log（执行日志）。
//! 所有时间戳存 RFC3339 UTC 字符串。
//! run 的 `scheduled_for` 记录 cron 触发所属的分钟窗口（UTC 起点），
//! 调度器据此去重——同一管道同一分钟不会重复补跑（进程重启亦然）。

use anyhow::{Context, Result};
use chrono::Utc;
use rusqlite::Connection;
use std::path::Path;

pub const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS pipeline (
    name        TEXT PRIMARY KEY,
    spec_yaml   TEXT NOT NULL,
    version     INTEGER NOT NULL DEFAULT 1,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS run (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline_name TEXT NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('queued','running','succeeded','failed')),
    trigger_kind  TEXT NOT NULL DEFAULT 'manual' CHECK (trigger_kind IN ('manual','cron')),
    scheduled_for TEXT,
    started_at    TEXT,
    finished_at   TEXT,
    stats_json    TEXT
);
CREATE INDEX IF NOT EXISTS idx_run_pipeline ON run(pipeline_name, id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_run_cron_dedupe
    ON run(pipeline_name, scheduled_for) WHERE trigger_kind = 'cron';

CREATE TABLE IF NOT EXISTS run_log (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id  INTEGER NOT NULL REFERENCES run(id),
    ts      TEXT NOT NULL,
    level   TEXT NOT NULL,
    message TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_run_log_run ON run_log(run_id, id);
"#;

/// 打开（必要时创建）元数据库并建表。
pub fn open(path: &str) -> Result<Connection> {
    if path != ":memory:" {
        if let Some(parent) = Path::new(path).parent() {
            std::fs::create_dir_all(parent).with_context(|| format!("create db dir for {path}"))?;
        }
    }
    let conn = Connection::open(path).with_context(|| format!("open sqlite {path}"))?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    if path != ":memory:" {
        // 文件库启用 WAL；内存库不支持。
        let _ = conn.pragma_update(None, "journal_mode", "WAL");
    }
    conn.execute_batch(SCHEMA).context("init schema")?;
    // M0 旧库迁移：run 表补 M1 新列（已存在则忽略报错）。trigger 是 SQL 关键字，故命名 trigger_kind。
    let _ = conn.execute(
        "ALTER TABLE run ADD COLUMN trigger_kind TEXT NOT NULL DEFAULT 'manual'",
        [],
    );
    let _ = conn.execute("ALTER TABLE run ADD COLUMN scheduled_for TEXT", []);
    Ok(conn)
}

/// 插入或更新管道定义，返回新版本号。
pub fn upsert_pipeline(conn: &Connection, name: &str, spec_yaml: &str) -> Result<i64> {
    let now = Utc::now().to_rfc3339();
    let updated = conn
        .execute(
            "UPDATE pipeline SET spec_yaml = ?1, version = version + 1, updated_at = ?2
             WHERE name = ?3",
            rusqlite::params![spec_yaml, now, name],
        )
        .with_context(|| format!("update pipeline {name}"))?;
    if updated == 0 {
        conn.execute(
            "INSERT INTO pipeline (name, spec_yaml, version, created_at, updated_at)
             VALUES (?1, ?2, 1, ?3, ?3)",
            rusqlite::params![name, spec_yaml, now],
        )
        .with_context(|| format!("insert pipeline {name}"))?;
        Ok(1)
    } else {
        conn.query_row(
            "SELECT version FROM pipeline WHERE name = ?1",
            rusqlite::params![name],
            |row| row.get::<_, i64>(0),
        )
        .context("read back version")
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct PipelineRow {
    pub name: String,
    pub version: i64,
    pub spec_yaml: String,
    pub created_at: String,
    pub updated_at: String,
}

pub fn list_pipelines(conn: &Connection) -> Result<Vec<PipelineRow>> {
    let mut stmt = conn.prepare(
        "SELECT name, version, spec_yaml, created_at, updated_at
         FROM pipeline ORDER BY name",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok(PipelineRow {
                name: row.get(0)?,
                version: row.get(1)?,
                spec_yaml: row.get(2)?,
                created_at: row.get(3)?,
                updated_at: row.get(4)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub fn get_pipeline(conn: &Connection, name: &str) -> Result<Option<PipelineRow>> {
    conn.query_row(
        "SELECT name, version, spec_yaml, created_at, updated_at
         FROM pipeline WHERE name = ?1",
        rusqlite::params![name],
        |row| {
            Ok(PipelineRow {
                name: row.get(0)?,
                version: row.get(1)?,
                spec_yaml: row.get(2)?,
                created_at: row.get(3)?,
                updated_at: row.get(4)?,
            })
        },
    )
    .map(Some)
    .or_else(|e| match e {
        rusqlite::Error::QueryReturnedNoRows => Ok(None),
        other => Err(other.into()),
    })
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct RunRow {
    pub id: i64,
    pub pipeline_name: String,
    pub status: String,
    pub trigger_kind: String,
    pub scheduled_for: Option<String>,
    pub started_at: String,
    pub finished_at: Option<String>,
    pub stats_json: Option<String>,
}

const RUN_COLS: &str =
    "id, pipeline_name, status, trigger_kind, scheduled_for, started_at, finished_at, stats_json";

fn run_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RunRow> {
    Ok(RunRow {
        id: row.get(0)?,
        pipeline_name: row.get(1)?,
        status: row.get(2)?,
        trigger_kind: row.get(3)?,
        scheduled_for: row.get(4)?,
        started_at: row.get(5)?,
        finished_at: row.get(6)?,
        stats_json: row.get(7)?,
    })
}

/// 创建执行记录（status=queued），返回 run_id。
/// scheduled_for（cron 分钟窗口）存在唯一索引去重，冲突时返回 Ok(None)。
pub fn create_run(
    conn: &Connection,
    pipeline: &str,
    trigger_kind: &str,
    scheduled_for: Option<&str>,
) -> Result<Option<i64>> {
    let now = Utc::now().to_rfc3339();
    let inserted = conn.execute(
        "INSERT OR IGNORE INTO run (pipeline_name, status, trigger_kind, scheduled_for, started_at)
         VALUES (?1, 'queued', ?2, ?3, ?4)",
        rusqlite::params![pipeline, trigger_kind, scheduled_for, now],
    )?;
    if inserted == 0 {
        return Ok(None);
    }
    let id = conn.last_insert_rowid();
    Ok(Some(id))
}

/// 更新执行状态；非 running 状态自动落 finished_at。
pub fn set_run_status(
    conn: &Connection,
    id: i64,
    status: &str,
    stats_json: Option<&str>,
) -> Result<()> {
    conn.execute(
        "UPDATE run SET status = ?2, stats_json = COALESCE(?3, stats_json),
             finished_at = CASE WHEN ?2 = 'running' THEN finished_at ELSE ?4 END
         WHERE id = ?1",
        rusqlite::params![id, status, stats_json, Utc::now().to_rfc3339()],
    )?;
    Ok(())
}

/// 追加一条日志，返回日志行 id（WS 消息携带 id 供客户端去重）。
pub fn insert_run_log(
    conn: &Connection,
    run_id: i64,
    ts: &str,
    level: &str,
    message: &str,
) -> Result<i64> {
    conn.execute(
        "INSERT INTO run_log (run_id, ts, level, message) VALUES (?1, ?2, ?3, ?4)",
        rusqlite::params![run_id, ts, level, message],
    )?;
    Ok(conn.last_insert_rowid())
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct LogRow {
    pub id: i64,
    pub ts: String,
    pub level: String,
    pub message: String,
}

pub fn run_logs(conn: &Connection, run_id: i64, limit: i64) -> Result<Vec<LogRow>> {
    let mut stmt = conn.prepare(
        "SELECT id, ts, level, message FROM (
             SELECT id, ts, level, message FROM run_log WHERE run_id = ?1
             ORDER BY id DESC LIMIT ?2
         ) ORDER BY id ASC",
    )?;
    let rows = stmt
        .query_map(rusqlite::params![run_id, limit], |row| {
            Ok(LogRow {
                id: row.get(0)?,
                ts: row.get(1)?,
                level: row.get(2)?,
                message: row.get(3)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub fn get_run(conn: &Connection, id: i64) -> Result<Option<RunRow>> {
    conn.query_row(
        &format!("SELECT {RUN_COLS} FROM run WHERE id = ?1"),
        rusqlite::params![id],
        run_from_row,
    )
    .map(Some)
    .or_else(|e| match e {
        rusqlite::Error::QueryReturnedNoRows => Ok(None),
        other => Err(other.into()),
    })
}

pub fn list_runs(conn: &Connection, pipeline: Option<&str>, limit: i64) -> Result<Vec<RunRow>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {RUN_COLS} FROM run
         WHERE (?1 IS NULL OR pipeline_name = ?1)
         ORDER BY id DESC LIMIT ?2"
    ))?;
    let rows = stmt
        .query_map(rusqlite::params![pipeline, limit], run_from_row)?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_and_upsert() {
        let conn = open(":memory:").unwrap();
        let v1 = upsert_pipeline(&conn, "p1", "spec: 1").unwrap();
        assert_eq!(v1, 1);
        let v2 = upsert_pipeline(&conn, "p1", "spec: 2").unwrap();
        assert_eq!(v2, 2);
        let all = list_pipelines(&conn).unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].version, 2);
        assert!(get_pipeline(&conn, "ghost").unwrap().is_none());
        assert_eq!(get_pipeline(&conn, "p1").unwrap().unwrap().version, 2);
    }

    #[test]
    fn run_lifecycle_and_logs() {
        let conn = open(":memory:").unwrap();
        let id = create_run(&conn, "p1", "manual", None).unwrap().unwrap();
        set_run_status(&conn, id, "running", None).unwrap();
        set_run_status(&conn, id, "succeeded", Some(r#"{"datasets":["a"]}"#)).unwrap();

        let row = get_run(&conn, id).unwrap().unwrap();
        assert_eq!(row.status, "succeeded");
        assert_eq!(row.trigger_kind, "manual");
        assert!(row.finished_at.is_some());
        assert!(row.stats_json.unwrap().contains("datasets"));

        let log_id = insert_run_log(&conn, id, "2026-01-01T00:00:00Z", "info", "hello").unwrap();
        assert!(log_id > 0);
        let logs = run_logs(&conn, id, 100).unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].message, "hello");

        let runs = list_runs(&conn, None, 10).unwrap();
        assert_eq!(runs.len(), 1);
        let filtered = list_runs(&conn, Some("p1"), 10).unwrap();
        assert_eq!(filtered.len(), 1);
        assert!(list_runs(&conn, Some("nope"), 10).unwrap().is_empty());
        assert!(get_run(&conn, 999).unwrap().is_none());
    }

    #[test]
    fn cron_dedupe_by_scheduled_for() {
        let conn = open(":memory:").unwrap();
        let a = create_run(&conn, "p1", "cron", Some("2026-01-01T03:00:00Z"))
            .unwrap()
            .unwrap();
        assert!(a > 0);
        // 同一管道同一分钟窗口重复插入：被唯一索引丢弃
        let dup = create_run(&conn, "p1", "cron", Some("2026-01-01T03:00:00Z")).unwrap();
        assert!(dup.is_none());
        // 不同窗口不冲突
        let other = create_run(&conn, "p1", "cron", Some("2026-01-01T03:01:00Z"))
            .unwrap()
            .unwrap();
        assert!(other > a);
        // 手动触发不受去重约束
        let m = create_run(&conn, "p1", "manual", None).unwrap().unwrap();
        assert!(m > other);
    }
}
