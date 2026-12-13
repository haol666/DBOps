//! SQLite 元数据层（元数据用 SQLite，数据处理链路 DuckDB/Parquet——两库分工）。
//!
//! M0 表结构：pipeline（管道定义）、run（执行历史）、run_log（执行日志）。
//! 所有时间戳存 RFC3339 UTC 字符串。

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
    started_at    TEXT,
    finished_at   TEXT,
    stats_json    TEXT
);
CREATE INDEX IF NOT EXISTS idx_run_pipeline ON run(pipeline_name, id DESC);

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
}
