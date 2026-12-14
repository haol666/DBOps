//! cron 调度器：每 30 秒从 SQLite 重读全部管道，命中的 schedule 触发 run。
//!
//! 设计取舍：
//! - **不维护内存任务表**——upsert/启停管道即改 spec，下一拍自然生效，
//!   避免「API 改了定义、调度器还在跑旧任务」的一致性问题
//! - **只追当下分钟，不补跑**——进程停机期间错过的触发不回补（数据
//!   管道补跑有业务语义，应人工判断）
//! - **幂等去重靠 DB 唯一索引**（run.pipeline_name + scheduled_for + cron），
//!   重启/多实例都不会同一分钟触发两次
//!
//! cron 语义：标准 5 段（分 时 日 月 周），**UTC 时区**，分钟粒度。

use crate::runtime;
use crate::state::AppState;
use chrono::{DateTime, Utc};
use cron::Schedule;
use dbops_core::PipelineSpec;
use std::str::FromStr;
use std::time::Duration;

const TICK_SECS: u64 = 30;

/// 启动调度循环（tokio::spawn 调用），ctrl_c 优雅退出。
pub async fn start(state: AppState) {
    let mut interval = tokio::time::interval(Duration::from_secs(TICK_SECS));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // interval 第一次 tick 立即完成：启动即检查当前分钟
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = interval.tick() => {}
        }
        if let Err(e) = tick(&state).await {
            tracing::warn!(error = %e, "scheduler tick failed");
        }
    }
    tracing::info!("scheduler stopped");
}

async fn tick(state: &AppState) -> Result<(), String> {
    let pipelines = {
        let conn = state.db.lock().map_err(|e| format!("db lock: {e}"))?;
        crate::db::list_pipelines(&conn).map_err(|e| e.to_string())?
    };

    let now = Utc::now();
    // 手动取整到分钟起点（timestamp 整除 60），避免依赖 Timelike::trunc_subsecs 的版本差异
    let minute_ts = now.timestamp() - now.timestamp().rem_euclid(60);
    let Some(minute) = DateTime::<Utc>::from_timestamp(minute_ts, 0) else {
        return Err("floor to minute failed".into());
    };

    for p in pipelines {
        let Ok(spec) = PipelineSpec::from_yaml(&p.spec_yaml) else {
            continue; // 入库时已校验，双保险
        };
        let Some(schedule) = spec.schedule else {
            continue;
        };
        if !schedule.enabled || !fires_in_minute(&schedule.cron, minute) {
            continue;
        }
        let scheduled_for = minute.to_rfc3339();
        match runtime::trigger(state, &p.name, "cron", Some(scheduled_for)) {
            Ok(Some(run_id)) => {
                tracing::info!(pipeline = %p.name, run_id, "cron triggered")
            }
            Ok(None) => {} // 本分钟已触发过
            Err((code, msg)) => {
                tracing::warn!(pipeline = %p.name, code = %code.as_u16(), %msg, "cron trigger failed")
            }
        }
    }
    Ok(())
}

/// cron 表达式（5 段）在给定分钟闭开窗口 [minute, minute+60s) 内是否有触发。
/// 我们的 spec 约定 5 段，cron crate 需要 6 段（秒 分 时 日 月 周）——前面补 "0 " 即可；
/// crate 的 after(t) 为严格大于 t，故用 minute-1s 起点实现含端点判定，
/// 确保整点触发归入它自己的分钟窗口、不会泄漏到上一分钟。
pub fn fires_in_minute(expr: &str, minute: DateTime<Utc>) -> bool {
    let Ok(schedule) = Schedule::from_str(&format!("0 {expr}")) else {
        return false;
    };
    let window_start = minute - chrono::Duration::seconds(1);
    schedule
        .after(&window_start)
        .next()
        .is_some_and(|t| t < minute + chrono::Duration::seconds(60))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daily_cron_fires_only_in_its_minute() {
        let three_am = "2026-12-14T03:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let four_am = "2026-12-14T04:00:00Z".parse::<DateTime<Utc>>().unwrap();
        // 每天 03:00
        assert!(fires_in_minute("0 3 * * *", three_am));
        assert!(!fires_in_minute("0 3 * * *", four_am));
    }

    #[test]
    fn every_30_min() {
        let m0 = "2026-12-14T03:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let m59 = "2026-12-14T03:59:00Z".parse::<DateTime<Utc>>().unwrap();
        assert!(fires_in_minute("*/30 * * * *", m0));
        assert!(!fires_in_minute("*/30 * * * *", m59));
    }

    #[test]
    fn window_is_half_open() {
        // 03:00 的触发只属于 03:00 这个分钟窗口，不属于 02:59 的窗口末尾
        let m259 = "2026-12-14T02:59:00Z".parse::<DateTime<Utc>>().unwrap();
        assert!(!fires_in_minute("0 3 * * *", m259));
    }

    #[test]
    fn exact_minute_is_included() {
        // 整点本身命中自己窗口：窗口是 [minute, minute+60s) 左闭右开
        let m300 = "2026-12-14T03:00:00Z".parse::<DateTime<Utc>>().unwrap();
        assert!(fires_in_minute("0 3 * * *", m300));
    }

    #[test]
    fn invalid_expression_is_false() {
        let some_minute = "2026-12-14T03:00:00Z".parse::<DateTime<Utc>>().unwrap();
        assert!(!fires_in_minute("not a cron", some_minute));
    }
}
