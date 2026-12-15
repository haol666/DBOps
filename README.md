# DBOps

Rust 数据运维平台：用声明式 YAML 管道管理「文件数据的清洗、聚合、落湖、出报表」，单二进制交付，本地优先。

灵感来自 Kettle/NXIN 的分层思路——**借它的架构分层（设计/调度/执行/血缘分离）与概念模型（管道/步骤/调度），引擎层用 Rust 原生数据栈（Polars / DuckDB）替换，绝不移植 Kettle 引擎本体。**

## 设计原则

- **YAML 是唯一正式管道格式**，不兼容任何外部存量格式（ktr 之类只留 trait 预留口，见下）
- **File-first**：步骤间以文件工件（Parquet 等）引用传递，GB 级数据不进内存
- **单机优先**：SQLite 存元数据，DuckDB/Polars 做数据处理；数据规模撑不住再谈分布式
- **部署形态**：musl 静态编译单二进制 + 内嵌 SQLite，scp 到目标机即跑，覆盖 x86_64 与 aarch64（六耳 RK3588 等）
- **预留不预支**：所有扩展点先定义 trait 契约，按真实需求再实现

## 架构

```
                  ┌────────────────────────────────────┐
                  │        dbops-server (axum)         │
                  │  /healthz  /api/version            │
                  │  /api/pipelines  (YAML 提交即校验)  │
                  │  /api/pipelines/{name}/trigger     │
                  │  /api/runs[/{id}[/logs|/ws]]       │
                  └──────────────┬─────────────────────┘
                                 │ rusqlite
                  ┌──────────────▼─────────────────────┐
                  │   SQLite 元数据（pipeline/run/log） │
                  └────────────────────────────────────┘

dbops-core（契约层，执行器只面向 trait 编程）
  ├─ Source / Step / Sink   数据流三件套      ✅ M1 实装（执行器 + 3 个内置组件）
  ├─ cron 调度（UTC/分钟/幂等去重）            ✅ M1
  ├─ Engine                 执行后端可替换     M2 实装 duckdb_query
  └─ Porter                 外部格式进出口     仅预留：ktr 存量出现才实现，上限 30 组件
```

Registry 注册中心对应 NXIN 的责任链 Factory：新增组件 = 实现 trait + 注册，不改核心。

## 快速开始

```bash
cargo run --bin dbops
# DBOPS_LISTEN=0.0.0.0:8000 DBOPS_DB=data/dbops.db cargo run --bin dbops

# 提交一条管道（提交即解析校验）——或用任何方式把 examples/*.yaml 内容作为 spec_yaml 字段 POST
curl -X POST localhost:8000/api/pipelines -H 'content-type: application/json' \
  -d @<(python3 -c "import json;print(json.dumps({'spec_yaml':open('examples/demo-m1.yaml').read()}))")

# 手动触发 → 返回 run_id
curl -X POST localhost:8000/api/pipelines/demo-m1/trigger

# 执行历史 / 单次详情 / 日志
curl localhost:8000/api/runs
curl localhost:8000/api/runs/1
curl localhost:8000/api/runs/1/logs

# WebSocket 实时日志流（JSON 每行一条，含单调 id；结束发 {"event":"run_closed"}）
websocat ws://localhost:8000/api/runs/1/ws
```

### cron 调度

管道 spec 中的 `schedule.cron`（5 段、**UTC**、分钟粒度）：`enabled: true` 后下一拍（30s）生效，无需重启。
幂等去重靠 `run(pipeline, scheduled_for)` 唯一索引——同一分钟不会重复触发，进程重启不会补跑停机期间的错过窗口（补跑有业务语义，应人工触发）。

### API 一览

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | /healthz, /api/version | 健康检查、版本 |
| POST | /api/pipelines | 提交/更新管道（YAML 提交即校验） |
| GET | /api/pipelines, /api/pipelines/{name} | 列表、详情 |
| POST | /api/pipelines/{name}/trigger | 手动触发，202 返回 run_id |
| GET | /api/runs?pipeline=&limit= | 执行历史（倒序） |
| GET | /api/runs/{id} | 单次详情（状态、耗时、产出数据集） |
| GET | /api/runs/{id}/logs | 日志查询 |
| GET | /api/runs/{id}/ws | WebSocket 实时日志（回放 + 实时，id 去重） |

### 内置组件（M1 演示级）

| kind | 类别 | 参数 |
|---|---|---|
| demo_source | Source | rows（行数）、sleep_ms（模拟耗时，验证日志流用） |
| count_rows | Step | input（上游数据集名） |
| print_sink | Sink | input |

M2 起已并入同一 trait 契约的 csv_load / xlsb_load / parquet_write / duckdb_query / xlsx_export（见 `crates/dbops-steps`）。

> **部署注意**：SQLite 元数据库（`DBOPS_DB`）必须放在**本地文件系统**。SMB/NFS 等网络共享上 POSIX 文件锁不可靠，会报 `database is locked`（已在 QNAP SMB 挂载上实测复现）。管道产物数据目录（`DBOPS_DATA_DIR`）可放共享盘，元数据库不放。

## 部署

单二进制静态交付（musl 全静态），一键脚本自动完成下载校验 / systemd 注册 / 健康检查：

```bash
# 系统级（root）：装到 /opt/dbops，数据 /var/lib/dbops，监听 127.0.0.1:8000
sudo bash deploy/install.sh

# 用户级（普通用户，无需 sudo）
bash deploy/install.sh

# 离线/内网安装
sudo bash deploy/install.sh --local-tarball ./dbops-x86_64-unknown-linux-musl.tar.gz
```

完整说明（配置项、升级/回滚、安全建议、国内镜像下载、故障排查）见 **[docs/DEPLOY.md](docs/DEPLOY.md)**。

## 路线图

| 里程碑 | 内容 | 状态 |
|---|---|---|
| M0 | 仓库骨架、trait 契约、YAML 管道模型与校验、axum + SQLite 元数据层、双架构 musl CI | ✅ |
| M1 | 管道执行器（DAG 拓扑执行）、cron 调度（UTC/分钟/幂等去重）、执行历史、WebSocket 实时日志 | ✅ |
| M2 | Polars/DuckDB 步骤集（csv_load / parquet_write / duckdb_query / xlsx_export），22.3GB 网约车数据集实测 | ✅ |
| M3 | SQL 血缘（表+字段级）、dry-run 验证器、内嵌 Web 前端、xlsx 模板导出 | ✅ |
| M4 | 交付化：部署套件（install.sh / systemd / 部署文档）→ 全量数据入湖 → 六耳 aarch64 实机验证 → 并入数字资产底座 | 🚧 |

## 构建（静态 musl）

```bash
cross build --release --target x86_64-unknown-linux-musl
cross build --release --target aarch64-unknown-linux-musl
```

推送到 `main` 自动触发 CI（fmt / clippy / test + 双架构静态构建产物）；打 `v*` 标签自动发布 Release。

发布件下载慢时可用镜像加速（实测 `ghfast.top` 约 20 倍）：

```bash
curl -L -O https://ghfast.top/https://github.com/haol666/DBOps/releases/download/<tag>/<asset>
```

## License

AGPL-3.0-or-later（见 LICENSE）。
