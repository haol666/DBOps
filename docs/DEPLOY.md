# DBOps 部署指南

单二进制静态交付（musl 全静态，无 glibc/动态库依赖），系统内只需 systemd 即可运行。

## 1. 系统要求

| 项 | 要求 |
|---|---|
| 架构 | x86_64 或 aarch64（含鲲鹏/飞腾/六耳等 ARM 设备） |
| 系统 | 任意 Linux + systemd（Ubuntu/Debian/CentOS/麒麟/UOS/openEuler 均可） |
| 内存 | 服务常驻约 30MB；`xlsb_load` 按文件流式转换，单文件内存占用数百 MB 级 |
| 磁盘 | 数据目录按管道产出规模预留（Parquet 湖通常为原始数据的 1/8~1/12） |
| 可选 | DuckDB CLI（仅 `duckdb_query` 步骤需要；其余步骤不依赖） |

## 2. 一键安装（推荐）

```bash
# 默认从 GitHub Release 下载最新版，装为系统级 systemd 服务（127.0.0.1:8000）
sudo bash deploy/install.sh

# 指定版本 / 监听地址 / 数据目录
sudo bash deploy/install.sh --version v0.3.0 --listen 0.0.0.0:8000 --data-dir /data/dbops

# 普通用户安装（用户级 systemd 服务，无需 sudo）
bash deploy/install.sh
sudo loginctl enable-linger $USER   # 未登录也开机自启（只需执行一次）
```

脚本做的事：识别架构 → 下载并校验 sha256 → 安装二进制 → 创建运行用户（系统级）→ 注册 systemd 服务并启动 → 健康检查。

### 离线安装与国内下载加速

- GitHub 直连下载通常只有几 KB/s，脚本默认先走 `ghfast.top` 镜像、失败再回退直连；
- 完全离线环境：在联网机下载 Release 附件后拷入内网：

```bash
# 联网机
curl -L -o dbops.tar.gz https://ghfast.top/https://github.com/haol666/DBOps/releases/download/v0.3.0/dbops-x86_64-unknown-linux-musl.tar.gz
curl -L -o dbops.tar.gz.sha256 https://ghfast.top/https://github.com/haol666/DBOps/releases/download/v0.3.0/dbops-x86_64-unknown-linux-musl.tar.gz.sha256
sha256sum -c dbops.tar.gz.sha256

# 内网机
sudo bash deploy/install.sh --local-tarball ./dbops.tar.gz
```

> 注意：部分代理镜像存在缓存截断问题（表现为 sha256 不匹配），脚本会自动换源；手动下载时务必 `sha256sum -c` 校验。

## 3. 手动安装

```bash
# 1) 放置二进制
sudo mkdir -p /opt/dbops /var/lib/dbops
sudo tar xzf dbops-x86_64-unknown-linux-musl.tar.gz -C /tmp
sudo install -m 0755 /tmp/dbops /opt/dbops/dbops

# 2) systemd 单元（参考仓库 deploy/dbops.service）
sudo cp deploy/dbops.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now dbops

# 3) 验证
curl -fsS http://127.0.0.1:8000/healthz
```

## 4. 配置项（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `DBOPS_LISTEN` | `127.0.0.1:8000` | 监听地址。对外提供服务时按需改为 `0.0.0.0:8000` |
| `DBOPS_DB` | `data/dbops.db` | SQLite 元数据库（管道定义、执行历史、日志） |
| `DBOPS_DATA_DIR` | `data` | 管道产物根目录（每次运行的工件在工作目录子目录下） |
| `DUCKDB_BIN` | `duckdb`（PATH） | DuckDB CLI 路径，仅 `duckdb_query` 步骤使用 |
| `PATH` | — | `DUCKDB_BIN` 未设置时从 PATH 找 `duckdb` |

修改方式：编辑服务单元 `Environment=` 行（`systemctl edit dbops` 或直接改 `/etc/systemd/system/dbops.service`），然后 `systemctl daemon-reload && systemctl restart dbops`。

### DuckDB CLI 安装（可选）

```bash
# 官方静态包（x86_64 例）
curl -L -o duckdb.zip https://github.com/duckdb/duckdb/releases/download/v1.4.3/duckdb_cli-linux-amd64.zip
unzip duckdb.zip && sudo install -m 0755 duckdb /usr/local/bin/
# 或使用已随仓库验证的版本：v2.0.1 musl 静态包
```

## 5. 安全建议

- **默认只监听本机**（`127.0.0.1`）。服务本身**无登录认证**，务必不要直接暴露公网；
- 局域网共享给同事：建议前置 Nginx/Caddy 反代 + HTTP Basic Auth，或仅在内网白名单网段开放；
- 数据不出域：DBOps 全程本地计算，无任何外联行为，适合内网/离线环境部署；
- 敏感数据目录：`DBOPS_DATA_DIR` 与 `DBOPS_DB` 建议放在**本机磁盘**。SQLite 依赖 POSIX 文件锁，放在 NFS/SMB 共享上会有并发损坏风险；
- 运行用户：系统级安装默认使用受限用户 `dbops`（nologin），数据目录归属该用户。

## 6. 升级 / 回滚 / 卸载

```bash
# 升级（保留数据，旧二进制自动备份为 dbops.old-<版本>）
sudo bash deploy/install.sh --version v0.4.0

# 回滚（换回旧二进制后重启；备份名形如 dbops.old-v0.3.0，离线安装为 dbops.old-local）
sudo install -m 0755 /opt/dbops/dbops.old-v0.3.0 /opt/dbops/dbops
sudo systemctl restart dbops

# 卸载（保留数据目录）
sudo bash deploy/install.sh --uninstall
```

## 7. 故障排查

| 现象 | 排查 |
|---|---|
| 服务起不来 | `journalctl -u dbops -n 50`；常见原因：端口被占、数据目录无权限 |
| 端口被占 | `ss -lntp \| grep 8000`；改 `--listen` 换端口 |
| 首页能开但管道执行失败 | 看运行详情日志；`duckdb_query` 步骤报 "启动 DuckDB CLI 失败" → 安装 CLI 或设 `DUCKDB_BIN` |
| 定时任务不触发 | 确认服务常驻（systemd 已 enable）；cron 解析失败会在保存时即报错 |
| 数据目录在 NAS 上偶发锁错 | 挪回本机磁盘（SQLite 限制） |
| 下载超时/校验失败 | 换镜像或离线安装（见第 2 节） |

## 8. 与其它本机服务共存

DBOps 默认端口 `8000`，如果与本机其它服务冲突（如 AIPerData 用 8765），改 `DBOPS_LISTEN` 即可。多实例部署时，各实例的 `DBOPS_DB` 与 `DBOPS_DATA_DIR` 必须相互独立。
