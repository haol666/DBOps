#!/usr/bin/env bash
# DBOps 一键部署脚本
#
# 用法：
#   ./install.sh                       # 自动模式（root=系统级 / 普通用户=用户级）
#   ./install.sh --version v0.3.0      # 指定版本（默认 latest）
#   ./install.sh --local-tarball ./dbops-x86_64-unknown-linux-musl.tar.gz   # 离线安装
#   ./install.sh --uninstall           # 卸载服务（保留数据）
#
# 常用选项：
#   --prefix DIR      安装目录（系统级默认 /opt/dbops；用户级默认 ~/.local/bin）
#   --data-dir DIR    数据目录（系统级默认 /var/lib/dbops；用户级默认 ~/.local/share/dbops）
#   --listen ADDR     监听地址（默认 127.0.0.1:8000）
#   --user NAME       系统级运行用户（默认 dbops，自动创建）
#   --no-service      只安装二进制，不注册服务
#   --mirror MIRROR   下载源：auto（默认）/ ghfast / direct
#
# 数据不出域说明：本脚本只从 GitHub Release 下载程序本体，
# 管道数据始终留在本机 --data-dir 下，不产生任何上传。

set -euo pipefail

REPO="haol666/DBOps"
VERSION="latest"
PREFIX=""
DATA_DIR=""
LISTEN="127.0.0.1:8000"
RUN_USER="dbops"
NO_SERVICE=0
UNINSTALL=0
MIRROR="auto"
LOCAL_TARBALL=""
MODE=""

die() { echo "错误: $*" >&2; exit 1; }
info() { echo "[dbops] $*"; }

# ---------- 参数解析 ----------
while [[ $# -gt 0 ]]; do
  case "$1" in
    --version) VERSION="${2:?--version 需要参数}"; shift 2 ;;
    --prefix) PREFIX="${2:?--prefix 需要参数}"; shift 2 ;;
    --data-dir) DATA_DIR="${2:?--data-dir 需要参数}"; shift 2 ;;
    --listen) LISTEN="${2:?--listen 需要参数}"; shift 2 ;;
    --user) RUN_USER="${2:?--user 需要参数}"; shift 2 ;;
    --mirror) MIRROR="${2:?--mirror 需要参数}"; shift 2 ;;
    --local-tarball) LOCAL_TARBALL="${2:?--local-tarball 需要参数}"; shift 2 ;;
    --no-service) NO_SERVICE=1; shift ;;
    --uninstall) UNINSTALL=1; shift ;;
    -h|--help) sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) die "未知参数: $1（--help 查看用法）" ;;
  esac
done

# ---------- 模式判定 ----------
if [[ -n "${DBOPS_FORCE_USER_MODE:-}" ]]; then
  MODE="user"
elif [[ $EUID -eq 0 ]]; then
  MODE="system"
else
  MODE="user"
fi

if [[ -z "$PREFIX" ]]; then
  [[ $MODE == "system" ]] && PREFIX="/opt/dbops" || PREFIX="$HOME/.local/bin"
fi
if [[ -z "$DATA_DIR" ]]; then
  [[ $MODE == "system" ]] && DATA_DIR="/var/lib/dbops" || DATA_DIR="$HOME/.local/share/dbops"
fi

if [[ $MODE == "system" ]]; then
  UNIT_PATH="/etc/systemd/system/dbops.service"
  JOURNAL_HINT="journalctl -u dbops -f"
else
  UNIT_PATH="$HOME/.config/systemd/user/dbops.service"
  JOURNAL_HINT="journalctl --user -u dbops -f"
fi

# ---------- 卸载 ----------
if [[ $UNINSTALL -eq 1 ]]; then
  info "停止并移除服务（数据目录 $DATA_DIR 保留）"
  if [[ $MODE == "system" ]]; then
    systemctl disable --now dbops 2>/dev/null || true
  else
    systemctl --user disable --now dbops 2>/dev/null || true
  fi
  rm -f "$UNIT_PATH"
  [[ $MODE == "system" ]] && systemctl daemon-reload || systemctl --user daemon-reload
  info "已卸载服务。确认不再需要后可手动删除：$PREFIX $DATA_DIR"
  exit 0
fi

# ---------- 架构 ----------
case "$(uname -m)" in
  x86_64|amd64) TARGET="x86_64-unknown-linux-musl" ;;
  aarch64|arm64) TARGET="aarch64-unknown-linux-musl" ;;
  *) die "不支持的架构: $(uname -m)（提供 x86_64 / aarch64 预编译包）" ;;
esac
info "架构: $TARGET"

# ---------- 获取安装包 ----------
TMPDIR_DL=$(mktemp -d /tmp/dbops-install.XXXXXX)
trap 'rm -rf "$TMPDIR_DL"' EXIT

if [[ -n "$LOCAL_TARBALL" ]]; then
  [[ -f "$LOCAL_TARBALL" ]] || die "本地安装包不存在: $LOCAL_TARBALL"
  info "离线安装: $LOCAL_TARBALL"
  TARBALL="$LOCAL_TARBALL"
  NEW_LABEL="local"
else
  if [[ "$VERSION" == "latest" ]]; then
    info "解析最新版本…"
    TAG=$(curl -fsSL -m 30 "https://api.github.com/repos/$REPO/releases/latest" \
          | grep -o '"tag_name"[^,]*' | head -1 | sed 's/.*"tag_name"[^"]*"\([^"]*\)".*/\1/')
    [[ -n "$TAG" ]] || die "无法获取最新版本（网络受限？可用 --version 指定，或 --local-tarball 离线安装）"
  else
    TAG="$VERSION"
  fi
  info "版本: $TAG"

  ASSET="dbops-$TARGET.tar.gz"
  UPSTREAM="https://github.com/$REPO/releases/download/$TAG/$ASSET"
  CANDIDATES=()
  case "$MIRROR" in
    direct) CANDIDATES=("$UPSTREAM") ;;
    ghfast) CANDIDATES=("https://ghfast.top/$UPSTREAM") ;;
    auto)   CANDIDATES=("https://ghfast.top/$UPSTREAM" "$UPSTREAM") ;;
    *) die "--mirror 只支持 auto / ghfast / direct" ;;
  esac

  get() { curl -fsSL -m "$3" -o "$2" "$1"; }

  ok=0
  for base in "${CANDIDATES[@]}"; do
    info "下载: $base"
    if get "$base" "$TMPDIR_DL/$ASSET" 600 && tar tzf "$TMPDIR_DL/$ASSET" >/dev/null 2>&1; then
      if get "$base.sha256" "$TMPDIR_DL/$ASSET.sha256" 60; then
        EXP=$(awk '{print $1}' "$TMPDIR_DL/$ASSET.sha256")
        GOT=$(sha256sum "$TMPDIR_DL/$ASSET" | awk '{print $1}')
        if [[ "$EXP" != "$GOT" ]]; then
          info "sha256 不匹配（镜像缓存异常），换下一个源"
          continue
        fi
        info "sha256 校验通过"
      else
        info "警告: sha256 文件获取失败，跳过校验"
      fi
      ok=1; break
    fi
    info "该源不可用，换下一个"
  done
  [[ $ok -eq 1 ]] || die "所有下载源均失败。可用 --local-tarball 离线安装"
  TARBALL="$TMPDIR_DL/$ASSET"
  NEW_LABEL="$TAG"
fi

tar tzf "$TARBALL" >/dev/null 2>&1 || die "安装包损坏（tar 校验失败）: $TARBALL"

# ---------- 安装二进制 ----------
info "安装到: $PREFIX"
mkdir -p "$PREFIX" "$DATA_DIR"
tar xzf "$TARBALL" -C "$TMPDIR_DL" dbops
# 版本记录在旁路文件（二进制本身无 --version 参数，直接执行会起服务）
if [[ -f "$PREFIX/dbops" ]]; then
  OLD_LABEL=$(cat "$PREFIX/dbops.version" 2>/dev/null || echo unknown)
  mv "$PREFIX/dbops" "$PREFIX/dbops.old-$OLD_LABEL"
  info "旧版本已备份为 dbops.old-$OLD_LABEL"
fi
install -m 0755 "$TMPDIR_DL/dbops" "$PREFIX/dbops"
echo "$NEW_LABEL" > "$PREFIX/dbops.version"
info "已安装: $PREFIX/dbops ($NEW_LABEL)"

if [[ $NO_SERVICE -eq 1 ]]; then
  info "跳过服务注册。手动启动示例："
  echo "  DBOPS_LISTEN=$LISTEN DBOPS_DB=$DATA_DIR/dbops.db DBOPS_DATA_DIR=$DATA_DIR/data $PREFIX/dbops"
  exit 0
fi

# ---------- systemd 单元 ----------
command -v systemctl >/dev/null 2>&1 || die "未检测到 systemd，可用 --no-service 只装二进制"

if [[ $MODE == "system" ]]; then
  id "$RUN_USER" >/dev/null 2>&1 || useradd --system --home-dir "$DATA_DIR" --shell /usr/sbin/nologin "$RUN_USER"
  chown -R "$RUN_USER:$RUN_USER" "$DATA_DIR"
fi

info "写入单元: $UNIT_PATH"
mkdir -p "$(dirname "$UNIT_PATH")"
{
  echo "[Unit]"
  echo "Description=DBOps 数据运维平台"
  echo "After=network-online.target"
  echo "Wants=network-online.target"
  echo
  echo "[Service]"
  echo "Type=simple"
  if [[ $MODE == "system" ]]; then
    echo "User=$RUN_USER"
    echo "Group=$RUN_USER"
  fi
  echo "WorkingDirectory=$DATA_DIR"
  echo "Environment=DBOPS_LISTEN=$LISTEN"
  echo "Environment=DBOPS_DB=$DATA_DIR/dbops.db"
  echo "Environment=DBOPS_DATA_DIR=$DATA_DIR/data"
  echo "ExecStart=$PREFIX/dbops"
  echo "Restart=on-failure"
  echo "RestartSec=5"
  echo "LimitNOFILE=65535"
  echo
  echo "[Install]"
  if [[ $MODE == "system" ]]; then
    echo "WantedBy=multi-user.target"
  else
    echo "WantedBy=default.target"
  fi
} > "$UNIT_PATH"

if [[ $MODE == "system" ]]; then
  systemctl daemon-reload
  systemctl enable --now dbops
else
  systemctl --user daemon-reload
  systemctl --user enable --now dbops
  info "提示：如需未登录也开机自启，执行一次：sudo loginctl enable-linger \$USER"
fi

# ---------- 健康检查 ----------
HOST="${LISTEN%:*}"
PORT="${LISTEN##*:}"
[[ "$HOST" == "0.0.0.0" || "$HOST" == "[::]" || "$HOST" == "" ]] && HOST="127.0.0.1"
URL="http://$HOST:$PORT/healthz"
info "等待服务就绪: $URL"
for _ in $(seq 1 30); do
  if curl -fsS -m 2 "$URL" >/dev/null 2>&1; then
    info "服务已就绪"
    echo
    echo "  首页:    http://$HOST:$PORT/"
    echo "  数据:    $DATA_DIR"
    echo "  日志:    $JOURNAL_HINT"
    echo "  升级:    $0 --version <新版本号>"
    echo "  卸载:    $0 --uninstall"
    exit 0
  fi
  sleep 1
done

echo "服务启动超时，排查： $JOURNAL_HINT" >&2
exit 1
