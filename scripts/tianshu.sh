#!/bin/bash
# ============================================================================
# MinerU Tianshu - 统一启动脚本
# ============================================================================
#
# NPU 裸机部署完整生命周期管理（默认只激活 NPU/Worker 0-3）
# 启动顺序: Redis/队列恢复 → VLLM(active) → API → Workers(active) → Controllers → MCP/Frontend
#
# 使用方式:
#   bash scripts/tianshu.sh start [vllm|api|worker|frontend]  # 启动服务
#   bash scripts/tianshu.sh stop  [vllm|api|worker|frontend]  # 停止服务
#   bash scripts/tianshu.sh restart [vllm|api|worker|frontend|mcp|all]  # 重启服务
#   bash scripts/tianshu.sh restart core                      # 安全重启 API/Workers/控制器
#   bash scripts/tianshu.sh status --strict                   # 严格检查核心服务
#   bash scripts/tianshu.sh logs  [vllm|worker|api|frontend]  # 查看日志
#   bash scripts/tianshu.sh test                              # 服务与依赖健康检查
#
# ============================================================================

set -o pipefail

# Load persistent instance settings before applying defaults; explicit environment wins.
_tianshu_instance="${TIANSHU_INSTANCE_ID:-mineru-runner-worker-0}"
_tianshu_data_root="${DATA_ROOT:-/share/wangjiong/databases/mineru_database}"
_tianshu_config="${RUNTIME_CONFIG_DIR:-${_tianshu_data_root}/${_tianshu_instance}/runtime_config}/tianshu.env"
if [ -f "$_tianshu_config" ]; then
    declare -A _tianshu_environment=()
    while IFS= read -r _tianshu_name; do
        _tianshu_environment["$_tianshu_name"]="${!_tianshu_name}"
    done < <(compgen -e)
    source "$_tianshu_config" || { return 1 2>/dev/null || exit 1; }
    for _tianshu_name in "${!_tianshu_environment[@]}"; do
        printf -v "$_tianshu_name" '%s' "${_tianshu_environment[$_tianshu_name]}"
        export "$_tianshu_name"
    done
    [ "${TIANSHU_INSTANCE_ID:-$_tianshu_instance}" = "$_tianshu_instance" ] || {
        echo 'Instance identity differs from persistent configuration' >&2
        return 1 2>/dev/null || exit 1
    }
    unset _tianshu_environment _tianshu_name
fi
unset _tianshu_instance _tianshu_data_root _tianshu_config

# ============================================================================
# 配置区 - 修改此处即可适配不同环境
# ============================================================================

PROJECT_ROOT="${PROJECT_ROOT:-$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)}"
VERSION_FILE="${PROJECT_ROOT}/VERSION"
TIANSHU_API_VERSION="${TIANSHU_API_VERSION:-2.0.0}"
if [ -z "${TIANSHU_RELEASE_VERSION:-}" ]; then
    TIANSHU_RELEASE_VERSION="$(tr -d '[:space:]' < "$VERSION_FILE" 2>/dev/null || true)"
fi
TIANSHU_RELEASE_VERSION="${TIANSHU_RELEASE_VERSION:-0.0.0+unknown}"
TIANSHU_GIT_COMMIT="${TIANSHU_GIT_COMMIT:-$(git -C "$PROJECT_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)}"
if [ -z "${TIANSHU_GIT_DIRTY:-}" ]; then
    if git -C "$PROJECT_ROOT" status --porcelain --untracked-files=normal 2>/dev/null | grep -q .; then
        TIANSHU_GIT_DIRTY=true
    elif git -C "$PROJECT_ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
        TIANSHU_GIT_DIRTY=false
    else
        TIANSHU_GIT_DIRTY=unknown
    fi
fi
TIANSHU_BUILD_TIME="${TIANSHU_BUILD_TIME:-$(git -C "$PROJECT_ROOT" show -s --format=%cI HEAD 2>/dev/null || true)}"
TIANSHU_BUILD_ID="${TIANSHU_RELEASE_VERSION}+${TIANSHU_GIT_COMMIT:0:12}"
[ "$TIANSHU_GIT_DIRTY" != "true" ] || TIANSHU_BUILD_ID="${TIANSHU_BUILD_ID}.dirty"
export TIANSHU_API_VERSION TIANSHU_RELEASE_VERSION TIANSHU_GIT_COMMIT TIANSHU_GIT_DIRTY TIANSHU_BUILD_TIME TIANSHU_BUILD_ID

# VLLM 服务配置
VLLM_MODEL_PATH="${VLLM_MODEL_PATH:-/share/wangjiong/model_zoo/modelscope/models/OpenDataLab/MinerU2___5-Pro-2605-1___2B}"
VLLM_BASE_PORT="${VLLM_BASE_PORT:-30025}"
VLLM_NUM_INSTANCES="${VLLM_NUM_INSTANCES:-}"
MINERU_ACTIVE_INSTANCE_INDICES="${MINERU_ACTIVE_INSTANCE_INDICES-}"
# JSON array of platform-managed OpenAI-compatible endpoints. When set, this
# script manages only Tianshu and never starts/stops local vLLM processes.
MINERU_VLLM_API_LIST="${MINERU_VLLM_API_LIST:-}"
if [ -n "$MINERU_VLLM_API_LIST" ]; then
    VLLM_ENDPOINT_STRATEGY="${VLLM_ENDPOINT_STRATEGY:-ring3}"
else
    VLLM_ENDPOINT_STRATEGY="${VLLM_ENDPOINT_STRATEGY:-local}"
fi
VLLM_MAX_MODEL_LEN=8192
VLLM_GPU_MEMORY_UTILIZATION="${VLLM_GPU_MEMORY_UTILIZATION:-0.60}" # 实测 c8 峰值 HBM < 86%，为 8 个任务进程保留安全余量
VLLM_PERFORMANCE_MODE="${VLLM_PERFORMANCE_MODE:-throughput}" # 吞吐模式实测比 balanced 提升约 11%；可用 NPU<n> 覆盖
VLLM_MAX_NUM_BATCHED_TOKENS="${VLLM_MAX_NUM_BATCHED_TOKENS:-4096}" # 8192 实测降低 PDF 吞吐，保留 4096
#                                                                # hybrid/VLM 推理走本卡 vLLM；0.60 + c8 在 10 分钟压力下 0 OOM/0 preemption
VLLM_READY_TIMEOUT="${VLLM_READY_TIMEOUT:-900}"   # vllm 健康检查总超时(秒);首次含 NPU kernel 编译,默认 15min,可调大
WORKER_READY_TIMEOUT="${WORKER_READY_TIMEOUT:-180}" # worker cold-start /health 等待超时(秒)
WORKER_READY_SUCCESS_THRESHOLD="${WORKER_READY_SUCCESS_THRESHOLD:-6}" # 连续健康次数；默认 6x5s，避免 LitServe 端口早开导致假 ready
SUPERVISOR_HEALTH_PROBE_TIMEOUT_SECONDS="${SUPERVISOR_HEALTH_PROBE_TIMEOUT_SECONDS:-5}"
COMPUTE_SUPERVISOR_POLL_SECONDS="${COMPUTE_SUPERVISOR_POLL_SECONDS:-5}"
COMPUTE_SUPERVISOR_HEALTH_INTERVAL_SECONDS="${COMPUTE_SUPERVISOR_HEALTH_INTERVAL_SECONDS:-15}"
COMPUTE_SUPERVISOR_HEALTH_FAILURE_THRESHOLD="${COMPUTE_SUPERVISOR_HEALTH_FAILURE_THRESHOLD:-3}"
COMPUTE_SUPERVISOR_HEARTBEAT_SECONDS="${COMPUTE_SUPERVISOR_HEARTBEAT_SECONDS:-300}"
# VLLM_BIN 显式配置优先；启动时发现当前镜像中唯一的 /usr/local/python*/bin/vllm。
VLLM_BIN="${VLLM_BIN:-}"
# Worker / API / MCP / Storage 用的 Python: 统一锁定到 conda mineru 环境
# (MinerU 3.4.x、FastAPI、LitServe、pyarrow 等全部依赖均安装在此环境)。
# 与 VLLM_BIN 互补 —— 两套 Python 环境各司其职,均不依赖当前 shell 的 PATH。
PYTHON_BIN="${PYTHON_BIN:-/data/miniconda3/envs/mineru/bin/python}"

# Worker 配置
WORKER_BASE_PORT="${WORKER_BASE_PORT:-8101}"
WORKER_NUM_INSTANCES="${WORKER_NUM_INSTANCES:-}"
WORKER_ACCELERATOR="cpu"
MINERU_INTRA_OP_NUM_THREADS="${MINERU_INTRA_OP_NUM_THREADS:-4}"
MINERU_INTER_OP_NUM_THREADS="${MINERU_INTER_OP_NUM_THREADS:-1}"
# 本机未配置 RUSTFS_PUBLIC_URL 时关闭无效上传；显式 RUSTFS_ENABLED=true 可恢复远端上传。
RUSTFS_ENABLED="${RUSTFS_ENABLED:-false}"
# 本机 vLLM 由本脚本直接托管，不需要每个任务探测 Docker socket。
VLLM_DOCKER_CONTROLLER_ENABLED="${VLLM_DOCKER_CONTROLLER_ENABLED:-false}"
# 可选引擎按需启用（默认启用 mineru,markitdown 支持全主流本地文档；设为 all 启用全部引擎）
TIANSHU_ENABLED_ENGINES="${TIANSHU_ENABLED_ENGINES:-mineru,markitdown}"
# 日志单文件自动轮转阈值（字节，默认 100MB；0 表示不轮转）
LOG_ROTATE_MAX_BYTES="${LOG_ROTATE_MAX_BYTES:-104857600}"

# API Server 配置
API_PORT_CONFIGURED="${API_PORT:+true}"
API_PORT="${API_PORT:-8000}"
API_PORT_AUTO="${API_PORT_AUTO:-true}"
API_PORT_REQUESTED="$API_PORT"

# MCP Server 配置
MCP_PORT="${MCP_PORT:-8002}"

# 前端配置（生产默认 static：在 FRONTEND_PORT 启动轻量 frontend_server.py 托管 frontend/dist 并反代 /api -> API_PORT；传 --dev 启动 Vite）
FRONTEND_PORT="${FRONTEND_PORT:-3000}"
FRONTEND_MODE="${FRONTEND_MODE:-static}"
SERVE_STATIC_FRONTEND="${SERVE_STATIC_FRONTEND:-false}"
FRONTEND_DIST_DIR="${FRONTEND_DIST_DIR:-${PROJECT_ROOT}/frontend/dist}"

# 路径配置 —— 按实例隔离(集群多实例共享 /share 时,各实例在 DATA_ROOT/<实例名>/ 下独立存放)
DATA_ROOT="${DATA_ROOT:-/share/wangjiong/databases/mineru_database}"
# 生产数据目录必须稳定，不能随 Pod hostname 或调用方遗留的 INSTANCE_ID 漂移。
# 如确需部署隔离环境，只允许通过专用变量显式覆盖。
INSTANCE_ID="${TIANSHU_INSTANCE_ID:-mineru-runner-worker-0}"
export INSTANCE_ID
INSTANCE_DATA_DIR="${DATA_ROOT}/${INSTANCE_ID}"         # 本实例的独立数据目录

# 可写数据路径(按实例隔离)
DATABASE_PATH="${DATABASE_PATH:-${INSTANCE_DATA_DIR}/mineru_tianshu.db}"
OUTPUT_PATH="${OUTPUT_PATH:-${INSTANCE_DATA_DIR}/mineru_outputs}"
UPLOAD_PATH="${UPLOAD_PATH:-${INSTANCE_DATA_DIR}/mineru_uploads}"
LOG_DIR="${LOG_DIR:-${INSTANCE_DATA_DIR}/mineru_logs}"
export INSTANCE_DATA_DIR DATABASE_PATH OUTPUT_PATH UPLOAD_PATH LOG_DIR
RUNTIME_CONFIG_DIR="${RUNTIME_CONFIG_DIR:-${INSTANCE_DATA_DIR}/runtime_config}"
MINERU_STORAGE_TOOLS="${MINERU_STORAGE_TOOLS:-/share/wangjiong/databases/mineru_database/catalog_tools}"
MINERU_STORAGE_PYTHON="${MINERU_STORAGE_PYTHON:-${PYTHON_BIN}}"
MINERU_STORAGE_DIR="${MINERU_STORAGE_DIR:-${INSTANCE_DATA_DIR}/storage}"
MINERU_STORAGE_CONFIG="${MINERU_STORAGE_CONFIG:-${RUNTIME_CONFIG_DIR}/storage.json}"
STORAGE_REMOTE_PREFIX="${STORAGE_REMOTE_PREFIX:-}"
STORAGE_RCLONE_BWLIMIT="${STORAGE_RCLONE_BWLIMIT:-}"
ALLOWED_LOCAL_INPUT_ROOTS="${ALLOWED_LOCAL_INPUT_ROOTS:-}"
if [ -n "${MINERU_PDF_LEDGER:-}" ]; then export MINERU_STORAGE_DIR MINERU_PDF_LEDGER; else unset MINERU_STORAGE_DIR; fi

# Triton kernel JIT 编译缓存根目录(按实例隔离)。
# 每个 vLLM 实例分配独立子目录(npu0, npu1, ...)，避免多实例并发编译同一 kernel 时
# 在共享缓存目录产生临时目录清理竞态(MLIRCompilationError: [Errno 39] Directory not empty)。
# 放在 /tmp 下以缩短路径(原 INSTANCE_DATA_DIR 路径 + kernel hash 超 107 字符会触发 socket path limit)。
# /tmp 是 per-pod 的,天然跨 POD 隔离;重启后丢失只导致一次性重新编译,无数据损失。
TRITON_CACHE_ROOT="${TRITON_CACHE_ROOT:-/tmp/mineru-${UID}/triton}"

# vLLM AOT 编译缓存根目录(同样按实例 + NPU 隔离)。
# 默认 vLLM 用 ~/.cache/vllm —— 但本集群 /data/persist_home/wangjiong 跨多 POD 共享,
# 导致 8 NPU × N POD 的编译缓存全堆在同一 hash 目录里并发读写,触发:
#   1) 跨 POD 加载彼此的缓存失败(CANN/load 环境细微差异) → 回退重新编译
#   2) 并发编译写同一目录 → 损坏概率高
# /tmp 是 per-POD 的,天然隔离;每个 NPU 一个子目录避免 8 实例并发写。
VLLM_CACHE_ROOT="${VLLM_CACHE_ROOT:-/tmp/mineru-${UID}/vllm_cache}"
VLLM_TMP_ROOT="${VLLM_TMP_ROOT:-/tmp/mineru-${UID}/vllm_tmp}"

# 只读资产(多实例共享,不隔离)
MODELSCOPE_CACHE="${MODELSCOPE_CACHE:-/share/wangjiong/model_zoo/modelscope}"

# JWT 认证配置
JWT_EXPIRE_MINUTES="${JWT_EXPIRE_MINUTES:-43200}"  # 默认 30 天（30*24*60）

# 日志子目录
VLLM_LOG_DIR="${LOG_DIR}/vllm"
WORKER_LOG_DIR="${LOG_DIR}/worker"
API_LOG_DIR="${LOG_DIR}/api"
SCHEDULER_LOG_DIR="${LOG_DIR}/scheduler"
MERGE_LOG_DIR="${LOG_DIR}/parent_merge"
WORKER_RUNTIME_DIR="${WORKER_RUNTIME_DIR:-/tmp/mineru_tianshu/${INSTANCE_ID}}"
SUPERVISED_WORKER_RESTART_TIMEOUT_SECONDS="${SUPERVISED_WORKER_RESTART_TIMEOUT_SECONDS:-600}"

# Redis 队列配置
REDIS_QUEUE_ENABLED="${REDIS_QUEUE_ENABLED:-true}"
REDIS_HOST="${REDIS_HOST:-localhost}"
REDIS_PORT="${REDIS_PORT:-6379}"
REDIS_DB="${REDIS_DB:-0}"
REDIS_PASSWORD="${REDIS_PASSWORD:-redis123}"
REDIS_QUEUE_KEY="tianshu:task_queue:${INSTANCE_ID}"
REDIS_PROCESSING_KEY="tianshu:processing:${INSTANCE_ID}"
REDIS_CLAIM_MAINTENANCE_KEY="tianshu:claim_maintenance:${INSTANCE_ID}"
REDIS_CLAIM_PAUSE_KEY="tianshu:claim_pause:${INSTANCE_ID}"
export REDIS_QUEUE_ENABLED REDIS_HOST REDIS_PORT REDIS_DB REDIS_PASSWORD REDIS_QUEUE_KEY REDIS_PROCESSING_KEY REDIS_CLAIM_MAINTENANCE_KEY REDIS_CLAIM_PAUSE_KEY
SQLITE_QUEUE_FALLBACK="${SQLITE_QUEUE_FALLBACK:-false}"
REDIS_TASK_TIMEOUT="${REDIS_TASK_TIMEOUT:-3600}"

# Redis 进程启动选项（由 start_redis 使用）
REDIS_BIND="${REDIS_BIND:-127.0.0.1}"        # 监听地址（多机部署改 0.0.0.0）
REDIS_APPENDONLY="${REDIS_APPENDONLY:-no}"   # 是否开启 AOF 持久化（no=纯内存，重启丢队列；SQLite 仍是事实源）

# 调度器（孤儿任务恢复 + 队列监控）
SCHEDULER_MONITOR_INTERVAL="${SCHEDULER_MONITOR_INTERVAL:-300}"   # 监控周期(秒,默认 5 分钟)
SCHEDULER_HEALTH_INTERVAL="${SCHEDULER_HEALTH_INTERVAL:-900}"     # 健康检查周期(秒,默认 15 分钟)
SCHEDULER_STALE_TIMEOUT="${SCHEDULER_STALE_TIMEOUT:-60}"          # 孤儿任务判定阈值(分钟,默认 60，与 task_scheduler.py 安全下限一致)
SCHEDULER_CLEANUP_DAYS="${SCHEDULER_CLEANUP_DAYS:-0}"             # 旧任务文件清理(天, 0=禁用;批量处理时必须关闭否则边跑边删)
SCHEDULER_ORPHAN_RECOVERY_APPLY="${SCHEDULER_ORPHAN_RECOVERY_APPLY:-true}" # 本机批处理默认实际恢复; false 可退回审计模式
SCHEDULER_ORPHAN_RECOVERY_BATCH_SIZE="${SCHEDULER_ORPHAN_RECOVERY_BATCH_SIZE:-500}"

# 磁盘剩余空间保护阈值（GB；低于该值时 Worker 暂缓认领任务并输出告警，0=禁用）
MIN_FREE_DISK_GB="${MIN_FREE_DISK_GB:-10}"
export MIN_FREE_DISK_GB

# PDF 自动拆分（降低单次推理峰值内存，缓解 worker 原生崩溃）
PDF_SPLIT_ENABLED="${PDF_SPLIT_ENABLED:-true}"
PDF_SPLIT_THRESHOLD_PAGES="${PDF_SPLIT_THRESHOLD_PAGES:-50}"      # 原默认 500，下调以降低峰值内存
PDF_SPLIT_CHUNK_SIZE="${PDF_SPLIT_CHUNK_SIZE:-50}"

# ============================================================================
# 内部变量
# ============================================================================

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BACKEND_DIR="${PROJECT_ROOT}/backend"
FRONTEND_DIR="${PROJECT_ROOT}/frontend"

# 颜色
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m'

# ============================================================================
# 工具函数
# 后台服务同时使用 nohup 和 setsid，避免启动命令退出后被会话进程组清理。
# ============================================================================

log_info()  { echo -e "${GREEN}[INFO]${NC}  $*"; }
log_warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
log_error() { echo -e "${RED}[ERROR]${NC} $*"; }
log_step()  { echo -e "\n${BLUE}━━━ $* ━━━${NC}\n"; }

rotate_log_if_large() {
    local log_file="$1" max_bytes="${LOG_ROTATE_MAX_BYTES:-104857600}" size ts
    [ -f "$log_file" ] || return 0
    case "$max_bytes" in ""|*[!0-9]*) return 0 ;; esac
    [ "$max_bytes" -gt 0 ] || return 0
    size="$(stat -c%s "$log_file" 2>/dev/null || echo 0)"
    if [ "$size" -ge "$max_bytes" ]; then
        ts="$(date '+%Y%m%d_%H%M%S')"
        mv -f "$log_file" "${log_file}.${ts}" 2>/dev/null || true
    fi
}

api_http_ready() {
    local port="${1:-$API_PORT}"
    if curl -fsS --max-time 5 "http://localhost:${port}/api/v1/healthz" >/dev/null 2>&1; then
        return 0
    fi
    # 兼容尚未重启的旧版 API（/api/v1/healthz 返回 404 时回退探测 /docs；503 不回退）
    if [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "http://localhost:${port}/api/v1/healthz" 2>/dev/null || true)" = "404" ]; then
        curl -fsS --max-time 5 "http://localhost:${port}/docs" >/dev/null 2>&1
        return $?
    fi
    return 1
}

separator() {
    echo -e "${BLUE}══════════════════════════════════════════════════════════════${NC}"
}

pid_cmdline() {
    local pid="$1"
    local proc_root="${TIANSHU_PROC_ROOT:-/proc}"
    local cmdline_file="${proc_root}/${pid}/cmdline"
    [ -r "$cmdline_file" ] || return 1
    { tr '\0' ' ' < "$cmdline_file"; } 2>/dev/null
}

pid_env_value() {
    local pid="$1"
    local key="$2"
    local proc_root="${TIANSHU_PROC_ROOT:-/proc}"
    local environ_file="${proc_root}/${pid}/environ"
    [ -r "$environ_file" ] || return 1
    tr '\0' '\n' < "$environ_file" 2>/dev/null | sed -n "s/^${key}=//p" | head -1
}

pid_env_matches() {
    [ "$(pid_env_value "$1" "$2")" = "$3" ]
}

pid_owns_instance_data() {
    local pid="$1"
    pid_owned_by_user "$pid" && pid_env_matches "$pid" INSTANCE_ID "$INSTANCE_ID" &&
        pid_env_matches "$pid" DATABASE_PATH "$DATABASE_PATH" &&
        pid_env_matches "$pid" OUTPUT_PATH "$OUTPUT_PATH"
}
pid_file_owns_instance() {
    local pid_file="$1" expected="$2" expected_port="${3:-}" pid
    pid="$(cat "$pid_file" 2>/dev/null)"
    pid_matches "$pid" "$expected" "$expected_port" && pid_owns_instance_data "$pid"
}


instance_index_active() {
    local wanted="$1"
    case ",${MINERU_ACTIVE_INSTANCE_INDICES}," in
        *",${wanted},"*) return 0 ;;
        *) return 1 ;;
    esac
}

active_instance_indices() {
    printf '%s\n' "$MINERU_ACTIVE_INSTANCE_INDICES" | tr ',' ' '
}

normalize_instance_config() {
    local i max=-1 count
    if [ -z "$MINERU_ACTIVE_INSTANCE_INDICES" ]; then
        count="${VLLM_NUM_INSTANCES:-${WORKER_NUM_INSTANCES:-4}}"
        [[ "$count" =~ ^[1-9][0-9]*$ ]] || { log_error "实例数量必须为正整数"; return 1; }
        if [ -n "$VLLM_NUM_INSTANCES" ] && [ -n "$WORKER_NUM_INSTANCES" ] &&
           [ "$VLLM_NUM_INSTANCES" != "$WORKER_NUM_INSTANCES" ] && ! external_vllm_enabled; then
            log_error "按数量启动时 VLLM_NUM_INSTANCES 与 WORKER_NUM_INSTANCES 必须一致"; return 1
        fi
        MINERU_ACTIVE_INSTANCE_INDICES="$(seq -s, 0 $((count - 1)))"
    fi
    [[ "$MINERU_ACTIVE_INSTANCE_INDICES" =~ ^(0|[1-9][0-9]*)(,(0|[1-9][0-9]*))*$ ]] || {
        log_error "激活编号必须为逗号分隔的非负整数（不含空格）"; return 1;
    }
    for i in $(active_instance_indices); do [ "$i" -le "$max" ] || max="$i"; done
    VLLM_NUM_INSTANCES="${VLLM_NUM_INSTANCES:-$((max + 1))}"
    WORKER_NUM_INSTANCES="${WORKER_NUM_INSTANCES:-$((max + 1))}"
    validate_active_instance_indices || return 1
    export VLLM_NUM_INSTANCES WORKER_NUM_INSTANCES MINERU_ACTIVE_INSTANCE_INDICES
    export API_PORT MCP_PORT FRONTEND_PORT VLLM_BASE_PORT WORKER_BASE_PORT
}

validate_active_instance_indices() {
    local i seen=","
    [[ "$VLLM_NUM_INSTANCES" =~ ^[1-9][0-9]*$ && "$WORKER_NUM_INSTANCES" =~ ^[1-9][0-9]*$ ]] || {
        log_error "实例数量必须为正整数"; return 1;
    }
    [[ "$MINERU_ACTIVE_INSTANCE_INDICES" =~ ^(0|[1-9][0-9]*)(,(0|[1-9][0-9]*))*$ ]] || return 1
    for i in $(active_instance_indices); do
        if [[ "$seen" == *",${i},"* ]] || ! worker_index_valid "$i" ||
           { ! external_vllm_enabled && ! vllm_index_valid "$i"; }; then
            log_error "MINERU_ACTIVE_INSTANCE_INDICES 包含无效或重复编号: $i"; return 1
        fi
        seen="${seen}${i},"
    done
}

resolve_vllm_bin() {
    local candidate
    local candidates=()
    if [ -z "$VLLM_BIN" ]; then
        for candidate in /usr/local/python*/bin/vllm; do
            [ ! -x "$candidate" ] || candidates+=("$candidate")
        done
        if [ "${#candidates[@]}" -ne 1 ]; then
            log_error "发现 ${#candidates[@]} 个 vLLM，请显式设置 VLLM_BIN"
            for candidate in "${candidates[@]}"; do
                printf '%s: ' "$candidate"
                "$(dirname "$candidate")/python3" -c 'from importlib.metadata import version; print(version("vllm"))' 2>/dev/null || true
            done
            return 1
        fi
        VLLM_BIN="${candidates[0]}"
    fi
    [ -x "$VLLM_BIN" ] || { log_error "VLLM_BIN 不可执行: $VLLM_BIN"; return 1; }
    export VLLM_BIN
    log_info "运行账户: $(id -un); vLLM: $VLLM_BIN"
}

pid_owned_by_user() {
    local uid
    uid="$(awk '/^Uid:/ {print $2}' "${TIANSHU_PROC_ROOT:-/proc}/$1/status" 2>/dev/null)"
    [ "$uid" = "$(id -u)" ]
}

load_api_port() {
    local requested selected extra
    [ -f "${RUNTIME_CONFIG_DIR}/api-port" ] || return 0
    read -r requested selected extra < "${RUNTIME_CONFIG_DIR}/api-port" || return 1
    [[ "$requested" =~ ^[1-9][0-9]*$ && "$selected" =~ ^[1-9][0-9]*$ ]] &&
        [ "$requested" -le 65535 ] && [ "$selected" -le 65535 ] && [ -z "$extra" ] || {
        log_error "无效 API 端口记录: ${RUNTIME_CONFIG_DIR}/api-port"; return 1;
    }
    if [ -z "$API_PORT_CONFIGURED" ] || [ "$API_PORT" = "$requested" ] || [ "$API_PORT" = "$selected" ]; then
        API_PORT_REQUESTED="$requested"
        export API_PORT="$selected"
    fi
}

save_api_port() {
    local temporary
    temporary="$(mktemp "${RUNTIME_CONFIG_DIR}/api-port.XXXXXX")" || return 1
    if ! printf '%s %s\n' "$API_PORT_REQUESTED" "$API_PORT" > "$temporary" ||
       ! mv -f "$temporary" "${RUNTIME_CONFIG_DIR}/api-port"; then
        rm -f "$temporary"; return 1
    fi
}

select_api_port() {
    local candidate i pid reserved original="$API_PORT"
    pid="$(cat "${API_LOG_DIR}/api.pid" 2>/dev/null)"
    if pid_file_owns_instance "${API_LOG_DIR}/api.pid" "python.*api_server.py"; then
        candidate="$(tr '\0' '\n' < "${TIANSHU_PROC_ROOT:-/proc}/${pid}/environ" | sed -n 's/^API_PORT=//p')"
        if [[ "$candidate" =~ ^[1-9][0-9]*$ ]] && [ "$candidate" -le 65535 ] &&
           API_PORT="$candidate" api_process_matches "$pid"; then
            [ "$candidate" = "$API_PORT" ] || log_info "复用本实例已运行的 API 端口 $candidate"
            export API_PORT="$candidate"
            return 0
        fi
    fi
    if find_owned_listener "$API_PORT" api_process_matches >/dev/null; then return 0; fi
    for ((candidate=API_PORT; candidate<=65535 && candidate<original+100; candidate++)); do
        reserved=false
        for i in "$MCP_PORT" "$FRONTEND_PORT" "$REDIS_PORT"; do
            [ "$candidate" != "$i" ] || reserved=true
        done
        for i in $(active_instance_indices); do
            [ "$candidate" -ne "$((WORKER_BASE_PORT+i))" ] &&
                [ "$candidate" -ne "$((VLLM_BASE_PORT+i))" ] || reserved=true
        done
        if [ "$reserved" = false ] && ! port_in_use "$candidate"; then break; fi
        if [ "$API_PORT_AUTO" != true ]; then
            log_error "API 端口 $original 被占用或与组件配置冲突（API_PORT_AUTO=false）"; return 1
        fi
    done
    if [ "$candidate" -gt 65535 ] || [ "$candidate" -ge "$((original+100))" ]; then
        log_error "API 端口 $original 起的 100 个候选内无可用端口"; return 1
    fi
    [ "$candidate" != "$original" ] || return 0
    # Live dependents retain their startup URL; changing only the API would strand them.
    if pid_file_owns_instance "${API_LOG_DIR}/api.pid" "python.*api_server.py" ||
       pid_file_owns_instance "${API_LOG_DIR}/mcp.pid" "python.*mcp_server.py" ||
       pid_file_owns_instance "${WORKER_LOG_DIR}/watchdog.pid" "tianshu-watchdog" ||
       find_owned_listener "$MCP_PORT" mcp_process_matches >/dev/null ||
       find_owned_listener "$FRONTEND_PORT" frontend_process_matches >/dev/null; then
        log_error "API 端口冲突，但依赖组件仍在运行；请先 stop 整个实例，再 start 自动选端口"; return 1
    fi
    export API_PORT="$candidate"
    log_warn "API 端口 $original 不可用，自动改用 $API_PORT（前端/MCP 自动跟随）"
}

check_disk_headroom() {
    local target_dir="${1:-$INSTANCE_DATA_DIR}"
    local probe="$target_dir"
    while [ ! -d "$probe" ] && [ "$probe" != "/" ] && [ -n "$probe" ]; do
        probe="$(dirname "$probe")"
    done
    [ -d "$probe" ] || return 0
    local avail_kb
    avail_kb="$(df -Pk "$probe" 2>/dev/null | awk 'NR==2 {print $4}')"
    [[ "$avail_kb" =~ ^[0-9]+$ ]] || return 0
    local avail_gb=$((avail_kb / 1024 / 1024))
    local min_gb="${MIN_FREE_DISK_GB:-10}"
    [[ "$min_gb" =~ ^[0-9]+$ ]] || min_gb=10
    if [ "$avail_gb" -lt 2 ]; then
        log_error "磁盘可用空间严重不足: ${probe} 仅剩 ${avail_gb}GB (<2GB)，拒绝启动"
        return 1
    fi
    if [ "$min_gb" -gt 0 ] && [ "$avail_gb" -lt "$min_gb" ]; then
        log_warn "磁盘可用空间低于告警阈值: ${probe} 剩余 ${avail_gb}GB < MIN_FREE_DISK_GB=${min_gb}GB"
    fi
    return 0
}

preflight_start() {
    local target="$1" i port
    command -v setsid >/dev/null || { log_error "缺少 setsid (util-linux)，无法独立托管后台服务"; return 1; }
    validate_active_instance_indices || return 1
    [ -x "$PYTHON_BIN" ] || { log_error "Python 不可执行: $PYTHON_BIN"; return 1; }
    check_disk_headroom "$INSTANCE_DATA_DIR" || return 1
    case "$target" in
        all|vllm|compute)
            if ! external_vllm_enabled; then
                resolve_vllm_bin || return 1
                [ -r "$VLLM_MODEL_PATH/config.json" ] || { log_error "模型不可读: $VLLM_MODEL_PATH"; return 1; }
                for i in $(active_instance_indices); do
                    [ -r "/dev/davinci${i}" ] && [ -w "/dev/davinci${i}" ] || {
                        log_error "NPU ${i} 不存在或当前账户无访问权限"; return 1;
                    }
                done
            fi ;;
    esac
    for port in "$API_PORT" "$MCP_PORT" "$FRONTEND_PORT" "$VLLM_BASE_PORT" "$WORKER_BASE_PORT"; do
        [[ "$port" =~ ^[1-9][0-9]*$ ]] && [ "$port" -le 65535 ] || {
            log_error "无效端口: $port"; return 1;
        }
    done
    case "$target" in
        all|api)
            select_api_port || return 1 ;;
    esac
    case "$target" in
        all|redis)
            if port_in_use "$REDIS_PORT" && ! find_owned_listener "$REDIS_PORT" redis_process_matches >/dev/null; then
                log_error "Redis 端口 $REDIS_PORT 被其他服务占用"; return 1
            fi ;;
    esac
    case "$target" in
        all|frontend)
            if port_in_use "$FRONTEND_PORT" && ! find_owned_listener "$FRONTEND_PORT" frontend_process_matches >/dev/null; then
                log_error "Frontend 端口 $FRONTEND_PORT 被其他服务占用"; return 1
            fi ;;
    esac
    for i in $(active_instance_indices); do
        [ $((VLLM_BASE_PORT + i)) -le 65535 ] && [ $((WORKER_BASE_PORT + i)) -le 65535 ] || return 1
        case "$target" in
            all|worker|compute)
                if port_in_use "$((WORKER_BASE_PORT + i))" && ! worker_is_running "$i"; then
                    log_error "Worker #$i 端口被未托管进程占用"; return 1
                fi ;;
        esac
        case "$target" in
            all|vllm|compute)
                if ! external_vllm_enabled && port_in_use "$((VLLM_BASE_PORT + i))" && ! vllm_is_running "$i"; then
                    log_error "VLLM #$i 端口被未托管进程占用"; return 1
                fi ;;
        esac
    done
    return 0

}

pid_state() {
    local pid="$1"
    local proc_root="${TIANSHU_PROC_ROOT:-/proc}"
    awk '/^State:/ {print $2}' "${proc_root}/${pid}/status" 2>/dev/null
}

pid_start_time() {
    local pid="$1"
    local proc_root="${TIANSHU_PROC_ROOT:-/proc}"
    local stat_file="${proc_root}/${pid}/stat"
    [ -r "$stat_file" ] || return 1
    awk '{print $22}' "$stat_file" 2>/dev/null
}

pid_identity_matches() {
    local pid="$1"
    local expected_start_time="$2"
    local current_start_time
    local state

    current_start_time="$(pid_start_time "$pid")"
    [ -n "$current_start_time" ] && [ "$current_start_time" = "$expected_start_time" ] || return 1
    state="$(pid_state "$pid")"
    [ -n "$state" ] && [ "$state" != "Z" ]
}

pid_matches() {
    local pid="$1"
    local expected="$2"
    local expected_port="${3:-}"
    local cmdline
    local state

    case "$pid" in
        ''|*[!0-9]*) return 1 ;;
    esac

    state="$(pid_state "$pid")"
    [ "$state" = "Z" ] && return 1

    cmdline="$(pid_cmdline "$pid")"
    [ -n "$cmdline" ] || return 1
    printf '%s\n' "$cmdline" | grep -Eq -- "$expected" || return 1
    if [ -n "$expected_port" ]; then
        printf '%s\n' "$cmdline" | grep -Eq -- "(^|[[:space:]])--port[=[:space:]]${expected_port}($|[[:space:]])" || return 1
    fi

    return 0
}

pid_file_matches() {
    local pid_file="$1"
    local expected="$2"
    local expected_port="${3:-}"
    [ -f "$pid_file" ] || return 1
    pid_matches "$(cat "$pid_file" 2>/dev/null)" "$expected" "$expected_port"
}

terminate_pid_file() {
    local pid_file="$1" expected="$2" expected_port="${3:-}" timeout="${4:-5}" owner_check="${5:-pid_owns_instance_data}" pid
    [ -f "$pid_file" ] || return 0
    pid="$(cat "$pid_file" 2>/dev/null)"
    if pid_matches "$pid" "$expected" "$expected_port"; then
        "$owner_check" "$pid" || { log_error "PID $pid 不属于当前账户/实例，拒绝停止"; return 1; }
        kill "$pid" 2>/dev/null || return 1
        for _ in $(seq 1 "$timeout"); do
            pid_matches "$pid" "$expected" "$expected_port" || break
            sleep 1
        done
        if pid_matches "$pid" "$expected" "$expected_port"; then
            kill -9 "$pid" 2>/dev/null || return 1
            sleep 0.1
        fi
        pid_matches "$pid" "$expected" "$expected_port" && { log_error "PID $pid 仍存活"; return 1; }
    fi
    rm -f "$pid_file"
}

# ============================================================================
# 目录初始化
# ============================================================================

init_dirs() {
    mkdir -p "$VLLM_LOG_DIR" "$WORKER_LOG_DIR" "$API_LOG_DIR" "$SCHEDULER_LOG_DIR" "$MERGE_LOG_DIR" \
             "$RUNTIME_CONFIG_DIR" "$OUTPUT_PATH" "$UPLOAD_PATH" \
             "${PROJECT_ROOT}/data/db" "${PROJECT_ROOT}/models" || return 1
    local path
    for path in "$INSTANCE_DATA_DIR" "$LOG_DIR" "$VLLM_LOG_DIR" "$WORKER_LOG_DIR" "$API_LOG_DIR" "$SCHEDULER_LOG_DIR" "$MERGE_LOG_DIR" "$RUNTIME_CONFIG_DIR" "$OUTPUT_PATH" "$UPLOAD_PATH"; do
        [ -w "$path" ] || { log_error "当前账户不可写: $path"; return 1; }
    done
    [ ! -e "$DATABASE_PATH" ] || [ -w "$DATABASE_PATH" ] || { log_error "数据库不可写: $DATABASE_PATH"; return 1; }
}

# ============================================================================
# 实例冲突检测(多实例共享 DATA_ROOT 时,防止不同实例写同一数据目录)
# ============================================================================

check_instance_conflict() {
    local dir="$INSTANCE_DATA_DIR"
    local lockfile="${dir}/.instance.lock"
    local current_host current_boot owner_instance owner_host owner_boot
    current_host="$(hostname)"
    current_boot="$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || echo unknown)"
    mkdir -p "$dir"
    if [ -f "$lockfile" ]; then
        owner_instance="$(sed -n 's/^instance_id=//p' "$lockfile" | head -1)"
        owner_host="$(sed -n 's/^host=//p' "$lockfile" | head -1)"
        owner_boot="$(sed -n 's/^boot_id=//p' "$lockfile" | head -1)"
        # 兼容升级前只有一行 INSTANCE_ID 的锁；本次成功启动会升级格式。
        [ -n "$owner_instance" ] || owner_instance="$(head -1 "$lockfile" 2>/dev/null)"
        if [ -n "$owner_instance" ] && { [ "$owner_instance" != "$INSTANCE_ID" ] ||
           { [ -n "$owner_host" ] && { [ "$owner_host" != "$current_host" ] || [ "$owner_boot" != "$current_boot" ]; }; }; }; then
            log_error "数据目录已被另一服务节点占用,中止启动"
            log_error "  目录: ${dir}"
            log_error "  所有者: ${owner_instance}@${owner_host:-legacy} (boot=${owner_boot:-unknown})"
            log_error "  当前端: ${INSTANCE_ID}@${current_host} (boot=${current_boot})"
            log_error "仅在确认原服务节点已经停止后，才可删除残留锁: $lockfile"
            return 1
        fi
    fi
    printf 'instance_id=%s\nhost=%s\nboot_id=%s\n' "$INSTANCE_ID" "$current_host" "$current_boot" > "$lockfile"
}

release_instance_lock() {
    local lockfile="${INSTANCE_DATA_DIR}/.instance.lock"
    local current_host owner_instance owner_host
    current_host="$(hostname)"
    owner_instance="$(sed -n 's/^instance_id=//p' "$lockfile" 2>/dev/null | head -1)"
    owner_host="$(sed -n 's/^host=//p' "$lockfile" 2>/dev/null | head -1)"
    if [ "$owner_instance" = "$INSTANCE_ID" ] && [ "$owner_host" = "$current_host" ]; then
        rm -f "$lockfile"
    fi
}

# ============================================================================
# CANN / Ascend 环境自动加载
# ============================================================================
# tianshu.sh 启动的所有服务(vllm/api/worker/mcp/scheduler)都依赖 CANN 算子库
# (libopapi.so / libccec.so / libascendcl.so),这些 .so 的路径不在默认 linker
# 搜索路径里,必须 source CANN 的 set_env.sh 让 LD_LIBRARY_PATH 包含
# /usr/local/Ascend/ascend-toolkit/latest/lib64 及 plugin 子目录。
#
# 历史上依赖登录 shell(/etc/profile.d/cann.sh 或 ~/.bashrc)隐式加载,新机器若
# 没配 profile 就会导致 vllm 启动时报:
#   RuntimeError: aclnnXxx ... not in libopapi.so, or libopapi.so not found
# 这里改为显式 source,不再依赖外部 profile 配置;nohup 启动的子进程会继承 export。

ASCEND_SET_ENV="${ASCEND_SET_ENV:-/usr/local/Ascend/ascend-toolkit/set_env.sh}"
# vllm-ascend 的 ATB(Ascend Transformer Boost)库 env;若存在则一并 source
ASCEND_ATB_SET_ENV="${ASCEND_ATB_SET_ENV:-/usr/local/Ascend/nnal/atb/set_env.sh}"

# vllm-ascend 的 custom transformer 算子包路径(包含 aclnnAddRmsNormBias 等融合算子)。
# 这些算子不在 CANN 内置 libopapi.so 里,而是 vllm-ascend 自己编译的 libcust_opapi.so。
# vllm_ascend.__init__ 默认只 export ASCEND_CUSTOM_OPP_PATH,不加 LD_LIBRARY_PATH;
# 在 fusion pass 注册期间(torch.compiler.is_compiling()=True)兜底分支被禁用,
# 导致首次编译时报 "aclnnAddRmsNormBias not in libopapi.so"。这里预先把算子库路径
# 加到 LD_LIBRARY_PATH + ASCEND_CUSTOM_OPP_PATH,绕过兜底依赖。
#
# 候选路径按优先级(运行时选第一个普通用户也能 traverse 的):
#   1) vllm_ascend/_cann_ops_custom/vendors/custom_transformer —— 标准"已安装"位置
#      (root 属主的 .run 安装生成,目录默认 0750;非 root 用户对 [ -d ] 检测会失败)
#   2) csrc/build/_CPack_Packages/.../packages/vendors/custom_transformer —— CPack 打包暂存区
#      (构建副产物,通常 0755 全可读,含同一份 libcust_opapi.so,符号完整)
VLLM_ASCEND_HOME="${VLLM_ASCEND_HOME:-/vllm-workspace/vllm-ascend}"
VLLM_ASCEND_VENDOR_DIR=""
for _cand in \
    "${VLLM_ASCEND_HOME}/vllm_ascend/_cann_ops_custom/vendors/custom_transformer" \
    "${VLLM_ASCEND_HOME}/csrc/build/_CPack_Packages/Linux/External/cann-ops-transformer-custom_linux-aarch64.run/packages/vendors/custom_transformer"
do
    if [ -d "${_cand}/op_api/lib" ]; then
        VLLM_ASCEND_VENDOR_DIR="$_cand"
        break
    fi
done
unset _cand

source_ascend_env() {
    # 跳过重复 source(避免 PATH / LD_LIBRARY_PATH 累积污染)
    if [ -n "${TIANSHU_ASCEND_ENV_LOADED:-}" ]; then
        return 0
    fi

    local found=0
    if [ -f "$ASCEND_SET_ENV" ]; then
        # shellcheck disable=SC1090
        source "$ASCEND_SET_ENV" >/dev/null 2>&1 || true
        found=1
    fi
    # ATB env(vllm-ascend 依赖)—— 若存在则加载
    if [ -f "$ASCEND_ATB_SET_ENV" ]; then
        # shellcheck disable=SC1090
        source "$ASCEND_ATB_SET_ENV" >/dev/null 2>&1 || true
    fi

    # vllm-ascend custom 算子库 —— 让动态链接器在 fusion pass 注册阶段就能
    # 找到 libcust_opapi.so(含 aclnnAddRmsNormBias 等融合算子实现)
    if [ -n "${VLLM_ASCEND_VENDOR_DIR}" ] && [ -d "${VLLM_ASCEND_VENDOR_DIR}/op_api/lib" ]; then
        local vendor_lib_path="${VLLM_ASCEND_VENDOR_DIR}/op_api/lib"
        case ":${LD_LIBRARY_PATH:-}:" in
            *":${vendor_lib_path}:"*) ;;  # 已存在,跳过
            *) export LD_LIBRARY_PATH="${vendor_lib_path}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}" ;;
        esac
        case ":${ASCEND_CUSTOM_OPP_PATH:-}:" in
            *":${VLLM_ASCEND_VENDOR_DIR}:"*) ;;  # 已存在,跳过
            *) export ASCEND_CUSTOM_OPP_PATH="${VLLM_ASCEND_VENDOR_DIR}${ASCEND_CUSTOM_OPP_PATH:+:${ASCEND_CUSTOM_OPP_PATH}}" ;;
        esac
        log_info "vllm-ascend custom 算子库: ${VLLM_ASCEND_VENDOR_DIR}"
    else
        log_warn "vllm-ascend custom 算子库(libcust_opapi.so)未找到可读路径"
        log_warn "若 vllm 启动报 'aclnnAddRmsNormBias not in libopapi.so',请检查 vllm-ascend 安装/权限"
    fi

    if [ "$found" -eq 1 ]; then
        export TIANSHU_ASCEND_ENV_LOADED=1
        log_info "CANN 环境已加载 ($ASCEND_SET_ENV)"
    else
        log_warn "CANN set_env.sh 未找到: $ASCEND_SET_ENV"
        log_warn "若 vllm 启动报 'aclnnXxx not in libopapi.so',请检查 CANN 安装路径"
    fi
}

indexed_env_value() {
    local prefix="$1"
    local index="$2"
    local fallback="$3"
    local name="${prefix}${index}"
    local value="${!name:-}"
    if [ -n "$value" ]; then
        echo "$value"
    else
        echo "$fallback"
    fi
}

vllm_gpu_memory_utilization_for() {
    indexed_env_value "VLLM_GPU_MEMORY_UTILIZATION_NPU" "$1" "$VLLM_GPU_MEMORY_UTILIZATION"
}

vllm_performance_mode_for() {
    indexed_env_value "VLLM_PERFORMANCE_MODE_NPU" "$1" "$VLLM_PERFORMANCE_MODE"
}

vllm_max_num_batched_tokens_for() {
    indexed_env_value "VLLM_MAX_NUM_BATCHED_TOKENS_NPU" "$1" "$VLLM_MAX_NUM_BATCHED_TOKENS"
}

worker_runtime_config_file() { echo "${RUNTIME_CONFIG_DIR}/worker_${1}.env"; }

worker_config_revision_for() {
    local config_file
    config_file="$(worker_runtime_config_file "$1")"
    [ -f "$config_file" ] || { echo "none"; return 0; }
    cksum "$config_file" 2>/dev/null | awk '{print $1}'
}

worker_runtime_config_value() {
    local index="$1"
    local wanted="$2"
    local config_file name value
    config_file="$(worker_runtime_config_file "$index")"
    [ -f "$config_file" ] || return 1
    while IFS="=" read -r name value; do
        case "$name" in
            MINERU_HYBRID_BATCH_RATIO|MAX_CONCURRENT_TASKS) ;;
            *) continue ;;
        esac
        [ "$name" = "$wanted" ] || continue
        case "$name:$value" in
            MINERU_HYBRID_BATCH_RATIO:1|MINERU_HYBRID_BATCH_RATIO:2|MINERU_HYBRID_BATCH_RATIO:4|MINERU_HYBRID_BATCH_RATIO:8) echo "$value"; return 0 ;;
            MAX_CONCURRENT_TASKS:*)
                case "$value" in ""|*[!0-9]*) return 1 ;; esac
                [ "$value" -ge 1 ] && [ "$value" -le 16 ] || return 1
                echo "$value"
                return 0
                ;;
        esac
    done < "$config_file"
    return 1
}

worker_hybrid_batch_ratio_valid() {
    case "$1" in 1|2|4|8) return 0 ;; *) return 1 ;; esac
}

worker_hybrid_batch_ratio_for() {
    local index="$1"
    local value
    if value="$(worker_runtime_config_value "$index" "MINERU_HYBRID_BATCH_RATIO")"; then
        worker_hybrid_batch_ratio_valid "$value" || return 1
        echo "$value"
        return 0
    fi
    value="$(indexed_env_value "MINERU_HYBRID_BATCH_RATIO_WORKER" "$index" "${MINERU_HYBRID_BATCH_RATIO:-}")"
    [ -n "$value" ] || return 1
    worker_hybrid_batch_ratio_valid "$value" || return 1
    echo "$value"
}

worker_max_concurrent_tasks_for() {
    worker_runtime_config_value "$1" "MAX_CONCURRENT_TASKS" || indexed_env_value "MAX_CONCURRENT_TASKS_WORKER" "$1" "${MAX_CONCURRENT_TASKS:-8}"
}

configure_worker_instance() {
    local i="$1"
    shift || true
    local ratio=""
    local max_tasks=""
    worker_index_valid "$i" || { log_error "无效 Worker 编号: $i"; return 1; }
    while [ "$#" -gt 0 ]; do
        case "$1" in
            --hybrid-batch-ratio) ratio="$2"; shift 2 ;;
            --max-concurrent-tasks) max_tasks="$2"; shift 2 ;;
            *) log_error "未知 configure worker 参数: $1"; return 1 ;;
        esac
    done
    case "$ratio" in 1|2|4|8) ;; *) log_error "--hybrid-batch-ratio 仅允许 1|2|4|8"; return 1 ;; esac
    case "$max_tasks" in ""|*[!0-9]*) log_error "--max-concurrent-tasks 需要 1..16"; return 1 ;; esac
    [ "$max_tasks" -ge 1 ] && [ "$max_tasks" -le 16 ] || { log_error "--max-concurrent-tasks 需要 1..16"; return 1; }

    mkdir -p "$RUNTIME_CONFIG_DIR"
    local config_file tmp_file
    config_file="$(worker_runtime_config_file "$i")"
    tmp_file="${config_file}.tmp.$$"
    {
        printf "MINERU_HYBRID_BATCH_RATIO=%s\n" "$ratio"
        printf "MAX_CONCURRENT_TASKS=%s\n" "$max_tasks"
    } > "$tmp_file" || return 1
    chmod 600 "$tmp_file" 2>/dev/null || true
    mv "$tmp_file" "$config_file"
    log_info "Worker #${i} runtime config saved: $config_file (revision $(worker_config_revision_for "$i"))"
}

vllm_index_valid() {
    local index="$1"
    case "$index" in
        ''|*[!0-9]*) return 1 ;;
    esac
    [ "$index" -ge 0 ] && [ "$index" -lt "$VLLM_NUM_INSTANCES" ]
}

vllm_pid_file() { echo "${VLLM_LOG_DIR}/vllm_npu${1}.pid"; }
vllm_expected_cmd() { echo "vllm.*serve.*${VLLM_MODEL_PATH}"; }

external_vllm_enabled() { [ -n "$MINERU_VLLM_API_LIST" ]; }

external_vllm_endpoints() {
    "$PYTHON_BIN" -c '
import json, sys
endpoints = json.loads(sys.argv[1])
if not isinstance(endpoints, list) or not endpoints or not all(isinstance(x, str) and x.startswith(("http://", "https://")) for x in endpoints):
    raise SystemExit("MINERU_VLLM_API_LIST must be a non-empty JSON array of http(s) URLs")
print("\n".join(x.rstrip("/") for x in endpoints))
' "$MINERU_VLLM_API_LIST"
}

external_vllm_http_ready() {
    local endpoints endpoint
    endpoints="$(external_vllm_endpoints)" || return 1
    local ready=1
    while IFS= read -r endpoint; do
        curl -fsS --max-time "${1:-$SUPERVISOR_HEALTH_PROBE_TIMEOUT_SECONDS}" "${endpoint}/models" > /dev/null 2>&1 && ready=0
    done <<< "$endpoints"
    return "$ready"
}

vllm_http_ready() {
    local index="$1"
    local timeout="${2:-$SUPERVISOR_HEALTH_PROBE_TIMEOUT_SECONDS}"
    vllm_index_valid "$index" || return 1
    local port=$((VLLM_BASE_PORT + index))
    curl -fsS --max-time "$timeout" "http://localhost:${port}/v1/models" > /dev/null 2>&1
}

vllm_http_healthy() {
    local index="$1"
    local timeout="${2:-$SUPERVISOR_HEALTH_PROBE_TIMEOUT_SECONDS}"
    vllm_index_valid "$index" || return 1
    local port=$((VLLM_BASE_PORT + index))
    curl -fsS --max-time "$timeout" "http://localhost:${port}/health" > /dev/null 2>&1
}

vllm_is_running() {
    local index="$1"
    local port=$((VLLM_BASE_PORT + index))
    pid_file_owns_instance "$(vllm_pid_file "$index")" "$(vllm_expected_cmd)" "$port"
}

wait_vllm_instance_ready() {
    local index="$1"
    local timeout="${2:-$VLLM_READY_TIMEOUT}"
    local elapsed=0

    while [ "$elapsed" -lt "$timeout" ]; do
        vllm_is_running "$index" || return 1
        if vllm_http_ready "$index"; then
            return 0
        fi
        sleep 10
        elapsed=$((elapsed + 10))
    done
    return 1
}

start_vllm_instance() {
    local i="$1"
    vllm_index_valid "$i" || { log_error "无效 VLLM 编号: $i"; return 1; }
    instance_index_active "$i" || { log_error "VLLM #${i} 未包含在 MINERU_ACTIVE_INSTANCE_INDICES=${MINERU_ACTIVE_INSTANCE_INDICES}"; return 1; }

    local port=$((VLLM_BASE_PORT + i))
    local log_file="${VLLM_LOG_DIR}/vllm_npu${i}_port${port}.log"
    local pid_file
    pid_file="$(vllm_pid_file "$i")"
    local gpu_memory_utilization
    local performance_mode
    local max_num_batched_tokens
    gpu_memory_utilization="$(vllm_gpu_memory_utilization_for "$i")"
    performance_mode="$(vllm_performance_mode_for "$i")"
    max_num_batched_tokens="$(vllm_max_num_batched_tokens_for "$i")"

    mkdir -p "$VLLM_LOG_DIR"
    if vllm_is_running "$i" && vllm_http_ready "$i"; then
        log_info "VLLM #${i} (NPU=${i}, Port=${port}) 已在运行"
        return 0
    fi
    if vllm_is_running "$i"; then
        log_info "VLLM #${i} (NPU=${i}, Port=${port}) 进程存在但端口未就绪,等待中"
        wait_vllm_instance_ready "$i" "$VLLM_READY_TIMEOUT"
        return $?
    fi
    if port_in_use "$port"; then
        log_error "端口 ${port} 被非本实例 vLLM 占用，拒绝接管"; return 1
    fi
    resolve_vllm_bin || return 1
    rm -f "$pid_file"

    log_info "启动 VLLM #${i}: NPU=${i}, Port=${port}"

    local triton_cache_dir="${TRITON_CACHE_ROOT}/npu${i}"
    local vllm_tmp_dir="${VLLM_TMP_ROOT}/npu${i}"
    local vllm_cache_dir="${VLLM_CACHE_ROOT}/npu${i}"
    mkdir -p "$triton_cache_dir" "$vllm_tmp_dir" "$vllm_cache_dir" || return 1
    rotate_log_if_large "$log_file"

    nohup setsid bash -lc "
        [ -f '${ASCEND_SET_ENV}' ] && source '${ASCEND_SET_ENV}' >/dev/null 2>&1 || true
        [ -f '${ASCEND_ATB_SET_ENV}' ] && source '${ASCEND_ATB_SET_ENV}' >/dev/null 2>&1 || true
        if [ -d '${VLLM_ASCEND_VENDOR_DIR}/op_api/lib' ]; then
            case \":\$LD_LIBRARY_PATH:\" in
                *\":${VLLM_ASCEND_VENDOR_DIR}/op_api/lib:\"*) ;;
                *) export LD_LIBRARY_PATH='${VLLM_ASCEND_VENDOR_DIR}/op_api/lib':\$LD_LIBRARY_PATH ;;
            esac
            case \":\$ASCEND_CUSTOM_OPP_PATH:\" in
                *\":${VLLM_ASCEND_VENDOR_DIR}:\"*) ;;
                *) export ASCEND_CUSTOM_OPP_PATH='${VLLM_ASCEND_VENDOR_DIR}':\$ASCEND_CUSTOM_OPP_PATH ;;
            esac
        fi
        export ASCEND_VISIBLE_DEVICES='${i}'
        export ASCEND_RT_VISIBLE_DEVICES='${i}'
        export DEVICE_ID=0
        export ASCEND_DEVICE_ID=0
        export TRITON_CACHE_DIR='${triton_cache_dir}'
        export VLLM_CACHE_ROOT='${vllm_cache_dir}'
        export TMPDIR='${vllm_tmp_dir}'
        exec '${VLLM_BIN}' serve '${VLLM_MODEL_PATH}' \
            --host 0.0.0.0 \
            --tensor-parallel-size 1 \
            --port ${port} \
            --max-model-len ${VLLM_MAX_MODEL_LEN} \
            --gpu-memory-utilization ${gpu_memory_utilization} \
            --performance-mode ${performance_mode} \
            --max-num-batched-tokens ${max_num_batched_tokens} \
            --dtype float16 \
            --trust-remote-code
    " >> "$log_file" 2>&1 &

    local pid=$!
    echo "$pid" > "$pid_file"
    sleep 2

    if ! pid_matches "$pid" "$(vllm_expected_cmd)" "$port"; then
        log_error "VLLM #${i} 启动失败，查看: $log_file"
        rm -f "$pid_file"
        return 1
    fi

    log_info "VLLM #${i} 已启动 (PID: $pid)，等待健康检查"
    if wait_vllm_instance_ready "$i" "$VLLM_READY_TIMEOUT"; then
        log_info "VLLM #${i} 就绪"
        return 0
    fi
    log_warn "VLLM #${i} 健康检查超时(${VLLM_READY_TIMEOUT}s)，可能仍在初始化"
    return 1
}

stop_vllm_process_tree() {
    local pid_file="$1"
    local port="$2"
    local timeout="${3:-5}"
    local parent_pid=""
    local descendant_pids=""
    local descendant_identities=""
    local identity start_time pid survivors

    if [ -f "$pid_file" ]; then
        parent_pid="$(cat "$pid_file" 2>/dev/null)"
    fi

    if pid_matches "$parent_pid" "$(vllm_expected_cmd)" "$port"; then
        pid_owns_instance_data "$parent_pid" || { log_error "PID $parent_pid 不属于当前账户/实例，拒绝停止"; return 1; }
        descendant_pids="$(worker_descendant_pids "$parent_pid")"
        for pid in $descendant_pids; do
            start_time="$(pid_start_time "$pid")"
            [ -n "$start_time" ] || continue
            descendant_identities="$descendant_identities $pid:$start_time"
        done
        kill "$parent_pid" 2>/dev/null || true

        for _ in $(seq 1 "$timeout"); do
            pid_matches "$parent_pid" "$(vllm_expected_cmd)" "$port" || break
            sleep 1
        done
        if pid_matches "$parent_pid" "$(vllm_expected_cmd)" "$port"; then
            kill -9 "$parent_pid" 2>/dev/null || true
        fi

        for identity in $descendant_identities; do
            pid="${identity%%:*}"
            start_time="${identity#*:}"
            pid_identity_matches "$pid" "$start_time" && kill "$pid" 2>/dev/null || true
        done
        for _ in $(seq 1 "$timeout"); do
            survivors=""
            for identity in $descendant_identities; do
                pid="${identity%%:*}"
                start_time="${identity#*:}"
                pid_identity_matches "$pid" "$start_time" && survivors="$survivors $pid"
            done
            [ -z "$survivors" ] && break
            sleep 1
        done
        for identity in $descendant_identities; do
            pid="${identity%%:*}"
            start_time="${identity#*:}"
            pid_identity_matches "$pid" "$start_time" && kill -9 "$pid" 2>/dev/null || true
        done
        survivors=""
        for identity in $descendant_identities; do
            pid="${identity%%:*}"
            start_time="${identity#*:}"
            pid_identity_matches "$pid" "$start_time" && survivors="$survivors $pid"
        done
        if [ -n "$survivors" ]; then
            log_error "VLLM Port ${port} 停止后仍存在已捕获子孙进程: ${survivors}"
            return 1
        fi
    fi

    if pid_matches "$parent_pid" "$(vllm_expected_cmd)" "$port" || port_in_use "$port"; then
        log_error "VLLM Port $port 仍有进程或监听者，保留 PID 文件"; return 1
    fi
    rm -f "$pid_file"
    return 0
}

stop_vllm_instance() {
    local i="$1"
    vllm_index_valid "$i" || { log_error "无效 VLLM 编号: $i"; return 1; }
    local port=$((VLLM_BASE_PORT + i))
    local pid_file
    pid_file="$(vllm_pid_file "$i")"
    mkdir -p "$VLLM_LOG_DIR"
    if ! stop_vllm_process_tree "$pid_file" "$port"; then
        log_error "VLLM #${i} (Port ${port}) 停止失败；仍有已捕获子孙进程存活"
        return 1
    fi
    log_info "VLLM #${i} (Port ${port}) 已停止"
}

# ============================================================================
# VLLM 服务管理
# ============================================================================

start_vllm() {
    if external_vllm_enabled; then
        external_vllm_http_ready || { log_error "外部 VLLM 无可用端点或配置无效"; return 1; }
        log_info "使用平台托管的外部 VLLM，跳过本地启动"
        return 0
    fi
    validate_active_instance_indices || return 1
    log_step "启动 VLLM 服务 (激活实例: ${MINERU_ACTIVE_INSTANCE_INDICES})"
    local i started=0 failed=0 expected=0
    local indices
    indices="$(selected_instance_indices "${1:-}")" || return 1
    for i in $indices; do
        expected=$((expected + 1))
        if start_vllm_instance "$i"; then started=$((started + 1)); else failed=$((failed + 1)); fi
    done
    log_info "VLLM 启动完成: ${started}/${expected}"
    [ "$failed" -eq 0 ]
}

stop_vllm() {
    external_vllm_enabled && { log_info "外部 VLLM 由平台托管，跳过停止"; return 0; }
    local i rc=0
    for i in $(active_instance_indices); do stop_vllm_instance "$i" || rc=1; done
    return "$rc"
}

status_vllm() {
    if external_vllm_enabled; then
        echo -e "${CYAN}VLLM 服务 (平台托管)${NC}"
        if external_vllm_http_ready; then
            echo "  ✅ 外部端点至少一个可用"
            return 0
        fi
        echo "  ❌ 外部端点未全部就绪或配置无效"
        return 1
    fi
    echo -e "${CYAN}VLLM 服务 (激活: ${MINERU_ACTIVE_INSTANCE_INDICES})${NC}"
    local i port pid_file running=0 required=0 failed=0
    for i in $(seq 0 $((VLLM_NUM_INSTANCES - 1))); do
        port=$((VLLM_BASE_PORT + i)); pid_file="${VLLM_LOG_DIR}/vllm_npu${i}.pid"
        if ! instance_index_active "$i"; then
            echo "  ⏹️  NPU ${i} (Port ${port}) - 未配置"
        elif vllm_is_running "$i"; then
            required=$((required + 1))
            if vllm_http_ready "$i"; then
                echo "  ✅ NPU ${i} (Port ${port}) - 运行中"; running=$((running + 1))
            else
                echo "  ⏳ NPU ${i} (Port ${port}) - 初始化中"; failed=1
            fi
        else
            required=$((required + 1)); failed=1
            echo "  ❌ NPU ${i} (Port ${port}) - 已停止或 PID 身份不匹配"
        fi
    done
    echo "  运行中: ${running}/${required} 个激活实例"
    return "$failed"
}

port_in_use() {
    ss -ltn 2>/dev/null | awk -v p=":${1}" '$4 ~ (p "$" ) {found=1} END {exit !found}'
}

port_listener_pids() {
    local port="$1"
    if command -v ss >/dev/null 2>&1; then
        ss -ltnp 2>/dev/null | awk -v p=":${port}" '$4 ~ (p "$") {print}' | sed -n 's/.*pid=\([0-9][0-9]*\).*/\1/p' | sort -u
    elif command -v lsof >/dev/null 2>&1; then
        lsof -nP -t -iTCP:"$port" -sTCP:LISTEN 2>/dev/null | sort -u
    fi
}

api_process_matches() {
    local pid="$1"
    pid_matches "$pid" "python.*api_server.py" && pid_owns_instance_data "$pid" &&
        pid_env_matches "$pid" UPLOAD_PATH "$UPLOAD_PATH" && pid_env_matches "$pid" API_PORT "$API_PORT"
}

mcp_process_matches() {
    local pid="$1"
    pid_matches "$pid" "python.*mcp_server.py" && pid_owns_instance_data "$pid" &&
        pid_env_matches "$pid" MCP_PORT "$MCP_PORT"
}

find_owned_listener() {
    local port="$1" matcher="$2" pid
    for pid in $(port_listener_pids "$port"); do
        "$matcher" "$pid" && { echo "$pid"; return 0; }
    done
    return 1
}

terminate_owned_listener() {
    local port="$1" matcher="$2" label="$3" pid elapsed
    pid="$(find_owned_listener "$port" "$matcher")" || return 0
    kill "$pid" 2>/dev/null || return 1
    elapsed=0
    while "$matcher" "$pid" && [ "$elapsed" -lt 10 ]; do sleep 1; elapsed=$((elapsed + 1)); done
    if "$matcher" "$pid"; then kill -9 "$pid" 2>/dev/null || true; fi
    if "$matcher" "$pid"; then log_error "${label} PID ${pid} 停止失败"; return 1; fi
}

# ============================================================================
# API Server 管理
# ============================================================================

start_api() {
    log_step "启动 API Server (端口 ${API_PORT})"
    local pid_file="${API_LOG_DIR}/api.pid" log_file="${API_LOG_DIR}/api.log" pid
    if [ -f "$pid_file" ] && api_process_matches "$(cat "$pid_file" 2>/dev/null)"; then
        log_info "API Server 已在运行 (PID: $(cat "$pid_file"))"
        api_http_ready "$API_PORT"
        return $?
    fi
    rm -f "$pid_file"
    if pid="$(find_owned_listener "$API_PORT" api_process_matches)"; then
        echo "$pid" > "$pid_file"
        log_warn "API Server PID 文件已修复，接管现有目标进程 (PID: $pid)"
        api_http_ready "$API_PORT"
        return $?
    fi
    if [ -n "$(port_listener_pids "$API_PORT")" ]; then
        log_error "端口 ${API_PORT} 已被非本实例 API 进程占用，拒绝启动"; return 1
    fi
    cd "$BACKEND_DIR" || return 1
    rotate_log_if_large "$log_file"
    DATABASE_PATH="$DATABASE_PATH" OUTPUT_PATH="$OUTPUT_PATH" UPLOAD_PATH="$UPLOAD_PATH" API_PORT="$API_PORT" \
    SERVE_STATIC_FRONTEND="$SERVE_STATIC_FRONTEND" FRONTEND_DIST_DIR="$FRONTEND_DIST_DIR" \
    JWT_EXPIRE_MINUTES="$JWT_EXPIRE_MINUTES" REDIS_QUEUE_ENABLED="$REDIS_QUEUE_ENABLED" REDIS_HOST="$REDIS_HOST" \
    REDIS_PORT="$REDIS_PORT" REDIS_DB="$REDIS_DB" REDIS_PASSWORD="$REDIS_PASSWORD" REDIS_QUEUE_KEY="$REDIS_QUEUE_KEY" \
    REDIS_PROCESSING_KEY="$REDIS_PROCESSING_KEY" REDIS_CLAIM_MAINTENANCE_KEY="$REDIS_CLAIM_MAINTENANCE_KEY" \
    REDIS_CLAIM_PAUSE_KEY="$REDIS_CLAIM_PAUSE_KEY" SQLITE_QUEUE_FALLBACK="$SQLITE_QUEUE_FALLBACK" \
    REDIS_TASK_TIMEOUT="$REDIS_TASK_TIMEOUT" nohup setsid "$PYTHON_BIN" api_server.py >> "$log_file" 2>&1 &
    pid=$!; echo "$pid" > "$pid_file"
    for _ in $(seq 1 30); do
        if api_process_matches "$pid" && api_http_ready "$API_PORT"; then
            log_info "API Server 就绪 (PID: $pid, 端口 ${API_PORT})"; return 0
        fi
        # nohup/setsid may not have execed Python yet; readiness still requires full identity.
        kill -0 "$pid" 2>/dev/null || break
        sleep 2
    done
    log_error "API Server 启动失败或身份校验未通过，查看: $log_file"; return 1
}

stop_api() {
    log_step "停止 API Server"
    local pid_file="${API_LOG_DIR}/api.pid" pid
    if [ -f "$pid_file" ] && api_process_matches "$(cat "$pid_file" 2>/dev/null)"; then
        terminate_pid_file "$pid_file" "python.*api_server.py" || return 1
    else
        rm -f "$pid_file"
        terminate_owned_listener "$API_PORT" api_process_matches "API Server" || return 1
    fi
    log_info "API Server 已停止"
}

status_api() {
    echo -e "${CYAN}API Server (端口 ${API_PORT})${NC}"
    local pid_file="${API_LOG_DIR}/api.pid" pid
    if [ -f "$pid_file" ] && api_process_matches "$(cat "$pid_file" 2>/dev/null)"; then
        pid="$(cat "$pid_file")"
        if api_http_ready "$API_PORT"; then
            echo "  ✅ 运行中 (PID: ${pid}) - http://localhost:${API_PORT}/docs"; return 0
        fi
        echo "  ⚠️  目标进程存在但健康检查失败 (PID: ${pid})"; return 1
    fi
    if pid="$(find_owned_listener "$API_PORT" api_process_matches)"; then
        echo "  ⚠️  目标进程运行中但 PID 文件缺失/失效 (PID: ${pid})；执行 start api 可接管"; return 1
    fi
    if [ -n "$(port_listener_pids "$API_PORT")" ]; then
        echo "  ⚠️  端口被非本实例进程占用"; return 1
    fi
    echo "  ❌ 未运行"; return 1
}

# ============================================================================
# MCP Server 管理
# ============================================================================

start_mcp() {
    log_step "启动 MCP Server (端口 ${MCP_PORT})"

    local pid_file="${API_LOG_DIR}/mcp.pid"
    local log_file="${API_LOG_DIR}/mcp.log"

    # 跳过已运行的实例
    if pid_file_owns_instance "$pid_file" "python.*mcp_server.py"; then
        log_info "MCP Server 已在运行 (PID: $(cat "$pid_file"))"
        return 0
    fi

    cd "$BACKEND_DIR"

    rotate_log_if_large "$log_file"
    INSTANCE_ID="$INSTANCE_ID" \
    DATABASE_PATH="$DATABASE_PATH" \
    OUTPUT_PATH="$OUTPUT_PATH" \
    API_BASE_URL="http://localhost:${API_PORT}" \
    MCP_PORT="$MCP_PORT" \
    MCP_HOST="0.0.0.0" \
    TIANSHU_API_VERSION="$TIANSHU_API_VERSION" \
    TIANSHU_RELEASE_VERSION="$TIANSHU_RELEASE_VERSION" \
    TIANSHU_GIT_COMMIT="$TIANSHU_GIT_COMMIT" \
    TIANSHU_GIT_DIRTY="$TIANSHU_GIT_DIRTY" \
    TIANSHU_BUILD_TIME="$TIANSHU_BUILD_TIME" \
    nohup setsid ${PYTHON_BIN} mcp_server.py >> "$log_file" 2>&1 &

    local pid=$!
    echo "$pid" > "$pid_file"
    log_info "MCP Server 启动中 (PID: $pid)..."

    sleep 3

    if pid_matches "$pid" "python.*mcp_server.py"; then
        log_info "MCP Server 就绪 - http://0.0.0.0:${MCP_PORT}/sse (health: /health)"
    else
        log_error "MCP Server 启动失败，查看: $log_file"
        return 1
    fi
}

stop_mcp() {
    log_step "停止 MCP Server"

    local pid_file="${API_LOG_DIR}/mcp.pid"
    if [ -f "$pid_file" ]; then
        terminate_pid_file "$pid_file" "python.*mcp_server.py" || return 1
    fi
    log_info "MCP Server 已停止"
}

status_mcp() {
    echo -e "${CYAN}MCP Server (端口 ${MCP_PORT})${NC}"
    local pid_file="${API_LOG_DIR}/mcp.pid" pid
    pid="$(cat "$pid_file" 2>/dev/null)"
    if mcp_process_matches "$pid" && curl -fsS --max-time 5 "http://localhost:${MCP_PORT}/health" >/dev/null 2>&1; then
        echo "  ✅ 运行中 (PID: ${pid}) - http://0.0.0.0:${MCP_PORT}/sse (health: /health)"; return 0
    fi
    echo "  ❌ 未运行或进程实例身份不匹配"; return 1
}

# ============================================================================
# Worker 管理
# ============================================================================

worker_index_valid() {
    local index="$1"
    case "$index" in
        ''|*[!0-9]*) return 1 ;;
    esac
    [ "$index" -ge 0 ] && [ "$index" -lt "$WORKER_NUM_INSTANCES" ]
}

worker_pid_file() { echo "${WORKER_LOG_DIR}/worker_${1}.pid"; }
worker_drain_file() { echo "${WORKER_RUNTIME_DIR}/worker_${1}.drain"; }
worker_activity_dir() { echo "${WORKER_RUNTIME_DIR}/worker_${1}_activity"; }
worker_disabled_file() { echo "${WORKER_RUNTIME_DIR}/worker_${1}.disabled"; }
worker_expected_cmd() { echo "python.*litserve_worker.py"; }
compute_supervisor_expected_cmd() { echo "tianshu.sh[[:space:]]+supervise[[:space:]]+compute[[:space:]]+${1}"; }
compute_supervisor_pid_file() { echo "${WORKER_RUNTIME_DIR}/compute_${1}.supervisor.pid"; }
compute_supervisor_heartbeat_file() { echo "${WORKER_RUNTIME_DIR}/compute_${1}.supervisor.heartbeat"; }
worker_restart_request_file() { echo "${WORKER_RUNTIME_DIR}/worker_${1}.restart.request"; }
worker_restart_ack_file() { echo "${WORKER_RUNTIME_DIR}/worker_${1}.restart.ack"; }

compute_supervisor_is_running() {
    local i="$1"
    local pid_file pid
    pid_file="$(compute_supervisor_pid_file "$i")"
    [ -f "$pid_file" ] || return 1
    pid="$(cat "$pid_file" 2>/dev/null)"
    pid_matches "$pid" "$(compute_supervisor_expected_cmd "$i")"
}

write_compute_supervisor_state() {
    local i="$1"
    mkdir -p "$WORKER_RUNTIME_DIR"
    printf "%s\n" "$$" > "$(compute_supervisor_pid_file "$i")"
    date +%s > "$(compute_supervisor_heartbeat_file "$i")"
}

write_supervised_worker_restart_ack() {
    local i="$1"
    local revision="$2"
    local status="$3"
    local message="$4"
    local ack_file tmp_file
    ack_file="$(worker_restart_ack_file "$i")"
    tmp_file="${ack_file}.tmp.$$"
    {
        printf "%s\n" "$revision"
        printf "%s\n" "$status"
        printf "%s\n" "$(date +%s)"
        printf "%s\n" "$message"
    } > "$tmp_file" || return 1
    mv "$tmp_file" "$ack_file"
}

request_supervised_worker_restart() {
    local i="$1"
    local force="$2"
    local timeout="${SUPERVISED_WORKER_RESTART_TIMEOUT_SECONDS:-600}"
    local revision="$(date +%s)-$$"
    local request_file ack_file tmp_file elapsed ack_revision ack_status
    request_file="$(worker_restart_request_file "$i")"
    ack_file="$(worker_restart_ack_file "$i")"
    mkdir -p "$WORKER_RUNTIME_DIR"
    rm -f "$ack_file"
    tmp_file="${request_file}.tmp.$$"
    {
        printf "%s\n" "$revision"
        printf "%s\n" "$force"
        printf "%s\n" "$(date +%s)"
    } > "$tmp_file" || return 1
    mv "$tmp_file" "$request_file"
    log_info "Worker #${i} restart requested via compute supervisor (revision ${revision})"
    elapsed=0
    while [ "$elapsed" -lt "$timeout" ]; do
        if [ -f "$ack_file" ]; then
            ack_revision="$(sed -n "1p" "$ack_file" 2>/dev/null)"
            ack_status="$(sed -n "2p" "$ack_file" 2>/dev/null)"
            if [ "$ack_revision" = "$revision" ]; then
                if [ "$ack_status" = "ok" ]; then
                    log_info "Worker #${i} supervised restart acknowledged (revision ${revision})"
                    return 0
                fi
                log_error "Worker #${i} supervised restart failed (revision ${revision})"
                return 1
            fi
        fi
        sleep 1
        elapsed=$((elapsed + 1))
    done
    log_error "Worker #${i} supervised restart timed out after ${timeout}s; no direct fallback attempted"
    return 1
}

handle_supervised_worker_restart_request() {
    local i="$1"
    local request_file revision force ack_revision
    request_file="$(worker_restart_request_file "$i")"
    [ -f "$request_file" ] || return 0
    revision="$(sed -n "1p" "$request_file" 2>/dev/null)"
    force="$(sed -n "2p" "$request_file" 2>/dev/null)"
    [ -n "$revision" ] || return 0
    if [ -f "$(worker_restart_ack_file "$i")" ]; then
        ack_revision="$(sed -n "1p" "$(worker_restart_ack_file "$i")" 2>/dev/null)"
        [ "$ack_revision" = "$revision" ] && return 0
    fi
    log_info "Compute #${i} supervisor handling Worker restart request (revision ${revision})"
    drain_worker_instance "$i" "${DRAIN_WAIT_SECONDS:-300}"
    local drain_rc=$?
    if [ "$drain_rc" -ne 0 ] && [ "$force" != "--force" ] && [ "${DRAIN_FORCE_STOP:-false}" != "true" ]; then
        write_supervised_worker_restart_ack "$i" "$revision" "failed" "drain-not-complete" || true
        return 0
    fi
    stop_worker_instance "$i" || { write_supervised_worker_restart_ack "$i" "$revision" "failed" "stop-failed" || true; return 75; }
    start_worker_instance "$i" || { write_supervised_worker_restart_ack "$i" "$revision" "failed" "start-failed" || true; return 75; }
    worker_pid="$(cat "$(worker_pid_file "$i")" 2>/dev/null)"
    if ! wait_worker_instance_ready "$i" "$WORKER_READY_TIMEOUT"; then
        write_supervised_worker_restart_ack "$i" "$revision" "failed" "worker-not-ready" || true
        log_warn "Compute #${i} supervisor restarted Worker PID ${worker_pid}, but it did not become ready within ${WORKER_READY_TIMEOUT}s"
        return 75
    fi
    worker_health_failures=0
    last_health_check="$(date +%s)"
    write_supervised_worker_restart_ack "$i" "$revision" "ok" "worker-pid=${worker_pid}" || true
    log_info "Compute #${i} supervisor restarted ready Worker PID ${worker_pid} without replacing VLLM PID ${vllm_pid}"
}


worker_vllm_api_list() {
    local index="$1"
    if external_vllm_enabled; then
        echo "$MINERU_VLLM_API_LIST"
        return 0
    fi
    if [ "${VLLM_ENDPOINT_STRATEGY:-local}" = "ring3" ]; then
        local out="["
        local sep=""
        for n in $(active_instance_indices); do
            out="${out}${sep}\"http://localhost:$((VLLM_BASE_PORT + n))/v1\""
            sep=","
        done
        echo "${out}]"
    else
        echo "[\"http://localhost:$((VLLM_BASE_PORT + index))/v1\"]"
    fi
}

worker_is_running() {
    local index="$1"
    local port=$((WORKER_BASE_PORT + index))
    local pid
    pid="$(cat "$(worker_pid_file "$index")" 2>/dev/null)"
    pid_matches "$pid" "$(worker_expected_cmd)" "$port" && pid_owns_instance_data "$pid"
}

pid_exists() {
    local pid="$1"
    case "$pid" in
        ''|*[!0-9]*) return 1 ;;
    esac
    [ -n "$(pid_state "$pid")" ]
}

worker_descendant_pids() {
    local root_pid="$1"
    ps -eo pid=,ppid= 2>/dev/null | awk -v root="$root_pid" '
        { children[$2] = children[$2] " " $1 }
        function walk(parent, parts, count, i, child) {
            count = split(children[parent], parts, " ")
            for (i = 1; i <= count; i++) {
                child = parts[i]
                if (child == "") {
                    continue
                }
                walk(child)
                print child
            }
        }
        END { walk(root) }
    '
}

worker_candidate_pids() {
    local proc_root="${TIANSHU_PROC_ROOT:-/proc}"
    local proc_dir

    if [ "$proc_root" != "/proc" ]; then
        for proc_dir in "$proc_root"/[0-9]*; do
            [ -d "$proc_dir" ] && echo "${proc_dir##*/}"
        done
        return 0
    fi

    pgrep -f '[l]itserve_worker.py' 2>/dev/null || true
}

worker_matching_pids_for_port() {
    local port="$1"
    local pid
    while read -r pid; do
        pid_matches "$pid" "$(worker_expected_cmd)" "$port" && pid_owns_instance_data "$pid" && echo "$pid"
    done < <(worker_candidate_pids)
}

stop_worker_process_tree() {
    local pid_file="$1"
    local port="$2"
    local timeout="${3:-5}"
    local parent_pid=""
    local descendant_pids=""
    local descendant_identities=""
    local identity
    local start_time
    local pid
    local survivors

    if [ -f "$pid_file" ]; then
        parent_pid="$(cat "$pid_file" 2>/dev/null)"
    fi

    if pid_matches "$parent_pid" "$(worker_expected_cmd)" "$port"; then
        pid_owns_instance_data "$parent_pid" || { log_error "PID $parent_pid 不属于当前账户/实例，拒绝停止"; return 1; }
        descendant_pids="$(worker_descendant_pids "$parent_pid")"
        for pid in $descendant_pids; do
            start_time="$(pid_start_time "$pid")"
            [ -n "$start_time" ] || continue
            descendant_identities="$descendant_identities $pid:$start_time"
        done
        # Signal the LitServe parent process first so its monitoring thread and SyncManager
        # can tear down cleanly without BrokenPipeError tracebacks; signal any lingering
        # descendants only if they survive the initial graceful window.
        kill "$parent_pid" 2>/dev/null || true

        local graceful_wait=$((timeout < 3 ? timeout : 3))
        local remaining_wait=$((timeout - graceful_wait))
        local _step
        for _step in $(seq 1 "$graceful_wait"); do
            survivors=""
            pid_matches "$parent_pid" "$(worker_expected_cmd)" "$port" && survivors="$survivors $parent_pid"
            for identity in $descendant_identities; do
                pid="${identity%%:*}"
                start_time="${identity#*:}"
                pid_identity_matches "$pid" "$start_time" && survivors="$survivors $pid"
            done
            [ -z "$survivors" ] && break
            sleep 1
        done

        for identity in $descendant_identities; do
            pid="${identity%%:*}"
            start_time="${identity#*:}"
            pid_identity_matches "$pid" "$start_time" && kill "$pid" 2>/dev/null || true
        done

        for _step in $(seq 1 "$remaining_wait"); do
            survivors=""
            pid_matches "$parent_pid" "$(worker_expected_cmd)" "$port" && survivors="$survivors $parent_pid"
            for identity in $descendant_identities; do
                pid="${identity%%:*}"
                start_time="${identity#*:}"
                pid_identity_matches "$pid" "$start_time" && survivors="$survivors $pid"
            done
            [ -z "$survivors" ] && break
            sleep 1
        done

        pid_matches "$parent_pid" "$(worker_expected_cmd)" "$port" && kill -9 "$parent_pid" 2>/dev/null || true
        for identity in $descendant_identities; do
            pid="${identity%%:*}"
            start_time="${identity#*:}"
            pid_identity_matches "$pid" "$start_time" && kill -9 "$pid" 2>/dev/null || true
        done

        survivors=""
        for identity in $descendant_identities; do
            pid="${identity%%:*}"
            start_time="${identity#*:}"
            pid_identity_matches "$pid" "$start_time" && survivors="$survivors $pid"
        done
        if [ -n "$survivors" ]; then
            log_error "Worker Port ${port} 停止后仍存在已捕获子孙进程: ${survivors}"
            return 1
        fi
    else
        # PID files can be lost or belong to another INSTANCE_ID (for example
        # when sudo drops the caller environment). Fall back to the exact
        # worker command + port match, never to a broad process-name kill.
        descendant_pids="$(worker_matching_pids_for_port "$port")"
        descendant_identities=""
        for pid in $descendant_pids; do
            start_time="$(pid_start_time "$pid")"
            [ -n "$start_time" ] || continue
            descendant_identities="$descendant_identities $pid:$start_time"
        done
        for identity in $descendant_identities; do
            pid="${identity%%:*}"
            start_time="${identity#*:}"
            pid_identity_matches "$pid" "$start_time" && kill "$pid" 2>/dev/null || true
        done
        for _ in $(seq 1 "$timeout"); do
            survivors=""
            for identity in $descendant_identities; do
                pid="${identity%%:*}"
                start_time="${identity#*:}"
                pid_identity_matches "$pid" "$start_time" && survivors="$survivors $pid"
            done
            [ -z "$survivors" ] && break
            sleep 1
        done
        for identity in $descendant_identities; do
            pid="${identity%%:*}"
            start_time="${identity#*:}"
            pid_identity_matches "$pid" "$start_time" && kill -9 "$pid" 2>/dev/null || true
        done
    fi

    survivors="$(worker_matching_pids_for_port "$port")"
    if [ -n "$survivors" ]; then
        log_error "Worker Port ${port} 停止后仍存在匹配进程: ${survivors//$'\n'/ }"
        return 1
    fi
    rm -f "$pid_file"
    return 0
}

worker_http_healthy() {
    local index="$1"
    local timeout="${2:-$SUPERVISOR_HEALTH_PROBE_TIMEOUT_SECONDS}"
    worker_index_valid "$index" || return 1
    local port=$((WORKER_BASE_PORT + index))
    curl -fsS --max-time "$timeout" "http://localhost:${port}/health" > /dev/null 2>&1
}

wait_worker_instance_ready() {
    local index="$1"
    local timeout="${2:-$WORKER_READY_TIMEOUT}"
    local elapsed=0
    local interval="${WORKER_READY_POLL_SECONDS:-5}"
    local success_threshold="${WORKER_READY_SUCCESS_THRESHOLD:-6}"
    local consecutive_successes=0
    case "$timeout" in ""|*[!0-9]*) timeout=180 ;; esac
    case "$interval" in ""|*[!0-9]*|0) interval=5 ;; esac
    case "$success_threshold" in ""|*[!0-9]*|0) success_threshold=6 ;; esac

    while [ "$elapsed" -le "$timeout" ]; do
        worker_is_running "$index" || return 1
        if worker_http_healthy "$index" "$SUPERVISOR_HEALTH_PROBE_TIMEOUT_SECONDS"; then
            consecutive_successes=$((consecutive_successes + 1))
            [ "$consecutive_successes" -ge "$success_threshold" ] && return 0
        else
            consecutive_successes=0
        fi
        sleep "$interval"
        elapsed=$((elapsed + interval))
    done
    return 1
}

check_worker_dependencies() {
    local index="$1"
    local vllm_port=$((VLLM_BASE_PORT + index))
    [ ! -f "${INSTANCE_DATA_DIR}/.queue-recovery-required" ] || { log_error "队列尚未恢复，请先 start redis"; return 1; }

    if external_vllm_enabled; then
        if ! external_vllm_http_ready; then
            log_error "外部 VLLM 无可用端点或配置无效"
            return 1
        fi
    elif ! vllm_http_ready "$index"; then
        log_error "VLLM #${index} 未就绪 (端口 ${vllm_port})"
        return 1
    fi

    if ! status_api >/dev/null || ! status_redis >/dev/null; then
        log_error "本实例 API 或 Redis 未就绪，请先启动依赖"
        return 1
    fi

    return 0
}

start_worker_instance() {
    local i="$1"
    worker_index_valid "$i" || { log_error "无效 Worker 编号: $i"; return 1; }
    check_worker_dependencies "$i" || return 1

    local port=$((WORKER_BASE_PORT + i))
    local vllm_api_list
    local worker_max_tasks
    local worker_hybrid_ratio=""
    local worker_hybrid_display="auto"
    local worker_config_revision
    local -a worker_hybrid_env
    vllm_api_list="$(worker_vllm_api_list "$i")"
    worker_max_tasks="$(worker_max_concurrent_tasks_for "$i")"
    if worker_hybrid_ratio="$(worker_hybrid_batch_ratio_for "$i")"; then
        worker_hybrid_display="$worker_hybrid_ratio"
        worker_hybrid_env=(env "MINERU_HYBRID_BATCH_RATIO=$worker_hybrid_ratio")
    else
        worker_hybrid_env=(env -u MINERU_HYBRID_BATCH_RATIO)
    fi
    worker_config_revision="$(worker_config_revision_for "$i")"
    local log_file="${WORKER_LOG_DIR}/worker_${i}_port${port}.log"
    local pid_file
    pid_file="$(worker_pid_file "$i")"

    if worker_is_running "$i"; then
        log_info "Worker #${i} (Port ${port}) 已在运行 (PID: $(cat "$pid_file"))"
        return 0
    fi
    ! port_in_use "$port" || { log_error "Worker 端口 $port 已占用"; return 1; }
    mkdir -p "$WORKER_RUNTIME_DIR" "$(worker_activity_dir "$i")" || return 1
    if [ "${SUPERVISE_PRESERVE_DRAIN:-false}" != "true" ] || [ ! -f "$(worker_drain_file "$i")" ]; then
        rm -f "$(worker_drain_file "$i")" "$(worker_disabled_file "$i")" || return 1
    fi
    find "$(worker_activity_dir "$i")" -mindepth 1 -type f -delete 2>/dev/null || true
    rm -f "$pid_file"

    log_info "启动 Worker #${i}: Port=${port}, VLLM=${vllm_api_list}, hybrid_batch_ratio=${worker_hybrid_display}, max_concurrent_tasks=${worker_max_tasks}, config_revision=${worker_config_revision}"
    cd "$BACKEND_DIR"
    rotate_log_if_large "$log_file"

    DATABASE_PATH="$DATABASE_PATH" \
    OUTPUT_PATH="$OUTPUT_PATH" \
    MODELSCOPE_CACHE="$MODELSCOPE_CACHE" \
    WORKER_PORT="$port" \
    WORKER_GROUP_INDEX="$i" \
    WORKER_DRAIN_FILE="$(worker_drain_file "$i")" \
    WORKER_ACTIVITY_DIR="$(worker_activity_dir "$i")" \
    VLLM_ENDPOINT_STRATEGY="${VLLM_ENDPOINT_STRATEGY:-local}" \
    ASCEND_VISIBLE_DEVICES="$i" \
    ASCEND_RT_VISIBLE_DEVICES="$i" \
    DEVICE_ID=0 \
    ASCEND_DEVICE_ID=0 \
    REDIS_QUEUE_ENABLED="$REDIS_QUEUE_ENABLED" \
    REDIS_HOST="$REDIS_HOST" \
    REDIS_PORT="$REDIS_PORT" \
    REDIS_DB="$REDIS_DB" \
    REDIS_PASSWORD="$REDIS_PASSWORD" \
    REDIS_QUEUE_KEY="$REDIS_QUEUE_KEY" \
    REDIS_PROCESSING_KEY="$REDIS_PROCESSING_KEY" \
    REDIS_CLAIM_MAINTENANCE_KEY="$REDIS_CLAIM_MAINTENANCE_KEY" \
    REDIS_CLAIM_PAUSE_KEY="$REDIS_CLAIM_PAUSE_KEY" \
    SQLITE_QUEUE_FALLBACK="$SQLITE_QUEUE_FALLBACK" \
    REDIS_TASK_TIMEOUT="$REDIS_TASK_TIMEOUT" \
    PDF_SPLIT_ENABLED="$PDF_SPLIT_ENABLED" \
    PDF_SPLIT_THRESHOLD_PAGES="$PDF_SPLIT_THRESHOLD_PAGES" \
    PDF_SPLIT_CHUNK_SIZE="$PDF_SPLIT_CHUNK_SIZE" \
    MINERU_INTRA_OP_NUM_THREADS="$MINERU_INTRA_OP_NUM_THREADS" \
    MINERU_INTER_OP_NUM_THREADS="$MINERU_INTER_OP_NUM_THREADS" \
    RUSTFS_ENABLED="$RUSTFS_ENABLED" \
    VLLM_DOCKER_CONTROLLER_ENABLED="$VLLM_DOCKER_CONTROLLER_ENABLED" \
    TIANSHU_ENABLED_ENGINES="$TIANSHU_ENABLED_ENGINES" \
    MAX_CONCURRENT_TASKS="$worker_max_tasks" \
    "${worker_hybrid_env[@]}" nohup setsid ${PYTHON_BIN} litserve_worker.py \
        --accelerator "$WORKER_ACCELERATOR" \
        --port "$port" \
        --workers-per-device 1 \
        --devices "$i" \
        --mineru-vllm-api-list "$vllm_api_list" \
        >> "$log_file" 2>&1 &

    local pid=$!
    echo "$pid" > "$pid_file"
    sleep 3

    if worker_is_running "$i"; then
        log_info "Worker #${i} 已启动 (PID: $pid)"
        return 0
    fi

    log_error "Worker #${i} 启动失败，查看: $log_file"
    rm -f "$pid_file"
    return 1
}

start_workers() {
    local target_index="${1:-}"
    local started=0
    local failed=0

    if [ -n "$target_index" ]; then
        instance_index_active "$target_index" || { log_error "Worker #${target_index} 未包含在 MINERU_ACTIVE_INSTANCE_INDICES=${MINERU_ACTIVE_INSTANCE_INDICES}"; return 1; }
        log_step "启动 Worker #${target_index}"
        start_worker_instance "$target_index" && wait_worker_instance_ready "$target_index"
        return $?
    fi

    validate_active_instance_indices || return 1
    log_step "启动 Workers (激活实例: ${MINERU_ACTIVE_INSTANCE_INDICES})"
    for i in $(active_instance_indices); do
        if start_worker_instance "$i" && wait_worker_instance_ready "$i"; then
            started=$((started + 1))
        else
            failed=$((failed + 1))
        fi
    done

    log_info "Worker 启动完成: ${started} 个成功, ${failed} 个失败"
    [ "$failed" -eq 0 ]
}

stop_worker_instance() {
    local i="$1"
    worker_index_valid "$i" || { log_error "无效 Worker 编号: $i"; return 1; }
    local port=$((WORKER_BASE_PORT + i))
    local pid_file
    pid_file="$(worker_pid_file "$i")"
    mkdir -p "$WORKER_LOG_DIR" "$WORKER_RUNTIME_DIR"
    echo "$(date +%s)" > "$(worker_disabled_file "$i")"
    if ! stop_worker_process_tree "$pid_file" "$port"; then
        log_error "Worker #${i} (Port ${port}) 停止失败；仍有匹配进程存活"
        return 1
    fi
    log_info "Worker #${i} (Port ${port}) 已停止并标记为 disabled；start worker ${i} 会清除标记"
}

stop_workers() {
    local target_index="${1:-}"
    local failed=0

    if [ -n "$target_index" ]; then
        log_step "停止 Worker #${target_index}"
        stop_worker_instance "$target_index"
        return $?
    fi

    log_step "停止 Workers"
    for i in $(active_instance_indices); do
        stop_worker_instance "$i" || failed=$((failed + 1))
    done
    if [ "$failed" -ne 0 ]; then
        log_error "Workers 停止完成，但 ${failed} 个实例仍有存活进程"
        return 1
    fi
    log_info "Workers 已全部停止"
}

worker_drain_complete() {
    local i="$1"
    local activity_dir
    activity_dir="$(worker_activity_dir "$i")"
    [ -d "$activity_dir" ] || return 0
    ! find "$activity_dir" -mindepth 1 -type f -print -quit 2>/dev/null | grep -q .
}

wait_worker_drain() {
    local i="$1"
    local timeout="${2:-${DRAIN_WAIT_SECONDS:-300}}"
    local elapsed=0
    local grace="${DRAIN_GRACE_SECONDS:-3}"
    local stable_interval="${DRAIN_STABLE_INTERVAL_SECONDS:-2}"

    sleep "$grace"
    elapsed=$((elapsed + grace))
    while [ "$elapsed" -le "$timeout" ]; do
        if worker_drain_complete "$i"; then
            sleep "$stable_interval"
            elapsed=$((elapsed + stable_interval))
            if worker_drain_complete "$i"; then
                return 0
            fi
        fi
        sleep 1
        elapsed=$((elapsed + 1))
    done
    return 2
}

mark_worker_drain() {
    local i="$1"
    worker_index_valid "$i" || return 1
    mkdir -p "$WORKER_RUNTIME_DIR" "$(worker_activity_dir "$i")"
    echo "$(date +%s)" > "$(worker_drain_file "$i")"
    echo "$(date +%s)" > "$(worker_disabled_file "$i")"
    log_info "Worker #${i} 已标记 drain/disabled"
}

drain_worker_instance() {
    local i="$1"
    local wait_seconds="${2:-${DRAIN_WAIT_SECONDS:-300}}"
    worker_index_valid "$i" || { log_error "无效 Worker 编号: $i"; return 1; }
    mkdir -p "$WORKER_RUNTIME_DIR" "$(worker_activity_dir "$i")"
    echo "$(date +%s)" > "$(worker_drain_file "$i")"
    echo "$(date +%s)" > "$(worker_disabled_file "$i")"
    log_info "Worker #${i} 已标记 drain/disabled；watchdog 将跳过该实例，resume worker ${i} 恢复消费"
    if wait_worker_drain "$i" "$wait_seconds"; then
        log_info "Worker #${i} drain 完成（无在途任务，进程保留）"
        return 0
    fi
    log_warn "Worker #${i} drain 未完成或无法验证 (${wait_seconds}s)；默认不会停止该实例"
    return 2
}

restart_worker_instance() {
    local i="$1"
    local force="${2:-}"
    worker_index_valid "$i" || { log_error "无效 Worker 编号: $i"; return 1; }
    if [ "${SUPERVISOR_RESTART_WORKER_IN_PLACE:-false}" != "true" ] && compute_supervisor_is_running "$i"; then
        request_supervised_worker_restart "$i" "$force"
        return $?
    fi
    drain_worker_instance "$i" "${DRAIN_WAIT_SECONDS:-300}"
    local drain_rc=$?
    if [ "$drain_rc" -ne 0 ]; then
        if [ "$force" != "--force" ] && [ "${DRAIN_FORCE_STOP:-false}" != "true" ]; then
            log_warn "Worker #${i} restart pending: drain 未验证完成；如确认可中断，使用 restart worker ${i} --force"
            return 2
        fi
        log_warn "Worker #${i} 使用 force 重启；可能中断 in-flight task"
    fi
    stop_worker_instance "$i" || return 1
    start_worker_instance "$i"
}


restart_compute_instance() {
    local i="$1"
    local force="${2:-}"

    worker_index_valid "$i" || { log_error "无效 Worker 编号: $i"; return 1; }
    vllm_index_valid "$i" || { log_error "无效 VLLM 编号: $i"; return 1; }
    instance_index_active "$i" || { log_error "Compute #${i} 未包含在 MINERU_ACTIVE_INSTANCE_INDICES=${MINERU_ACTIVE_INSTANCE_INDICES}"; return 1; }
    if external_vllm_enabled; then
        log_error "外部 VLLM 由平台托管；请使用 restart worker ${i}"
        return 1
    fi
    if [ "${VLLM_ENDPOINT_STRATEGY:-local}" = "ring3" ]; then
        log_error "restart compute ${i} 不支持 VLLM_ENDPOINT_STRATEGY=ring3；跨端点 worker 可能仍在使用该 vLLM"
        return 1
    fi

    assert_manual_control "$i" || return 1
    init_dirs || return 1
    source_ascend_env
    check_instance_conflict || return 1

    drain_worker_instance "$i" "${DRAIN_WAIT_SECONDS:-300}"
    local drain_rc=$?
    if [ "$drain_rc" -ne 0 ]; then
        if [ "$force" != "--force" ] && [ "${DRAIN_FORCE_STOP:-false}" != "true" ]; then
            log_warn "Compute #${i} restart pending: drain 未验证完成；如确认可中断，使用 restart compute ${i} --force"
            return 2
        fi
        log_warn "Compute #${i} 使用 force 重启；可能中断 in-flight task"
    fi

    stop_worker_instance "$i" || return 1
    stop_vllm_instance "$i" || return 1
    start_vllm_instance "$i" || return 1
    start_worker_instance "$i"
}

status_workers() {
    echo -e "${CYAN}Workers (激活: ${MINERU_ACTIVE_INSTANCE_INDICES})${NC}"
    local i port running=0 required=0 failed=0
    for i in $(seq 0 $((WORKER_NUM_INSTANCES - 1))); do
        port=$((WORKER_BASE_PORT + i))
        if ! instance_index_active "$i"; then
            echo "  ⏹️  Worker #${i} (Port ${port}) - 未配置"
        elif [ -f "$(worker_drain_file "$i")" ]; then
            required=$((required + 1)); failed=1
            echo "  ⏸️  Worker #${i} (Port ${port}) - Drain 中"
            worker_is_running "$i" && running=$((running + 1))
        elif [ -f "$(worker_disabled_file "$i")" ]; then
            required=$((required + 1)); failed=1
            echo "  ⏹️  Worker #${i} (Port ${port}) - Disabled"
        elif worker_is_running "$i"; then
            required=$((required + 1)); running=$((running + 1))
            echo "  ✅ Worker #${i} (Port ${port}) - 运行中"
        else
            required=$((required + 1)); failed=1
            echo "  ❌ Worker #${i} (Port ${port}) - 已停止或实例身份不匹配"
        fi
    done
    echo "  运行中: ${running}/${required} 个激活实例"
    return "$failed"
}

extract_build_id() {
    "$PYTHON_BIN" -c 'import json, sys
def find(value):
    if isinstance(value, dict):
        if isinstance(value.get("build_id"), str):
            return value["build_id"]
        for key in ("version", "build", "output", "result"):
            found = find(value.get(key))
            if found:
                return found
    if isinstance(value, list):
        for item in value:
            found = find(item)
            if found:
                return found
    return None
try:
    print(find(json.load(sys.stdin)) or "")
except Exception:
    print("")'
}

get_api_build_id() {
    curl -fsS --max-time 5 "http://localhost:${API_PORT}/api/v1/version" 2>/dev/null | extract_build_id
}

get_worker_build_id() {
    local index="$1" port
    worker_index_valid "$index" || return 1
    port=$((WORKER_BASE_PORT + index))
    curl -fsS --max-time 5 -X POST "http://localhost:${port}/predict" \
        -H 'Content-Type: application/json' -d '{"action":"health"}' 2>/dev/null | extract_build_id
}

status_versions() {
    echo -e "${CYAN}Build Version${NC}"
    local expected="$TIANSHU_BUILD_ID" actual i failed=0
    echo "  期望: ${expected} (commit=${TIANSHU_GIT_COMMIT}, dirty=${TIANSHU_GIT_DIRTY})"

    actual="$(get_api_build_id)"
    if [ "$actual" = "$expected" ]; then
        echo "  ✅ API: ${actual}"
    elif [ -n "$actual" ]; then
        echo "  ❌ API: ${actual} (期望 ${expected})"; failed=1
    else
        echo "  ❌ API: 无法读取版本信号"; failed=1
    fi

    for i in $(active_instance_indices); do
        actual="$(get_worker_build_id "$i")"
        if [ "$actual" = "$expected" ]; then
            echo "  ✅ Worker #${i}: ${actual}"
        elif [ -n "$actual" ]; then
            echo "  ❌ Worker #${i}: ${actual} (期望 ${expected})"; failed=1
        else
            echo "  ❌ Worker #${i}: 无法读取版本信号"; failed=1
        fi
    done
    return "$failed"
}

# ============================================================================
# Watchdog（Worker 单实例补齐 + API 端口探活自动恢复）
# ============================================================================

start_watchdog() {
    log_step "启动 Watchdog (Worker + API)"

    local pid_file="${WORKER_LOG_DIR}/watchdog.pid"
    local log_file="${WORKER_LOG_DIR}/watchdog.log"

    if pid_file_owns_instance "$pid_file" "tianshu-watchdog"; then
        log_info "Watchdog 已在运行 (PID: $(cat "$pid_file"))"
        return 0
    fi
    rm -f "$pid_file"

    # 后台子 shell,每 60s 巡检:
    #   1) Worker 单实例: 校验 PID/cmdline 与 HTTP /health（连续两次探活失败才拉起，避免瞬时抖动误杀）
    #   2) API 端口探活: 动态读取 runtime_config/api-port，优先探测 /api/v1/healthz
    nohup setsid bash -c '
        TIANSHU_SCRIPT="'"${PROJECT_ROOT}"'/scripts/tianshu.sh"
        WORKER_LOG_DIR="'"${WORKER_LOG_DIR}"'"
        WORKER_RUNTIME_DIR="'"${WORKER_RUNTIME_DIR}"'"
        RUNTIME_CONFIG_DIR="'"${RUNTIME_CONFIG_DIR}"'"
        WORKER_BASE_PORT='"${WORKER_BASE_PORT}"'
        ACTIVE_INDICES='"${MINERU_ACTIVE_INSTANCE_INDICES}"'
        DEFAULT_API_PORT='"${API_PORT}"'
        INTERVAL=60
        API_RESTART_COOLDOWN=300
        API_LAST_RESTART=0
        declare -A WORKER_HTTP_FAILS=()
        proc_state() { awk '\''/^State:/ {print $2}'\'' "/proc/$1/status" 2>/dev/null; }
        proc_cmd() { tr '\''\0'\'' '\'' '\'' < "/proc/$1/cmdline" 2>/dev/null; }
        current_api_port() {
            local port_file="${RUNTIME_CONFIG_DIR}/api-port" req sel
            if [ -f "$port_file" ]; then
                read -r req sel _ < "$port_file" 2>/dev/null || true
                case "$sel" in ""|*[!0-9]*) ;; *) echo "$sel"; return 0 ;; esac
            fi
            echo "$DEFAULT_API_PORT"
        }
        api_healthy() {
            local port="$1"
            if curl -fsS --max-time 10 "http://localhost:${port}/api/v1/healthz" > /dev/null 2>&1; then
                return 0
            fi
            if [ "$(curl -s -o /dev/null -w "%{http_code}" --max-time 5 "http://localhost:${port}/api/v1/healthz" 2>/dev/null || true)" = "404" ]; then
                curl -fsS --max-time 10 "http://localhost:${port}/docs" > /dev/null 2>&1
                return $?
            fi
            return 1
        }
        worker_ok() {
            local idx="$1" port pid_file pid state cmd fails
            port=$((WORKER_BASE_PORT + idx))
            if [ -f "$WORKER_RUNTIME_DIR/worker_${idx}.disabled" ] || [ -f "$WORKER_RUNTIME_DIR/worker_${idx}.drain" ]; then
                WORKER_HTTP_FAILS["$idx"]=0
                return 0
            fi
            pid_file="$WORKER_LOG_DIR/worker_${idx}.pid"
            [ -f "$pid_file" ] || return 1
            pid=$(cat "$pid_file" 2>/dev/null)
            case "$pid" in ""|*[!0-9]*) return 1 ;; esac
            state=$(proc_state "$pid")
            [ "$state" = Z ] && return 1
            cmd=$(proc_cmd "$pid")
            printf "%s\n" "$cmd" | grep -Eq "python.*litserve_worker.py" || return 1
            printf "%s\n" "$cmd" | grep -Eq "(^|[[:space:]])--port[=[:space:]]${port}($|[[:space:]])" || return 1
            if curl -fsS --max-time 5 "http://localhost:${port}/health" > /dev/null 2>&1; then
                WORKER_HTTP_FAILS["$idx"]=0
                return 0
            fi
            fails=$(( ${WORKER_HTTP_FAILS["$idx"]:-0} + 1 ))
            WORKER_HTTP_FAILS["$idx"]=$fails
            [ "$fails" -lt 2 ]
        }
        while true; do
            sleep "$INTERVAL"
            NOW=$(date +%s)
            API_PORT="$(current_api_port)"
            TIANSHU_STORAGE_AUTORESTART=1 bash "$TIANSHU_SCRIPT" start storage >> "'"${log_file}"'" 2>&1

            for idx in $(printf "%s" "$ACTIVE_INDICES" | tr "," " "); do
                if ! worker_ok "$idx"; then
                    echo "[$(date "+%F %T")] watchdog: worker #$idx missing/unhealthy, starting only this instance" >> "'"${log_file}"'"
                    WORKER_HTTP_FAILS["$idx"]=0
                    bash "$TIANSHU_SCRIPT" start worker "$idx" >> "'"${log_file}"'" 2>&1
                fi
            done

            if ! api_healthy "$API_PORT"; then
                ELAPSED=$((NOW - API_LAST_RESTART))
                if [ "$ELAPSED" -lt "$API_RESTART_COOLDOWN" ]; then
                    echo "[$(date "+%F %T")] watchdog: API restart cooldown (${ELAPSED}s/${API_RESTART_COOLDOWN}s), skip" >> "'"${log_file}"'"
                else
                    echo "[$(date "+%F %T")] watchdog: restarting API server (port ${API_PORT}) via controlled lifecycle" >> "'"${log_file}"'"
                    TIANSHU_SKIP_WATCHDOG_STOP=1 bash "$TIANSHU_SCRIPT" stop api >> "'"${log_file}"'" 2>&1
                    TIANSHU_SKIP_WATCHDOG_STOP=1 bash "$TIANSHU_SCRIPT" start api >> "'"${log_file}"'" 2>&1
                    API_LAST_RESTART=$NOW
                fi
            fi
        done
    ' tianshu-watchdog > /dev/null 2>&1 &

    local pid=$!
    echo "$pid" > "$pid_file"
    log_info "Watchdog 已启动 (PID: $pid, 每 60s 巡检 Worker 单实例 + API 端口探活)"
}

stop_watchdog() {
    local pid_file="${WORKER_LOG_DIR}/watchdog.pid"
    terminate_pid_file "$pid_file" "tianshu-watchdog" || return 1
    log_info "Watchdog 已停止"
}

status_watchdog() {
    echo -e "${CYAN}Watchdog (Worker + API)${NC}"
    local pid_file="${WORKER_LOG_DIR}/watchdog.pid"
    if pid_file_owns_instance "$pid_file" "tianshu-watchdog"; then
        echo "  ✅ 运行中 (PID: $(cat "$pid_file")), 每 60s 巡检 Worker 单实例 + API"
        return 0
    else
        echo "  ❌ 未运行"
        return 1
    fi
}

# ============================================================================
# 调度器管理（孤儿任务恢复 + 队列监控 + 旧文件清理）
# ============================================================================

start_scheduler() {
    log_step "启动 Task Scheduler"

    mkdir -p "$SCHEDULER_LOG_DIR"

    local pid_file="${SCHEDULER_LOG_DIR}/scheduler.pid"
    local log_file="${SCHEDULER_LOG_DIR}/scheduler.log"

    if pid_file_owns_instance "$pid_file" "python.*task_scheduler.py"; then
        log_info "Task Scheduler 已在运行 (PID: $(cat "$pid_file"))"
        return 0
    fi

    # 预检查: worker 至少有一个通过 PID/cmdline/port 校验
    local running_workers=0
    for i in $(active_instance_indices); do
        worker_is_running "$i" && running_workers=$((running_workers + 1))
    done
    if [ "$running_workers" -eq 0 ]; then
        log_error "无运行中的 Worker，请先启动 Worker (scheduler 依赖 worker 健康检查)"
        return 1
    fi

    cd "$BACKEND_DIR"

    local scheduler_args=(
        task_scheduler.py
        --litserve-url "http://localhost:$((WORKER_BASE_PORT + ${MINERU_ACTIVE_INSTANCE_INDICES%%,*}))/predict"
        --monitor-interval "$SCHEDULER_MONITOR_INTERVAL"
        --health-check-interval "$SCHEDULER_HEALTH_INTERVAL"
        --stale-task-timeout "$SCHEDULER_STALE_TIMEOUT"
        --orphan-recovery-batch-size "$SCHEDULER_ORPHAN_RECOVERY_BATCH_SIZE"
        --cleanup-old-files-days "$SCHEDULER_CLEANUP_DAYS"
        --wait-for-workers
    )
    case "${SCHEDULER_ORPHAN_RECOVERY_APPLY,,}" in
        1|true|yes|on) scheduler_args+=(--orphan-recovery-apply) ;;
        0|false|no|off) ;;
        *)
            log_error "SCHEDULER_ORPHAN_RECOVERY_APPLY 必须是 true/false"
            return 1
            ;;
    esac

    rotate_log_if_large "$log_file"
    DATABASE_PATH="$DATABASE_PATH" \
    OUTPUT_PATH="$OUTPUT_PATH" \
    REDIS_QUEUE_ENABLED="$REDIS_QUEUE_ENABLED" \
    REDIS_HOST="$REDIS_HOST" \
    REDIS_PORT="$REDIS_PORT" \
    REDIS_DB="$REDIS_DB" \
    REDIS_PASSWORD="$REDIS_PASSWORD" \
    REDIS_QUEUE_KEY="$REDIS_QUEUE_KEY" \
    REDIS_PROCESSING_KEY="$REDIS_PROCESSING_KEY" \
    REDIS_CLAIM_MAINTENANCE_KEY="$REDIS_CLAIM_MAINTENANCE_KEY" \
    REDIS_CLAIM_PAUSE_KEY="$REDIS_CLAIM_PAUSE_KEY" \
    SQLITE_QUEUE_FALLBACK="$SQLITE_QUEUE_FALLBACK" \
    REDIS_TASK_TIMEOUT="$REDIS_TASK_TIMEOUT" \
    nohup setsid "$PYTHON_BIN" "${scheduler_args[@]}" >> "$log_file" 2>&1 &

    local pid=$!
    echo "$pid" > "$pid_file"
    log_info "Task Scheduler 启动中 (PID: $pid)..."

    sleep 3

    if pid_matches "$pid" "python.*task_scheduler.py"; then
        log_info "Task Scheduler 就绪 - 孤儿恢复 apply=${SCHEDULER_ORPHAN_RECOVERY_APPLY}, 阈值 ${SCHEDULER_STALE_TIMEOUT}m, 监控周期 ${SCHEDULER_MONITOR_INTERVAL}s"
    else
        log_error "Task Scheduler 启动失败，查看: $log_file"
        return 1
    fi
}

stop_scheduler() {
    log_step "停止 Task Scheduler"

    local pid_file="${SCHEDULER_LOG_DIR}/scheduler.pid"
    if [ -f "$pid_file" ]; then
        terminate_pid_file "$pid_file" "python.*task_scheduler.py" || return 1
    fi
    log_info "Task Scheduler 已停止"
}

status_scheduler() {
    local effective_timeout="${SCHEDULER_STALE_TIMEOUT:-60}"
    local timeout_label="${effective_timeout}m"
    if [[ "$effective_timeout" =~ ^[0-9]+$ ]] && [ "$effective_timeout" -lt 60 ]; then
        timeout_label="生效 60m, 配置 ${effective_timeout}m"
    fi
    echo -e "${CYAN}Task Scheduler (孤儿恢复阈值 ${timeout_label})${NC}"
    local pid_file="${SCHEDULER_LOG_DIR}/scheduler.pid"
    if pid_file_owns_instance "$pid_file" "python.*task_scheduler.py"; then
        echo "  ✅ 运行中 (PID: $(cat "$pid_file"))"
        # 显示最近一次 orphan recovery 日志
        if [ -f "${SCHEDULER_LOG_DIR}/scheduler.log" ]; then
            local last=$(grep "recover_orphans\|Orphan recovery" "${SCHEDULER_LOG_DIR}/scheduler.log" 2>/dev/null | tail -1)
            [ -n "$last" ] && echo "  最近恢复: $last"
        fi
        return 0
    else
        echo "  ❌ 未运行"
        return 1
    fi
}

# ============================================================================
# 前端管理
# ============================================================================

start_frontend() {
    local mode="${FRONTEND_MODE:-static}"
    if [ "${1:-}" = "--dev" ]; then
        mode="dev"
    fi

    local pid_file="${LOG_DIR}/frontend.pid"
    local log_file="${LOG_DIR}/frontend.log"

    # 检查是否已运行
    if frontend_process_matches "$(cat "$pid_file" 2>/dev/null)"; then
        log_info "Frontend 已在运行 (PID: $(cat "$pid_file"))"
        return 0
    fi

    ! port_in_use "$FRONTEND_PORT" || { log_error "Frontend 端口 ${FRONTEND_PORT} 已占用"; return 1; }

    if [ "$mode" != "dev" ]; then
        if [ ! -f "${FRONTEND_DIST_DIR}/index.html" ]; then
            log_error "静态前端构建缺失: ${FRONTEND_DIST_DIR}/index.html（请先在 frontend/ 执行 npm run build，或使用 start frontend --dev）"
            return 1
        fi
        log_step "启动 Frontend 静态托管服务 (端口 ${FRONTEND_PORT} -> API ${API_PORT})"
        cd "$BACKEND_DIR" || return 1
        rotate_log_if_large "$log_file"
        FRONTEND_PORT="$FRONTEND_PORT" \
        API_PORT="$API_PORT" \
        API_PROXY_TARGET="http://127.0.0.1:${API_PORT}" \
        FRONTEND_DIST_DIR="$FRONTEND_DIST_DIR" \
        nohup setsid "$PYTHON_BIN" frontend_server.py >> "$log_file" 2>&1 &
        local pid=$!
        echo "$pid" > "$pid_file"
        log_info "Frontend 静态服务启动中 (PID: $pid)..."

        for _ in $(seq 1 15); do
            if frontend_process_matches "$pid" && curl -fsS --max-time 5 "http://localhost:${FRONTEND_PORT}/" >/dev/null 2>&1; then
                log_info "Frontend 静态服务就绪 - http://localhost:${FRONTEND_PORT} (/api -> http://127.0.0.1:${API_PORT})"
                return 0
            fi
            kill -0 "$pid" 2>/dev/null || break
            sleep 1
        done
        log_error "Frontend 静态服务启动失败，查看: $log_file"
        return 1
    fi

    log_step "启动 Frontend Dev Server (端口 ${FRONTEND_PORT})"

    # 检查 node_modules
    if [ ! -d "${FRONTEND_DIR}/node_modules" ]; then
        log_info "安装前端依赖..."
        (cd "$FRONTEND_DIR" && npm ci) || return 1
    fi

    cd "$FRONTEND_DIR" || return 1
    rotate_log_if_large "$log_file"
    VITE_API_PORT="$API_PORT" VITE_API_PROXY_TARGET="http://localhost:${API_PORT}" nohup setsid npm run dev -- --port "$FRONTEND_PORT" --strictPort >> "$log_file" 2>&1 &
    local pid=$!
    echo "$pid" > "$pid_file"
    log_info "Frontend 启动中 (PID: $pid)..."

    sleep 3
    if frontend_process_matches "$pid" && curl -fsS --max-time 5 "http://localhost:${FRONTEND_PORT}" >/dev/null; then
        log_info "Frontend 就绪 - http://localhost:${FRONTEND_PORT}"
    else
        log_error "Frontend 启动失败，查看: $log_file"
        return 1
    fi
}

frontend_process_matches() {
    local pid="$1"
    if pid_matches "$pid" "python.*frontend_server.py" && pid_owns_instance_data "$pid"; then
        return 0
    fi
    pid_matches "$pid" "npm.*(run dev|exec)|node.*vite" && pid_owns_instance_data "$pid" &&
        [ "$(readlink "${TIANSHU_PROC_ROOT:-/proc}/$pid/cwd" 2>/dev/null)" = "$FRONTEND_DIR" ]
}

stop_frontend() {
    local pid_file="${LOG_DIR}/frontend.pid" pid child identity identities="" start_time
    pid="$(cat "$pid_file" 2>/dev/null)"
    if frontend_process_matches "$pid"; then
        for child in $(worker_descendant_pids "$pid"); do
            start_time="$(pid_start_time "$child")"
            [ -z "$start_time" ] || identities="$identities $child:$start_time"
        done
        terminate_pid_file "$pid_file" "python.*frontend_server.py|npm.*(run dev|exec)|node.*vite" || return 1
        for identity in $identities; do
            child="${identity%%:*}"; start_time="${identity#*:}"
            if pid_identity_matches "$child" "$start_time"; then kill "$child" 2>/dev/null || return 1; fi
        done
        sleep 1
        for identity in $identities; do
            child="${identity%%:*}"; start_time="${identity#*:}"
            if pid_identity_matches "$child" "$start_time"; then kill -9 "$child" 2>/dev/null || return 1; fi
        done
    elif pid="$(find_owned_listener "$FRONTEND_PORT" frontend_process_matches)"; then
        echo "$pid" > "$pid_file"
        terminate_pid_file "$pid_file" "python.*frontend_server.py|npm.*(run dev|exec)|node.*vite" || return 1
    elif port_in_use "$FRONTEND_PORT"; then
        log_error "Frontend 端口被未托管进程占用，拒绝停止"; return 1
    fi
    rm -f "$pid_file"
    log_info "Frontend 已停止"
}

status_frontend() {
    local pid
    if pid="$(find_owned_listener "$FRONTEND_PORT" frontend_process_matches)" && curl -fsS --max-time 5 "http://localhost:${FRONTEND_PORT}/" > /dev/null 2>&1; then
        if pid_matches "$pid" "python.*frontend_server.py"; then
            echo -e "${CYAN}Frontend (静态托管 - 端口 ${FRONTEND_PORT} -> API ${API_PORT})${NC}"
            echo "  ✅ 运行中 (PID: ${pid}) - http://localhost:${FRONTEND_PORT}"
        else
            echo -e "${CYAN}Frontend (Dev 端口 ${FRONTEND_PORT})${NC}"
            echo "  ✅ 运行中 (PID: ${pid}) - http://localhost:${FRONTEND_PORT}"
        fi
        return 0
    fi
    echo -e "${CYAN}Frontend (端口 ${FRONTEND_PORT})${NC}"
    if frontend_process_matches "$(cat "${LOG_DIR}/frontend.pid" 2>/dev/null)"; then
        echo "  ⏳ 启动中"
    else
        echo "  ❌ 未运行"
    fi
    return 1
}

# ============================================================================
# Redis 管理
# ============================================================================

start_redis() {
    log_step "启动 Redis (端口 ${REDIS_PORT})"

    local pid_file="${LOG_DIR}/redis.pid"
    local log_file="${LOG_DIR}/redis.log"

    local pid
    if pid="$(find_owned_listener "$REDIS_PORT" redis_process_matches)"; then
        echo "$pid" > "$pid_file"
        status_redis >/dev/null || return 1
        restore_queue_if_needed
        return $?
    fi
    if port_in_use "$REDIS_PORT"; then
        log_error "Redis 端口被非当前账户/实例进程占用，拒绝接管"; return 1
    fi

    # 定位 redis-server / redis-cli
    local redis_bin="${REDIS_BIN:-/data/miniconda3/envs/mineru/bin/redis-server}"
    local redis_cli_bin="${REDIS_CLI_BIN:-/data/miniconda3/envs/mineru/bin/redis-cli}"
    if [ ! -x "$redis_bin" ] || [ ! -x "$redis_cli_bin" ]; then
        log_error "未找到 redis-server，请先安装： mamba install -c conda-forge redis-server"
        return 1
    fi

    mkdir -p "$LOG_DIR"
    log_info "启动 Redis: ${redis_bin} (bind=${REDIS_BIND}, port=${REDIS_PORT}, appendonly=${REDIS_APPENDONLY})"

    touch "${INSTANCE_DATA_DIR}/.queue-recovery-required" || return 1
    "$redis_bin" \
        --daemonize yes \
        --port "$REDIS_PORT" \
        --bind "$REDIS_BIND" \
        --dir "$INSTANCE_DATA_DIR" \
        --requirepass "$REDIS_PASSWORD" \
        --save "" \
        --appendonly "$REDIS_APPENDONLY" \
        --loglevel warning \
        --pidfile "$pid_file" \
        --logfile "$log_file" || return 1

    # 健康检查（鉴权 PING）
    local ok=0
    if [ -n "$redis_cli_bin" ]; then
        for _ in $(seq 1 15); do
            if "$redis_cli_bin" -p "$REDIS_PORT" -a "$REDIS_PASSWORD" --no-auth-warning ping 2>/dev/null | grep -q "PONG"; then
                ok=1
                break
            fi
            sleep 1
        done
    fi

    if [ "$ok" -eq 1 ]; then
        log_info "Redis 就绪 (端口 ${REDIS_PORT})"
        restore_queue_if_needed || return 1
    else
        log_error "Redis 启动后鉴权失败，查看: $log_file"
        return 1
    fi
}

redis_process_matches() {
    local configured_pidfile server_pid
    pid_matches "$1" "redis-server.*:${REDIS_PORT}([[:space:]]|$)" && pid_owned_by_user "$1" || return 1
    # Redis setproctitle 覆盖 /proc/environ，使用服务自身的 pidfile 配置确认实例。
    server_pid="$(REDISCLI_AUTH="$REDIS_PASSWORD" timeout 5 "${REDIS_CLI_BIN:-/data/miniconda3/envs/mineru/bin/redis-cli}" \
        -h "$REDIS_HOST" -p "$REDIS_PORT" --raw INFO server 2>/dev/null | sed -n 's/^process_id:\([0-9]*\)\r*$/\1/p')" || return 1
    [ "$server_pid" = "$1" ] || return 1
    configured_pidfile="$(REDISCLI_AUTH="$REDIS_PASSWORD" timeout 5 "${REDIS_CLI_BIN:-/data/miniconda3/envs/mineru/bin/redis-cli}" \
        -h "$REDIS_HOST" -p "$REDIS_PORT" --raw CONFIG GET pidfile 2>/dev/null | tail -n 1)" || return 1
    [ "$configured_pidfile" = "${LOG_DIR}/redis.pid" ]
}

restore_queue_if_needed() {
    local marker="${INSTANCE_DATA_DIR}/.queue-recovery-required" i
    [ -f "$marker" ] || return 0
    for i in $(active_instance_indices); do
        if worker_is_running "$i"; then
            log_error "Redis 恢复需要先停止 Worker；保留恢复标记"; return 1
        fi
    done
    if [ -f "$DATABASE_PATH" ]; then
        log_info "从 SQLite 恢复本实例 Redis 队列，完成前不启动 Worker"
        rotate_log_if_large "${LOG_DIR}/queue-recovery.log"
        "$PYTHON_BIN" "${SCRIPT_DIR}/reconcile_task_queue.py" --db "$DATABASE_PATH" --apply \
            >> "${LOG_DIR}/queue-recovery.log" 2>&1 || {
            log_error "队列恢复失败: ${LOG_DIR}/queue-recovery.log"; return 1;
        }
        PYTHONPATH="$BACKEND_DIR${PYTHONPATH:+:$PYTHONPATH}" "$PYTHON_BIN" -c 'from redis_queue import get_redis_queue
q = get_redis_queue()
reason = q.client.get(q.config.claim_pause_key)
if reason in ("queue reconciliation", b"queue reconciliation"):
    if not q.clear_claim_maintenance(): raise SystemExit(1)
' || return 1
    fi
    rm -f "$marker"
}

stop_redis() {
    local pid_file="${LOG_DIR}/redis.pid" pid
    if pid="$(find_owned_listener "$REDIS_PORT" redis_process_matches)"; then
        echo "$pid" > "$pid_file"
        terminate_pid_file "$pid_file" "redis-server.*:${REDIS_PORT}([[:space:]]|$)" "" 5 redis_process_matches || return 1
    elif port_in_use "$REDIS_PORT"; then
        log_error "Redis 不属于当前账户/实例，拒绝停止"; return 1
    fi
    rm -f "$pid_file"
    log_info "Redis 已停止；下次启动会从 SQLite 恢复队列"
}

status_redis() {
    find_owned_listener "$REDIS_PORT" redis_process_matches >/dev/null || return 1
    echo -e "${CYAN}Redis (端口 ${REDIS_PORT})${NC}"
    local redis_cli_bin="${REDIS_CLI_BIN:-/data/miniconda3/envs/mineru/bin/redis-cli}"
    if [ -n "$redis_cli_bin" ] && \
       "$redis_cli_bin" -p "$REDIS_PORT" -a "$REDIS_PASSWORD" --no-auth-warning ping 2>/dev/null | grep -q "PONG"; then
        local clients
        clients=$("$redis_cli_bin" -p "$REDIS_PORT" -a "$REDIS_PASSWORD" --no-auth-warning info clients 2>/dev/null | grep "^connected_clients:" | cut -d: -f2 | tr -d '\r')
        echo "  ✅ 运行中 - localhost:${REDIS_PORT} (connected_clients: ${clients:-?})"
        return 0
    else
        echo "  ❌ 未运行"
        return 1
    fi
}

# ============================================================================
# 组合命令
# ============================================================================

start_parent_merge_reconciler() {
    log_step "启动 Parent Merge Reconciler"
    mkdir -p "$MERGE_LOG_DIR"
    local pid_file="${MERGE_LOG_DIR}/reconciler.pid"
    local log_file="${MERGE_LOG_DIR}/reconciler.log"
    local reconciler="${SCRIPT_DIR}/reconcile_parent_merges.py"
    if pid_file_owns_instance "$pid_file" "python.*reconcile_parent_merges.py"; then
        log_info "Parent Merge Reconciler 已在运行 (PID: $(cat "$pid_file"))"
        return 0
    fi
    [ -f "$reconciler" ] || { log_error "缺少 $reconciler"; return 1; }
    rotate_log_if_large "$log_file"
    DATABASE_PATH="$DATABASE_PATH" OUTPUT_PATH="$OUTPUT_PATH" \
    nohup setsid "$PYTHON_BIN" "$reconciler" \
        --apply --watch --report-json \
        --interval-seconds "${PARENT_MERGE_INTERVAL_SECONDS:-30}" \
        --stale-seconds "${PARENT_MERGE_STALE_SECONDS:-300}" \
        --max-attempts "${PARENT_MERGE_MAX_ATTEMPTS:-3}" \
        --child-retention-hours "${PARENT_CHILD_RETENTION_HOURS:-24}" \
        >> "$log_file" 2>&1 &
    local pid=$!
    echo "$pid" > "$pid_file"
    sleep 1
    if pid_matches "$pid" "python.*reconcile_parent_merges.py"; then
        log_info "Parent Merge Reconciler 就绪 (PID: $pid)"
    else
        log_error "Parent Merge Reconciler 启动失败，查看: $log_file"
        return 1
    fi
}

stop_parent_merge_reconciler() {
    log_step "停止 Parent Merge Reconciler"
    terminate_pid_file "${MERGE_LOG_DIR}/reconciler.pid" "python.*reconcile_parent_merges.py" || return 1
}

status_parent_merge_reconciler() {
    echo -e "${CYAN}Parent Merge Reconciler (子任务保留 ${PARENT_CHILD_RETENTION_HOURS:-24}h)${NC}"
    local pid_file="${MERGE_LOG_DIR}/reconciler.pid"
    if pid_file_owns_instance "$pid_file" "python.*reconcile_parent_merges.py"; then
        echo "  ✅ 运行中 (PID: $(cat "$pid_file"))"
        return 0
    else
        echo "  ❌ 未运行"
        return 1
    fi
}

cmd_configure() {
    local target="${1:-}"
    local instance_index="${2:-}"
    shift 2 || true
    case "$target" in
        worker)
            [ -n "$instance_index" ] || { log_error "configure worker 需要指定实例编号"; return 1; }
            configure_worker_instance "$instance_index" "$@"
            ;;
        *) log_error "未知 configure 目标: $target (可选: worker)"; return 1 ;;
    esac
}

selected_instance_indices() {
    if [ -n "${1:-}" ]; then
        worker_index_valid "$1" && instance_index_active "$1" || { log_error "未激活的实例: $1" >&2; return 1; }
        echo "$1"
    else
        active_instance_indices
    fi
}

assert_manual_control() {
    local i pid
    for i in $(selected_instance_indices "${1:-}"); do
        if compute_supervisor_is_running "$i"; then
            log_error "Compute #$i 正由 supervisor 管理，请先从监督入口停机；Worker 重启请用 restart worker $i"; return 1
        fi
    done
    for pid in $(pgrep -f '[t]ianshu.sh supervise (node|control)' 2>/dev/null); do
        if pid_owns_instance_data "$pid"; then
            log_error "实例由 supervisor PID $pid 管理，请先从监督入口停机"; return 1
        fi
    done
}

pause_workers() {
    local index="${1:-}" indices i rc=0 child
    local children=()
    indices="$(selected_instance_indices "$index")" || return 1
    for i in $indices; do mark_worker_drain "$i" || return 1; done
    for i in $indices; do wait_worker_drain "$i" "${DRAIN_WAIT_SECONDS:-300}" & children+=("$!"); done
    for child in "${children[@]}"; do wait "$child" || rc=2; done
    if [ "$rc" -ne 0 ]; then log_warn "排空超时，保留暂停状态和运行进程"; fi
    return "$rc"
}

resume_workers() {
    local indices i
    indices="$(selected_instance_indices "${1:-}")" || return 1
    for i in $indices; do check_worker_dependencies "$i" || return 1; done
    for i in $indices; do
        if ! worker_is_running "$i"; then
            assert_manual_control "$i" || return 1
            start_worker_instance "$i" && wait_worker_instance_ready "$i" || return 1
        fi
        rm -f "$(worker_drain_file "$i")" "$(worker_disabled_file "$i")" || return 1
    done
    log_info "Worker 已恢复消费"
}

cmd_pause_resume() {
    local action="$1" target="${2:-worker}" index="${3:-}"
    [ "$target" = "worker" ] || [ "$target" = "all" ] || { log_error "仅支持 worker 或 all"; return 1; }
    if [ "$action" = pause ]; then pause_workers "$index"; else resume_workers "$index"; fi
}

safe_stop_workers() {
    local index="${1:-}" force="${2:-}" rc
    [ -z "$force" ] || [ "$force" = "--force" ] || return 1
    pause_workers "$index"; rc=$?
    if [ "$rc" -ne 0 ]; then
        [ "$rc" -eq 2 ] && [ "$force" = "--force" ] || return "$rc"
        log_warn "显式强制停止，可能中断在途任务"
    fi
    stop_workers "$index"
}

start_compute() {
    local indices i
    indices="$(selected_instance_indices "${1:-}")" || return 1
    status_api >/dev/null && status_redis >/dev/null || { log_error "先启动 API 和 Redis"; return 1; }
    for i in $indices; do
        if external_vllm_enabled; then external_vllm_http_ready || return 1
        else start_vllm_instance "$i" || return 1; fi
        start_worker_instance "$i" && wait_worker_instance_ready "$i" || return 1
    done
}

storage_running() {
    local pid
    [ -f "${MINERU_STORAGE_DIR:-${INSTANCE_DATA_DIR}/storage}/service.pid" ] || return 1
    pid=$(cat "${MINERU_STORAGE_DIR:-${INSTANCE_DATA_DIR}/storage}/service.pid")
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    [ "$(stat -c %u "/proc/$pid" 2>/dev/null)" = "$(id -u)" ] || return 1
    "$MINERU_STORAGE_PYTHON" - "$pid" "${MINERU_STORAGE_DIR:-}" "${MINERU_PDF_LEDGER:-}" <<'CHECK'
import pathlib,sys
try:
    argv=pathlib.Path('/proc/'+sys.argv[1]+'/cmdline').read_bytes().decode().split('\0')
    ok=any(v.endswith('/storage_service.py') for v in argv)
    for key,value in [('--root',sys.argv[2]),('--ledger',sys.argv[3])]:
        ok=ok and key in argv and argv[argv.index(key)+1]==value
    raise SystemExit(0 if ok else 1)
except (OSError,ValueError,IndexError):raise SystemExit(1)
CHECK
}

start_storage() {
    [ -n "${MINERU_PDF_LEDGER:-}" ] || { log_info "Storage 未配置 ledger，跳过"; return 0; }
    mkdir -p "$MINERU_STORAGE_DIR" || return 1
    if [ "${TIANSHU_STORAGE_AUTORESTART:-0}" != 1 ]; then rm -f "$MINERU_STORAGE_DIR/disabled"; fi
    [ ! -f "$MINERU_STORAGE_DIR/disabled" ] || return 0
    storage_running && { [ "${TIANSHU_STORAGE_AUTORESTART:-0}" = 1 ] || log_info "Storage 已运行"; return 0; }
    [ -r "$MINERU_PDF_LEDGER" ] && [ -r "$MINERU_STORAGE_CONFIG" ] || { log_error "Storage ledger/config 缺失"; return 1; }
    "$MINERU_STORAGE_PYTHON" - "$MINERU_STORAGE_TOOLS" "$MINERU_STORAGE_DIR" <<'INIT' || return 1
import sys
sys.path.insert(0,sys.argv[1])
from result_lifecycle import initialize
initialize(sys.argv[2]).close()
INIT
    local storage_py_lib=""
    storage_py_lib="$(cd "$(dirname "$MINERU_STORAGE_PYTHON")/.." 2>/dev/null && pwd)/lib"
    if [ -d "$storage_py_lib" ]; then
        LD_LIBRARY_PATH="${storage_py_lib}${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
        nohup setsid "$MINERU_STORAGE_PYTHON" -u "$MINERU_STORAGE_TOOLS/storage_service.py" \
            --root "$MINERU_STORAGE_DIR" --ledger "$MINERU_PDF_LEDGER" --config "$MINERU_STORAGE_CONFIG" \
            --instance "$INSTANCE_ID" >> "$MINERU_STORAGE_DIR/service.log" 2>&1 < /dev/null &
    else
        nohup setsid "$MINERU_STORAGE_PYTHON" -u "$MINERU_STORAGE_TOOLS/storage_service.py" \
            --root "$MINERU_STORAGE_DIR" --ledger "$MINERU_PDF_LEDGER" --config "$MINERU_STORAGE_CONFIG" \
            --instance "$INSTANCE_ID" >> "$MINERU_STORAGE_DIR/service.log" 2>&1 < /dev/null &
    fi
    echo "$!" > "$MINERU_STORAGE_DIR/service.pid"
    sleep 2
    storage_running || { log_error "Storage 启动失败，查看 service.log"; return 1; }
    log_info "Storage 已启动（自动归档/按需恢复/恢复缓存清理；不执行首次删除）"
}

stop_storage() {
    [ -n "${MINERU_STORAGE_DIR:-}" ] || return 0
    mkdir -p "$MINERU_STORAGE_DIR"
    touch "$MINERU_STORAGE_DIR/disabled"
    if storage_running; then
        local pid timeout=0
        pid=$(cat "$MINERU_STORAGE_DIR/service.pid")
        kill -TERM "$pid" || return 1
        while storage_running; do
            [ "$timeout" -lt 120 ] || { log_error "Storage 正在完成操作，尚未退出；未强制终止"; return 1; }
            sleep 2; timeout=$((timeout+2))
        done
    fi
    rm -f "$MINERU_STORAGE_DIR/service.pid"
}

status_storage() {
    [ -n "${MINERU_PDF_LEDGER:-}" ] || { echo 'Storage: disabled (no ledger)'; return 0; }
    storage_running || { echo 'Storage: stopped'; return 1; }
    "$MINERU_STORAGE_PYTHON" - "$MINERU_STORAGE_DIR" <<'STATUS'
import datetime, json, pathlib, sys
root = pathlib.Path(sys.argv[1])
bad = False
warn_errors = 0
for name in ('service', 'archive', 'restore', 'cleanup'):
    try:
        obj = json.loads((root / (name + '.json')).read_text())
        print(name + ': ' + json.dumps(obj, ensure_ascii=False))
        age = (datetime.datetime.now(datetime.timezone.utc) - datetime.datetime.fromisoformat(obj['updated_at'])).total_seconds()
        bad = bad or obj.get('phase') == 'error' or (name == 'service' and age > 60)
        if name == 'service':
            warn_errors = int(obj.get('tasks', {}).get('error', 0) or 0)
    except (OSError, ValueError, KeyError) as exc:
        print(name + ': ' + str(exc))
        bad = True
if warn_errors > 0:
    print(f'  ⚠️  历史归档异常任务累计 {warn_errors} 条（服务进程本身运行正常，不阻塞健康判定）')
raise SystemExit(1 if bad else 0)
STATUS
}

cmd_start() {
    local target="${1:-all}" instance_index="${2:-}" rc=0
    if [ -n "$instance_index" ]; then
        case "$target" in
            worker|vllm|compute) selected_instance_indices "$instance_index" >/dev/null || return 1 ;;
            frontend) [ "$instance_index" = "--dev" ] || { log_error "frontend 仅接受 --dev 参数"; return 1; } ;;
            *) log_error "$target 不接受实例编号"; return 1 ;;
        esac
    fi
    if [ "$target" = storage ]; then start_storage; return $?; fi
    preflight_start "$target" || return 1
    case "$target" in
        all|worker|vllm|compute|api|redis)
            if [ "$target" != api ] || [ "${TIANSHU_SKIP_WATCHDOG_STOP:-0}" != 1 ]; then
                assert_manual_control "$instance_index" || return 1
            fi ;;
    esac
    init_dirs || return 1
    source_ascend_env
    check_instance_conflict || return 1
    case "$target" in all|api) save_api_port || return 1 ;; esac
    case "$target" in
        redis) start_redis || rc=1 ;;
        vllm) start_vllm "$instance_index" || rc=1 ;;
        api) start_api || rc=1 ;;
        mcp) start_mcp || rc=1 ;;
        worker) start_workers "$instance_index" || rc=1 ;;
        compute) start_compute "$instance_index" || rc=1 ;;
        watchdog) start_watchdog || rc=1 ;;
        scheduler) start_scheduler || rc=1 ;;
        reconciler) start_parent_merge_reconciler || rc=1 ;;
        frontend) start_frontend "$instance_index" || rc=1 ;;
        all)
            start_redis || return 1
            start_vllm || return 1
            start_storage || rc=1
            start_api || return 1
            start_workers || return 1
            start_watchdog || rc=1
            start_scheduler || rc=1
            start_parent_merge_reconciler || rc=1
            start_mcp || rc=1
            start_frontend || rc=1
            ;;
        *) log_error "未知服务: $target"; return 1 ;;
    esac
    [ "$rc" -ne 0 ] || log_info "启动完成"
    return "$rc"
}

cmd_stop() {
    local target="${1:-all}" instance_index="${2:-}" force="${3:-}" i indices
    if [ "$target" = storage ]; then stop_storage; return $?; fi
    if [ "$instance_index" = "--force" ]; then force="$instance_index"; instance_index=""; fi
    if [ -n "$instance_index" ]; then
        case "$target" in worker|vllm|compute) ;; *) log_error "$target 不接受实例编号"; return 1 ;; esac
    fi
    indices="$(selected_instance_indices "$instance_index")" || return 1
    if [ "$target" = "vllm" ] && external_vllm_enabled; then stop_vllm; return $?; fi
    if [ -n "$instance_index" ] && [ "$VLLM_ENDPOINT_STRATEGY" = "ring3" ]; then
        case "$target" in vllm|compute) log_error "ring3 必须停止整个计算组"; return 1 ;; esac
    fi
    if [ "$target" != api ] || [ "${TIANSHU_SKIP_WATCHDOG_STOP:-0}" != 1 ]; then
        assert_manual_control "$instance_index" || return 1
    fi
    case "$target" in
        vllm|compute)
            safe_stop_workers "$instance_index" "$force" || return $?
            if ! external_vllm_enabled; then for i in $indices; do stop_vllm_instance "$i" || return 1; done; fi
            ;;
        worker) safe_stop_workers "$instance_index" "$force" || return $? ;;
        api)
            [ "${TIANSHU_SKIP_WATCHDOG_STOP:-0}" = "1" ] || stop_watchdog || return 1
            stop_api || return 1 ;;
        mcp) stop_mcp || return 1 ;;
        frontend) stop_frontend || return 1 ;;
        watchdog) stop_watchdog || return 1 ;;
        scheduler) stop_scheduler || return 1 ;;
        reconciler) stop_parent_merge_reconciler || return 1 ;;
        redis)
            if find_owned_listener "$API_PORT" api_process_matches >/dev/null; then log_error "先停止 API 再停止 Redis"; return 1; fi
            for i in $indices; do
                if worker_is_running "$i"; then log_error "先停止 Worker 再停止 Redis"; return 1; fi
            done
            if pid_file_owns_instance "${SCHEDULER_LOG_DIR}/scheduler.pid" "python.*task_scheduler.py" ||
               pid_file_owns_instance "${MERGE_LOG_DIR}/reconciler.pid" "python.*reconcile_parent_merges.py"; then
                log_error "先停止 scheduler/reconciler 再停止 Redis"; return 1
            fi
            stop_redis || return 1 ;;
        all)
            stop_storage || return 1
            stop_watchdog || return 1
            stop_scheduler || return 1
            stop_parent_merge_reconciler || return 1
            safe_stop_workers "" "$force" || return $?
            stop_frontend || return 1
            stop_mcp || return 1
            stop_api || return 1
            stop_vllm || return 1
            stop_redis || return 1
            release_instance_lock || return 1
            ;;
        *) log_error "未知服务: $target"; return 1 ;;
    esac
}

rollback_core_restart() {
    local i
    log_warn "核心重启未进入切换阶段，恢复 API、Worker 与控制器"
    start_api || true
    for i in $(active_instance_indices); do
        rm -f "$(worker_drain_file "$i")" "$(worker_disabled_file "$i")"
        worker_is_running "$i" || start_worker_instance "$i" || true
    done
    start_parent_merge_reconciler || true
    start_scheduler || true
    start_watchdog || true
}

restart_core() {
    local force="${1:-}" i drain_failed=0 rc=0
    assert_manual_control || return 1
    [ -z "$force" ] || [ "$force" = "--force" ] || { log_error "restart core 仅接受 --force"; return 1; }
    init_dirs || return 1
    source_ascend_env
    validate_active_instance_indices || return 1
    check_instance_conflict || return 1

    status_redis >/dev/null || { log_error "Redis 未就绪；core 重启不会重启 Redis"; return 1; }
    if external_vllm_enabled; then
        external_vllm_http_ready || { log_error "外部 VLLM 无可用端点或配置无效"; return 1; }
    else
        for i in $(active_instance_indices); do
            if ! vllm_is_running "$i" || ! vllm_http_ready "$i"; then
                log_error "VLLM #${i} 未就绪；core 重启不会重启 vLLM"
                return 1
            fi
        done
    fi

    log_step "安全重启核心服务 (实例 ${INSTANCE_ID}, Worker ${MINERU_ACTIVE_INSTANCE_INDICES})"
    # 先停止自动拉起组件，避免切换期间发生竞态；再停止 API 阻止新任务进入。
    stop_watchdog || rc=1
    stop_scheduler || rc=1
    stop_parent_merge_reconciler || rc=1
    stop_api || rc=1
    [ "$rc" -eq 0 ] || { rollback_core_restart; return 1; }

    # 同时标记全部 worker，再并行进入排空窗口，避免逐个标记时仍向后面的 worker 派发任务。
    for i in $(active_instance_indices); do mark_worker_drain "$i" || drain_failed=1; done
    local drain_pids=() drain_pid
    for i in $(active_instance_indices); do
        wait_worker_drain "$i" "${DRAIN_WAIT_SECONDS:-300}" &
        drain_pids+=("$!")
    done
    for drain_pid in "${drain_pids[@]}"; do wait "$drain_pid" || drain_failed=1; done
    if [ "$drain_failed" -ne 0 ] && [ "$force" != "--force" ] && [ "${DRAIN_FORCE_STOP:-false}" != "true" ]; then
        log_warn "至少一个 Worker 未在超时内完成 drain；未停止 Worker。可审查任务后使用 restart core --force"
        start_api || true
        log_warn "Worker 保持暂停；可执行 resume 恢复消费，并 start 启动控制器"
        return 2
    fi
    [ "$drain_failed" -eq 0 ] || log_warn "使用 force 继续，可能中断 in-flight task"

    for i in $(active_instance_indices); do stop_worker_instance "$i" || rc=1; done
    [ "$rc" -eq 0 ] || { rollback_core_restart; return 1; }

    start_api || return 1
    for i in $(active_instance_indices); do
        start_worker_instance "$i" || { rc=1; continue; }
        wait_worker_instance_ready "$i" "$WORKER_READY_TIMEOUT" || { log_error "Worker #${i} 未稳定就绪"; rc=1; }
    done
    start_parent_merge_reconciler || rc=1
    start_scheduler || rc=1
    start_watchdog || rc=1
    [ "$rc" -eq 0 ] || return 1
    cmd_status --strict
}

cmd_restart() {
    local target="${1:-all}"
    local instance_index="${2:-}"
    local force_flag="${3:-}"
    if [ "$target" = "core" ]; then
        restart_core "$instance_index"
        return $?
    fi
    if [ "$instance_index" = "--force" ]; then force_flag="$instance_index"; instance_index=""; fi
    if [ -n "$instance_index" ]; then
        case "$target" in
            worker)
                log_step "重启 Worker #${instance_index}"
                restart_worker_instance "$instance_index" "$force_flag"
                return $?
                ;;
            compute)
                log_step "重启 Compute #${instance_index} (Worker + VLLM)"
                restart_compute_instance "$instance_index" "$force_flag"
                return $?
                ;;
        esac
    fi
    local restart_watchdog=0
    case "$target" in
        api|worker|vllm)
            pid_file_owns_instance "${WORKER_LOG_DIR}/watchdog.pid" "tianshu-watchdog" && restart_watchdog=1
            ;;
    esac
    if [ "$target" = "vllm" ] || [ "$target" = "compute" ]; then
        local i was_running=""
        for i in $(selected_instance_indices "$instance_index"); do worker_is_running "$i" && was_running="$was_running $i"; done
        cmd_stop "$target" "$instance_index" "$force_flag" || return $?
        if [ "$target" = "compute" ]; then cmd_start compute "$instance_index" || return 1
        else
            cmd_start vllm "$instance_index" || return 1
            for i in $was_running; do start_worker_instance "$i" && wait_worker_instance_ready "$i" || return 1; done
        fi
    else
        cmd_stop "$target" "$instance_index" "$force_flag" || return $?
        cmd_start "$target" "$instance_index" || return 1
    fi
    if [ "$restart_watchdog" -eq 1 ]; then
        start_watchdog
    fi
}

cmd_drain() {
    local target="${1:-worker}"
    local instance_index="${2:-}"
    case "$target" in
        worker)
            [ -n "$instance_index" ] || { log_error "drain worker 需要指定实例编号"; exit 1; }
            drain_worker_instance "$instance_index"
            ;;
        *) log_error "未知 drain 目标: $target (可选: worker)"; exit 1 ;;
    esac
}

supervise_child() {
    local name="$1"
    local start_fn="$2"
    local pid_file="$3"
    local expected="$4"
    local backoff=1
    local max_backoff="${SUPERVISOR_MAX_BACKOFF:-60}"

    while true; do
        "$start_fn" || true
        if pid_file_matches "$pid_file" "$expected"; then
            local pid
            pid="$(cat "$pid_file")"
            log_info "Supervisor watching ${name} (PID: ${pid})"
            if ! wait "$pid" 2>/dev/null; then
                while pid_file_matches "$pid_file" "$expected"; do
                    sleep 5
                done
            fi
            rm -f "$pid_file"
            log_warn "Supervisor detected ${name} exit; restarting after ${backoff}s"
        else
            log_warn "Supervisor could not start ${name}; retrying after ${backoff}s"
        fi
        sleep "$backoff"
        if [ "$backoff" -lt "$max_backoff" ]; then
            backoff=$((backoff * 2))
            [ "$backoff" -gt "$max_backoff" ] && backoff="$max_backoff"
        fi
    done
}

supervise_node() {
    separator
    echo -e "${CYAN}  MinerU Tianshu - 监督完整节点${NC}"
    separator
    init_dirs || return 1
    source_ascend_env
    check_instance_conflict || return 1

    start_redis || return 1
    start_api || return 1
    start_mcp || log_warn "Node supervisor: MCP 启动失败，将继续监督核心计算链路"
    start_frontend || log_warn "Node supervisor: Frontend 启动失败，将继续监督核心计算链路"

    local supervisor_pids=()
    local cleanup_started=0
    cleanup_node_supervisor() {
        [ "$cleanup_started" -eq 0 ] || return 0
        cleanup_started=1
        if [ "${#supervisor_pids[@]}" -gt 0 ]; then
            kill "${supervisor_pids[@]}" 2>/dev/null || true
            wait "${supervisor_pids[@]}" 2>/dev/null || true
        fi
    }
    trap 'cleanup_node_supervisor; exit 0' INT TERM
    trap cleanup_node_supervisor EXIT

    cmd_supervise control &
    supervisor_pids+=("$!")
    local i compute_count=0
    for i in $(active_instance_indices); do
        supervise_compute_instance "$i" &
        supervisor_pids+=("$!")
        compute_count=$((compute_count + 1))
    done
    log_info "Node supervisor watching control + ${compute_count} active compute supervisors (${MINERU_ACTIVE_INSTANCE_INDICES})"

    wait -n "${supervisor_pids[@]}"
    local rc=$?
    [ "$rc" -ne 0 ] || rc=1
    log_error "Node supervisor detected a child supervisor exit (rc=${rc}); terminating owned supervisors"
    cleanup_node_supervisor
    return "$rc"
}

supervise_compute_instance() {
    local i="$1"
    worker_index_valid "$i" || { log_error "无效 Compute 编号: $i"; return 1; }
    external_vllm_enabled || vllm_index_valid "$i" || { log_error "无效 Compute 编号: $i"; return 1; }
    instance_index_active "$i" || { log_error "Compute #${i} 未包含在 MINERU_ACTIVE_INSTANCE_INDICES=${MINERU_ACTIVE_INSTANCE_INDICES}"; return 1; }

    separator
    echo -e "${CYAN}  MinerU Tianshu - 监督 Compute #${i}${NC}"
    separator
    init_dirs || return 1
    source_ascend_env
    check_instance_conflict || return 1

    if worker_is_running "$i" || { ! external_vllm_enabled && vllm_is_running "$i"; }; then
        if [ "${SUPERVISE_COMPUTE_REPLACE:-false}" != "true" ]; then
            log_error "Compute #${i} 已有运行进程；先安全停止，或显式设置 SUPERVISE_COMPUTE_REPLACE=true"
            return 2
        fi
        if [ "${VLLM_ENDPOINT_STRATEGY:-local}" = "ring3" ]; then
            log_error "supervise compute ${i} 不支持替换 ring3 worker"
            return 1
        fi
        if worker_is_running "$i"; then
            drain_worker_instance "$i" "${DRAIN_WAIT_SECONDS:-300}" || return 2
            stop_worker_instance "$i" || return 1
        fi
        if ! external_vllm_enabled && vllm_is_running "$i"; then
            stop_vllm_instance "$i" || return 1
        fi
    fi

    local vllm_pid=""
    local worker_pid=""
    local cleanup_started=0
    local backoff="${COMPUTE_SUPERVISOR_BACKOFF_SECONDS:-1}"
    local max_backoff="${SUPERVISOR_MAX_BACKOFF:-60}"
    local poll_seconds="$COMPUTE_SUPERVISOR_POLL_SECONDS"
    local health_interval="$COMPUTE_SUPERVISOR_HEALTH_INTERVAL_SECONDS"
    local health_failure_threshold="$COMPUTE_SUPERVISOR_HEALTH_FAILURE_THRESHOLD"
    local heartbeat_seconds="$COMPUTE_SUPERVISOR_HEARTBEAT_SECONDS"
    local health_probe_timeout="$SUPERVISOR_HEALTH_PROBE_TIMEOUT_SECONDS"
    case "$poll_seconds" in ""|*[!0-9]*|0) poll_seconds=5 ;; esac
    case "$health_interval" in ""|*[!0-9]*|0) health_interval=15 ;; esac
    case "$health_failure_threshold" in ""|*[!0-9]*|0) health_failure_threshold=3 ;; esac
    case "$heartbeat_seconds" in ""|*[!0-9]*|0) heartbeat_seconds=300 ;; esac
    case "$health_probe_timeout" in ""|*[!0-9]*|0) health_probe_timeout=5 ;; esac

    stop_owned_compute() {
        stop_worker_instance "$i" || true
        external_vllm_enabled || stop_vllm_instance "$i" || true
        [ -z "$worker_pid" ] || wait "$worker_pid" 2>/dev/null || true
        [ -z "$vllm_pid" ] || wait "$vllm_pid" 2>/dev/null || true
        worker_pid=""
        vllm_pid=""
    }
    cleanup_compute_supervisor() {
        [ "$cleanup_started" -eq 0 ] || return 0
        cleanup_started=1
        rm -f "$(compute_supervisor_pid_file "$i")" "$(compute_supervisor_heartbeat_file "$i")"
        log_info "Compute #${i} supervisor 正在停止子进程"
        stop_owned_compute
    }
    wait_compute_backoff() {
        sleep "$backoff"
        if [ "$backoff" -lt "$max_backoff" ]; then
            backoff=$((backoff * 2))
            [ "$backoff" -gt "$max_backoff" ] && backoff="$max_backoff"
        fi
    }
    trap 'cleanup_compute_supervisor; exit 0' INT TERM
    trap cleanup_compute_supervisor EXIT
    write_compute_supervisor_state "$i"

    while true; do
        if ! external_vllm_enabled; then
            if ! start_vllm_instance "$i"; then
                log_warn "Compute #${i} supervisor could not start VLLM; retrying after ${backoff}s"
                stop_owned_compute
                wait_compute_backoff
                continue
            fi
            vllm_pid="$(cat "$(vllm_pid_file "$i")" 2>/dev/null)"
        fi

        if ! SUPERVISE_PRESERVE_DRAIN=true start_worker_instance "$i"; then
            log_warn "Compute #${i} supervisor could not start Worker; retrying pair after ${backoff}s"
            stop_owned_compute
            wait_compute_backoff
            continue
        fi
        worker_pid="$(cat "$(worker_pid_file "$i")" 2>/dev/null)"
        if external_vllm_enabled; then
            log_info "Compute #${i} supervisor watching external VLLM + Worker PID ${worker_pid}"
        else
            log_info "Compute #${i} supervisor watching VLLM PID ${vllm_pid}, Worker PID ${worker_pid}"
        fi
        write_compute_supervisor_state "$i"
        if ! wait_worker_instance_ready "$i" "$WORKER_READY_TIMEOUT"; then
            log_warn "Compute #${i} Worker did not become ready within ${WORKER_READY_TIMEOUT}s; restarting pair after ${backoff}s"
            stop_owned_compute
            wait_compute_backoff
            continue
        fi

        local failed_component=""
        local failure_reason=""
        local vllm_health_failures=0
        local worker_health_failures=0
        local now
        local last_health_check=0
        local last_heartbeat
        last_heartbeat="$(date +%s)"
        while true; do
            handle_supervised_worker_restart_request "$i"
            local restart_request_rc=$?
            if [ "$restart_request_rc" -ne 0 ]; then
                failed_component="Worker"
                failure_reason="supervised restart did not reach ready"
                break
            fi
            write_compute_supervisor_state "$i"

            if ! external_vllm_enabled && ! pid_matches "$vllm_pid" "$(vllm_expected_cmd)" "$((VLLM_BASE_PORT + i))"; then
                failed_component="VLLM"
                failure_reason="process exited"
                break
            fi
            if ! pid_matches "$worker_pid" "$(worker_expected_cmd)" "$((WORKER_BASE_PORT + i))"; then
                failed_component="Worker"
                failure_reason="process exited"
                break
            fi

            now="$(date +%s)"
            if [ $((now - last_health_check)) -ge "$health_interval" ]; then
                if { external_vllm_enabled && external_vllm_http_ready "$health_probe_timeout"; } || { ! external_vllm_enabled && vllm_http_healthy "$i" "$health_probe_timeout"; }; then
                    vllm_health_failures=0
                else
                    vllm_health_failures=$((vllm_health_failures + 1))
                    log_warn "Compute #${i} VLLM health probe failed (${vllm_health_failures}/${health_failure_threshold})"
                fi
                if worker_http_healthy "$i" "$health_probe_timeout"; then
                    worker_health_failures=0
                else
                    worker_health_failures=$((worker_health_failures + 1))
                    log_warn "Compute #${i} Worker health probe failed (${worker_health_failures}/${health_failure_threshold})"
                fi
                last_health_check="$now"
                if [ "$vllm_health_failures" -ge "$health_failure_threshold" ]; then
                    failed_component="VLLM"
                    failure_reason="${vllm_health_failures} consecutive health probe failures"
                    break
                fi
                if [ "$worker_health_failures" -ge "$health_failure_threshold" ]; then
                    failed_component="Worker"
                    failure_reason="${worker_health_failures} consecutive health probe failures"
                    break
                fi
            fi

            if [ $((now - last_heartbeat)) -ge "$heartbeat_seconds" ]; then
                log_info "Compute #${i} supervisor heartbeat: VLLM ${vllm_pid:-external}, Worker PID ${worker_pid}, health=ok"
                last_heartbeat="$now"
            fi
            sleep "$poll_seconds"
        done

        log_error "Compute #${i} supervisor detected ${failed_component} failure: ${failure_reason}"
        stop_owned_compute
        log_warn "Compute #${i} supervisor restarting owned services after ${backoff}s"
        wait_compute_backoff
    done
}
cmd_supervise() {
    local target="${1:-control}"
    local instance_index="${2:-}"
    if [ "$target" = "compute" ]; then
        [ -n "$instance_index" ] || { log_error "supervise compute 需要指定实例编号"; return 1; }
        supervise_compute_instance "$instance_index"
        return $?
    fi
    if [ "$target" = "node" ]; then
        supervise_node
        return $?
    fi
    if [ "$target" != "control" ]; then
        log_error "未知 supervise 目标: $target (可选: control|compute|node)"
        return 1
    fi

    separator
    echo -e "${CYAN}  MinerU Tianshu - 监督 Watchdog/Scheduler${NC}"
    separator
    init_dirs || return 1
    source_ascend_env
    check_instance_conflict || return 1

    TIANSHU_STORAGE_AUTORESTART=1 start_storage || return 1
    supervise_child "watchdog" start_watchdog "${WORKER_LOG_DIR}/watchdog.pid" "tianshu-watchdog" &
    local watchdog_supervisor=$!
    supervise_child "scheduler" start_scheduler "${SCHEDULER_LOG_DIR}/scheduler.pid" "python.*task_scheduler.py" &
    local scheduler_supervisor=$!
    supervise_child "parent-merge" start_parent_merge_reconciler "${MERGE_LOG_DIR}/reconciler.pid" "python.*reconcile_parent_merges.py" &
    local merge_supervisor=$!

    trap 'kill "$watchdog_supervisor" "$scheduler_supervisor" "$merge_supervisor" 2>/dev/null || true; wait "$watchdog_supervisor" "$scheduler_supervisor" "$merge_supervisor" 2>/dev/null || true; stop_watchdog; stop_storage; stop_scheduler; stop_parent_merge_reconciler; exit 0' INT TERM EXIT
    wait -n "$watchdog_supervisor" "$scheduler_supervisor" "$merge_supervisor"
    local rc=$?
    kill "$watchdog_supervisor" "$scheduler_supervisor" "$merge_supervisor" 2>/dev/null || true
    wait "$watchdog_supervisor" "$scheduler_supervisor" "$merge_supervisor" 2>/dev/null || true
    return "$rc"
}

cmd_config() {
    local subcmd="${1:-show}" flag="${2:-}" extra_flag="${3:-}" env_file="${RUNTIME_CONFIG_DIR}/tianshu.env"
    local cli_args=()
    case "$subcmd" in
        show|validate|template)
            [ -z "$flag" ] || cli_args+=("$flag")
            [ -z "$extra_flag" ] || cli_args+=("$extra_flag")
            if [ -x "$PYTHON_BIN" ] && [ -f "${BACKEND_DIR}/ops/cli.py" ]; then
                PYTHONPATH="${BACKEND_DIR}${PYTHONPATH:+:${PYTHONPATH}}" \
                TIANSHU_INSTANCE_ID="$INSTANCE_ID" \
                PROJECT_ROOT="$PROJECT_ROOT" \
                DATA_ROOT="$DATA_ROOT" \
                INSTANCE_DATA_DIR="$INSTANCE_DATA_DIR" \
                RUNTIME_CONFIG_DIR="$RUNTIME_CONFIG_DIR" \
                DATABASE_PATH="$DATABASE_PATH" \
                OUTPUT_PATH="$OUTPUT_PATH" \
                UPLOAD_PATH="$UPLOAD_PATH" \
                LOG_DIR="$LOG_DIR" \
                WORKER_RUNTIME_DIR="$WORKER_RUNTIME_DIR" \
                PYTHON_BIN="$PYTHON_BIN" \
                VLLM_BIN="${VLLM_BIN:-}" \
                VLLM_MODEL_PATH="$VLLM_MODEL_PATH" \
                MINERU_VLLM_API_LIST="${MINERU_VLLM_API_LIST:-}" \
                VLLM_ENDPOINT_STRATEGY="$VLLM_ENDPOINT_STRATEGY" \
                MINERU_ACTIVE_INSTANCE_INDICES="$MINERU_ACTIVE_INSTANCE_INDICES" \
                VLLM_NUM_INSTANCES="$VLLM_NUM_INSTANCES" \
                WORKER_NUM_INSTANCES="$WORKER_NUM_INSTANCES" \
                VLLM_BASE_PORT="$VLLM_BASE_PORT" \
                WORKER_BASE_PORT="$WORKER_BASE_PORT" \
                API_PORT="$API_PORT" \
                API_PORT_AUTO="$API_PORT_AUTO" \
                MCP_PORT="$MCP_PORT" \
                FRONTEND_MODE="$FRONTEND_MODE" \
                FRONTEND_PORT="$FRONTEND_PORT" \
                FRONTEND_DIST_DIR="$FRONTEND_DIST_DIR" \
                REDIS_QUEUE_ENABLED="$REDIS_QUEUE_ENABLED" \
                REDIS_HOST="$REDIS_HOST" \
                REDIS_PORT="$REDIS_PORT" \
                REDIS_DB="$REDIS_DB" \
                REDIS_BIND="$REDIS_BIND" \
                REDIS_APPENDONLY="$REDIS_APPENDONLY" \
                REDIS_PASSWORD="$REDIS_PASSWORD" \
                SQLITE_QUEUE_FALLBACK="$SQLITE_QUEUE_FALLBACK" \
                TIANSHU_ENABLED_ENGINES="$TIANSHU_ENABLED_ENGINES" \
                ALLOWED_LOCAL_INPUT_ROOTS="${ALLOWED_LOCAL_INPUT_ROOTS:-}" \
                LOG_ROTATE_MAX_BYTES="$LOG_ROTATE_MAX_BYTES" \
                MINERU_PDF_LEDGER="${MINERU_PDF_LEDGER:-}" \
                MINERU_STORAGE_TOOLS="$MINERU_STORAGE_TOOLS" \
                MINERU_STORAGE_PYTHON="$MINERU_STORAGE_PYTHON" \
                MINERU_STORAGE_DIR="${MINERU_STORAGE_DIR:-${INSTANCE_DATA_DIR}/storage}" \
                MINERU_STORAGE_CONFIG="$MINERU_STORAGE_CONFIG" \
                STORAGE_REMOTE_PREFIX="${STORAGE_REMOTE_PREFIX:-}" \
                STORAGE_RCLONE_BWLIMIT="${STORAGE_RCLONE_BWLIMIT:-}" \
                "$PYTHON_BIN" -m ops.cli config "$subcmd" "${cli_args[@]}"
                return $?
            fi
            ;;
    esac

    case "$subcmd" in
        show)
            if [ "$flag" = "--json" ]; then
                INSTANCE_ID="$INSTANCE_ID" PROJECT_ROOT="$PROJECT_ROOT" DATA_ROOT="$DATA_ROOT" \
                INSTANCE_DATA_DIR="$INSTANCE_DATA_DIR" RUNTIME_CONFIG_DIR="$RUNTIME_CONFIG_DIR" \
                DATABASE_PATH="$DATABASE_PATH" OUTPUT_PATH="$OUTPUT_PATH" UPLOAD_PATH="$UPLOAD_PATH" \
                LOG_DIR="$LOG_DIR" MINERU_ACTIVE_INSTANCE_INDICES="$MINERU_ACTIVE_INSTANCE_INDICES" \
                VLLM_MODEL_PATH="$VLLM_MODEL_PATH" VLLM_BASE_PORT="$VLLM_BASE_PORT" \
                WORKER_BASE_PORT="$WORKER_BASE_PORT" API_PORT="$API_PORT" API_PORT_AUTO="$API_PORT_AUTO" \
                MCP_PORT="$MCP_PORT" FRONTEND_MODE="$FRONTEND_MODE" FRONTEND_PORT="$FRONTEND_PORT" \
                FRONTEND_DIST_DIR="$FRONTEND_DIST_DIR" REDIS_QUEUE_ENABLED="$REDIS_QUEUE_ENABLED" \
                REDIS_HOST="$REDIS_HOST" REDIS_PORT="$REDIS_PORT" \
                TIANSHU_ENABLED_ENGINES="$TIANSHU_ENABLED_ENGINES" \
                LOG_ROTATE_MAX_BYTES="$LOG_ROTATE_MAX_BYTES" MINERU_PDF_LEDGER="${MINERU_PDF_LEDGER:-}" \
                "$PYTHON_BIN" - <<'PY'
import json, os
print(json.dumps({
    "instance_id": os.environ.get("INSTANCE_ID"),
    "project_root": os.environ.get("PROJECT_ROOT"),
    "data_root": os.environ.get("DATA_ROOT"),
    "instance_data_dir": os.environ.get("INSTANCE_DATA_DIR"),
    "runtime_config_dir": os.environ.get("RUNTIME_CONFIG_DIR"),
    "tianshu_env_file": os.path.join(os.environ.get("RUNTIME_CONFIG_DIR", ""), "tianshu.env"),
    "tianshu_env_exists": os.path.isfile(os.path.join(os.environ.get("RUNTIME_CONFIG_DIR", ""), "tianshu.env")),
    "database_path": os.environ.get("DATABASE_PATH"),
    "output_path": os.environ.get("OUTPUT_PATH"),
    "upload_path": os.environ.get("UPLOAD_PATH"),
    "log_dir": os.environ.get("LOG_DIR"),
    "active_indices": os.environ.get("MINERU_ACTIVE_INSTANCE_INDICES"),
    "vllm_model_path": os.environ.get("VLLM_MODEL_PATH"),
    "vllm_base_port": int(os.environ.get("VLLM_BASE_PORT", "30025")),
    "worker_base_port": int(os.environ.get("WORKER_BASE_PORT", "8101")),
    "api_port": int(os.environ.get("API_PORT", "8000")),
    "api_port_auto": os.environ.get("API_PORT_AUTO"),
    "mcp_port": int(os.environ.get("MCP_PORT", "8002")),
    "frontend_mode": os.environ.get("FRONTEND_MODE"),
    "frontend_port": int(os.environ.get("FRONTEND_PORT", "3000")),
    "frontend_dist_dir": os.environ.get("FRONTEND_DIST_DIR"),
    "redis_enabled": os.environ.get("REDIS_QUEUE_ENABLED"),
    "redis_host": os.environ.get("REDIS_HOST"),
    "redis_port": int(os.environ.get("REDIS_PORT", "6379")),
    "enabled_engines": os.environ.get("TIANSHU_ENABLED_ENGINES"),
    "log_rotate_max_bytes": int(os.environ.get("LOG_ROTATE_MAX_BYTES", "104857600")),
    "storage_enabled": bool(os.environ.get("MINERU_PDF_LEDGER")),
}, ensure_ascii=False, indent=2))
PY
                return $?
            fi
            separator
            echo -e "${CYAN}  MinerU Tianshu - 当前生效配置${NC}"
            separator
            echo "  INSTANCE_ID         : ${INSTANCE_ID}"
            echo "  PROJECT_ROOT        : ${PROJECT_ROOT}"
            echo "  DATA_ROOT           : ${DATA_ROOT}"
            echo "  RUNTIME_CONFIG_DIR  : ${RUNTIME_CONFIG_DIR} (tianshu.env: $([ -f "$env_file" ] && echo present || echo absent))"
            echo "  DATABASE_PATH       : ${DATABASE_PATH}"
            echo "  ACTIVE_INDICES      : ${MINERU_ACTIVE_INSTANCE_INDICES} (vLLM=${VLLM_NUM_INSTANCES}, Worker=${WORKER_NUM_INSTANCES})"
            echo "  PORTS               : API=${API_PORT} (auto=${API_PORT_AUTO}), Redis=${REDIS_PORT}, vLLM=${VLLM_BASE_PORT}+, Worker=${WORKER_BASE_PORT}+, MCP=${MCP_PORT}, Frontend=${FRONTEND_PORT} (${FRONTEND_MODE})"
            echo "  FRONTEND_DIST_DIR   : ${FRONTEND_DIST_DIR} ($([ -f "${FRONTEND_DIST_DIR}/index.html" ] && echo ready || echo missing))"
            echo "  VLLM_MODEL_PATH     : ${VLLM_MODEL_PATH}"
            echo "  ENABLED_ENGINES     : ${TIANSHU_ENABLED_ENGINES}"
            echo "  LOG_ROTATE_MAX_BYTES: ${LOG_ROTATE_MAX_BYTES}"
            echo "  STORAGE_LEDGER      : ${MINERU_PDF_LEDGER:-disabled}"
            separator
            ;;
        validate)
            local errors=0
            validate_active_instance_indices || errors=$((errors + 1))
            [ -d "$PROJECT_ROOT" ] || { log_error "PROJECT_ROOT 不存在: $PROJECT_ROOT"; errors=$((errors + 1)); }
            [ -x "$PYTHON_BIN" ] || { log_error "PYTHON_BIN 不可执行: $PYTHON_BIN"; errors=$((errors + 1)); }
            if ! external_vllm_enabled; then
                resolve_vllm_bin >/dev/null 2>&1 || { log_error "无法发现有效 VLLM_BIN"; errors=$((errors + 1)); }
                [ -e "$VLLM_MODEL_PATH" ] || { log_error "VLLM_MODEL_PATH 不存在: $VLLM_MODEL_PATH"; errors=$((errors + 1)); }
            fi
            if [ "${FRONTEND_MODE:-static}" != "dev" ] && [ ! -f "${FRONTEND_DIST_DIR}/index.html" ]; then
                log_warn "静态前端未构建: ${FRONTEND_DIST_DIR}/index.html（可在 frontend/ 执行 npm run build）"
            fi
            if [ "$errors" -eq 0 ]; then
                log_info "配置校验通过 (instance=${INSTANCE_ID}, api_port=${API_PORT}, indices=${MINERU_ACTIVE_INSTANCE_INDICES})"
                return 0
            fi
            log_error "配置校验失败: ${errors} 项错误"
            return 1
            ;;
        template)
            if [ -f "${PROJECT_ROOT}/config/tianshu.env.example" ]; then
                cat "${PROJECT_ROOT}/config/tianshu.env.example"
                return 0
            fi
            log_error "未找到配置模板: ${PROJECT_ROOT}/config/tianshu.env.example"
            return 1
            ;;
        *)
            log_error "未知 config 子命令: $subcmd (可选: show [--json] | validate [--json] | template)"
            return 1
            ;;
    esac
}

cmd_status() {
    local arg1="${1:-}" arg2="${2:-}" strict=0 as_json=0 failed=0
    if [ "$arg1" = storage ]; then status_storage; return $?; fi
    for arg in "$arg1" "$arg2"; do
        case "$arg" in
            --strict) strict=1 ;;
            --json) as_json=1 ;;
            "") ;;
            *) log_error "未知 status 参数: $arg (可选: --strict | --json | storage)"; return 1 ;;
        esac
    done

    if [ "$as_json" -eq 1 ]; then
        local redis_ok=0 vllm_ok=0 api_ok=0 mcp_ok=0 workers_ok=0 versions_ok=0
        local watchdog_ok=0 scheduler_ok=0 reconciler_ok=0 frontend_ok=0 storage_ok=0
        status_redis >/dev/null 2>&1 && redis_ok=1 || failed=1
        status_vllm >/dev/null 2>&1 && vllm_ok=1 || failed=1
        status_api >/dev/null 2>&1 && api_ok=1 || failed=1
        status_mcp >/dev/null 2>&1 && mcp_ok=1 || true
        status_workers >/dev/null 2>&1 && workers_ok=1 || failed=1
        status_versions >/dev/null 2>&1 && versions_ok=1 || failed=1
        status_watchdog >/dev/null 2>&1 && watchdog_ok=1 || failed=1
        status_scheduler >/dev/null 2>&1 && scheduler_ok=1 || failed=1
        status_parent_merge_reconciler >/dev/null 2>&1 && reconciler_ok=1 || failed=1
        status_frontend >/dev/null 2>&1 && frontend_ok=1 || true
        status_storage >/dev/null 2>&1 && storage_ok=1 || failed=1

        INSTANCE_ID="$INSTANCE_ID" INSTANCE_DATA_DIR="$INSTANCE_DATA_DIR" \
        MINERU_ACTIVE_INSTANCE_INDICES="$MINERU_ACTIVE_INSTANCE_INDICES" \
        API_PORT="$API_PORT" FRONTEND_MODE="$FRONTEND_MODE" \
        "$PYTHON_BIN" - "$redis_ok" "$vllm_ok" "$api_ok" "$mcp_ok" "$workers_ok" "$versions_ok" \
            "$watchdog_ok" "$scheduler_ok" "$reconciler_ok" "$frontend_ok" "$storage_ok" "$failed" <<'PY'
import json, os, sys
vals = [v == "1" for v in sys.argv[1:12]]
overall_ok = sys.argv[12] == "0"
names = [
    "redis", "vllm", "api", "mcp", "workers", "versions",
    "watchdog", "scheduler", "reconciler", "frontend", "storage",
]
print(json.dumps({
    "instance_id": os.environ.get("INSTANCE_ID"),
    "data_dir": os.environ.get("INSTANCE_DATA_DIR"),
    "active_indices": os.environ.get("MINERU_ACTIVE_INSTANCE_INDICES"),
    "api_port": int(os.environ.get("API_PORT", "8000")),
    "frontend_mode": os.environ.get("FRONTEND_MODE", "static"),
    "overall_ok": overall_ok,
    "services": dict(zip(names, vals)),
}, ensure_ascii=False, indent=2))
PY
        [ "$strict" -eq 0 ] || [ "$failed" -eq 0 ]
        return $?
    fi

    separator
    echo -e "${CYAN}  MinerU Tianshu - 服务状态${NC}"
    separator
    echo -e "  实例: ${INSTANCE_ID}    数据目录: ${INSTANCE_DATA_DIR}"
    echo -e "  激活计算实例: ${MINERU_ACTIVE_INSTANCE_INDICES}    管理账户: $(id -un)"
    echo ""
    status_redis || failed=1
    echo ""; status_vllm || failed=1
    echo ""; status_api || failed=1
    echo ""; status_mcp || true
    echo ""; status_workers || failed=1
    echo ""; status_versions || failed=1
    echo ""; status_watchdog || failed=1
    echo ""; status_scheduler || failed=1
    echo ""; status_parent_merge_reconciler || failed=1
    echo ""; status_frontend || true
    echo ""; status_storage || failed=1
    echo ""
    separator
    echo -e "  日志目录: ${LOG_DIR}"
    if [ "$strict" -eq 1 ]; then
        [ "$failed" -eq 0 ] && echo "  严格检查: ✅ 核心服务全部就绪" || echo "  严格检查: ❌ 核心服务未全部就绪"
    fi
    separator
    [ "$strict" -eq 0 ] || [ "$failed" -eq 0 ]
}

cmd_logs() {
    local target="${1:-all}"

    case "$target" in
        storage) tail -F "$MINERU_STORAGE_DIR/events.log" "$MINERU_STORAGE_DIR/service.log" ;;
        redis)     tail -f "${LOG_DIR}/redis.log" ;;
        vllm)      tail -f "${VLLM_LOG_DIR}"/*.log ;;
        worker)    tail -f "${WORKER_LOG_DIR}"/worker_*.log ;;
        watchdog)  tail -f "${WORKER_LOG_DIR}/watchdog.log" ;;
        scheduler) tail -f "${SCHEDULER_LOG_DIR}"/*.log ;;
        reconciler) tail -f "${MERGE_LOG_DIR}"/*.log ;;
        api)       tail -f "${API_LOG_DIR}"/*.log ;;
        mcp)       tail -f "${API_LOG_DIR}/mcp.log" ;;
        frontend)  tail -f "${LOG_DIR}/frontend.log" ;;
        all)       tail -f "${LOG_DIR}"/*/*.log "${LOG_DIR}"/frontend.log "${LOG_DIR}"/redis.log ;;
        *) log_error "未知服务: $target (可选: vllm|worker|watchdog|scheduler|reconciler|api|mcp|redis|frontend|all)"; exit 1 ;;
    esac
}

cmd_test() {
    cmd_status --strict || return 1
    if ! external_vllm_enabled; then
        npu-smi info >/dev/null 2>&1 || { log_error "NPU 检查失败"; return 1; }
    fi
    [ -f "$DATABASE_PATH" ] || { log_error "数据库不存在: $DATABASE_PATH"; return 1; }
    log_info "服务就绪验证通过；PDF 解析需另行提交样本验证"
}

cmd_help() {
    cat <<EOF
MinerU Tianshu - 统一启动脚本

使用方式:
  bash scripts/tianshu.sh <命令> [服务] [实例编号]

命令:
  start [服务]   启动服务 (默认: all)
  pause [worker N] 暂停领取并排空（默认全部激活 Worker，保留模型）
  resume [worker N] 恢复消费
  start|stop compute [N] 启停计算组，stop 排空后释放 NPU
  stop [服务] [N] [--force] 默认等待排空；超时返回 2，不中断任务
  stop [服务]    停止服务 (默认: all)
  restart        重启所有服务
  restart core [--force] 安全重启 API、0-3 Workers 和控制器（不动 Redis/vLLM/MCP/Frontend）
  status [--strict] [--json] 查看状态；--json 输出结构化 JSON，--strict 在核心服务异常时返回非零
  config show|validate|template 查看生效配置、校验环境依赖（支持 --json）或输出可移植环境模板
  logs [服务]    实时查看日志 (默认: all)
  drain worker N 将指定 Worker 置为 drain 模式
  supervise      前台监督 control、指定 compute 或完整 node，适配容器 PID1
  test           服务身份、健康、NPU 和数据库存在性检查（不提交任务）
  help           显示帮助

服务 (可选，不指定则操作全部):
  redis          Redis 队列服务 (端口 ${REDIS_PORT})
  vllm           VLLM 推理服务 (端口 ${VLLM_BASE_PORT}-$((VLLM_BASE_PORT + VLLM_NUM_INSTANCES - 1)))
  api            API Server (端口 ${API_PORT})
  mcp            MCP Server (端口 ${MCP_PORT})
  worker         Workers (端口 ${WORKER_BASE_PORT}-$((WORKER_BASE_PORT + WORKER_NUM_INSTANCES - 1)))
  storage        PDF/解析结果归档、恢复与缓存清理 (start/stop/restart/status/logs)
  watchdog       看门狗 (Worker 崩溃补齐 + API 端口探活自动恢复,每 60s)
  scheduler      任务调度器 (孤儿恢复+队列监控,默认 10 分钟判定孤儿)
  reconciler     父任务合并恢复与 24h 子任务产物清理
  frontend       前端界面 (端口 ${FRONTEND_PORT})
  all            所有服务

示例:
  bash scripts/tianshu.sh start           # 启动所有服务
  bash scripts/tianshu.sh start vllm      # 仅启动 VLLM
  bash scripts/tianshu.sh stop worker     # 停止全部 Workers
  bash scripts/tianshu.sh stop worker 3   # 仅停止 Worker #3
  bash scripts/tianshu.sh restart worker 3 # drain 验证完成后重启 Worker #3
  bash scripts/tianshu.sh restart worker 3 --force # 明确允许中断后强制重启
  bash scripts/tianshu.sh drain worker 3  # 将 Worker #3 置为 drain
  bash scripts/tianshu.sh supervise       # 前台监督 watchdog/scheduler/reconciler
  bash scripts/tianshu.sh supervise compute 0 # 前台拥有并回收 Compute #0 子进程
  bash scripts/tianshu.sh supervise node  # Kubernetes PID1:监督 control + 激活的 compute
  bash scripts/tianshu.sh restart core    # 推荐：安全重启 API/Workers/控制器
  bash scripts/tianshu.sh restart core --force # drain 超时后明确允许中断任务
  bash scripts/tianshu.sh restart         # 重启所有（包括 Redis/vLLM，不建议日常使用）
  bash scripts/tianshu.sh status --strict # 严格验证核心服务和实例身份
  bash scripts/tianshu.sh logs worker     # 查看 Worker 日志
  bash scripts/tianshu.sh logs scheduler  # 查看调度器日志
  bash scripts/tianshu.sh logs reconciler # 查看父任务合并恢复日志
  bash scripts/tianshu.sh test            # 运行验证测试

配置:
  脚本顶部可修改以下配置:
    DATA_ROOT            数据根(实例数据位于 <DATA_ROOT>/<INSTANCE_ID>/)
    TIANSHU_INSTANCE_ID  专用实例覆盖；默认固定 mineru-runner-worker-0（普通 INSTANCE_ID 会被忽略）
    MINERU_ACTIVE_INSTANCE_INDICES 逗号分隔的激活 ID；未设置时从实例数量生成 0..N-1，默认四卡
    VLLM_BIN             显式路径优先，否则发现唯一 /usr/local/python*/bin/vllm
    API_PORT             首选 API 端口（前端和 MCP 自动跟随；自动选择结果保存在 runtime_config/api-port）
    API_PORT_AUTO        启动遇到端口冲突时自动向后选端口，默认 true；false 则报错
    VLLM_MODEL_PATH      模型路径
    VLLM_BASE_PORT       VLLM 起始端口
    VLLM_NUM_INSTANCES   VLLM 实例数量
    VLLM_READY_TIMEOUT   VLLM 健康检查超时秒数(默认 900;首次加载/kernel 编译慢可调大)
    MINERU_VLLM_API_LIST 平台托管端点 JSON 数组；设置后不管理本地 vLLM，默认 ring3 分配
    WORKER_BASE_PORT     Worker 起始端口
    WORKER_NUM_INSTANCES Worker 数量
    DATABASE_PATH        数据库路径(自动派生自 INSTANCE_DATA_DIR)
    SCHEDULER_ORPHAN_RECOVERY_APPLY  是否实际恢复孤儿任务(默认 true)
    OUTPUT_PATH          输出路径(自动派生)
EOF
}

# ============================================================================
# 入口
# ============================================================================

load_api_port && normalize_instance_config || { return 1 2>/dev/null || exit 1; }

if [ "${TIANSHU_SH_SOURCE_ONLY:-0}" = "1" ]; then
    return 0 2>/dev/null || exit 0
fi

case "${1:-help}" in
    start)    cmd_start "$2" "$3" ;;
    stop)     cmd_stop "$2" "$3" "$4" ;;
    pause|resume) cmd_pause_resume "$1" "$2" "$3" ;;
    restart)  cmd_restart "$2" "$3" "$4" ;;
    drain)    cmd_drain "$2" "$3" ;;
    configure) cmd_configure "$2" "$3" "$4" "$5" "$6" "$7" ;;
    config)   cmd_config "$2" "$3" "$4" ;;
    supervise) cmd_supervise "$2" "$3" ;;
    status)   cmd_status "$2" "$3" ;;
    logs)     cmd_logs "$2" ;;
    test)     cmd_test ;;
    help|--help|-h) cmd_help ;;
    *) log_error "未知命令: $1"; echo ""; cmd_help; exit 1 ;;
esac
