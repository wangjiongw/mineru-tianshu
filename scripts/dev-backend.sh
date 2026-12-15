#!/bin/bash
# 本地开发环境 - 启动后端 FastAPI 服务

set -e

# 颜色输出
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo "========================================"
echo "  MinerU Tianshu - 本地后端启动"
echo "========================================"
echo ""

# 进入 backend 目录
cd "$(dirname "$0")/.." || exit 1
PROJECT_ROOT=$(pwd)
BACKEND_DIR="$PROJECT_ROOT/backend"

echo "${BLUE}📂 项目目录:${NC} $PROJECT_ROOT"
echo "${BLUE}📂 后端目录:${NC} $BACKEND_DIR"
echo ""

# 默认使用 Conda mineru 环境下的 Python，可通过 PYTHON_BIN 覆盖
DEFAULT_CONDA_PYTHON="/data/miniconda3/envs/mineru/bin/python"
if [ -n "${PYTHON_BIN:-}" ]; then
    :
elif [ -x "$DEFAULT_CONDA_PYTHON" ]; then
    PYTHON_BIN="$DEFAULT_CONDA_PYTHON"
elif command -v python3 &> /dev/null; then
    PYTHON_BIN="$(command -v python3)"
else
    echo "❌ 未找到可用的 Python（默认期望: $DEFAULT_CONDA_PYTHON）"
    exit 1
fi

if [ ! -x "$PYTHON_BIN" ]; then
    echo "❌ PYTHON_BIN 不可执行: $PYTHON_BIN"
    exit 1
fi

PYTHON_VERSION=$("$PYTHON_BIN" --version | awk '{print $2}')
echo "${GREEN}✅ Python 解释器:${NC} $PYTHON_BIN ($PYTHON_VERSION)"

# 提示推荐环境（非 Conda mineru 且未激活虚拟环境时仅提示，不强制阻塞）
if [[ "$PYTHON_BIN" != *"/envs/mineru/"* && -z "${VIRTUAL_ENV:-}" && -z "${CONDA_DEFAULT_ENV:-}" ]]; then
    echo ""
    echo "${YELLOW}⚠️  当前未使用 Conda mineru 环境（推荐使用 $DEFAULT_CONDA_PYTHON）${NC}"
    echo "激活方式:"
    echo "  conda activate mineru"
    echo ""
fi

# 设置环境变量
export DATABASE_PATH="$PROJECT_ROOT/data/db/mineru_tianshu.db"
export OUTPUT_PATH="$PROJECT_ROOT/data/output"
export UPLOAD_PATH="$PROJECT_ROOT/data/uploads"
export MODEL_PATH="$PROJECT_ROOT/models"
export LOG_LEVEL="INFO"

# 创建必要的目录
mkdir -p "$PROJECT_ROOT/data/db"
mkdir -p "$PROJECT_ROOT/data/output"
mkdir -p "$PROJECT_ROOT/data/uploads"
mkdir -p "$PROJECT_ROOT/logs"
mkdir -p "$PROJECT_ROOT/models"

echo "${GREEN}✅ 数据目录已创建${NC}"

# 初始化测试用户
echo ""
echo "${BLUE}🔑 初始化测试用户...${NC}"
"$PYTHON_BIN" scripts/init_dev_user.py

# 检查依赖
echo ""
echo "${BLUE}📦 检查依赖...${NC}"
cd "$BACKEND_DIR"

if ! "$PYTHON_BIN" -c "import fastapi" 2>/dev/null; then
    echo "${YELLOW}⚠️  依赖未安装，正在使用 $PYTHON_BIN 安装...${NC}"
    "$PYTHON_BIN" -m pip install -r requirements.txt
fi

echo "${GREEN}✅ 依赖检查完成${NC}"

# 启动 API 服务
echo ""
echo "${GREEN}========================================"
echo "  🚀 启动 FastAPI 服务"
echo "========================================${NC}"
echo ""
echo "API 服务: http://localhost:8000"
echo "API 文档: http://localhost:8000/docs"
echo "测试账户: admin / admin123"
echo ""
echo "${BLUE}按 Ctrl+C 停止服务${NC}"
echo ""

# 启动服务
exec "$PYTHON_BIN" api_server.py
