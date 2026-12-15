#!/usr/bin/env bash
set -euo pipefail

usage() {
    echo '用法: bash scripts/submit.sh http://部署地址:API端口 [batch_parse_pdfs.py 的附加参数]'
    echo '默认递归提交 input/ 中的多格式文档（PDF/图片/Word/PPT/WPS/ODT/RTF/Excel/CSV/HTML，排除零散纯文本），下载标准结果到 output/，自动续跑，成功后归档并移除原件，全程不使用代理。'
    echo '可附加 --no-include-all-docs --include-word 仅处理 PDF/Word，或附加 --include-text 纳入纯文本。'
    echo '地址为天枢 API 地址，不是 vLLM 地址。认证使用 TIANSHU_API_KEY/TOKEN 或 TIANSHU_USER/PASS，未配置时交互输入。'
}
if [[ "${1:-}" == '-h' || "${1:-}" == '--help' ]]; then
    usage
    exit 0
fi
if [[ $# -eq 0 ]]; then
    usage >&2
    exit 2
fi
API_URL="$1"
shift
case "$API_URL" in
    http://*|https://*) ;;
    *) echo '部署地址须包含 http:// 或 https://，例如 http://127.0.0.1:8001' >&2; exit 2 ;;
esac

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"
INPUT_DIR="$PROJECT_DIR/input"

# 常用默认配置；末尾附加 CLI 参数可以覆盖下方参数。
PYTHON_BIN="${PYTHON_BIN:-/data/miniconda3/envs/mineru/bin/python}"
CLI_AUTH=false
for argument in "$@"; do
    case "$argument" in
        --api-key|--api-key=*|--token|--token=*|--username|--username=*|--password|--password=*|--help|-h) CLI_AUTH=true ;;
    esac
done
if [[ "$CLI_AUTH" == false && -z "${TIANSHU_API_KEY:-}" && -z "${TIANSHU_TOKEN:-}" && ( -z "${TIANSHU_USER:-}" || -z "${TIANSHU_PASS:-}" ) ]]; then
    if [[ ! -t 0 ]]; then
        echo '非交互运行请设置 TIANSHU_API_KEY、TIANSHU_TOKEN，或 TIANSHU_USER 和 TIANSHU_PASS。' >&2
        exit 2
    fi
    if [[ -z "${TIANSHU_USER:-}" ]]; then
        read -r -p '天枢用户名: ' TIANSHU_USER
    fi
    if [[ -z "${TIANSHU_PASS:-}" ]]; then
        read -r -s -p '天枢密码（不回显）: ' TIANSHU_PASS
        printf '\n' >&2
    fi
    if [[ -z "$TIANSHU_USER" || -z "$TIANSHU_PASS" ]]; then
        echo '用户名和密码不能为空。' >&2
        exit 2
    fi
    export TIANSHU_USER TIANSHU_PASS
fi

# requests 同时识别大小写代理变量；只影响本次提交、轮询和下载。
unset http_proxy https_proxy all_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY
export no_proxy='*' NO_PROXY='*'

exec "$PYTHON_BIN" -u "$PROJECT_DIR/scripts/batch_parse_pdfs.py" \
    --base-url "$API_URL" \
    --input-root "$INPUT_DIR" \
    --output-root "$PROJECT_DIR/output" \
    --recursive --move-source --include-all-docs \
    --backend hybrid-auto-engine \
    --lang auto --method auto \
    --batch-size 100 \
    --poll-interval 5 --timeout 3600 \
    --max-retries 0 \
    --submit-max-retries 4 --submit-retry-base-seconds 2 \
    "$@"
