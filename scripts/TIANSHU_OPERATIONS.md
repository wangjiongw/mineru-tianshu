# 天枢 NPU 裸机运维：四卡、统一账户与容器重建

同一部署始终使用同一个账户执行所有生命周期命令。本机使用 `wangjiong`；root 也可以，但不能混用两个账户管理同一实例。系统 Python/CANN 可以保持 root 所有，只需当前账户可读可执行；日志、数据库、输出及缓存必须可写。vLLM 与 Worker 使用不同 Python 环境不影响账户统一。

**默认 Python 环境约定**：本项目所有服务端、控制面、批处理脚本、存储生命周期服务及测试工具统一默认绑定到 Conda 环境 `mineru`（`PYTHON_BIN=/data/miniconda3/envs/mineru/bin/python`，Python 3.10.19），`MINERU_STORAGE_PYTHON` 默认跟随 `PYTHON_BIN`。仅 vLLM 推理服务保留在独立的 `/usr/local/python*/bin/vllm` 环境中。依赖声明维护在 `backend/requirements.txt` 与 `pyproject.toml`，可直接使用 `make test` / `make lint` 通过该环境执行测试与静态检查。

后台进程通过 `nohup setsid` 脱离启动会话；启动命令退出后仍保持运行。需要系统提供 `setsid`（util-linux）。Redis 使用自己的守护化机制，实例归属通过账户、端口及 Redis 的 PID 文件配置验证。

默认模型使用 NPU 0–3，每卡一个 vLLM（TP=1）和一个 Worker。Worker 的 LitServe accelerator 保持 `cpu`，模型推理经 HTTP 调用对应 NPU 上的 vLLM。4–7 卡已有服务不参与本部署。

将以下内容保存为自己的部署环境文件，每次操作先 `source`，脚本不自动读取项目 `.env`：

```bash
export TIANSHU_INSTANCE_ID=mineru-runner-worker-0
export API_PORT=8001                    # 本机 8000 已被 LiteLLM 使用
export PYTHON_BIN=/data/miniconda3/envs/mineru/bin/python
export VLLM_NUM_INSTANCES=4
export WORKER_NUM_INSTANCES=4
export MINERU_ACTIVE_INSTANCE_INDICES=0,1,2,3
unset MINERU_VLLM_API_LIST
unset VLLM_BIN                          # 自动发现当前镜像唯一的 /usr/local/python*/bin/vllm
# 多候选时显式设置，例如：
# export VLLM_BIN=/usr/local/python3.12.13/bin/vllm
```

本机环境文件：`/share/wangjiong/databases/mineru_database/mineru-runner-worker-0/runtime_config/tianshu.env`。前端的 API 端口、Vite 代理和 MCP 自动跟随 `API_PORT`。

API 启动默认自动避让端口冲突：从首选端口向后检查最多 100 个候选（不超过 65535），跳过 Redis、MCP、前端以及激活 Worker/vLLM 的预留端口。若已有本实例 API，优先复用它。选择结果原子保存到 `runtime_config/api-port`，后续命令在未显式指定新端口时自动读取；前端、MCP 和 watchdog 使用实际端口。指定 `API_PORT_AUTO=false` 可禁止自动避让。端口选择和绑定之间若被其他进程抢占，启动仍会明确失败，可重试。

自动换端口用于初次启动或整个实例停止后的启动。依赖组件还在运行时不会静默换址，请先 `stop` 整个实例再 `start`。要手动更换首选端口，也应先按旧配置完整停止，再设置新 `API_PORT` 启动。外部客户端、反向代理和防火墙需按日志中的实际端口调整；其他组件的端口冲突仍会报错，不会自动终止占用者。

按数量配置时，取消 `MINERU_ACTIVE_INSTANCE_INDICES`，设置 `VLLM_NUM_INSTANCES=N` 和 `WORKER_NUM_INSTANCES=N`，激活 0..N-1。按组合配置时，设置如 `MINERU_ACTIVE_INSTANCE_INDICES=1,3`；未指定的数量上限自动取最大 ID 加一。显式上限必须覆盖全部 ID；ID 不重排，端口仍为 `30025+ID` 和 `8101+ID`。更换卡组前先用旧环境停止计算组，再加载新环境。

旧容器被回收后，**直接复用原共享数据目录**，不复制数据库、上传文件或解析结果，也不需要每次做完整备份。稳定的 `TIANSHU_INSTANCE_ID` 保持数据路径、用户和 Redis 键不变。确认旧容器已回收或全部停写后，归档旧 `.instance.lock` 和 `mineru_logs` 中的 PID 文件；不要凭 PID 数字向新容器进程发信号。锁冲突不会被脚本自动覆盖。

Redis 默认使用 Conda 环境中的 `redis-server` / `redis-cli`。安装系统 Redis 不需要再启动第二份；如需选用系统版本，在环境文件中同时设置 `REDIS_BIN=/usr/bin/redis-server` 和 `REDIS_CLI_BIN=/usr/bin/redis-cli`，按下述完整停止/启动顺序切换。

Redis 默认没有持久化；新 Redis 启动时，脚本使用 `reconcile_task_queue.py` 从 SQLite 补回待处理任务并恢复符合条件的陈旧任务。恢复失败会保留 `.queue-recovery-required` 并阻止 Worker 启动；修复原因后执行 `start redis` 重试，日志为 `mineru_logs/queue-recovery.log`。这是恢复队列索引，不是重新解析已完成的数据。

## 启动、暂停、停止与重启

```bash
source /share/wangjiong/databases/mineru_database/mineru-runner-worker-0/runtime_config/tianshu.env
bash scripts/tianshu.sh start
bash scripts/tianshu.sh status --strict

bash scripts/tianshu.sh pause             # 全部激活 Worker 停止领取，排空后保留模型
bash scripts/tianshu.sh resume            # 恢复领取，不重启仍存活的 Worker
bash scripts/tianshu.sh pause worker 1    # 单 Worker 暂停
bash scripts/tianshu.sh resume worker 1
bash scripts/tianshu.sh stop compute      # 排空后停止 Worker/vLLM，释放本部署 NPU
bash scripts/tianshu.sh start compute     # API/Redis 保留时恢复计算组
bash scripts/tianshu.sh restart worker 1  # 只重启 Worker，不替换 vLLM
bash scripts/tianshu.sh restart compute 1 # 排空后重启对应 Worker 和模型
bash scripts/tianshu.sh restart core      # 保留 Redis/vLLM 的核心服务重启
bash scripts/tianshu.sh stop              # 排空后停止整个实例
```

启动顺序为：预检 → Redis/队列恢复 → vLLM 就绪 → API 就绪 → Worker 稳定就绪 → 控制器 → MCP/前端。模型初次加载和算子编译可能需要数分钟，每实例默认超时 900 秒。

停止整个实例时：先停止 watchdog/scheduler/reconciler，再统一排空 Worker，依次停止 Worker、前端/MCP/API、vLLM 和 Redis；确认成功后才释放数据锁。停止失败会返回非零，不继续重启依赖服务。排空默认等待 300 秒，超时返回 2 并保留进程和暂停标记；仅显式 `--force` 允许中断在途任务。

`pause` 保留 API 接单能力，任务继续排队；`status --strict` 此时返回非零，表示实例未处于完整消费就绪状态。`stop compute` 释放模型占用，但保留 API、Redis 和已有结果。`ring3` 不允许停止单个计算组，因为其他 Worker 可能仍使用该模型。

普通 `start/stop` 与 `supervise` 不混用；脚本会拒绝冲突的手工停止/计算组重启。已有监督模式可继续通过 `restart worker N` 的请求机制重启 Worker，自动恢复不会清除用户暂停标记。


## 本机验收（2026-10-13）

使用 wangjiong、NPU 0–3 和 `/usr/local/python3.12.13/bin/vllm` 完成部署。117 项回归测试及 7 个子测试通过，前端构建通过。真实单页 PDF 在暂停时保持 pending，恢复后解析成功且 Markdown 内容逐项匹配；暂停保留原模型和 Worker PID。Worker 0 在在途任务完成后重启，vLLM PID 不变。`stop compute 3` 后 30028/8104 端口释放，`npu-smi` 显示 NPU 3 无运行进程。未做长时间压力测试，也未在其他镜像或 root 账户下实机验收。共享大库的 `/api/v1/health` 实测约 5.7–16.5 秒，出现过 10 秒探针超时；该接口包含数据库统计，不能据单次短超时直接判断进程已退出。

## 批量解析本地 PDF

主入口为 `scripts/batch_parse_pdfs.py`，`scripts/batch_parse_pdfs_dirs.sh` 仅选择 Python 并透传参数；不再包含旧目录、旧端口或账号密码。默认 Python 为 `/data/miniconda3/envs/mineru/bin/python`，可用 `PYTHON_BIN` 覆盖。

默认递归扫描仓库的 `input/`，输出到仓库的 `output/`，与执行命令时的工作目录无关。中文文件名保留，`.pdf` / `.PDF` 均识别。当前输入为 6 个期刊目录、495 份 PDF（约 4.68 GiB）。

先设置 `TIANSHU_TOKEN`，或设置 `TIANSHU_USER` 和 `TIANSHU_PASS`；也可传 `--token` 或 `--username/--password`。不内置认证信息，不会把 token 写入结果或汇总。

```bash
# 默认 input/ → output/，自动读取本实例实际 API 端口
bash scripts/batch_parse_pdfs_dirs.sh

# 自选目录
bash scripts/batch_parse_pdfs_dirs.sh \
  --input-root /path/to/pdfs --output-root /path/to/results

# 显式选择服务、解析模式与批次大小
bash scripts/batch_parse_pdfs_dirs.sh \
  --base-url http://127.0.0.1:8001 \
  --backend vlm-auto-engine --batch-size 100

bash scripts/batch_parse_pdfs_dirs.sh --help
```

执行顺序：校验参数和目录 → 扫描/校验续跑记录 → 验证服务身份并登录 → 每批上传 → 逐个查询状态并下载 → 保存状态与汇总。先上传整批，再逐个等待结果；四卡 Worker 在服务端并行消费，`--batch-size` 不是 NPU 并发数。

| 参数 | 默认 / 含义 |
| --- | --- |
| `--input-root` / `--output-root` | 仓库 `input/` / `output/` |
| `--recursive` / `--no-recursive` | 默认递归 |
| `--base-url` | 参数 → `TIANSHU_URL` → 实例 `runtime_config/api-port` → `API_PORT` → `127.0.0.1:8000` |
| `--backend` | `hybrid-auto-engine`；可选 `vlm-auto-engine` |
| `--lang` / `--method` | `auto` / `auto` |
| `--batch-size` | 100 份 PDF / 批 |
| `--poll-interval` | 5 秒 |
| `--timeout` | 每次轮询一个任务最多等待 3600 秒，包含该次观察到的排队时间 |
| `--max-retries` | 0；仅重试服务端明确失败的任务 |
| `--submit-max-retries` | 4；仅重试 429、503 或明确的 SQLite 写入繁忙响应 |
| `--submit-retry-base-seconds` | 2 秒，指数退避，上限 30 秒 |
| `--download-all-artifacts` | 默认关闭；开启时申请全量保留并以 `profile=all` 下载 |
| `--tasks-file` | 默认 `output/batch_tasks.json` |
| `--summary-json` / `--summary-csv` | 默认 `output/summary.json` / `output/summary.csv` |
| `--no-resume` | 忽略本地记录重新提交；服务端仍可能去重 |

省略 URL 时使用 `TIANSHU_INSTANCE_ID`（默认 `mineru-runner-worker-0`）定位端口记录；支持 `RUNTIME_CONFIG_DIR` 覆盖。发送凭据和 PDF 前检查 `/api/v1/version` 的服务标识。

### 输出布局与续跑

`input/气象/2025/论文A.pdf` 对应 `output/气象/2025/论文A/`。结果目录包括 `task_meta.json`、离线阅读入口 `full.md`、`result.json`、`content_list.json`、引用的 `images/` 及服务端提供的其他标准文件。`result.md`、`mineru_model.json` 等并非所有后端都保证提供。标准包不包含原 PDF；直接运行 Python 默认保留输入文件。`scripts/submit.sh` 默认另行归档原 PDF 并在校验后移除输入原件。根目录 `summary.csv` 就是“源相对路径 → task_id → output_dir”的索引，还包含状态、耗时、重试次数与错误。

结果先下载到同一文件系统的临时目录，检查 ZIP 路径、必需文件、JSON 和离线图片后才替换正式目录。`.mineru_artifacts_complete` 记录对应任务 ID。替换失败会恢复原结果；极端情况下进程在替换期间被终止，可能留下 `<结果目录>.previous`，两个目录同时存在时工具会提示人工核对，不擅自删除备份。

直接重复原命令即可续跑：已完成且标记匹配的结果跳过；已提交任务继续使用原 task_id。查询超时不会取消服务端任务；下载失败不会重新解析，下一次仅查询原任务并补下载。状态和汇总在每次上传、下载及失败后保存。全部成功退出码为 0，有失败、超时或未下载完成任务时为 1。

文件大小/修改时间、输入根目录或解析参数发生变化时，默认拒绝复用旧记录，提示使用独立输出目录或显式 `--no-resume`。旧版本缺少这些校验字段的状态文件也会明确报错。仅处理当前扫描范围；移出输入目录的文件不再进入本次汇总，其已有结果不删除。开启 `--move-source` 后，工具移出的成功任务会保留在后续汇总中。不要让多个进程同时使用同一个输出目录或状态文件。

原 PDF 损坏会作为解析失败列入汇总，工具不会修改或修复输入文件。标准结果下载会在服务端已有产物之外占用一份本地结果空间，不会复制共享数据库。

批处理验收（2026-10-13）：31 项针对性测试通过。默认扫描准确发现 495 份 PDF，未提交全批。真实 hybrid 验收完成应用气象学报 16 页论文、热带气象学报 7 页论文的标准包下载，并验证续跑不重复提交。`output/_acceptance_20261013/summary.csv` 保留一份成功和一份损坏 PDF 的失败记录；`output/_acceptance_valid_20261013/summary.csv` 为补充成功样本。损坏样本为 `气象/2026_52_8_2026年5月大气环流和天气分析——南方暴雨极端性突出.pdf`，原文件与服务端均报 `Stream has ended unexpectedly`；未修改原文件。

### 单地址快捷提交入口

执行 `bash scripts/submit.sh http://部署地址:API端口` 即可使用集中默认参数递归提交 `input/`、下载到 `output/`。底层仍是 `scripts/batch_parse_pdfs.py`。入口清除所有大小写 HTTP/HTTPS/ALL 代理变量并设置大小写 `NO_PROXY=*`，全流程直连。认证优先取 `TIANSHU_TOKEN` 或 `TIANSHU_USER/TIANSHU_PASS`；未配置时仅在交互终端提示输入，不保存凭据。

### 成功 PDF 归档并清理输入

`scripts/submit.sh` 默认传入 `--move-source`；Python 主入口默认关闭，可显式指定。复制目标为每份结果目录下的原 PDF 文件名，先核对结果完成标记和源文件大小/修改时间，再复制、同步落盘、比较 SHA-256 并保存归档记录，最后移除输入原件。任务状态保存 `archived_pdf`、`source_sha256`、`source_removed`，CSV 提供归档路径和移除状态。解析/下载失败、空间不足、归档冲突或复制校验失败的 PDF 均留在输入目录；归档失败标记为 `source_move_failed`，退出码非零。后续运行对已经解析成功的文件只补做归档。

添加 `--no-move-source` 可保留输入原件。归档模式保留已移走文件的成功历史，不清空目录中的脚本、说明或空目录；不要在归档过程中并发修改 PDF 或运行第二个批处理进程。

原件归档验收：41 项测试通过；现有 476 份成功 PDF 已逐份复制、SHA-256 校验并从 input 移除，结果目录保留原文件名。input 剩余 19 份 PDF 与失败任务集合完全一致，summary 和 batch_tasks 保留全部 495 条历史记录。

### 多格式文档智能分流与批量处理

平台支持统一的多格式本地文档处理（Web 上传、REST API、本地零拷贝 `submit-local` 及 CLI 批处理共享 `backend/document_router.py`）：

- **原生视觉文档**（`.pdf`/`.png`/`.jpg`/`.jpeg`/`.webp`/`.bmp`/`.tiff`/`.tif`）：直通 MinerU（`hybrid-auto-engine` / `vlm-auto-engine` / `pipeline`）。
- **富排版办公文档**（`.doc`/`.docx`/`.ppt`/`.pptx`/`.wps`/`.odt`/`.rtf`）：默认经服务端隔离 LibreOffice（Conda `bin/libreoffice` + 独立 `-env:UserInstallation`）转 PDF 后入 MinerU 高精解析，保留转换后 PDF 供前端双向预览；可显式传 `backend=markitdown` 快速提取。
- **结构化表格与网页/纯文本**（`.xlsx`/`.xls`/`.csv`/`.html`/`.htm`/`.txt`/`.md`/`.markdown`/`.json`/`.xml`）：默认走 MarkItDown 结构化直出（`openpyxl` / `xlrd` / `csv` / `MarkItDown`），统一生成 `full.md`、`result.md`、`result.json`、`content_list.json`；`.xlsx`/`.xls` 支持显式 `convert_office_to_pdf=true` 转 PDF 走视觉解析。
- **`TIANSHU_ENABLED_ENGINES`** 默认值为 `mineru,markitdown`（零 NPU 显存开销），仍按需跳过音视频/PaddleOCR 等重型可选引擎。
- **`scripts/submit.sh`** 默认使用 `--include-all-docs` 扫描全部富文档、办公与表格/网页格式（自动排除 `.txt`/`.md`/`.json`/`.xml` 零散纯文本以防误移）；可附加 `--no-include-all-docs --include-word` 仅处理 PDF/Word，或附加 `--include-text` 纳入纯文本。

### Word 分类处理（2026-10-14）

`bash scripts/submit.sh http://部署地址:API端口` 默认增加 `--include-word`，递归处理 PDF、DOC、DOCX（扩展名不区分大小写）。PDF 直接提交；Word 使用当前 Python 环境 `bin/libreoffice`，在独立临时目录和独立用户配置中转 PDF，再用同一个 MinerU 后端解析。每份转换限时 300 秒，转换失败不会上传，也不会移除原件。XLSX、WPS、压缩包不在本次扫描范围。

Word 输出保留原相对父目录，以完整文件名作为结果目录，例如 `input/暴雨/报告.docx` → `output/暴雨/报告.docx/`；PDF 仍为 `output/暴雨/报告/`。转换的临时 PDF 在上传后清理，成功下载并校验结果后，把原始 Word 文件归档到结果目录并校验 SHA-256，最后删除 input 中原件。失败的原件保留。历史状态中的 `pdf_path`、`archived_pdf` 字段为兼容旧记录保留，Word 记录中也表示原始文件路径。

底层仍为 `scripts/batch_parse_pdfs.py`，直接调用时须加 `--include-word` 才扫描 Word；旧的 PDF 调用方式不变。断点恢复仍检查原件大小/修改时间和参数，遇到输入文件被替换不会静默覆盖旧结果；请使用独立输出目录处理替换后的输入。

当前 ARM64 平台的 conda-forge 没有 LibreOffice 包，环境内安装采用 Ubuntu Jammy ARM64 官方 DEB 包解压至 `/data/miniconda3/envs/mineru/opt/libreoffice`，入口为同环境 `bin/libreoffice`，不通过系统 apt 安装。此独立安装不会出现在 `conda list` 或 `conda env export` 中；重建环境时需重新部署。

环境安装验收：LibreOffice `7.3.7.2`，另装文泉驿正黑中文字体，均放在上述环境目录。已修复 DEB 解压后的绝对路径、复制 `.registry` 默认配置，并补齐 UNO 运行时在动态库目录查找的 `unorc`、`libgcc3_uno.so`、`libsal_textenclo.so` 路径。入口仅为子进程设置库路径、字体配置及无显示器模式。

验证结果：47 项针对性测试通过；input 中一份真实 DOC 转为 5 页 PDF、一份真实 DOCX 转为 1 页 PDF，均可提取中文正文。样本使用临时副本，原件未修改。本次未提交整批，也未对 Word 样本执行服务端完整解析；Microsoft Office 专用字体缺失时，转换可能改变分页或排版。

### 精简模式整期 PDF 合并阻塞修复（2026-10-15）

症状：所有分片已完成，父任务长期 `merging`，`merge_error` 为 `Blocked parent merge prevalidation: ... has no mineru-model artifact`。旧合并器强制要求精简模式不保留的模型中间文件，达到 3 次尝试后停留在 merging。客户端逐个轮询，每个任务等待 3600 秒，拖慢后续批次。

修复后精简模式允许所有分片均无模型文件，仍验证内容 JSON、分片页序/范围及图片引用；若有模型文件则校验页数，部分分片缺模型或全量模式缺模型仍阻塞。合并器需重启加载代码，Worker/vLLM 无须重启；运行中的旧 Worker 合并失败后，新合并器可接管。

已达尝试上限的任务需先校验，再针对原任务 ID 恢复合并，不能通过重新上传解决。此次恢复范围和每个任务的前后记录位于 `output/_merge_recovery_20261015/`，保留原有分片且未重新运行模型。客户端正在等待的任务可继续完成；本轮此前已标为 timeout 的任务，在当前提交进程结束后，用同一命令和输出目录续跑即可补取结果。不要并发运行第二个提交进程，不要删除 batch_tasks.json，不要加 --no-resume。

本次恢复验收：51 个受阻父任务全部恢复 completed，未重新推理，保留原任务 ID 和分片。80 项合并/批处理测试通过。08:34 UTC 本地完成数已从 523 增至 575；19 条此前的客户端 timeout 需在本轮结束后续跑补取。

## 存储服务

`start all` 自动加载实例 runtime_config/tianshu.env 并启动已配置 ledger 的 storage 服务。可单独执行 `start|stop|restart|status|logs storage`。手动停止会持久暂停自动补起；再次 start storage 或 start all 恢复。默认自动归档新增 PDF 与完成结果，恢复缓存保留 7 天，首次删除需独立批次验收。

完整说明：`/share/wangjiong/databases/mineru_database/migration/20261030-storage/README.md`。不要用 SCHEDULER_CLEANUP_DAYS 替代缓存期限，它会清理业务记录。配置修改按轮生效，立即生效可 restart storage。没有添加系统开机服务，机器重启后仍需手动 start all。

## P0 运维与调度加固

- **配置核对与校验**：`bash scripts/tianshu.sh config show [--json]` 查看当前生效配置，`bash scripts/tianshu.sh config validate` 校验路径与依赖。`DATA_ROOT`、`VLLM_MODEL_PATH`、`REDIS_PORT`、`REDIS_PASSWORD` 等均支持通过 `runtime_config/tianshu.env` 或环境变量覆盖。
- **结构化状态输出**：`bash scripts/tianshu.sh status --json [--strict]` 输出机器可读 JSON 状态；API 探活与 watchdog 默认使用轻量 `GET /api/v1/healthz`（不扫全表），兼容未重启旧版 API 的 404 回退。
- **前后端分离静态托管**：生产模式 `FRONTEND_MODE=static`（默认）在 `FRONTEND_PORT`（默认 `3000`）启动轻量 `backend/frontend_server.py` 托管 `frontend/dist` 并将 `/api/*` 反向代理至 `API_PORT`（如 `8001`），API 端口保持纯接口服务（`SERVE_STATIC_FRONTEND=false`）；需要本地开发热重载时可执行 `bash scripts/tianshu.sh start frontend --dev`。
- **日志追加与自动轮转**：服务重启不再截断覆盖旧日志，超过 `LOG_ROTATE_MAX_BYTES`（默认 100MB）时自动按时间戳轮转归档。
- **按需引擎加载**：`TIANSHU_ENABLED_ENGINES` 默认 `mineru`，跳过音频/视频/PaddleOCR 等非核心引擎启动开销；设为 `all` 或逗号分隔列表可按需启用。

## P2 模块化 Python 运维控制面与存储抽象

- **模块化控制面 (`backend/ops/`)**：将配置解析、`/proc` 进程身份与端口避让、日志轮转以及统一监督器抽离为独立可测 Python 模块，支持直接运行：
  ```bash
  PYTHONPATH=backend /data/miniconda3/envs/mineru/bin/python -m ops.cli config show --json
  PYTHONPATH=backend /data/miniconda3/envs/mineru/bin/python -m ops.cli config validate --json
  PYTHONPATH=backend /data/miniconda3/envs/mineru/bin/python -m ops.cli config template
  PYTHONPATH=backend /data/miniconda3/envs/mineru/bin/python -m ops.cli ports --json
  PYTHONPATH=backend /data/miniconda3/envs/mineru/bin/python -m ops.cli supervise --dry-run --json
  ```
- **分层配置与可移植模板**：支持按「显式环境变量 > `runtime_config/tianshu.env` > 可选 `config/tianshu.toml` > 内置默认」优先级加载配置；外置 `DATA_ROOT`、`VLLM_MODEL_PATH`、`MINERU_STORAGE_TOOLS`、`STORAGE_REMOTE_PREFIX`、`STORAGE_RCLONE_BWLIMIT`、`REDIS_APPENDONLY`（默认 `no`，可按需切为 `yes`）、`ALLOWED_LOCAL_INPUT_ROOTS`、`TIANSHU_ENABLED_ENGINES` 等参数。`config/tianshu.env.example` 提供标准部署模板，`bash scripts/tianshu.sh config show|validate|template` 默认委托给 `ops.cli` 并在 Python 控制面不可用时平滑回退到 Shell 实现。
- **统一监督引擎 (`backend/ops/supervisor.py`)**：`UnifiedSupervisor` 整合 watchdog 与 supervise 语义，使用单一独占锁（`supervisor.lock`）防止双重监督冲突，具备指数退避、连续探活阈值与 `.drain`/`.disabled` 标记尊重机制（自动恢复绝不覆盖人工暂停）。
- **仓储抽象与 PostgreSQL 就绪 (`backend/repositories/`)**：定义 `TaskRepositoryProtocol`、`QueueCoordinatorProtocol`、`MergeRepositoryProtocol`，通过 `SQLiteTaskRepository` 零侵入包装现有 `TaskDB`；`postgres_schema.py` 提供对齐 `tasks` + `batches` 及外部 `catalog_tools` 只读契约（`task_id, file_path, status, result_path`）的 PostgreSQL DDL 与 `create_repository(backend_url)` 工厂（默认 SQLite）。
