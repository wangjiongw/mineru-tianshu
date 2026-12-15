/**
 * API 类型定义
 */

// ==================== 认证相关类型 ====================

// 用户角色
export type UserRole = 'admin' | 'manager' | 'user'

// 用户信息
export interface User {
  user_id: string
  username: string
  email: string
  full_name?: string
  role: UserRole
  is_active: boolean
  is_sso: boolean
  sso_provider?: string
  created_at: string
  last_login?: string
}

// 登录请求
export interface LoginRequest {
  username: string
  password: string
}

// 登录响应
export interface LoginResponse {
  access_token: string
  token_type: string
  expires_in: number
}

// 注册请求
export interface RegisterRequest {
  username: string
  email: string
  password: string
  full_name?: string
  role?: UserRole
}

// 修改密码请求
export interface PasswordChangeRequest {
  old_password: string
  new_password: string
}

// API Key 创建请求
export interface APIKeyCreate {
  name: string
  scopes?: string[]
  expires_days?: number | null
}

export type ApiKeyCreateRequest = APIKeyCreate

// API Key 创建响应 (POST /api/v1/auth/api-keys)
export interface ApiKeyCreateResponse {
  key_id: string
  key_prefix: string
  api_key: string
  name: string
  scopes: string[]
  expires_at?: string | null
  created_at: string
  // 兼容旧字段
  prefix?: string
}

export type APIKeyResponse = ApiKeyCreateResponse

// API Key 信息 (列表项)
export interface ApiKeyItem {
  key_id: string
  key_prefix?: string
  prefix?: string
  name: string
  user_id?: string
  scopes?: string[]
  is_active?: boolean
  revoked_at?: string | null
  created_at: string
  expires_at?: string | null
  last_used_at?: string | null
  last_used?: string | null
}

export type APIKeyInfo = ApiKeyItem

// API Key 列表响应
export interface ApiKeyListResponse {
  success?: boolean
  count?: number
  keys?: ApiKeyItem[]
  api_keys?: ApiKeyItem[]
}

export type APIKeyListResponse = ApiKeyListResponse

// ==================== 任务相关类型 ====================

// 任务状态 (支持 paused 和 merging)
export type TaskStatus = 'pending' | 'processing' | 'merging' | 'completed' | 'failed' | 'cancelled' | 'paused'

// 后端类型
export type Backend =
  | 'auto'              // 自动选择引擎
  | 'markitdown'        // MarkItDown 结构化直出 (Excel/CSV/HTML/纯文本/快速 Office 提取)
  | 'pipeline'          // MinerU Pipeline (传统多模型管道)
  | 'vlm-auto-engine'   // MinerU VLM 自动 (视觉大模型 - 本地)
  | 'hybrid-auto-engine'// MinerU 混合高精度 (本地)
  | 'vlm-http-client'   // [新增] MinerU VLM Client (远程)
  | 'hybrid-http-client'// [新增] MinerU Hybrid Client (远程)
  | 'paddleocr-vl'      // PaddleOCR-VL v1.5 (0.9B) - 本地推理
  | 'paddleocr-vl-vllm' // PaddleOCR-VL v1.5 (0.9B) - vLLM 加速
  | 'sensevoice'
  | 'video'
  | 'fasta'             // FASTA 生物序列格式
  | 'genbank'           // GenBank 基因序列注释格式
  | 'vlm-transformers'  // (已废弃，保留兼容)
  | 'vlm-vllm-engine'   // (已废弃，保留兼容)

// 语言类型 (扩充以支持 MinerU 所有语言)
export type Language = 
  | 'auto' 
  | 'ch' | 'en' | 'korean' | 'japan' 
  | 'chinese_cht' // 繁体中文
  | 'ch_server' | 'ch_lite' 
  | 'th' // 泰语
  | 'vi' // 越南语
  | 'ru' // 俄语
  | 'ar' // 阿拉伯语
  | 'fr' // 法语
  | 'de' // 德语
  | 'ta' // 泰米尔语
  | 'te' // 泰卢固语
  | 'ka' // 卡纳达语
  | 'el' // 希腊语
  | 'latin' // 拉丁语系
  | 'cyrillic' // 西里尔语系
  | 'devanagari' // 梵文

// 解析方法
export type ParseMethod = 'auto' | 'txt' | 'ocr'

// 任务配置选项 (对应数据库存储的 JSON 结构)
export interface TaskOptions {
  lang: Language
  method: ParseMethod
  formula_enable: boolean
  table_enable: boolean
  priority?: number
  
  // 分页
  start_page?: number
  end_page?: number
  
  // 远程配置
  server_url?: string

  // 调试与输出控制
  draw_layout_bbox?: boolean
  draw_span_bbox?: boolean
  dump_markdown?: boolean
  dump_middle_json?: boolean
  dump_model_output?: boolean
  dump_content_list?: boolean
  dump_orig_pdf?: boolean
  preserve_all_artifacts?: boolean
  
  // 旧字段兼容
  force_ocr?: boolean
  draw_layout?: boolean
  draw_span?: boolean

  // PaddleOCR 专属参数
  useDocOrientationClassify?: boolean
  useDocUnwarping?: boolean
  useLayoutDetection?: boolean
  useChartRecognition?: boolean
  useSealRecognition?: boolean
  useOcrForImageBlock?: boolean
  mergeTables?: boolean
  relevelTitles?: boolean
  layoutShapeMode?: string
  promptLabel?: string
  repetitionPenalty?: number
  temperature?: number
  topP?: number
  minPixels?: number
  maxPixels?: number
  layoutNms?: boolean
  restructurePages?: boolean
  markdownIgnoreLabels?: string[]
}

// 任务提交请求 (前端 Form 表单数据)
export interface SubmitTaskRequest {
  file: File
  backend?: Backend
  lang?: Language
  method?: ParseMethod
  formula_enable?: boolean
  table_enable?: boolean
  priority?: number
  
  // 页码范围
  start_page?: number
  end_page?: number

  // 远程服务地址 (Client 模式必填)
  server_url?: string

  // MinerU 详细调试参数
  draw_layout_bbox?: boolean // 是否绘制布局边框
  draw_span_bbox?: boolean   // 是否绘制文本Span边框
  dump_markdown?: boolean
  dump_middle_json?: boolean
  dump_model_output?: boolean
  dump_content_list?: boolean
  dump_orig_pdf?: boolean
  preserve_all_artifacts?: boolean

  // 兼容旧字段 (即将废弃)
  draw_layout?: boolean 
  draw_span?: boolean    
  force_ocr?: boolean    

  // Video 专属参数
  keep_audio?: boolean
  enable_keyframe_ocr?: boolean
  ocr_backend?: string
  keep_keyframes?: boolean

  // 水印去除参数
  remove_watermark?: boolean
  watermark_conf_threshold?: number
  watermark_dilation?: number

  // Audio 专属参数 (SenseVoice)
  enable_speaker_diarization?: boolean

  // Office 转换参数
  convert_office_to_pdf?: boolean

  // PaddleOCR 专属参数
  useDocOrientationClassify?: boolean
  useDocUnwarping?: boolean
  useLayoutDetection?: boolean
  useChartRecognition?: boolean
  useSealRecognition?: boolean
  useOcrForImageBlock?: boolean
  mergeTables?: boolean
  relevelTitles?: boolean
  layoutShapeMode?: string
  promptLabel?: string
  repetitionPenalty?: number
  temperature?: number
  topP?: number
  minPixels?: number
  maxPixels?: number
  layoutNms?: boolean
  restructurePages?: boolean
  markdownIgnoreLabels?: string // ✅ 修改为 string，对应表单中的逗号分隔字符串
}

// 任务信息
export interface TaskStorage {
  status: 'archived' | 'evicted' | 'restoring' | 'restored' | 'evicting' | 'error'
  parse_id?: string
  files_done?: number
  files_total?: number
  bytes_done?: number
  error?: string | null
}

export interface Task {
  storage?: TaskStorage | null
  task_id: string
  file_name: string
  status: TaskStatus
  backend: Backend
  priority: number
  error_message: string | null
  created_at: string
  started_at: string | null
  completed_at: string | null
  worker_id: string | null
  retry_count: number
  result_path: string | null | 'CLEARED' // ✅ 修复：支持 'CLEARED' 状态标记
  source_url?: string | null
  parent_task_id?: string | null
  batch_id?: string | null
  page_count?: number | null
  start_page?: number | null
  end_page?: number | null
  chunk_index?: number | null
  is_parent?: boolean
  child_count?: number
  child_completed?: number
  subtask_progress?: {
    total: number
    completed: number
    percentage: number
  }
  data?: {
    markdown_file: string
    content: string
    images_uploaded: boolean
    has_images: boolean | null
    json_file?: string
    json_content?: any
    json_available?: boolean
    pdf_path?: string
  } | null
}

// 任务提交响应
export interface SubmitTaskResponse {
  success: boolean
  task_id: string
  status: TaskStatus
  message: string
  file_name: string
  created_at: string
}

// 任务状态响应
export interface TaskStatusResponse extends Task {
  success: boolean
  message?: string
}

// 队列统计
export interface QueueStats {
  pending: number
  processing: number
  completed: number
  failed: number
  cancelled: number
}

// 队列统计响应
export interface QueueStatsResponse {
  success: boolean
  stats: QueueStats
  total: number
  timestamp: string
}

// 任务列表查询参数
export interface TaskQueryParams {
  page?: number
  page_size?: number
  status?: string
  backend?: string
  search?: string
  top_level_only?: boolean
  parent_task_id?: string
  batch_id?: string
}

// 任务列表响应
export interface TaskListResponse {
  success: boolean
  total: number
  page: number
  page_size: number
  count: number
  tasks: Task[]
  can_view_all?: boolean
}

// 通用响应
export interface ApiResponse<T = any> {
  success: boolean
  message?: string
  data?: T
}

// ==================== 系统配置类型 ====================

// 系统配置
export interface SystemConfig {
  system_name: string
  system_logo: string
  show_github_star: boolean
  allow_registration: boolean
}

// 系统配置响应
export interface SystemConfigResponse {
  success: boolean
  config: SystemConfig
}

// 系统配置更新请求
export interface SystemConfigUpdateRequest {
  system_name?: string
  system_logo?: string
  show_github_star?: boolean
  allow_registration?: boolean
}

// ==================== 批次管理相关类型 ====================

export type BatchStatus =
  | 'active'
  | 'pending'
  | 'processing'
  | 'running'
  | 'paused'
  | 'completed'
  | 'failed'
  | 'partial_failed'
  | 'cancelled'
  | string

export interface BatchProgress {
  total: number
  pending: number
  processing: number
  merging: number
  completed: number
  failed: number
  paused: number
  cancelled: number
  total_pages?: number | null
  avg_processing_seconds?: number | null
}

export interface BatchItem {
  batch_id: string
  name: string
  status: BatchStatus
  user_id?: string | null
  source_root?: string | null
  output_root?: string | null
  default_options?: Record<string, any> | null
  created_at: string
  completed_at?: string | null
  progress: BatchProgress
}

export interface CreateBatchRequest {
  name: string
  source_root?: string
  output_root?: string
  default_options?: Record<string, any>
}

export interface CreateBatchResponse {
  success: boolean
  batch: BatchItem
  message?: string
}

export interface BatchListResponse {
  success: boolean
  total: number
  page?: number
  page_size?: number
  batches: BatchItem[]
}

export interface BatchDetailResponse {
  success: boolean
  batch: BatchItem
  tasks?: Task[]
}

export interface BatchActionResponse {
  success: boolean
  message?: string
  retried_count?: number
  paused_count?: number
  resumed_count?: number
  cancelled_count?: number
  affected_count?: number
}

// ==================== Worker 监控与控制类型 ====================

export type WorkerState = 'busy' | 'idle' | 'draining' | 'paused' | 'offline'

export interface WorkerStatus {
  worker_id?: string
  worker_index?: number
  npu_index?: number
  pid?: number | null
  port?: number | null
  vllm_urls?: string[]
  state: WorkerState
  draining?: boolean
  disabled?: boolean
  current_task_id?: string | null
  current_file_name?: string | null
  started_at?: string | null
  pages_per_min?: number | null
  build_id?: string | null
  updated_at?: string | null
}

export interface WorkerSummary {
  total: number
  busy: number
  idle: number
  paused: number
  draining?: number
  offline: number
}

export interface WorkerListResponse {
  success: boolean
  workers: WorkerStatus[]
  summary: WorkerSummary
}
