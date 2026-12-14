/**
 * 批次管理 API (/api/v1/batches)
 */
import apiClient from './client'
import type {
  CreateBatchRequest,
  CreateBatchResponse,
  BatchListResponse,
  BatchDetailResponse,
  BatchActionResponse,
} from './types'

export interface BatchListParams {
  page?: number
  page_size?: number
  status?: string
}

/**
 * 创建新批次
 */
export async function createBatch(data: CreateBatchRequest): Promise<CreateBatchResponse> {
  const payload: Record<string, any> = {
    name: data.name,
  }
  if (data.source_root) payload.source_root = data.source_root
  if (data.output_root) payload.output_root = data.output_root
  if (data.default_options && Object.keys(data.default_options).length > 0) {
    payload.default_options = data.default_options
  }

  const response = await apiClient.post<CreateBatchResponse>('/api/v1/batches', payload)
  return response.data
}

/**
 * 获取批次列表
 */
export async function listBatches(params: BatchListParams = {}): Promise<BatchListResponse> {
  const response = await apiClient.get<BatchListResponse>('/api/v1/batches', {
    params: {
      page: params.page ?? 1,
      page_size: params.page_size ?? 20,
      ...(params.status ? { status: params.status } : {}),
    },
  })
  return response.data
}

/**
 * 获取批次详情及关联任务列表
 */
export async function getBatch(batchId: string): Promise<BatchDetailResponse> {
  const response = await apiClient.get<BatchDetailResponse>(`/api/v1/batches/${batchId}`)
  return response.data
}

/**
 * 重试批次中所有失败任务
 */
export async function retryFailedBatch(batchId: string): Promise<BatchActionResponse> {
  const response = await apiClient.post<BatchActionResponse>(`/api/v1/batches/${batchId}/retry-failed`)
  return response.data
}

/**
 * 暂停批次
 */
export async function pauseBatch(batchId: string): Promise<BatchActionResponse> {
  const response = await apiClient.post<BatchActionResponse>(`/api/v1/batches/${batchId}/pause`)
  return response.data
}

/**
 * 恢复批次
 */
export async function resumeBatch(batchId: string): Promise<BatchActionResponse> {
  const response = await apiClient.post<BatchActionResponse>(`/api/v1/batches/${batchId}/resume`)
  return response.data
}

/**
 * 取消批次
 */
export async function cancelBatch(batchId: string): Promise<BatchActionResponse> {
  const response = await apiClient.post<BatchActionResponse>(`/api/v1/batches/${batchId}/cancel`)
  return response.data
}

/**
 * 导出批次汇总 CSV
 */
export async function downloadBatchSummaryCsv(batchId: string): Promise<{ blob: Blob; fileName: string }> {
  const response = await apiClient.get<Blob>(`/api/v1/batches/${batchId}/summary.csv`, {
    responseType: 'blob',
  })
  const disposition = response.headers['content-disposition'] || ''
  const encoded = disposition.match(/filename\*=UTF-8''([^;]+)/i)?.[1]
  const plain = disposition.match(/filename="?([^";]+)"?/i)?.[1]
  let fileName = `batch_${batchId}_summary.csv`
  if (encoded) {
    try {
      fileName = decodeURIComponent(encoded)
    } catch {
      fileName = encoded
    }
  } else if (plain) {
    fileName = plain
  }
  return { blob: response.data, fileName }
}
