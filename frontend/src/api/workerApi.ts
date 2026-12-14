/**
 * Worker 实时监控与控制 API (/api/v1/workers)
 */
import apiClient from './client'
import type { WorkerListResponse, ApiResponse } from './types'

/**
 * 获取所有 Worker 实时状态和汇总信息
 */
export async function listWorkers(): Promise<WorkerListResponse> {
  const response = await apiClient.get<WorkerListResponse>('/api/v1/workers')
  return response.data
}

/**
 * 暂停指定 Worker（进入 draining / paused，不再拉取新任务）
 */
export async function pauseWorker(workerIndex: number): Promise<ApiResponse> {
  const response = await apiClient.post<ApiResponse>(`/api/v1/workers/${workerIndex}/pause`)
  return response.data
}

/**
 * 恢复指定 Worker（移除 drain / disabled 标记，恢复拉取任务）
 */
export async function resumeWorker(workerIndex: number): Promise<ApiResponse> {
  const response = await apiClient.post<ApiResponse>(`/api/v1/workers/${workerIndex}/resume`)
  return response.data
}
