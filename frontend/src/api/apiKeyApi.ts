/**
 * 长效 API Key 管理 API (/api/v1/auth/api-keys)
 */
import apiClient from './client'
import type {
  ApiKeyCreateRequest,
  ApiKeyCreateResponse,
  ApiKeyItem,
  ApiKeyListResponse,
} from './types'

/**
 * 规范化单个 API Key 项，兼容 key_prefix/prefix 与 last_used_at/last_used
 */
function normalizeApiKey(item: ApiKeyItem): ApiKeyItem {
  return {
    ...item,
    key_prefix: item.key_prefix ?? item.prefix ?? '',
    prefix: item.prefix ?? item.key_prefix ?? '',
    scopes: Array.isArray(item.scopes) ? item.scopes : [],
    last_used_at: item.last_used_at ?? item.last_used ?? null,
    last_used: item.last_used ?? item.last_used_at ?? null,
  }
}

/**
 * 创建新的长效 API Key（原始明文仅返回一次）
 */
export async function createApiKey(data: ApiKeyCreateRequest): Promise<ApiKeyCreateResponse> {
  const payload: Record<string, any> = {
    name: data.name,
  }
  if (data.scopes && data.scopes.length > 0) {
    payload.scopes = data.scopes
  }
  if (data.expires_days !== undefined && data.expires_days !== null) {
    payload.expires_days = data.expires_days
  }

  const response = await apiClient.post<ApiKeyCreateResponse>('/api/v1/auth/api-keys', payload)
  return response.data
}

/**
 * 获取当前用户的 API Key 列表
 * 防御性支持 `{ keys: [...] }`、`{ api_keys: [...] }` 或直接返回数组
 */
export async function listApiKeys(): Promise<ApiKeyItem[]> {
  const response = await apiClient.get<ApiKeyListResponse | ApiKeyItem[]>('/api/v1/auth/api-keys')
  const data = response.data
  let rawList: ApiKeyItem[] = []
  if (Array.isArray(data)) {
    rawList = data
  } else if (data && Array.isArray(data.keys)) {
    rawList = data.keys
  } else if (data && Array.isArray(data.api_keys)) {
    rawList = data.api_keys
  }
  return rawList.map(normalizeApiKey)
}

/**
 * 撤销 / 删除 API Key
 */
export async function revokeApiKey(keyId: string): Promise<{ success: boolean }> {
  const response = await apiClient.delete<{ success: boolean }>(`/api/v1/auth/api-keys/${keyId}`)
  return response.data ?? { success: true }
}

export const deleteApiKey = revokeApiKey
