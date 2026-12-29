export type EndpointType = "chat" | "embeddings" | "rerank" | "ext_json";
export type BillingMode = "per_token" | "per_call";
export type UserTier = "basic" | "pro";
export type LogStatus = "settled" | "failed";
export type ChannelRange = "90m" | "24h" | "7d" | "30d";

export interface OverviewStats {
  today_requests: number;
  today_fallback_count: number;
  today_failed_count: number;
  today_total_tokens: number;
  today_cost_micro: number;
  today_cost_points: number;
  active_models_count: number;
  unresolved_alerts_count: number;
}

export interface OverviewResponse {
  stats: OverviewStats;
}

export interface AnomalyAlert {
  id: number;
  user_id: string;
  window_tokens: number;
  threshold_tokens: number;
  latest_model: string;
  is_resolved: boolean;
  created_at: string;
}

export interface AlertsResponse {
  items: AnomalyAlert[];
}

export interface UsageLog {
  request_id: string;
  user_id: string;
  key_name: string;
  requested_model: string;
  actual_model: string;
  used_fallback: boolean;
  endpoint_type: string;
  prompt_tokens: number;
  cached_tokens: number;
  cache_write_tokens: number;
  completion_tokens: number;
  usage_source: string;
  cost_micro: number;
  cost_points: number;
  status: LogStatus;
  http_status: number | null;
  latency_ms: number;
  error_msg: string | null;
  created_at: string;
}

export interface LogsResponse {
  items: UsageLog[];
}

export interface EnvKeysResponse {
  keys: string[];
}

export interface ModelConfig {
  model_name: string;
  upstream_model: string;
  endpoint_type: EndpointType;
  upstream_url: string;
  api_key_env: string;
  billing_mode: BillingMode;
  input_points_per_1m: number;
  output_points_per_1m: number;
  cache_points_per_1m: number;
  cache_write_points_per_1m: number;
  call_price_micro: number;
  call_points: number;
  default_max_tokens: number;
  rpm_limit: number;
  timeout_sec: number;
  max_retries: number;
  allowed_tiers: UserTier[];
  is_enabled: boolean;
  updated_at?: string;
}

export interface ModelsResponse {
  items: ModelConfig[];
}

export interface ModelUpsertPayload {
  model_name: string;
  upstream_model: string;
  endpoint_type: EndpointType;
  upstream_url: string;
  api_key_env: string;
  billing_mode: BillingMode;
  input_points_per_1m: number;
  output_points_per_1m: number;
  cache_points_per_1m: number;
  cache_write_points_per_1m: number;
  call_points: number;
  default_max_tokens: number;
  rpm_limit: number;
  timeout_sec: number;
  max_retries: number;
  allowed_tiers: UserTier[];
  is_enabled: boolean;
}

export interface RouteGroup {
  group_name: string;
  endpoint_type: EndpointType;
  primary_model: string;
  fallback_models: string[];
  schedule_window: string;
  schedule_primary_model: string;
  is_enabled: boolean;
  updated_at?: string;
}

export interface RouteGroupsResponse {
  items: RouteGroup[];
}

export interface RouteGroupUpsertPayload {
  group_name: string;
  endpoint_type: EndpointType;
  primary_model: string;
  fallback_models: string[];
  schedule_window: string;
  schedule_primary_model: string;
  is_enabled: boolean;
}

export interface UserAccount {
  user_id: string;
  display_name: string;
  tier: UserTier;
  balance_micro: number;
  balance_points: number;
  frozen_micro: number;
  frozen_points: number;
  daily_limit_micro: number;
  daily_limit_points: number;
  today_used_micro: number;
  today_used_points: number;
  alert_5m_tokens: number;
  keys_count: number;
  active_keys_count: number;
  is_enabled: boolean;
  updated_at?: string;
}

export interface UsersResponse {
  items: UserAccount[];
}

export interface UserUpsertPayload {
  user_id: string;
  display_name?: string;
  tier?: UserTier;
  daily_limit_points?: number;
  alert_5m_tokens?: number;
  is_enabled?: boolean;
  credit_delta_points?: number;
}

export interface ApiKeyItem {
  id: number;
  user_id: string;
  key_name: string;
  key_masked: string;
  is_enabled: boolean;
  created_at: string;
}

export interface ApiKeysResponse {
  items: ApiKeyItem[];
}

export interface CreateApiKeyPayload {
  user_id: string;
  key_name: string;
}

export interface CreateApiKeyResponse {
  ok: boolean;
  api_key: string;
  item: ApiKeyItem;
}

export interface PatchApiKeyPayload {
  is_enabled?: boolean;
  key_name?: string;
}

export interface PatchApiKeyResponse {
  ok: boolean;
  item: ApiKeyItem;
}

export interface ChannelBar {
  id: number;
  is_success: boolean;
  http_status: number | null;
  ttft_ms: number | null;
  latency_ms: number;
  error_msg: string | null;
  created_at: string;
}

export interface ChannelItem {
  model_name: string;
  upstream_model: string;
  endpoint_type: EndpointType;
  upstream_host: string;
  is_enabled: boolean;
  total_calls: number;
  success_calls: number;
  sla_percent: number | null;
  avg_ttft_ms: number | null;
  avg_latency_ms: number | null;
  recent_bars: ChannelBar[];
}

export interface ChannelsResponse {
  range: ChannelRange;
  updated_at: string;
  overall_sla: number | null;
  overall_avg_ttft: number | null;
  total_calls: number;
  items: ChannelItem[];
}

const ADMIN_TOKEN_STORAGE_KEY = "llm_gateway_admin_token";

export function getAdminToken(): string {
  try {
    return localStorage.getItem(ADMIN_TOKEN_STORAGE_KEY)?.trim() ?? "";
  } catch {
    return "";
  }
}

export function setAdminToken(token: string): void {
  try {
    const trimmed = token.trim();
    if (trimmed) {
      localStorage.setItem(ADMIN_TOKEN_STORAGE_KEY, trimmed);
    } else {
      localStorage.removeItem(ADMIN_TOKEN_STORAGE_KEY);
    }
  } catch {
    // ignore storage errors
  }
}

async function apiRequest<T>(path: string, init?: RequestInit): Promise<T> {
  const headers = new Headers(init?.headers);
  const adminToken = getAdminToken();
  if (adminToken && !headers.has("Authorization")) {
    headers.set("Authorization", `Bearer ${adminToken}`);
  }
  if (init?.body && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }

  const res = await fetch(path, {
    ...init,
    headers,
  });

  if (!res.ok) {
    let detail = `${res.status} ${res.statusText}`;
    try {
      const errBody = (await res.json()) as {
        detail?: unknown;
        message?: string;
        error?: { message?: string } | string;
      };
      if (typeof errBody.detail === "string") {
        detail = errBody.detail;
      } else if (Array.isArray(errBody.detail)) {
        detail = errBody.detail
          .map((item) =>
            typeof item === "object" && item && "msg" in item
              ? String((item as { msg: unknown }).msg)
              : JSON.stringify(item)
          )
          .join("; ");
      } else if (typeof errBody.message === "string") {
        detail = errBody.message;
      } else if (typeof errBody.error === "string") {
        detail = errBody.error;
      } else if (errBody.error && typeof errBody.error.message === "string") {
        detail = errBody.error.message;
      }
    } catch {
      // keep status text
    }
    throw new Error(detail);
  }

  return (await res.json()) as T;
}

export function fetchOverview(): Promise<OverviewResponse> {
  return apiRequest<OverviewResponse>("/admin/api/overview");
}

export function fetchAlerts(onlyUnresolved = false, limit = 50): Promise<AlertsResponse> {
  const qs = new URLSearchParams({
    only_unresolved: String(onlyUnresolved),
    limit: String(limit),
  });
  return apiRequest<AlertsResponse>(`/admin/api/alerts?${qs.toString()}`);
}

export function resolveAlert(alertId: number): Promise<{ ok: boolean }> {
  return apiRequest<{ ok: boolean }>(
    `/admin/api/alerts/${encodeURIComponent(String(alertId))}/resolve`,
    { method: "POST" }
  );
}

export function fetchLogs(params?: {
  user_id?: string;
  model?: string;
  limit?: number;
}): Promise<LogsResponse> {
  const qs = new URLSearchParams({
    user_id: params?.user_id?.trim() ?? "",
    model: params?.model?.trim() ?? "",
    limit: String(params?.limit ?? 50),
  });
  return apiRequest<LogsResponse>(`/admin/api/logs?${qs.toString()}`);
}

export function fetchEnvKeys(): Promise<EnvKeysResponse> {
  return apiRequest<EnvKeysResponse>("/admin/api/env-keys");
}

export function fetchModels(): Promise<ModelsResponse> {
  return apiRequest<ModelsResponse>("/admin/api/models");
}

export function upsertModel(payload: ModelUpsertPayload): Promise<unknown> {
  return apiRequest<unknown>("/admin/api/models", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function deleteModel(modelName: string): Promise<{ ok: boolean }> {
  const qs = new URLSearchParams({ model_name: modelName });
  return apiRequest<{ ok: boolean }>(`/admin/api/models?${qs.toString()}`, {
    method: "DELETE",
  });
}

export function fetchRouteGroups(): Promise<RouteGroupsResponse> {
  return apiRequest<RouteGroupsResponse>("/admin/api/route-groups");
}

export function upsertRouteGroup(payload: RouteGroupUpsertPayload): Promise<unknown> {
  return apiRequest<unknown>("/admin/api/route-groups", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function deleteRouteGroup(groupName: string): Promise<{ ok: boolean }> {
  const qs = new URLSearchParams({ group_name: groupName });
  return apiRequest<{ ok: boolean }>(`/admin/api/route-groups?${qs.toString()}`, {
    method: "DELETE",
  });
}

export function fetchUsers(): Promise<UsersResponse> {
  return apiRequest<UsersResponse>("/admin/api/users");
}

export function upsertUser(payload: UserUpsertPayload): Promise<unknown> {
  return apiRequest<unknown>("/admin/api/users", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function fetchApiKeys(userId: string): Promise<ApiKeysResponse> {
  const qs = new URLSearchParams({ user_id: userId });
  return apiRequest<ApiKeysResponse>(`/admin/api/api-keys?${qs.toString()}`);
}

export function createApiKey(payload: CreateApiKeyPayload): Promise<CreateApiKeyResponse> {
  return apiRequest<CreateApiKeyResponse>("/admin/api/api-keys", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function patchApiKey(
  id: number,
  payload: PatchApiKeyPayload
): Promise<PatchApiKeyResponse> {
  return apiRequest<PatchApiKeyResponse>(
    `/admin/api/api-keys/${encodeURIComponent(String(id))}`,
    {
      method: "PATCH",
      body: JSON.stringify(payload),
    }
  );
}

export function deleteApiKey(id: number): Promise<{ ok: boolean }> {
  return apiRequest<{ ok: boolean }>(
    `/admin/api/api-keys/${encodeURIComponent(String(id))}`,
    { method: "DELETE" }
  );
}

export function fetchChannels(range: ChannelRange): Promise<ChannelsResponse> {
  const qs = new URLSearchParams({ range });
  return apiRequest<ChannelsResponse>(`/admin/api/channels?${qs.toString()}`);
}

export function formatPoints(value: number | null | undefined, maxDecimals = 3): string {
  const num = Number(value ?? 0);
  if (!Number.isFinite(num)) return "0";
  return num.toLocaleString("zh-CN", {
    minimumFractionDigits: 0,
    maximumFractionDigits: maxDecimals,
  });
}

export function formatLatency(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms)) return "-";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  return `${(ms / 1000).toFixed(2)} s`;
}

export function formatDateTime(iso: string | null | undefined): string {
  if (!iso) return "-";
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(
    date.getMinutes()
  )}:${pad(date.getSeconds())}`;
}

export async function copyText(text: string): Promise<boolean> {
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch {
    // fall through to textarea fallback
  }
  try {
    const el = document.createElement("textarea");
    el.value = text;
    el.style.position = "fixed";
    el.style.opacity = "0";
    document.body.appendChild(el);
    el.select();
    const ok = document.execCommand("copy");
    document.body.removeChild(el);
    return ok;
  } catch {
    return false;
  }
}
