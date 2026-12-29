import { useCallback, useEffect, useState } from "react";
import { ArrowDown, ArrowRight, ArrowUp, Check, Plus, X } from "lucide-react";
import {
  type BillingMode,
  type EndpointType,
  type ModelConfig,
  type ModelUpsertPayload,
  type RouteGroup,
  type RouteGroupUpsertPayload,
  type UserTier,
  deleteModel,
  deleteRouteGroup,
  fetchEnvKeys,
  fetchModels,
  fetchRouteGroups,
  formatPoints,
  upsertModel,
  upsertRouteGroup,
} from "../api";

interface ModelsTabProps {
  refreshKey: number;
}

const ENDPOINT_OPTIONS: { value: EndpointType; label: string }[] = [
  { value: "chat", label: "chat" },
  { value: "embeddings", label: "embeddings" },
  { value: "rerank", label: "rerank" },
  { value: "ext_json", label: "扩展 JSON" },
];

const TYPE_LABEL: Record<EndpointType, string> = {
  chat: "chat",
  embeddings: "embeddings",
  rerank: "rerank",
  ext_json: "ext",
};

const EMPTY_MODEL_FORM: ModelUpsertPayload = {
  model_name: "",
  upstream_model: "",
  endpoint_type: "chat",
  upstream_url: "https://api.siliconflow.cn/v1",
  api_key_env: "SILICONFLOW_API_KEY",
  billing_mode: "per_token",
  input_points_per_1m: 1000,
  output_points_per_1m: 3000,
  cache_points_per_1m: 200,
  cache_write_points_per_1m: 0,
  call_points: 0,
  default_max_tokens: 2048,
  rpm_limit: 120,
  timeout_sec: 30,
  max_retries: 0,
  allowed_tiers: ["basic", "pro"],
  is_enabled: true,
};

const EMPTY_GROUP_FORM: RouteGroupUpsertPayload = {
  group_name: "",
  endpoint_type: "chat",
  primary_model: "",
  fallback_models: [],
  schedule_window: "",
  schedule_primary_model: "",
  is_enabled: true,
};

function modelToPayload(m: ModelConfig): ModelUpsertPayload {
  const callPts =
    typeof m.call_points === "number"
      ? m.call_points
      : (m.call_price_micro ?? 0) / 1000;
  return {
    model_name: m.model_name,
    upstream_model: m.upstream_model,
    endpoint_type: m.endpoint_type,
    upstream_url: m.upstream_url,
    api_key_env: m.api_key_env,
    billing_mode: m.billing_mode,
    input_points_per_1m: m.input_points_per_1m ?? 0,
    output_points_per_1m: m.output_points_per_1m ?? 0,
    cache_points_per_1m: m.cache_points_per_1m ?? 0,
    cache_write_points_per_1m: m.cache_write_points_per_1m ?? 0,
    call_points: callPts,
    default_max_tokens: m.default_max_tokens ?? 2048,
    rpm_limit: m.rpm_limit ?? 120,
    timeout_sec: m.timeout_sec ?? 30,
    max_retries: m.max_retries ?? 0,
    allowed_tiers: m.allowed_tiers?.length ? m.allowed_tiers : ["basic", "pro"],
    is_enabled: m.is_enabled,
  };
}

function groupToPayload(g: RouteGroup): RouteGroupUpsertPayload {
  return {
    group_name: g.group_name,
    endpoint_type: g.endpoint_type,
    primary_model: g.primary_model,
    fallback_models: [...(g.fallback_models ?? [])],
    schedule_window: g.schedule_window ?? "",
    schedule_primary_model: g.schedule_primary_model ?? "",
    is_enabled: g.is_enabled,
  };
}

export default function ModelsTab({ refreshKey }: ModelsTabProps) {
  const [routeGroups, setRouteGroups] = useState<RouteGroup[]>([]);
  const [models, setModels] = useState<ModelConfig[]>([]);
  const [envKeys, setEnvKeys] = useState<string[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  // Route group controls
  const [togglingGroupName, setTogglingGroupName] = useState<string | null>(null);
  const [confirmDeleteGroup, setConfirmDeleteGroup] = useState<string | null>(null);
  const [deletingGroupName, setDeletingGroupName] = useState<string | null>(null);
  const [groupModalOpen, setGroupModalOpen] = useState(false);
  const [isEditingGroup, setIsEditingGroup] = useState(false);
  const [groupForm, setGroupForm] = useState<RouteGroupUpsertPayload>(EMPTY_GROUP_FORM);
  const [savingGroup, setSavingGroup] = useState(false);

  // Physical model controls
  const [togglingModelName, setTogglingModelName] = useState<string | null>(null);
  const [confirmDeleteModel, setConfirmDeleteModel] = useState<string | null>(null);
  const [deletingModelName, setDeletingModelName] = useState<string | null>(null);
  const [modelModalOpen, setModelModalOpen] = useState(false);
  const [isEditingModel, setIsEditingModel] = useState(false);
  const [modelForm, setModelForm] = useState<ModelUpsertPayload>(EMPTY_MODEL_FORM);
  const [manualEnvMode, setManualEnvMode] = useState(false);
  const [savingModel, setSavingModel] = useState(false);

  const loadData = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [groupsRes, modelsRes, envRes] = await Promise.all([
        fetchRouteGroups(),
        fetchModels(),
        fetchEnvKeys().catch(() => ({ keys: [] as string[] })),
      ]);
      setRouteGroups(groupsRes.items ?? []);
      setModels(modelsRes.items ?? []);
      setEnvKeys(envRes.keys ?? []);
    } catch (err) {
      setError(err instanceof Error ? err.message : "加载失败");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadData();
  }, [loadData, refreshKey]);

  // --- Route Group Handlers ---
  const openCreateGroupModal = () => {
    const defaultType: EndpointType = "chat";
    const sameType = models.filter((m) => m.endpoint_type === defaultType);
    setIsEditingGroup(false);
    setGroupForm({
      ...EMPTY_GROUP_FORM,
      endpoint_type: defaultType,
      primary_model: sameType[0]?.model_name ?? "",
    });
    setGroupModalOpen(true);
  };

  const openEditGroupModal = (g: RouteGroup) => {
    setIsEditingGroup(true);
    setGroupForm(groupToPayload(g));
    setGroupModalOpen(true);
  };

  const handleGroupTypeChange = (nextType: EndpointType) => {
    const sameTypeNames = models
      .filter((m) => m.endpoint_type === nextType)
      .map((m) => m.model_name);
    setGroupForm((prev) => {
      const nextPrimary = sameTypeNames.includes(prev.primary_model)
        ? prev.primary_model
        : (sameTypeNames[0] ?? "");
      return {
        ...prev,
        endpoint_type: nextType,
        primary_model: nextPrimary,
        fallback_models: prev.fallback_models.filter(
          (name) => sameTypeNames.includes(name) && name !== nextPrimary
        ),
        schedule_primary_model: sameTypeNames.includes(prev.schedule_primary_model)
          ? prev.schedule_primary_model
          : "",
      };
    });
  };

  const handleGroupPrimaryChange = (nextPrimary: string) => {
    setGroupForm((prev) => ({
      ...prev,
      primary_model: nextPrimary,
      fallback_models: prev.fallback_models.filter((name) => name !== nextPrimary),
    }));
  };

  const handleAddFallback = (modelName: string) => {
    if (!modelName) return;
    setGroupForm((prev) => {
      if (modelName === prev.primary_model || prev.fallback_models.includes(modelName)) {
        return prev;
      }
      return {
        ...prev,
        fallback_models: [...prev.fallback_models, modelName],
      };
    });
  };

  const handleMoveFallback = (idx: number, delta: -1 | 1) => {
    setGroupForm((prev) => {
      const target = idx + delta;
      if (target < 0 || target >= prev.fallback_models.length) return prev;
      const next = [...prev.fallback_models];
      const [item] = next.splice(idx, 1);
      next.splice(target, 0, item);
      return { ...prev, fallback_models: next };
    });
  };

  const handleRemoveFallback = (modelName: string) => {
    setGroupForm((prev) => ({
      ...prev,
      fallback_models: prev.fallback_models.filter((m) => m !== modelName),
    }));
  };

  const handleToggleGroupEnabled = async (g: RouteGroup) => {
    setTogglingGroupName(g.group_name);
    setError(null);
    try {
      await upsertRouteGroup({ ...groupToPayload(g), is_enabled: !g.is_enabled });
      await loadData();
    } catch (err) {
      setError(err instanceof Error ? err.message : "操作失败");
    } finally {
      setTogglingGroupName(null);
    }
  };

  const handleDeleteGroup = async (groupName: string) => {
    setDeletingGroupName(groupName);
    setError(null);
    try {
      await deleteRouteGroup(groupName);
      setConfirmDeleteGroup(null);
      await loadData();
    } catch (err) {
      setError(err instanceof Error ? err.message : "删除失败");
    } finally {
      setDeletingGroupName(null);
    }
  };

  const handleSubmitGroupForm = async (e: React.FormEvent) => {
    e.preventDefault();
    const groupName = groupForm.group_name.trim();
    const primaryModel = groupForm.primary_model.trim();
    const scheduleWindow = groupForm.schedule_window.trim();
    const schedulePrimary = groupForm.schedule_primary_model.trim();

    if (!groupName || !primaryModel) {
      setError("请填写路由组名并选择主模型");
      return;
    }
    if ((scheduleWindow && !schedulePrimary) || (!scheduleWindow && schedulePrimary)) {
      setError("切换时段与时段主模型需同时填写或同时留空");
      return;
    }

    setSavingGroup(true);
    setError(null);
    try {
      await upsertRouteGroup({
        ...groupForm,
        group_name: groupName,
        primary_model: primaryModel,
        fallback_models: groupForm.fallback_models.filter((m) => m && m !== primaryModel),
        schedule_window: scheduleWindow,
        schedule_primary_model: schedulePrimary,
      });
      setGroupModalOpen(false);
      await loadData();
    } catch (err) {
      setError(err instanceof Error ? err.message : "保存失败");
    } finally {
      setSavingGroup(false);
    }
  };

  // --- Physical Model Handlers ---
  const openCreateModelModal = () => {
    const defaultKey = envKeys[0] ?? "SILICONFLOW_API_KEY";
    setIsEditingModel(false);
    setModelForm({ ...EMPTY_MODEL_FORM, api_key_env: defaultKey });
    setManualEnvMode(envKeys.length === 0);
    setModelModalOpen(true);
  };

  const openEditModelModal = (m: ModelConfig) => {
    const payload = modelToPayload(m);
    setIsEditingModel(true);
    setModelForm(payload);
    setManualEnvMode(envKeys.length === 0 || !envKeys.includes(payload.api_key_env));
    setModelModalOpen(true);
  };

  const handleToggleModelEnabled = async (m: ModelConfig) => {
    setTogglingModelName(m.model_name);
    setError(null);
    try {
      await upsertModel({ ...modelToPayload(m), is_enabled: !m.is_enabled });
      await loadData();
    } catch (err) {
      setError(err instanceof Error ? err.message : "操作失败");
    } finally {
      setTogglingModelName(null);
    }
  };

  const handleDeleteModel = async (modelName: string) => {
    setDeletingModelName(modelName);
    setError(null);
    try {
      await deleteModel(modelName);
      setConfirmDeleteModel(null);
      await loadData();
    } catch (err) {
      setError(err instanceof Error ? err.message : "删除失败");
    } finally {
      setDeletingModelName(null);
    }
  };

  const toggleAllowedTier = (tier: UserTier) => {
    setModelForm((prev) => {
      const has = prev.allowed_tiers.includes(tier);
      if (has && prev.allowed_tiers.length === 1) return prev;
      return {
        ...prev,
        allowed_tiers: has
          ? prev.allowed_tiers.filter((t) => t !== tier)
          : [...prev.allowed_tiers, tier],
      };
    });
  };

  const handleSubmitModelForm = async (e: React.FormEvent) => {
    e.preventDefault();
    const modelName = modelForm.model_name.trim();
    const upstreamModel = modelForm.upstream_model.trim() || modelName;
    const upstreamUrl = modelForm.upstream_url.trim();
    const apiKeyEnv = modelForm.api_key_env.trim();

    if (!modelName || !upstreamUrl || !apiKeyEnv) {
      setError("请填写模型名称、上游 URL 与密钥变量");
      return;
    }

    setSavingModel(true);
    setError(null);
    try {
      await upsertModel({
        ...modelForm,
        model_name: modelName,
        upstream_model: upstreamModel,
        upstream_url: upstreamUrl,
        api_key_env: apiKeyEnv,
      });
      setModelModalOpen(false);
      await loadData();
    } catch (err) {
      setError(err instanceof Error ? err.message : "保存失败");
    } finally {
      setSavingModel(false);
    }
  };

  const sameTypeModels = models.filter(
    (m) => m.endpoint_type === groupForm.endpoint_type
  );
  const availableFallbackOptions = sameTypeModels.filter(
    (m) =>
      m.model_name !== groupForm.primary_model &&
      !groupForm.fallback_models.includes(m.model_name)
  );

  return (
    <div className="space-y-5">
      {error && (
        <div className="rounded-xl border border-[#e3b2b7] bg-[#fbecef] px-4 py-2.5 text-[13px] text-[#982633] flex items-center justify-between">
          <span>{error}</span>
          <button
            type="button"
            onClick={() => setError(null)}
            className="text-[12px] underline cursor-pointer"
          >
            关闭
          </button>
        </div>
      )}

      {/* Top Card: Route Groups */}
      <section className="gw-card overflow-hidden">
        <div className="px-4 py-3 border-b border-[#dedfd7] flex items-center justify-between gap-3">
          <div className="flex items-baseline gap-2.5">
            <h2 className="text-[14px] font-semibold text-[#202124]">路由组编排</h2>
            <span className="text-[12px] text-[#62666c]">逻辑别名 · 主备容灾与时段切换</span>
          </div>
          <button
            type="button"
            onClick={openCreateGroupModal}
            className="btn-primary-soft !py-1.5 !px-3"
          >
            <Plus className="w-3.5 h-3.5" />
            <span>新增路由组</span>
          </button>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse text-[13px]">
            <thead>
              <tr className="bg-[#f1f1ec] text-[#62666c] text-[12px] border-b border-[#dedfd7]">
                <th className="py-2 px-4 font-medium">路由组名</th>
                <th className="py-2 px-3 font-medium">类型</th>
                <th className="py-2 px-3 font-medium">主模型</th>
                <th className="py-2 px-3 font-medium">备选链路</th>
                <th className="py-2 px-3 font-medium">时段切换</th>
                <th className="py-2 px-3 font-medium text-center">启用</th>
                <th className="py-2 px-4 font-medium text-right">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#dedfd7]">
              {routeGroups.length === 0 ? (
                <tr>
                  <td colSpan={7} className="py-6 text-center text-[#62666c] text-[12.5px]">
                    {loading ? "加载中..." : "暂无路由组"}
                  </td>
                </tr>
              ) : (
                routeGroups.map((g) => (
                  <tr key={g.group_name} className="hover:bg-[#ecfafa] transition-colors">
                    <td className="py-2.5 px-4 num-mono font-semibold text-[#202124] whitespace-nowrap">
                      {g.group_name}
                    </td>

                    <td className="py-2.5 px-3 whitespace-nowrap">
                      <span className="pill pill-teal num-mono !text-[11px] !px-2 !py-0">
                        {TYPE_LABEL[g.endpoint_type] ?? g.endpoint_type}
                      </span>
                    </td>

                    <td className="py-2.5 px-3 num-mono text-[12.5px] text-[#202124] whitespace-nowrap">
                      {g.primary_model}
                    </td>

                    <td className="py-2.5 px-3 text-[12px]">
                      {g.fallback_models && g.fallback_models.length > 0 ? (
                        <div className="inline-flex items-center gap-1 flex-wrap num-mono text-[#006265]">
                          {g.fallback_models.map((fb, idx) => (
                            <span key={fb} className="inline-flex items-center gap-1">
                              {idx > 0 && <ArrowRight className="w-3 h-3 text-[#62666c]" />}
                              <span>{fb}</span>
                            </span>
                          ))}
                        </div>
                      ) : (
                        <span className="text-[#9aa0a6]">—</span>
                      )}
                    </td>

                    <td className="py-2.5 px-3 text-[12px] whitespace-nowrap">
                      {g.schedule_window && g.schedule_primary_model ? (
                        <span className="num-mono text-[#794406]">
                          {g.schedule_window} → {g.schedule_primary_model}
                        </span>
                      ) : (
                        <span className="text-[#9aa0a6]">—</span>
                      )}
                    </td>

                    <td className="py-2.5 px-3 text-center">
                      <button
                        type="button"
                        role="switch"
                        aria-checked={g.is_enabled}
                        data-checked={String(g.is_enabled)}
                        disabled={togglingGroupName === g.group_name}
                        onClick={() => handleToggleGroupEnabled(g)}
                        className="gw-switch"
                      >
                        <span className="gw-switch-thumb" />
                      </button>
                    </td>

                    <td className="py-2.5 px-4 text-right whitespace-nowrap">
                      {confirmDeleteGroup === g.group_name ? (
                        <div className="inline-flex items-center gap-1.5">
                          <button
                            type="button"
                            disabled={deletingGroupName === g.group_name}
                            onClick={() => handleDeleteGroup(g.group_name)}
                            className="btn-danger-soft !py-1 !px-2 !text-[12px]"
                          >
                            确认
                          </button>
                          <button
                            type="button"
                            onClick={() => setConfirmDeleteGroup(null)}
                            className="btn-secondary-soft !py-1 !px-2 !text-[12px]"
                          >
                            取消
                          </button>
                        </div>
                      ) : (
                        <div className="inline-flex items-center gap-1.5">
                          <button
                            type="button"
                            onClick={() => openEditGroupModal(g)}
                            className="btn-secondary-soft !py-1 !px-2.5 !text-[12px]"
                          >
                            编辑
                          </button>
                          <button
                            type="button"
                            onClick={() => setConfirmDeleteGroup(g.group_name)}
                            className="btn-danger-soft !py-1 !px-2.5 !text-[12px]"
                          >
                            删除
                          </button>
                        </div>
                      )}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>

      {/* Bottom Card: Physical Models */}
      <section className="gw-card overflow-hidden">
        <div className="px-4 py-3 border-b border-[#dedfd7] flex items-center justify-between gap-3">
          <div className="flex items-baseline gap-2.5">
            <h2 className="text-[14px] font-semibold text-[#202124]">物理模型与定价</h2>
            <span className="text-[12px] text-[#62666c]">积分 / 每百万 Tokens</span>
          </div>
          <button
            type="button"
            onClick={openCreateModelModal}
            className="btn-primary-soft !py-1.5 !px-3"
          >
            <Plus className="w-3.5 h-3.5" />
            <span>新增模型</span>
          </button>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse text-[13px]">
            <thead>
              <tr className="bg-[#f1f1ec] text-[#62666c] text-[12px] border-b border-[#dedfd7]">
                <th className="py-2 px-4 font-medium">模型</th>
                <th className="py-2 px-3 font-medium">类型</th>
                <th className="py-2 px-3 font-medium text-right">输入</th>
                <th className="py-2 px-3 font-medium text-right">输出</th>
                <th className="py-2 px-3 font-medium text-right">缓存 (读 / 写)</th>
                <th className="py-2 px-3 font-medium">限流 / 套餐</th>
                <th className="py-2 px-3 font-medium text-center">启用</th>
                <th className="py-2 px-4 font-medium text-right">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#dedfd7]">
              {models.length === 0 ? (
                <tr>
                  <td colSpan={8} className="py-6 text-center text-[#62666c] text-[12.5px]">
                    {loading ? "加载中..." : "暂无模型"}
                  </td>
                </tr>
              ) : (
                models.map((m) => {
                  const callPts =
                    typeof m.call_points === "number"
                      ? m.call_points
                      : (m.call_price_micro ?? 0) / 1000;
                  const tiers = m.allowed_tiers ?? [];
                  const tierText =
                    tiers.length >= 2 ? "全部" : tiers[0] === "pro" ? "仅 pro" : "basic";

                  return (
                    <tr key={m.model_name} className="hover:bg-[#ecfafa] transition-colors">
                      <td
                        className="py-2.5 px-4 num-mono font-medium text-[#202124] whitespace-nowrap"
                        title={`${m.upstream_url} (${m.api_key_env})`}
                      >
                        {m.model_name}
                      </td>

                      <td className="py-2.5 px-3 whitespace-nowrap">
                        <span className="pill pill-teal num-mono !text-[11px] !px-2 !py-0">
                          {TYPE_LABEL[m.endpoint_type] ?? m.endpoint_type}
                        </span>
                      </td>

                      {m.billing_mode === "per_token" ? (
                        <>
                          <td className="py-2.5 px-3 text-right num-mono text-[12.5px] text-[#202124] whitespace-nowrap">
                            {m.input_points_per_1m.toLocaleString("zh-CN")}
                          </td>
                          <td className="py-2.5 px-3 text-right num-mono text-[12.5px] text-[#202124] whitespace-nowrap">
                            {m.output_points_per_1m.toLocaleString("zh-CN")}
                          </td>
                          <td className="py-2.5 px-3 text-right num-mono text-[12.5px] text-[#006265] whitespace-nowrap">
                            {(m.cache_points_per_1m ?? 0).toLocaleString("zh-CN")} /{" "}
                            {(m.cache_write_points_per_1m ?? 0).toLocaleString("zh-CN")}
                          </td>
                        </>
                      ) : (
                        <td
                          colSpan={3}
                          className="py-2.5 px-3 text-right num-mono text-[12.5px] text-[#202124] whitespace-nowrap"
                        >
                          {formatPoints(callPts, 3)} 积分 / 次
                        </td>
                      )}

                      <td className="py-2.5 px-3 num-mono text-[12px] text-[#62666c] whitespace-nowrap">
                        {m.rpm_limit} RPM · {tierText}
                      </td>

                      <td className="py-2.5 px-3 text-center">
                        <button
                          type="button"
                          role="switch"
                          aria-checked={m.is_enabled}
                          data-checked={String(m.is_enabled)}
                          disabled={togglingModelName === m.model_name}
                          onClick={() => handleToggleModelEnabled(m)}
                          className="gw-switch"
                        >
                          <span className="gw-switch-thumb" />
                        </button>
                      </td>

                      <td className="py-2.5 px-4 text-right whitespace-nowrap">
                        {confirmDeleteModel === m.model_name ? (
                          <div className="inline-flex items-center gap-1.5">
                            <button
                              type="button"
                              disabled={deletingModelName === m.model_name}
                              onClick={() => handleDeleteModel(m.model_name)}
                              className="btn-danger-soft !py-1 !px-2 !text-[12px]"
                            >
                              确认
                            </button>
                            <button
                              type="button"
                              onClick={() => setConfirmDeleteModel(null)}
                              className="btn-secondary-soft !py-1 !px-2 !text-[12px]"
                            >
                              取消
                            </button>
                          </div>
                        ) : (
                          <div className="inline-flex items-center gap-1.5">
                            <button
                              type="button"
                              onClick={() => openEditModelModal(m)}
                              className="btn-secondary-soft !py-1 !px-2.5 !text-[12px]"
                            >
                              编辑
                            </button>
                            <button
                              type="button"
                              onClick={() => setConfirmDeleteModel(m.model_name)}
                              className="btn-danger-soft !py-1 !px-2.5 !text-[12px]"
                            >
                              删除
                            </button>
                          </div>
                        )}
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </section>

      {/* Route Group Modal */}
      {groupModalOpen && (
        <div
          className="fixed inset-0 z-50 bg-black/25 flex items-center justify-center p-4 overflow-y-auto"
          onClick={() => setGroupModalOpen(false)}
        >
          <div
            className="gw-card w-full max-w-lg p-5"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between pb-3 border-b border-[#dedfd7]">
              <h3 className="text-[15px] font-semibold text-[#202124]">
                {isEditingGroup ? `编辑路由组 · ${groupForm.group_name}` : "新增路由组"}
              </h3>
              <button
                type="button"
                onClick={() => setGroupModalOpen(false)}
                className="text-[#62666c] hover:text-[#202124] cursor-pointer"
              >
                <X className="w-4 h-4" />
              </button>
            </div>

            <form onSubmit={handleSubmitGroupForm} className="mt-4 space-y-3.5">
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">路由组名 *</label>
                  <input
                    type="text"
                    required
                    readOnly={isEditingGroup}
                    value={groupForm.group_name}
                    onChange={(e) =>
                      setGroupForm((p) => ({ ...p, group_name: e.target.value }))
                    }
                    placeholder="如 chat-default"
                    className="gw-input num-mono"
                  />
                </div>
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">接口类型 *</label>
                  <select
                    value={groupForm.endpoint_type}
                    onChange={(e) =>
                      handleGroupTypeChange(e.target.value as EndpointType)
                    }
                    className="gw-input"
                  >
                    {ENDPOINT_OPTIONS.map((opt) => (
                      <option key={opt.value} value={opt.value}>
                        {opt.label}
                      </option>
                    ))}
                  </select>
                </div>
                <div className="sm:col-span-2">
                  <label className="block text-[12px] text-[#62666c] mb-1">主模型 *</label>
                  <select
                    required
                    value={groupForm.primary_model}
                    onChange={(e) => handleGroupPrimaryChange(e.target.value)}
                    className="gw-input num-mono"
                  >
                    {sameTypeModels.length === 0 ? (
                      <option value="">当前类型暂无物理模型</option>
                    ) : (
                      sameTypeModels.map((m) => (
                        <option key={m.model_name} value={m.model_name}>
                          {m.model_name}
                        </option>
                      ))
                    )}
                  </select>
                </div>
              </div>

              <div className="pt-2 border-t border-[#dedfd7] space-y-2">
                <div className="flex items-center justify-between gap-2">
                  <label className="text-[12px] text-[#62666c]">有序备选模型</label>
                  <select
                    value=""
                    disabled={availableFallbackOptions.length === 0}
                    onChange={(e) => handleAddFallback(e.target.value)}
                    className="gw-input num-mono !w-52 !py-1 !text-[12px]"
                  >
                    <option value="">
                      {availableFallbackOptions.length > 0
                        ? "+ 添加备选模型..."
                        : "无可添加同类型模型"}
                    </option>
                    {availableFallbackOptions.map((m) => (
                      <option key={m.model_name} value={m.model_name}>
                        {m.model_name}
                      </option>
                    ))}
                  </select>
                </div>

                {groupForm.fallback_models.length === 0 ? (
                  <div className="rounded-lg border border-dashed border-[#dedfd7] bg-[#fafbf7] px-3 py-2 text-[12px] text-[#62666c]">
                    未配置备选模型（主模型失败时直接返回错误）
                  </div>
                ) : (
                  <div className="space-y-1.5">
                    {groupForm.fallback_models.map((fb, idx) => (
                      <div
                        key={fb}
                        className="flex items-center justify-between gap-2 rounded-lg border border-[#dedfd7] bg-[#fafbf7] px-3 py-1.5"
                      >
                        <div className="flex items-center gap-2 min-w-0">
                          <span className="pill pill-muted num-mono !px-1.5 !py-0 !text-[11px]">
                            #{idx + 1}
                          </span>
                          <span className="num-mono text-[12.5px] text-[#202124] truncate">
                            {fb}
                          </span>
                        </div>
                        <div className="flex items-center gap-1 shrink-0">
                          <button
                            type="button"
                            disabled={idx === 0}
                            onClick={() => handleMoveFallback(idx, -1)}
                            className="btn-secondary-soft !p-1"
                            title="上移"
                          >
                            <ArrowUp className="w-3.5 h-3.5" />
                          </button>
                          <button
                            type="button"
                            disabled={idx === groupForm.fallback_models.length - 1}
                            onClick={() => handleMoveFallback(idx, 1)}
                            className="btn-secondary-soft !p-1"
                            title="下移"
                          >
                            <ArrowDown className="w-3.5 h-3.5" />
                          </button>
                          <button
                            type="button"
                            onClick={() => handleRemoveFallback(fb)}
                            className="btn-danger-soft !p-1"
                            title="移除"
                          >
                            <X className="w-3.5 h-3.5" />
                          </button>
                        </div>
                      </div>
                    ))}
                  </div>
                )}
              </div>

              <div className="grid grid-cols-1 sm:grid-cols-2 gap-3 pt-2 border-t border-[#dedfd7]">
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">切换时段</label>
                  <input
                    type="text"
                    value={groupForm.schedule_window}
                    onChange={(e) =>
                      setGroupForm((p) => ({ ...p, schedule_window: e.target.value }))
                    }
                    placeholder="00:00-08:00（可选）"
                    className="gw-input num-mono"
                  />
                </div>
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">时段主模型</label>
                  <select
                    value={groupForm.schedule_primary_model}
                    onChange={(e) =>
                      setGroupForm((p) => ({
                        ...p,
                        schedule_primary_model: e.target.value,
                      }))
                    }
                    className="gw-input num-mono"
                  >
                    <option value="">无</option>
                    {sameTypeModels.map((m) => (
                      <option key={m.model_name} value={m.model_name}>
                        {m.model_name}
                      </option>
                    ))}
                  </select>
                </div>
              </div>

              <div className="flex items-center justify-between pt-2 border-t border-[#dedfd7]">
                <label className="inline-flex items-center gap-2 cursor-pointer">
                  <span className="text-[12.5px] text-[#202124]">启用</span>
                  <button
                    type="button"
                    role="switch"
                    aria-checked={groupForm.is_enabled}
                    data-checked={String(groupForm.is_enabled)}
                    onClick={() =>
                      setGroupForm((p) => ({ ...p, is_enabled: !p.is_enabled }))
                    }
                    className="gw-switch"
                  >
                    <span className="gw-switch-thumb" />
                  </button>
                </label>

                <div className="flex items-center gap-2">
                  <button
                    type="button"
                    onClick={() => setGroupModalOpen(false)}
                    className="btn-secondary-soft"
                  >
                    取消
                  </button>
                  <button
                    type="submit"
                    disabled={savingGroup}
                    className="btn-primary-soft"
                  >
                    <Check className="w-4 h-4" />
                    <span>{savingGroup ? "保存中..." : "保存"}</span>
                  </button>
                </div>
              </div>
            </form>
          </div>
        </div>
      )}

      {/* Physical Model Modal */}
      {modelModalOpen && (
        <div
          className="fixed inset-0 z-50 bg-black/25 flex items-center justify-center p-4 overflow-y-auto"
          onClick={() => setModelModalOpen(false)}
        >
          <div
            className="gw-card w-full max-w-xl p-5"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between pb-3 border-b border-[#dedfd7]">
              <h3 className="text-[15px] font-semibold text-[#202124]">
                {isEditingModel ? `编辑模型 · ${modelForm.model_name}` : "新增物理模型"}
              </h3>
              <button
                type="button"
                onClick={() => setModelModalOpen(false)}
                className="text-[#62666c] hover:text-[#202124] cursor-pointer"
              >
                <X className="w-4 h-4" />
              </button>
            </div>

            <form onSubmit={handleSubmitModelForm} className="mt-4 space-y-3.5">
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">模型名称 *</label>
                  <input
                    type="text"
                    required
                    readOnly={isEditingModel}
                    value={modelForm.model_name}
                    onChange={(e) =>
                      setModelForm((p) => ({
                        ...p,
                        model_name: e.target.value,
                        upstream_model:
                          !isEditingModel &&
                          (!p.upstream_model || p.upstream_model === p.model_name)
                            ? e.target.value
                            : p.upstream_model,
                      }))
                    }
                    placeholder="如 Qwen3.8-27B"
                    className="gw-input num-mono"
                  />
                </div>
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">上游模型名</label>
                  <input
                    type="text"
                    value={modelForm.upstream_model}
                    onChange={(e) =>
                      setModelForm((p) => ({ ...p, upstream_model: e.target.value }))
                    }
                    placeholder="默认同模型名称"
                    className="gw-input num-mono"
                  />
                </div>
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">接口类型</label>
                  <select
                    value={modelForm.endpoint_type}
                    onChange={(e) =>
                      setModelForm((p) => ({
                        ...p,
                        endpoint_type: e.target.value as EndpointType,
                      }))
                    }
                    className="gw-input"
                  >
                    {ENDPOINT_OPTIONS.map((opt) => (
                      <option key={opt.value} value={opt.value}>
                        {opt.label}
                      </option>
                    ))}
                  </select>
                </div>
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">密钥变量 *</label>
                  {envKeys.length > 0 && !manualEnvMode ? (
                    <select
                      value={modelForm.api_key_env}
                      onChange={(e) => {
                        if (e.target.value === "__manual__") setManualEnvMode(true);
                        else setModelForm((p) => ({ ...p, api_key_env: e.target.value }));
                      }}
                      className="gw-input num-mono"
                    >
                      {envKeys.map((k) => (
                        <option key={k} value={k}>
                          {k}
                        </option>
                      ))}
                      <option value="__manual__">手动输入...</option>
                    </select>
                  ) : (
                    <div className="flex items-center gap-1.5">
                      <input
                        type="text"
                        required
                        value={modelForm.api_key_env}
                        onChange={(e) =>
                          setModelForm((p) => ({ ...p, api_key_env: e.target.value }))
                        }
                        placeholder="SILICONFLOW_API_KEY"
                        className="gw-input num-mono"
                      />
                      {envKeys.length > 0 && (
                        <button
                          type="button"
                          onClick={() => setManualEnvMode(false)}
                          className="btn-secondary-soft shrink-0 !py-1.5 !px-2.5"
                        >
                          选择
                        </button>
                      )}
                    </div>
                  )}
                </div>
                <div className="sm:col-span-2">
                  <label className="block text-[12px] text-[#62666c] mb-1">上游 URL *</label>
                  <input
                    type="text"
                    required
                    value={modelForm.upstream_url}
                    onChange={(e) =>
                      setModelForm((p) => ({ ...p, upstream_url: e.target.value }))
                    }
                    placeholder="https://api.siliconflow.cn/v1"
                    className="gw-input num-mono"
                  />
                </div>
              </div>

              <div className="grid grid-cols-3 gap-3 pt-2 border-t border-[#dedfd7]">
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">限流 (RPM)</label>
                  <input
                    type="number"
                    min={1}
                    value={modelForm.rpm_limit}
                    onChange={(e) =>
                      setModelForm((p) => ({
                        ...p,
                        rpm_limit: Math.max(1, parseInt(e.target.value || "120", 10)),
                      }))
                    }
                    className="gw-input num-mono"
                  />
                </div>
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">超时 (秒)</label>
                  <input
                    type="number"
                    min={1}
                    step="0.5"
                    value={modelForm.timeout_sec}
                    onChange={(e) =>
                      setModelForm((p) => ({
                        ...p,
                        timeout_sec: Number(e.target.value) || 30,
                      }))
                    }
                    className="gw-input num-mono"
                  />
                </div>
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">重试次数</label>
                  <input
                    type="number"
                    min={0}
                    max={5}
                    value={modelForm.max_retries}
                    onChange={(e) =>
                      setModelForm((p) => ({
                        ...p,
                        max_retries: Math.max(0, parseInt(e.target.value || "0", 10)),
                      }))
                    }
                    className="gw-input num-mono"
                  />
                </div>
              </div>

              <div className="pt-2 border-t border-[#dedfd7] space-y-3">
                <div className="flex items-center justify-between">
                  <div className="inline-flex rounded-full bg-[#f1f1ec] p-0.5 border border-[#dedfd7]">
                    {(
                      [
                        { id: "per_token", label: "按 Token" },
                        { id: "per_call", label: "按次" },
                      ] as { id: BillingMode; label: string }[]
                    ).map((mode) => (
                      <button
                        key={mode.id}
                        type="button"
                        onClick={() =>
                          setModelForm((p) => ({ ...p, billing_mode: mode.id }))
                        }
                        className={
                          modelForm.billing_mode === mode.id
                            ? "rounded-full px-3 py-0.5 text-[12px] font-semibold bg-[#d1f2f3] border border-[#00979b] text-[#006265] cursor-pointer"
                            : "rounded-full px-3 py-0.5 text-[12px] text-[#62666c] cursor-pointer"
                        }
                      >
                        {mode.label}
                      </button>
                    ))}
                  </div>

                  <div className="flex items-center gap-1.5">
                    <span className="text-[12px] text-[#62666c] mr-1">套餐:</span>
                    {(["basic", "pro"] as UserTier[]).map((tier) => {
                      const active = modelForm.allowed_tiers.includes(tier);
                      return (
                        <button
                          key={tier}
                          type="button"
                          onClick={() => toggleAllowedTier(tier)}
                          className={
                            active
                              ? "pill pill-teal num-mono cursor-pointer"
                              : "pill pill-muted num-mono opacity-60 cursor-pointer"
                          }
                        >
                          {active && <Check className="w-3 h-3" />}
                          <span>{tier}</span>
                        </button>
                      );
                    })}
                  </div>
                </div>

                {modelForm.billing_mode === "per_token" ? (
                  <div className="grid grid-cols-2 sm:grid-cols-3 gap-3">
                    <div>
                      <label className="block text-[12px] text-[#62666c] mb-1">
                        输入 (积分/1M)
                      </label>
                      <input
                        type="number"
                        min={0}
                        value={modelForm.input_points_per_1m}
                        onChange={(e) =>
                          setModelForm((p) => ({
                            ...p,
                            input_points_per_1m: Math.max(
                              0,
                              parseInt(e.target.value || "0", 10)
                            ),
                          }))
                        }
                        className="gw-input num-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-[12px] text-[#62666c] mb-1">
                        输出 (积分/1M)
                      </label>
                      <input
                        type="number"
                        min={0}
                        value={modelForm.output_points_per_1m}
                        onChange={(e) =>
                          setModelForm((p) => ({
                            ...p,
                            output_points_per_1m: Math.max(
                              0,
                              parseInt(e.target.value || "0", 10)
                            ),
                          }))
                        }
                        className="gw-input num-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-[12px] text-[#62666c] mb-1">
                        缓存命中 (积分/1M)
                      </label>
                      <input
                        type="number"
                        min={0}
                        value={modelForm.cache_points_per_1m}
                        onChange={(e) =>
                          setModelForm((p) => ({
                            ...p,
                            cache_points_per_1m: Math.max(
                              0,
                              parseInt(e.target.value || "0", 10)
                            ),
                          }))
                        }
                        className="gw-input num-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-[12px] text-[#62666c] mb-1">
                        缓存写入 (积分/1M)
                      </label>
                      <input
                        type="number"
                        min={0}
                        title="0 表示按普通输入单价计费"
                        value={modelForm.cache_write_points_per_1m}
                        onChange={(e) =>
                          setModelForm((p) => ({
                            ...p,
                            cache_write_points_per_1m: Math.max(
                              0,
                              parseInt(e.target.value || "0", 10)
                            ),
                          }))
                        }
                        className="gw-input num-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-[12px] text-[#62666c] mb-1">
                        预扣上限 Tokens
                      </label>
                      <input
                        type="number"
                        min={1}
                        value={modelForm.default_max_tokens}
                        onChange={(e) =>
                          setModelForm((p) => ({
                            ...p,
                            default_max_tokens: Math.max(
                              1,
                              parseInt(e.target.value || "2048", 10)
                            ),
                          }))
                        }
                        className="gw-input num-mono"
                      />
                    </div>
                  </div>
                ) : (
                  <div>
                    <label className="block text-[12px] text-[#62666c] mb-1">
                      单次价格 (积分/次)
                    </label>
                    <input
                      type="number"
                      min={0}
                      step="0.001"
                      value={modelForm.call_points}
                      onChange={(e) =>
                        setModelForm((p) => ({
                          ...p,
                          call_points: Math.max(0, Number(e.target.value) || 0),
                        }))
                      }
                      className="gw-input num-mono"
                    />
                  </div>
                )}
              </div>

              <div className="flex items-center justify-between pt-2 border-t border-[#dedfd7]">
                <label className="inline-flex items-center gap-2 cursor-pointer">
                  <span className="text-[12.5px] text-[#202124]">启用</span>
                  <button
                    type="button"
                    role="switch"
                    aria-checked={modelForm.is_enabled}
                    data-checked={String(modelForm.is_enabled)}
                    onClick={() =>
                      setModelForm((p) => ({ ...p, is_enabled: !p.is_enabled }))
                    }
                    className="gw-switch"
                  >
                    <span className="gw-switch-thumb" />
                  </button>
                </label>

                <div className="flex items-center gap-2">
                  <button
                    type="button"
                    onClick={() => setModelModalOpen(false)}
                    className="btn-secondary-soft"
                  >
                    取消
                  </button>
                  <button
                    type="submit"
                    disabled={savingModel}
                    className="btn-primary-soft"
                  >
                    <Check className="w-4 h-4" />
                    <span>{savingModel ? "保存中..." : "保存"}</span>
                  </button>
                </div>
              </div>
            </form>
          </div>
        </div>
      )}
    </div>
  );
}
