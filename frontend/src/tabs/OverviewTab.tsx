import { useCallback, useEffect, useRef, useState } from "react";
import { ArrowRight, RefreshCw, Search } from "lucide-react";
import {
  type AnomalyAlert,
  type OverviewStats,
  type UsageLog,
  type UserAccount,
  fetchAlerts,
  fetchLogs,
  fetchOverview,
  fetchUsers,
  formatDateTime,
  formatPoints,
  patchUser,
  resolveAlert,
} from "../api";

interface OverviewTabProps {
  refreshKey: number;
}

const DEFAULT_STATS: OverviewStats = {
  today_requests: 0,
  today_fallback_count: 0,
  today_failed_count: 0,
  today_total_tokens: 0,
  today_cost_points: "0",
  active_models_count: 0,
  unresolved_alerts_count: 0,
};

function getLogStatusMeta(log: UsageLog): { text: string; cls: string } {
  if (log.status === "settled" && log.error_msg) {
    return { text: "部分输出", cls: "pill pill-warning" };
  }
  if (log.status === "settled") {
    return { text: "成功", cls: "pill pill-success" };
  }
  return { text: "失败", cls: "pill pill-error" };
}

export default function OverviewTab({ refreshKey }: OverviewTabProps) {
  const [stats, setStats] = useState<OverviewStats>(DEFAULT_STATS);
  const [alerts, setAlerts] = useState<AnomalyAlert[]>([]);
  const [onlyUnresolved, setOnlyUnresolved] = useState(false);
  const [logs, setLogs] = useState<UsageLog[]>([]);
  const [userFilter, setUserFilter] = useState("");
  const [modelFilter, setModelFilter] = useState("");
  const [usersMap, setUsersMap] = useState<Record<string, UserAccount>>({});

  const [loading, setLoading] = useState(true);
  const [logsLoading, setLogsLoading] = useState(false);
  const [resolvingId, setResolvingId] = useState<number | null>(null);
  const [disablingUser, setDisablingUser] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const initialAlertsMountedRef = useRef(false);

  const loadUsersIndex = useCallback(async () => {
    try {
      const res = await fetchUsers();
      const map: Record<string, UserAccount> = {};
      for (const u of res.items ?? []) map[u.user_id] = u;
      setUsersMap(map);
      return map;
    } catch {
      return {};
    }
  }, []);

  const loadOverviewAndAlerts = useCallback(async (unresolvedOnly: boolean) => {
    const [ovRes, alertRes] = await Promise.all([
      fetchOverview(),
      fetchAlerts(unresolvedOnly, 50),
    ]);
    setStats(ovRes.stats ?? DEFAULT_STATS);
    setAlerts(alertRes.items ?? []);
  }, []);

  const loadLogs = useCallback(async (uid: string, mdl: string) => {
    setLogsLoading(true);
    try {
      const logRes = await fetchLogs({ user_id: uid, model: mdl, limit: 50 });
      setLogs(logRes.items ?? []);
    } finally {
      setLogsLoading(false);
    }
  }, []);

  useEffect(() => {
    let cancelled = false;
    (async () => {
      setLoading(true);
      setError(null);
      try {
        const [ovRes, alertRes, logRes] = await Promise.all([
          fetchOverview(),
          fetchAlerts(onlyUnresolved, 50),
          fetchLogs({ user_id: userFilter, model: modelFilter, limit: 50 }),
        ]);
        if (cancelled) return;
        setStats(ovRes.stats ?? DEFAULT_STATS);
        setAlerts(alertRes.items ?? []);
        setLogs(logRes.items ?? []);
        void loadUsersIndex();
      } catch (err) {
        if (!cancelled) setError(err instanceof Error ? err.message : "加载失败");
      } finally {
        if (!cancelled) setLoading(false);
      }
    })();
    return () => {
      cancelled = true;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [refreshKey]);

  useEffect(() => {
    if (!initialAlertsMountedRef.current) {
      initialAlertsMountedRef.current = true;
      return;
    }
    let cancelled = false;
    (async () => {
      try {
        const alertRes = await fetchAlerts(onlyUnresolved, 50);
        if (!cancelled) setAlerts(alertRes.items ?? []);
      } catch (err) {
        if (!cancelled) setError(err instanceof Error ? err.message : "预警刷新失败");
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [onlyUnresolved]);

  const handleResolveAlert = async (alertId: number) => {
    setResolvingId(alertId);
    setError(null);
    try {
      await resolveAlert(alertId);
      await loadOverviewAndAlerts(onlyUnresolved);
    } catch (err) {
      setError(err instanceof Error ? err.message : "操作失败");
    } finally {
      setResolvingId(null);
    }
  };

  const handleDisableUser = async (alert: AnomalyAlert) => {
    setDisablingUser(alert.user_id);
    setError(null);
    try {
      await patchUser(alert.user_id, { is_enabled: false });
      await loadUsersIndex();
    } catch (err) {
      setError(err instanceof Error ? err.message : "禁用失败");
    } finally {
      setDisablingUser(null);
    }
  };

  const handleSearchLogs = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    try {
      await loadLogs(userFilter, modelFilter);
    } catch (err) {
      setError(err instanceof Error ? err.message : "查询失败");
    }
  };

  const hasUnresolved = stats.unresolved_alerts_count > 0;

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

      <section className="grid grid-cols-2 lg:grid-cols-4 gap-3.5">
        <div className="gw-card px-4 py-3.5">
          <div className="text-[12px] text-[#62666c]">今日请求</div>
          <div className="flex items-baseline justify-between mt-1.5">
            <span className="num-mono text-[24px] font-semibold text-[#202124] leading-none">
              {loading ? "-" : stats.today_requests.toLocaleString("zh-CN")}
            </span>
            {(stats.today_fallback_count > 0 || stats.today_failed_count > 0) && (
              <span className="text-[11.5px] text-[#62666c] num-mono">
                备 {stats.today_fallback_count} / 败 {stats.today_failed_count}
              </span>
            )}
          </div>
        </div>

        <div className="gw-card px-4 py-3.5">
          <div className="text-[12px] text-[#62666c]">今日 Tokens</div>
          <div className="num-mono text-[24px] font-semibold text-[#202124] mt-1.5 leading-none">
            {loading ? "-" : stats.today_total_tokens.toLocaleString("zh-CN")}
          </div>
        </div>

        <div className="gw-card px-4 py-3.5">
          <div className="text-[12px] text-[#62666c]">今日消耗积分</div>
          <div className="num-mono text-[24px] font-semibold text-[#202124] mt-1.5 leading-none">
            {loading ? "-" : formatPoints(stats.today_cost_points, 8)}
          </div>
        </div>

        <div className={hasUnresolved ? "gw-card-amber px-4 py-3.5" : "gw-card px-4 py-3.5"}>
          <div className={`text-[12px] ${hasUnresolved ? "text-[#794406] font-medium" : "text-[#62666c]"}`}>
            待排查预警
          </div>
          <div
            className={`num-mono text-[24px] font-semibold mt-1.5 leading-none ${
              hasUnresolved ? "text-[#794406]" : "text-[#202124]"
            }`}
          >
            {loading ? "-" : stats.unresolved_alerts_count}
          </div>
        </div>
      </section>

      <section className="gw-card overflow-hidden">
        <div className="px-4 py-3 border-b border-[#dedfd7] flex items-center justify-between gap-3">
          <h2 className="text-[14px] font-semibold text-[#202124]">异常预警</h2>
          <label className="inline-flex items-center gap-1.5 text-[12px] text-[#62666c] cursor-pointer select-none">
            <input
              type="checkbox"
              checked={onlyUnresolved}
              onChange={(e) => setOnlyUnresolved(e.target.checked)}
              className="accent-[#00979b] rounded cursor-pointer"
            />
            <span>仅待排查</span>
          </label>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse text-[13px]">
            <thead>
              <tr className="bg-[#f1f1ec] text-[#62666c] text-[12px] border-b border-[#dedfd7]">
                <th className="py-2 px-4 font-medium">时间</th>
                <th className="py-2 px-4 font-medium">用户</th>
                <th className="py-2 px-4 font-medium">5分钟消耗 / 阈值</th>
                <th className="py-2 px-4 font-medium">模型</th>
                <th className="py-2 px-4 font-medium">状态</th>
                <th className="py-2 px-4 font-medium text-right">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#dedfd7]">
              {alerts.length === 0 ? (
                <tr>
                  <td colSpan={6} className="py-6 text-center text-[#62666c] text-[12.5px]">
                    {loading ? "加载中..." : "无预警记录"}
                  </td>
                </tr>
              ) : (
                alerts.map((alert) => {
                  const disabled =
                    usersMap[alert.user_id] && !usersMap[alert.user_id].is_enabled;
                  return (
                    <tr key={alert.id} className="hover:bg-[#ecfafa] transition-colors">
                      <td className="py-2.5 px-4 num-mono text-[12px] text-[#62666c] whitespace-nowrap">
                        {formatDateTime(alert.created_at)}
                      </td>
                      <td className="py-2.5 px-4 num-mono font-medium text-[#202124]">
                        {alert.user_id}
                      </td>
                      <td className="py-2.5 px-4 num-mono text-[12.5px]">
                        <span className="font-semibold text-[#794406]">
                          {alert.window_tokens.toLocaleString("zh-CN")}
                        </span>
                        <span className="text-[#62666c]">
                          {" "}/ {alert.threshold_tokens.toLocaleString("zh-CN")}
                        </span>
                      </td>
                      <td className="py-2.5 px-4 num-mono text-[12.5px] text-[#202124]">
                        {alert.latest_model}
                      </td>
                      <td className="py-2.5 px-4">
                        {alert.is_resolved ? (
                          <span className="pill pill-success">已排查</span>
                        ) : (
                          <span className="pill pill-warning">待排查</span>
                        )}
                      </td>
                      <td className="py-2.5 px-4 text-right whitespace-nowrap">
                        <div className="inline-flex items-center gap-1.5">
                          {!alert.is_resolved && (
                            <button
                              type="button"
                              disabled={resolvingId === alert.id}
                              onClick={() => handleResolveAlert(alert.id)}
                              className="btn-secondary-soft !py-1 !px-2.5 !text-[12px]"
                            >
                              已排查
                            </button>
                          )}
                          <button
                            type="button"
                            disabled={Boolean(disabled) || disablingUser === alert.user_id}
                            onClick={() => handleDisableUser(alert)}
                            className="btn-danger-soft !py-1 !px-2.5 !text-[12px]"
                          >
                            {disabled ? "已禁用" : "禁用"}
                          </button>
                        </div>
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </section>

      <section className="gw-card overflow-hidden">
        <div className="px-4 py-3 border-b border-[#dedfd7] flex flex-wrap items-center justify-between gap-3">
          <h2 className="text-[14px] font-semibold text-[#202124]">调用流水</h2>
          <form onSubmit={handleSearchLogs} className="flex items-center gap-2">
            <input
              type="text"
              value={userFilter}
              onChange={(e) => setUserFilter(e.target.value)}
              placeholder="用户 ID"
              className="gw-input num-mono !w-32 !py-1 !text-[12px]"
            />
            <input
              type="text"
              value={modelFilter}
              onChange={(e) => setModelFilter(e.target.value)}
              placeholder="模型名"
              className="gw-input num-mono !w-40 !py-1 !text-[12px]"
            />
            <button
              type="submit"
              disabled={logsLoading}
              className="btn-primary-soft !py-1 !px-3 !text-[12px]"
            >
              {logsLoading ? (
                <RefreshCw className="w-3.5 h-3.5 animate-spin" />
              ) : (
                <Search className="w-3.5 h-3.5" />
              )}
              <span>查询</span>
            </button>
          </form>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse text-[13px]">
            <thead>
              <tr className="bg-[#f1f1ec] text-[#62666c] text-[12px] border-b border-[#dedfd7]">
                <th className="py-2 px-4 font-medium">时间</th>
                <th className="py-2 px-4 font-medium">用户</th>
                <th className="py-2 px-4 font-medium">模型</th>
                <th className="py-2 px-4 font-medium">输入 / 输出 / 缓存(读·写)</th>
                <th className="py-2 px-4 font-medium text-right">积分</th>
                <th className="py-2 px-4 font-medium text-right">耗时</th>
                <th className="py-2 px-4 font-medium">状态</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#dedfd7]">
              {logs.length === 0 ? (
                <tr>
                  <td colSpan={7} className="py-6 text-center text-[#62666c] text-[12.5px]">
                    {loading || logsLoading ? "加载中..." : "暂无流水"}
                  </td>
                </tr>
              ) : (
                logs.map((log) => {
                  const routed = Boolean(
                    log.actual_model && log.actual_model !== log.requested_model
                  );
                  const st = getLogStatusMeta(log);
                  return (
                    <tr key={log.request_id} className="hover:bg-[#ecfafa] transition-colors">
                      <td className="py-2.5 px-4 num-mono text-[12px] text-[#62666c] whitespace-nowrap">
                        {formatDateTime(log.created_at)}
                      </td>
                      <td className="py-2.5 px-4">
                        <div className="inline-flex items-center gap-1.5 flex-wrap">
                          <span className="num-mono text-[12.5px] text-[#202124]">
                            {log.user_id}
                          </span>
                          {log.key_name && (
                            <span className="pill pill-muted !px-1.5 !py-0 !text-[11px]">
                              {log.key_name}
                            </span>
                          )}
                        </div>
                      </td>
                      <td className="py-2.5 px-4">
                        <div className="inline-flex items-center gap-1.5 flex-wrap">
                          <span className="num-mono text-[12.5px] text-[#202124]">
                            {log.requested_model}
                          </span>
                          {routed && (
                            <>
                              <ArrowRight
                                className={`w-3 h-3 ${
                                  log.used_fallback ? "text-[#794406]" : "text-[#62666c]"
                                }`}
                              />
                              <span className="num-mono text-[12.5px] text-[#006265]">
                                {log.actual_model}
                              </span>
                            </>
                          )}
                          {log.used_fallback && (
                            <span className="pill pill-warning !px-1.5 !py-0 !text-[11px]">
                              备
                            </span>
                          )}
                        </div>
                      </td>
                      <td className="py-2.5 px-4 whitespace-nowrap">
                        <span className="num-mono text-[12.5px] text-[#202124]">
                          {log.prompt_tokens.toLocaleString("zh-CN")} /{" "}
                          {log.completion_tokens.toLocaleString("zh-CN")} /{" "}
                          <span
                            className={
                              (log.cached_tokens ?? 0) > 0
                                ? "text-[#006265] font-semibold"
                                : "text-[#62666c]"
                            }
                          >
                            {(log.cached_tokens ?? 0).toLocaleString("zh-CN")}
                          </span>
                          {(log.cache_write_tokens ?? 0) > 0 && (
                            <span className="text-[#794406] font-semibold">
                              {" "}· 写 {log.cache_write_tokens.toLocaleString("zh-CN")}
                            </span>
                          )}
                        </span>
                        {log.usage_source === "tiktoken_fallback" && (
                          <span className="pill pill-muted !px-1.5 !py-0 !text-[11px] ml-1.5">
                            兜底
                          </span>
                        )}
                      </td>
                      <td className="py-2.5 px-4 text-right num-mono font-medium text-[#202124]">
                        {formatPoints(log.cost_points, 8)}
                      </td>
                      <td className="py-2.5 px-4 text-right num-mono text-[12px] text-[#62666c] whitespace-nowrap">
                        {Math.round(log.latency_ms)} ms
                      </td>
                      <td className="py-2.5 px-4">
                        <span className={st.cls} title={log.error_msg ?? undefined}>
                          {st.text}
                        </span>
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}
