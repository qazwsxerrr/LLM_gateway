import { useCallback, useEffect, useRef, useState } from "react";
import { RefreshCw, X } from "lucide-react";
import {
  type ChannelBar,
  type ChannelItem,
  type ChannelRange,
  type ChannelsResponse,
  type EndpointType,
  fetchChannels,
  formatDateTime,
  formatLatency,
} from "../api";

interface ChannelsTabProps {
  refreshKey: number;
}

const RANGE_OPTIONS: ChannelRange[] = ["90m", "24h", "7d", "30d"];
const AUTO_REFRESH_SEC = 30;
const BAR_SLOTS = 18;
const SLOW_THRESHOLD_MS = 2500;

const TYPE_LABEL: Record<EndpointType, string> = {
  chat: "chat",
  embeddings: "embeddings",
  rerank: "rerank",
  ext_json: "ext",
};

interface HealthStyle {
  dotColor: string;
  label: string;
  textColor: string;
  pillClass: string;
}

function getHealthStyle(sla: number | null): HealthStyle {
  if (sla === null || !Number.isFinite(sla)) {
    return {
      dotColor: "#c9cac2",
      label: "暂无调用",
      textColor: "text-[#62666c]",
      pillClass: "pill pill-muted",
    };
  }
  if (sla >= 99) {
    return {
      dotColor: "#1f9d63",
      label: "运行正常",
      textColor: "text-[#185d39]",
      pillClass: "pill pill-success",
    };
  }
  if (sla >= 85) {
    return {
      dotColor: "#d98a2b",
      label: "波动预警",
      textColor: "text-[#794406]",
      pillClass: "pill pill-warning",
    };
  }
  return {
    dotColor: "#c93b4b",
    label: "异常告警",
    textColor: "text-[#982633]",
    pillClass: "pill pill-error",
  };
}

function formatSla(sla: number | null, emptyText: string): string {
  if (sla === null || !Number.isFinite(sla)) return emptyText;
  if (sla === 100) return "100%";
  if (sla === 0) return "0%";
  return `${Number(sla.toFixed(2))}%`;
}

function getBarVisual(bar: ChannelBar): { color: string; label: string; pillClass: string } {
  if (!bar.is_success) {
    return { color: "#c93b4b", label: "失败", pillClass: "pill pill-error" };
  }
  const metricMs = bar.ttft_ms ?? bar.latency_ms;
  if (metricMs > SLOW_THRESHOLD_MS) {
    return { color: "#d98a2b", label: "较慢", pillClass: "pill pill-warning" };
  }
  return { color: "#1f9d63", label: "正常", pillClass: "pill pill-success" };
}

function UptimeBar({ bars }: { bars: ChannelBar[] }) {
  const [hoveredIdx, setHoveredIdx] = useState<number | null>(null);
  const recent = bars.slice(-BAR_SLOTS);
  const padCount = Math.max(0, BAR_SLOTS - recent.length);
  const slots: (ChannelBar | null)[] = [
    ...Array<null>(padCount).fill(null),
    ...recent,
  ];

  return (
    <div
      className="relative flex items-end gap-1 h-7 select-none"
      onMouseLeave={() => setHoveredIdx(null)}
    >
      {slots.map((bar, idx) => {
        if (!bar) {
          return (
            <div
              key={`empty-${idx}`}
              className="flex-1 h-3.5 rounded-[3px] bg-[#e6e7e0]"
            />
          );
        }

        const visual = getBarVisual(bar);
        const isHovered = hoveredIdx === idx;
        const alignClass =
          idx < 5
            ? "left-0"
            : idx > BAR_SLOTS - 6
              ? "right-0"
              : "left-1/2 -translate-x-1/2";

        return (
          <div
            key={bar.id}
            className="relative flex-1 h-full flex items-end"
            onMouseEnter={() => setHoveredIdx(idx)}
          >
            <div
              className="w-full h-full rounded-[3px] transition-opacity cursor-pointer"
              style={{
                backgroundColor: visual.color,
                opacity: isHovered ? 0.82 : 1,
              }}
            />
            {isHovered && (
              <div
                className={`pointer-events-none absolute bottom-full mb-2 z-30 w-56 rounded-lg bg-[#202124] text-white px-2.5 py-2 text-[11.5px] shadow-lg ${alignClass}`}
              >
                <div className="flex items-center justify-between gap-2 pb-1 border-b border-white/15">
                  <span className="inline-flex items-center gap-1.5 font-medium">
                    <span
                      className="w-2 h-2 rounded-full shrink-0"
                      style={{ backgroundColor: visual.color }}
                    />
                    <span>{visual.label}</span>
                    {bar.http_status !== null && (
                      <span className="num-mono text-white/75">HTTP {bar.http_status}</span>
                    )}
                  </span>
                  <span className="num-mono text-[11px] text-white/75">
                    {formatDateTime(bar.created_at)}
                  </span>
                </div>
                <div className="mt-1.5 grid grid-cols-2 gap-1.5 num-mono text-[11px]">
                  <div>
                    <span className="text-white/65">耗时 </span>
                    <span>{formatLatency(bar.latency_ms)}</span>
                  </div>
                  <div>
                    <span className="text-white/65">首字 </span>
                    <span>{formatLatency(bar.ttft_ms)}</span>
                  </div>
                </div>
                {bar.error_msg && (
                  <div className="mt-1.5 pt-1 border-t border-white/15 text-[#ffb4bc] break-words line-clamp-3">
                    {bar.error_msg}
                  </div>
                )}
              </div>
            )}
          </div>
        );
      })}
    </div>
  );
}

export default function ChannelsTab({ refreshKey }: ChannelsTabProps) {
  const [range, setRange] = useState<ChannelRange>("24h");
  const [data, setData] = useState<ChannelsResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [countdown, setCountdown] = useState(AUTO_REFRESH_SEC);
  const [detailItem, setDetailItem] = useState<ChannelItem | null>(null);

  const rangeRef = useRef<ChannelRange>(range);
  rangeRef.current = range;
  const countdownRef = useRef(AUTO_REFRESH_SEC);
  const reqSeqRef = useRef(0);

  const loadChannels = useCallback(async (targetRange: ChannelRange) => {
    const seq = ++reqSeqRef.current;
    setLoading(true);
    setError(null);
    try {
      const res = await fetchChannels(targetRange);
      if (seq !== reqSeqRef.current) return;
      setData(res);
      setDetailItem((prev) =>
        prev ? res.items.find((it) => it.model_name === prev.model_name) ?? prev : null
      );
    } catch (err) {
      if (seq !== reqSeqRef.current) return;
      setError(err instanceof Error ? err.message : "加载渠道状态失败");
    } finally {
      if (seq === reqSeqRef.current) {
        setLoading(false);
      }
    }
  }, []);

  useEffect(() => {
    countdownRef.current = AUTO_REFRESH_SEC;
    setCountdown(AUTO_REFRESH_SEC);
    void loadChannels(range);
  }, [range, refreshKey, loadChannels]);

  useEffect(() => {
    const timer = window.setInterval(() => {
      if (countdownRef.current <= 1) {
        countdownRef.current = AUTO_REFRESH_SEC;
        setCountdown(AUTO_REFRESH_SEC);
        void loadChannels(rangeRef.current);
      } else {
        countdownRef.current -= 1;
        setCountdown(countdownRef.current);
      }
    }, 1000);
    return () => window.clearInterval(timer);
  }, [loadChannels]);

  const handleManualRefresh = () => {
    countdownRef.current = AUTO_REFRESH_SEC;
    setCountdown(AUTO_REFRESH_SEC);
    void loadChannels(range);
  };

  const overallHealth = getHealthStyle(data?.overall_sla ?? null);
  const items = data?.items ?? [];

  return (
    <div className="space-y-4">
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

      <section className="gw-card px-4 py-3.5 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex flex-wrap items-center gap-2.5">
            <span
              className="w-2.5 h-2.5 rounded-full shrink-0"
              style={{ backgroundColor: overallHealth.dotColor }}
            />
            <h2 className="text-[15px] font-semibold text-[#202124]">渠道状态</h2>
            <span className="num-mono text-[12px] text-[#62666c]">
              更新于 {formatDateTime(data?.updated_at)}
            </span>
            <button
              type="button"
              onClick={handleManualRefresh}
              disabled={loading}
              className="btn-secondary-soft !py-1 !px-2.5 !text-[12px]"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${loading ? "animate-spin" : ""}`} />
              <span>刷新</span>
            </button>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <span className={`${overallHealth.pillClass} num-mono`}>
              总可用率 {formatSla(data?.overall_sla ?? null, "暂无调用")}
            </span>
            <span
              className={`${
                data?.overall_avg_ttft !== null && data?.overall_avg_ttft !== undefined
                  ? "pill pill-teal"
                  : "pill pill-muted"
              } num-mono`}
            >
              平均首字延迟 {formatLatency(data?.overall_avg_ttft)}
            </span>
          </div>
        </div>

        <div className="pt-2.5 border-t border-[#dedfd7] flex flex-wrap items-center justify-between gap-3">
          <div className="inline-flex items-center gap-1 bg-[#f1f1ec] p-0.5 rounded-full border border-[#dedfd7]">
            {RANGE_OPTIONS.map((opt) => {
              const active = range === opt;
              return (
                <button
                  key={opt}
                  type="button"
                  onClick={() => setRange(opt)}
                  className={
                    active
                      ? "rounded-full px-3 py-0.5 text-[12px] font-semibold num-mono bg-[#d1f2f3] border border-[#00979b] text-[#006265] cursor-pointer transition-colors"
                      : "rounded-full px-3 py-0.5 text-[12px] font-medium num-mono bg-transparent border border-transparent text-[#62666c] hover:bg-[#ecfafa] hover:text-[#006265] cursor-pointer transition-colors"
                  }
                >
                  {opt}
                </button>
              );
            })}
          </div>

          <span className="num-mono text-[12px] text-[#62666c]">
            {countdown}s 后自动刷新
          </span>
        </div>
      </section>

      {items.length === 0 ? (
        <section className="gw-card py-10 text-center text-[13px] text-[#62666c]">
          {loading ? "加载中..." : "暂无物理模型渠道"}
        </section>
      ) : (
        <section className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-4">
          {items.map((item) => {
            const health = getHealthStyle(item.sla_percent);
            return (
              <article
                key={item.model_name}
                className="gw-card p-4 flex flex-col justify-between gap-3.5"
              >
                <div className="flex items-start justify-between gap-2">
                  <div className="min-w-0">
                    <h3
                      className="num-mono text-[14px] font-semibold text-[#202124] truncate"
                      title={item.model_name}
                    >
                      {item.model_name}
                    </h3>
                    <div
                      className="num-mono text-[11.5px] text-[#62666c] truncate mt-0.5"
                      title={item.upstream_host}
                    >
                      {item.upstream_host || "-"}
                    </div>
                  </div>
                  <div className="flex items-center gap-1.5 shrink-0">
                    <span className="pill pill-teal num-mono !text-[11px] !px-2 !py-0">
                      {TYPE_LABEL[item.endpoint_type] ?? item.endpoint_type}
                    </span>
                    {!item.is_enabled && (
                      <span className="pill pill-muted !text-[11px] !px-2 !py-0">
                        已停用
                      </span>
                    )}
                  </div>
                </div>

                <div className="grid grid-cols-3 gap-2 rounded-lg bg-[#fafbf7] border border-[#dedfd7] px-2.5 py-2">
                  <div>
                    <div className="text-[11px] text-[#62666c]">可用率</div>
                    <div
                      className={`num-mono text-[13.5px] font-semibold mt-0.5 ${health.textColor}`}
                    >
                      {formatSla(item.sla_percent, "-")}
                    </div>
                  </div>
                  <div>
                    <div className="text-[11px] text-[#62666c]">首 TOKEN</div>
                    <div className="num-mono text-[13.5px] font-semibold text-[#202124] mt-0.5">
                      {formatLatency(item.avg_ttft_ms)}
                    </div>
                  </div>
                  <div>
                    <div className="text-[11px] text-[#62666c]">平均延迟</div>
                    <div className="num-mono text-[13.5px] font-semibold text-[#202124] mt-0.5">
                      {formatLatency(item.avg_latency_ms)}
                    </div>
                  </div>
                </div>

                <UptimeBar bars={item.recent_bars} />

                <div className="pt-2 border-t border-[#dedfd7] flex items-center justify-between gap-2 text-[12px]">
                  <span className="inline-flex items-center gap-1.5 text-[#62666c]">
                    <span
                      className="w-2 h-2 rounded-full shrink-0"
                      style={{ backgroundColor: health.dotColor }}
                    />
                    <span className={health.textColor}>{health.label}</span>
                  </span>
                  <button
                    type="button"
                    onClick={() => setDetailItem(item)}
                    className="text-[12px] font-medium text-[#006265] hover:underline cursor-pointer"
                  >
                    查看调用记录 →
                  </button>
                </div>
              </article>
            );
          })}
        </section>
      )}

      {detailItem && (
        <div
          className="fixed inset-0 z-50 bg-black/25 flex items-center justify-center p-4 overflow-y-auto"
          onClick={() => setDetailItem(null)}
        >
          <div
            className="gw-card w-full max-w-2xl p-5"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between gap-3 pb-3 border-b border-[#dedfd7]">
              <div className="flex items-center gap-2 min-w-0">
                <h3 className="num-mono text-[15px] font-semibold text-[#202124] truncate">
                  {detailItem.model_name}
                </h3>
                <span className="pill pill-teal num-mono !text-[11px] !px-2 !py-0">
                  {TYPE_LABEL[detailItem.endpoint_type] ?? detailItem.endpoint_type}
                </span>
                <span className="num-mono text-[12px] text-[#62666c] truncate">
                  {detailItem.upstream_host}
                </span>
              </div>
              <button
                type="button"
                onClick={() => setDetailItem(null)}
                className="text-[#62666c] hover:text-[#202124] cursor-pointer shrink-0"
              >
                <X className="w-4 h-4" />
              </button>
            </div>

            <div className="mt-3 grid grid-cols-2 sm:grid-cols-4 gap-2 rounded-lg bg-[#fafbf7] border border-[#dedfd7] px-3 py-2 text-[12px]">
              <div>
                <div className="text-[#62666c]">窗口调用</div>
                <div className="num-mono font-semibold text-[#202124] mt-0.5">
                  {detailItem.total_calls}
                </div>
              </div>
              <div>
                <div className="text-[#62666c]">可用率</div>
                <div className="num-mono font-semibold text-[#202124] mt-0.5">
                  {formatSla(detailItem.sla_percent, "暂无调用")}
                </div>
              </div>
              <div>
                <div className="text-[#62666c]">平均首 TOKEN</div>
                <div className="num-mono font-semibold text-[#202124] mt-0.5">
                  {formatLatency(detailItem.avg_ttft_ms)}
                </div>
              </div>
              <div>
                <div className="text-[#62666c]">平均延迟</div>
                <div className="num-mono font-semibold text-[#202124] mt-0.5">
                  {formatLatency(detailItem.avg_latency_ms)}
                </div>
              </div>
            </div>

            <div className="mt-3.5 overflow-x-auto max-h-[55vh] overflow-y-auto border border-[#dedfd7] rounded-lg">
              <table className="w-full text-left border-collapse text-[12.5px]">
                <thead>
                  <tr className="bg-[#f1f1ec] text-[#62666c] text-[12px] border-b border-[#dedfd7] sticky top-0">
                    <th className="py-2 px-3 font-medium">时间</th>
                    <th className="py-2 px-3 font-medium">状态</th>
                    <th className="py-2 px-3 font-medium">HTTP</th>
                    <th className="py-2 px-3 font-medium text-right">首字延迟</th>
                    <th className="py-2 px-3 font-medium text-right">总耗时</th>
                    <th className="py-2 px-3 font-medium">错误详情</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-[#dedfd7]">
                  {detailItem.recent_bars.length === 0 ? (
                    <tr>
                      <td colSpan={6} className="py-6 text-center text-[#62666c]">
                        当前时间窗口暂无调用记录
                      </td>
                    </tr>
                  ) : (
                    [...detailItem.recent_bars].reverse().map((bar) => {
                      const visual = getBarVisual(bar);
                      return (
                        <tr key={bar.id} className="hover:bg-[#ecfafa] transition-colors">
                          <td className="py-2 px-3 num-mono text-[12px] text-[#62666c] whitespace-nowrap">
                            {formatDateTime(bar.created_at)}
                          </td>
                          <td className="py-2 px-3 whitespace-nowrap">
                            <span className={`${visual.pillClass} !px-2 !py-0 !text-[11px]`}>
                              {visual.label}
                            </span>
                          </td>
                          <td className="py-2 px-3 num-mono text-[#202124] whitespace-nowrap">
                            {bar.http_status ?? "-"}
                          </td>
                          <td className="py-2 px-3 text-right num-mono text-[#202124] whitespace-nowrap">
                            {formatLatency(bar.ttft_ms)}
                          </td>
                          <td className="py-2 px-3 text-right num-mono text-[#202124] whitespace-nowrap">
                            {formatLatency(bar.latency_ms)}
                          </td>
                          <td
                            className="py-2 px-3 text-[12px] text-[#982633] max-w-[220px] truncate"
                            title={bar.error_msg ?? undefined}
                          >
                            {bar.error_msg || "-"}
                          </td>
                        </tr>
                      );
                    })
                  )}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
