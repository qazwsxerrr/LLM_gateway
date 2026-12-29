import { useState } from "react";
import { Check, KeyRound, RefreshCw, ShieldCheck, X } from "lucide-react";
import { getAdminToken, setAdminToken } from "./api";
import OverviewTab from "./tabs/OverviewTab";
import ChannelsTab from "./tabs/ChannelsTab";
import ModelsTab from "./tabs/ModelsTab";
import UsersTab from "./tabs/UsersTab";

type TabId = "overview" | "channels" | "models" | "users";

const TABS: { id: TabId; label: string }[] = [
  { id: "overview", label: "总览与预警" },
  { id: "channels", label: "渠道状态" },
  { id: "models", label: "模型与计费" },
  { id: "users", label: "用户与限额" },
];

export default function App() {
  const [activeTab, setActiveTab] = useState<TabId>("overview");
  const [refreshKey, setRefreshKey] = useState(0);
  const [tokenModalOpen, setTokenModalOpen] = useState(false);
  const [adminTokenInput, setAdminTokenInput] = useState(() => getAdminToken());
  const [hasSavedToken, setHasSavedToken] = useState(() => Boolean(getAdminToken()));

  const handleSaveAdminToken = (e: React.FormEvent) => {
    e.preventDefault();
    setAdminToken(adminTokenInput);
    setHasSavedToken(Boolean(adminTokenInput.trim()));
    setTokenModalOpen(false);
    setRefreshKey((k) => k + 1);
  };

  const handleClearAdminToken = () => {
    setAdminToken("");
    setAdminTokenInput("");
    setHasSavedToken(false);
    setTokenModalOpen(false);
    setRefreshKey((k) => k + 1);
  };

  return (
    <div className="min-h-screen bg-[#fafbf7] text-[#202124]">
      <header className="sticky top-0 z-30 w-full bg-white border-b border-[#dedfd7]">
        <div className="max-w-[1160px] mx-auto px-6 py-2.5 flex flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-2.5">
            <div className="w-8 h-8 rounded-lg bg-[#d1f2f3] border border-[#00979b] text-[#006265] flex items-center justify-center shrink-0">
              <ShieldCheck className="w-4 h-4" />
            </div>
            <span className="text-[15px] font-semibold text-[#202124]">
              LLM Gateway
            </span>
          </div>

          <nav className="flex items-center gap-1 bg-[#f1f1ec] p-1 rounded-full border border-[#dedfd7]">
            {TABS.map((tab) => {
              const isActive = activeTab === tab.id;
              return (
                <button
                  key={tab.id}
                  type="button"
                  onClick={() => setActiveTab(tab.id)}
                  className={
                    isActive
                      ? "rounded-full px-4 py-1 text-[13px] font-semibold bg-[#d1f2f3] border border-[#00979b] text-[#006265] cursor-pointer transition-colors"
                      : "rounded-full px-4 py-1 text-[13px] font-medium bg-transparent border border-transparent text-[#62666c] hover:bg-[#ecfafa] hover:text-[#006265] cursor-pointer transition-colors"
                  }
                >
                  {tab.label}
                </button>
              );
            })}
          </nav>

          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={() => {
                setAdminTokenInput(getAdminToken());
                setTokenModalOpen(true);
              }}
              className="btn-secondary-soft !py-1.5 !px-3"
            >
              <KeyRound className="w-3.5 h-3.5 text-[#006265]" />
              <span>密钥</span>
              {hasSavedToken && <span className="w-1.5 h-1.5 rounded-full bg-[#00979b]" />}
            </button>
            <button
              type="button"
              onClick={() => setRefreshKey((k) => k + 1)}
              className="btn-secondary-soft !py-1.5 !px-3"
            >
              <RefreshCw className="w-3.5 h-3.5" />
              <span>刷新</span>
            </button>
          </div>
        </div>
      </header>

      <main className="max-w-[1160px] mx-auto px-6 py-6">
        {activeTab === "overview" && <OverviewTab refreshKey={refreshKey} />}
        {activeTab === "channels" && <ChannelsTab refreshKey={refreshKey} />}
        {activeTab === "models" && <ModelsTab refreshKey={refreshKey} />}
        {activeTab === "users" && <UsersTab refreshKey={refreshKey} />}
      </main>

      {tokenModalOpen && (
        <div
          className="fixed inset-0 z-50 bg-black/25 flex items-center justify-center p-4"
          onClick={() => setTokenModalOpen(false)}
        >
          <div
            className="gw-card w-full max-w-sm p-5"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between pb-3 border-b border-[#dedfd7]">
              <h3 className="text-[14px] font-semibold text-[#202124]">管理密钥</h3>
              <button
                type="button"
                onClick={() => setTokenModalOpen(false)}
                className="text-[#62666c] hover:text-[#202124] cursor-pointer"
              >
                <X className="w-4 h-4" />
              </button>
            </div>
            <form onSubmit={handleSaveAdminToken} className="mt-3.5 space-y-3">
              <input
                type="password"
                value={adminTokenInput}
                onChange={(e) => setAdminTokenInput(e.target.value)}
                placeholder="ADMIN_API_TOKEN（未设置可留空）"
                className="gw-input num-mono"
              />
              <div className="flex items-center justify-end gap-2">
                {hasSavedToken && (
                  <button
                    type="button"
                    onClick={handleClearAdminToken}
                    className="btn-secondary-soft"
                  >
                    清除
                  </button>
                )}
                <button
                  type="button"
                  onClick={() => setTokenModalOpen(false)}
                  className="btn-secondary-soft"
                >
                  取消
                </button>
                <button type="submit" className="btn-primary-soft">
                  <Check className="w-3.5 h-3.5" />
                  <span>保存</span>
                </button>
              </div>
            </form>
          </div>
        </div>
      )}
    </div>
  );
}
