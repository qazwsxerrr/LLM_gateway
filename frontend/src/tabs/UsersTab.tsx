import { useCallback, useEffect, useRef, useState } from "react";
import { Check, Copy, KeyRound, Plus, X } from "lucide-react";
import {
  type ApiKeyItem,
  type UserAccount,
  type UserTier,
  adjustUserBalance,
  copyText,
  createApiKey,
  createUser,
  deleteApiKey,
  fetchApiKeys,
  fetchUsers,
  formatDateTime,
  formatPoints,
  isNegativePoints,
  isPositivePoints,
  patchApiKey,
  patchUser,
} from "../api";

interface UsersTabProps {
  refreshKey: number;
}

interface UserProfileModalState {
  isNew: boolean;
  user_id: string;
  display_name: string;
  tier: UserTier;
  initial_balance_points: string;
  daily_limit_points: string;
  alert_5m_tokens: number;
  is_enabled: boolean;
}

interface BalanceModalState {
  user_id: string;
  current_balance_points: string;
  delta_points: string;
  reason: string;
  idempotency_key: string;
}

const INITIAL_NEW_USER: UserProfileModalState = {
  isNew: true,
  user_id: "",
  display_name: "",
  tier: "basic",
  initial_balance_points: "10000",
  daily_limit_points: "50000",
  alert_5m_tokens: 100000,
  is_enabled: true,
};

function makeIdempotencyKey(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `adj_${Date.now()}_${Math.random().toString(36).slice(2, 10)}`;
}

export default function UsersTab({ refreshKey }: UsersTabProps) {
  const [users, setUsers] = useState<UserAccount[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const [togglingUserId, setTogglingUserId] = useState<string | null>(null);

  const [userModal, setUserModal] = useState<UserProfileModalState | null>(null);
  const [savingUser, setSavingUser] = useState(false);

  const [balanceModal, setBalanceModal] = useState<BalanceModalState | null>(null);
  const [savingBalance, setSavingBalance] = useState(false);

  // API Keys modal state
  const [keysModalUser, setKeysModalUser] = useState<UserAccount | null>(null);
  const [apiKeys, setApiKeys] = useState<ApiKeyItem[]>([]);
  const [keysLoading, setKeysLoading] = useState(false);
  const [keysError, setKeysError] = useState<string | null>(null);
  const [newKeyName, setNewKeyName] = useState("");
  const [creatingKey, setCreatingKey] = useState(false);
  const [createdPlainKey, setCreatedPlainKey] = useState<string | null>(null);
  const [copiedField, setCopiedField] = useState<"key" | "curl" | null>(null);
  const [togglingKeyId, setTogglingKeyId] = useState<number | null>(null);
  const [confirmDeleteKeyId, setConfirmDeleteKeyId] = useState<number | null>(null);
  const [deletingKeyId, setDeletingKeyId] = useState<number | null>(null);
  const keysModalSessionRef = useRef(0);
  const keysModalUserIdRef = useRef<string | null>(null);

  const isCurrentKeysSession = useCallback(
    (sessionId: number, userId: string) =>
      keysModalSessionRef.current === sessionId && keysModalUserIdRef.current === userId,
    []
  );

  const loadUsers = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await fetchUsers();
      setUsers(res.items ?? []);
    } catch (err) {
      setError(err instanceof Error ? err.message : "加载失败");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadUsers();
  }, [loadUsers, refreshKey]);

  const handleToggleUserEnabled = async (u: UserAccount) => {
    setTogglingUserId(u.user_id);
    setError(null);
    try {
      await patchUser(u.user_id, { is_enabled: !u.is_enabled });
      await loadUsers();
    } catch (err) {
      setError(err instanceof Error ? err.message : "操作失败");
    } finally {
      setTogglingUserId(null);
    }
  };

  const openEditModal = (u: UserAccount) => {
    setUserModal({
      isNew: false,
      user_id: u.user_id,
      display_name: u.display_name,
      tier: u.tier,
      initial_balance_points: "0",
      daily_limit_points: u.daily_limit_points,
      alert_5m_tokens: u.alert_5m_tokens,
      is_enabled: u.is_enabled,
    });
  };

  const openBalanceModal = (u: UserAccount) => {
    setBalanceModal({
      user_id: u.user_id,
      current_balance_points: u.balance_points,
      delta_points: "",
      reason: "",
      idempotency_key: makeIdempotencyKey(),
    });
  };

  const handleSaveUser = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!userModal) return;
    const uid = userModal.user_id.trim();
    if (!uid) {
      setError("请输入用户 ID");
      return;
    }

    setSavingUser(true);
    setError(null);
    try {
      if (userModal.isNew) {
        await createUser({
          user_id: uid,
          display_name: userModal.display_name.trim() || uid,
          tier: userModal.tier,
          initial_balance_points: userModal.initial_balance_points.trim() || "0",
          daily_limit_points: userModal.daily_limit_points.trim() || "50000",
          alert_5m_tokens: userModal.alert_5m_tokens,
          is_enabled: userModal.is_enabled,
        });
      } else {
        await patchUser(uid, {
          display_name: userModal.display_name.trim() || uid,
          tier: userModal.tier,
          daily_limit_points: userModal.daily_limit_points.trim() || "0",
          alert_5m_tokens: userModal.alert_5m_tokens,
          is_enabled: userModal.is_enabled,
        });
      }
      setUserModal(null);
      await loadUsers();
    } catch (err) {
      setError(err instanceof Error ? err.message : "保存失败");
    } finally {
      setSavingUser(false);
    }
  };

  const handleAdjustBalance = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!balanceModal) return;
    const delta = balanceModal.delta_points.trim();
    if (!delta || Number(delta) === 0 || !Number.isFinite(Number(delta))) {
      setError("请输入非零有效积分变动值");
      return;
    }

    setSavingBalance(true);
    setError(null);
    try {
      await adjustUserBalance(balanceModal.user_id, {
        delta_points: delta,
        idempotency_key: balanceModal.idempotency_key,
        reason: balanceModal.reason.trim(),
      });
      setBalanceModal(null);
      await loadUsers();
    } catch (err) {
      setError(err instanceof Error ? err.message : "调额失败");
    } finally {
      setSavingBalance(false);
    }
  };

  const loadUserKeys = useCallback(
    async (userId: string, sessionId: number) => {
      if (!isCurrentKeysSession(sessionId, userId)) return;
      setKeysLoading(true);
      setKeysError(null);
      try {
        const res = await fetchApiKeys(userId);
        if (isCurrentKeysSession(sessionId, userId)) {
          setApiKeys(res.items ?? []);
        }
      } catch (err) {
        if (isCurrentKeysSession(sessionId, userId)) {
          setKeysError(err instanceof Error ? err.message : "加载子密钥失败");
        }
      } finally {
        if (isCurrentKeysSession(sessionId, userId)) {
          setKeysLoading(false);
        }
      }
    },
    [isCurrentKeysSession]
  );

  const openApiKeysModal = (u: UserAccount) => {
    if (creatingKey) return;
    const sessionId = ++keysModalSessionRef.current;
    keysModalUserIdRef.current = u.user_id;
    setKeysModalUser(u);
    setApiKeys([]);
    setKeysError(null);
    setNewKeyName("");
    setCreatedPlainKey(null);
    setCopiedField(null);
    setConfirmDeleteKeyId(null);
    void loadUserKeys(u.user_id, sessionId);
  };

  const closeApiKeysModal = () => {
    if (creatingKey) return;
    keysModalSessionRef.current += 1;
    keysModalUserIdRef.current = null;
    setKeysModalUser(null);
    setCreatedPlainKey(null);
    setConfirmDeleteKeyId(null);
    setKeysError(null);
  };

  const handleCreateApiKey = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!keysModalUser || creatingKey) return;
    const targetUserId = keysModalUser.user_id;
    const sessionId = keysModalSessionRef.current;
    setCreatingKey(true);
    setKeysError(null);
    setCopiedField(null);
    try {
      const res = await createApiKey({
        user_id: targetUserId,
        key_name: newKeyName.trim(),
      });
      if (isCurrentKeysSession(sessionId, targetUserId)) {
        setCreatedPlainKey(res.api_key);
        setNewKeyName("");
      }
      await Promise.all([loadUserKeys(targetUserId, sessionId), loadUsers()]);
    } catch (err) {
      if (isCurrentKeysSession(sessionId, targetUserId)) {
        setKeysError(err instanceof Error ? err.message : "生成密钥失败");
      }
    } finally {
      setCreatingKey(false);
    }
  };

  const handleToggleKeyEnabled = async (item: ApiKeyItem) => {
    if (!keysModalUser) return;
    const targetUserId = keysModalUser.user_id;
    const sessionId = keysModalSessionRef.current;
    setTogglingKeyId(item.id);
    setKeysError(null);
    try {
      await patchApiKey(item.id, { is_enabled: !item.is_enabled });
      await Promise.all([loadUserKeys(targetUserId, sessionId), loadUsers()]);
    } catch (err) {
      if (isCurrentKeysSession(sessionId, targetUserId)) {
        setKeysError(err instanceof Error ? err.message : "更新状态失败");
      }
    } finally {
      setTogglingKeyId(null);
    }
  };

  const handleDeleteApiKey = async (id: number) => {
    if (!keysModalUser) return;
    const targetUserId = keysModalUser.user_id;
    const sessionId = keysModalSessionRef.current;
    setDeletingKeyId(id);
    setKeysError(null);
    try {
      await deleteApiKey(id);
      if (isCurrentKeysSession(sessionId, targetUserId)) {
        setConfirmDeleteKeyId(null);
      }
      await Promise.all([loadUserKeys(targetUserId, sessionId), loadUsers()]);
    } catch (err) {
      if (isCurrentKeysSession(sessionId, targetUserId)) {
        setKeysError(err instanceof Error ? err.message : "删除密钥失败");
      }
    } finally {
      setDeletingKeyId(null);
    }
  };

  const handleCopy = async (text: string, field: "key" | "curl") => {
    const ok = await copyText(text);
    if (ok) {
      setCopiedField(field);
      setTimeout(() => setCopiedField(null), 2000);
    }
  };

  const curlOrigin =
    typeof window !== "undefined" ? window.location.origin : "http://127.0.0.1:8010";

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

      <section className="gw-card overflow-hidden">
        <div className="px-4 py-3 border-b border-[#dedfd7] flex items-center justify-between gap-3">
          <h2 className="text-[14px] font-semibold text-[#202124]">用户列表</h2>
          <button
            type="button"
            onClick={() => setUserModal({ ...INITIAL_NEW_USER })}
            className="btn-primary-soft !py-1.5 !px-3"
          >
            <Plus className="w-3.5 h-3.5" />
            <span>新增用户</span>
          </button>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse text-[13px]">
            <thead>
              <tr className="bg-[#f1f1ec] text-[#62666c] text-[12px] border-b border-[#dedfd7]">
                <th className="py-2 px-4 font-medium">用户</th>
                <th className="py-2 px-3 font-medium">套餐</th>
                <th className="py-2 px-3 font-medium text-right">积分余额</th>
                <th className="py-2 px-3 font-medium text-right">今日已用 / 日限额</th>
                <th className="py-2 px-3 font-medium text-right">5分钟预警 (Tokens)</th>
                <th className="py-2 px-3 font-medium text-center">子密钥</th>
                <th className="py-2 px-3 font-medium text-center">启用</th>
                <th className="py-2 px-4 font-medium text-right">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#dedfd7]">
              {users.length === 0 ? (
                <tr>
                  <td colSpan={8} className="py-6 text-center text-[#62666c] text-[12.5px]">
                    {loading ? "加载中..." : "暂无用户"}
                  </td>
                </tr>
              ) : (
                users.map((u) => {
                  const negative = isNegativePoints(u.balance_points);
                  const frozen = isPositivePoints(u.frozen_points);
                  return (
                    <tr key={u.user_id} className="hover:bg-[#ecfafa] transition-colors">
                      <td className="py-2.5 px-4 whitespace-nowrap">
                        <span className="num-mono font-medium text-[#202124]">{u.user_id}</span>
                        {u.display_name && u.display_name !== u.user_id && (
                          <span className="text-[12px] text-[#62666c] ml-2">
                            {u.display_name}
                          </span>
                        )}
                      </td>

                      <td className="py-2.5 px-3">
                        <span
                          className={
                            u.tier === "pro"
                              ? "pill pill-teal num-mono !text-[11px] !px-2 !py-0"
                              : "pill pill-muted num-mono !text-[11px] !px-2 !py-0"
                          }
                        >
                          {u.tier}
                        </span>
                      </td>

                      <td className="py-2.5 px-3 text-right num-mono font-medium text-[#202124] whitespace-nowrap">
                        <span className={negative ? "text-[#982633] font-semibold" : undefined}>
                          {formatPoints(u.balance_points, 8)}
                        </span>
                        {negative && (
                          <span className="pill pill-error !px-1.5 !py-0 !text-[11px] ml-1.5">
                            欠费
                          </span>
                        )}
                        {frozen && (
                          <span className="text-[11px] text-[#794406] ml-1.5">
                            (冻 {formatPoints(u.frozen_points, 8)})
                          </span>
                        )}
                      </td>

                      <td className="py-2.5 px-3 text-right num-mono text-[12.5px] text-[#202124] whitespace-nowrap">
                        {formatPoints(u.today_used_points, 8)}{" "}
                        <span className="text-[#62666c]">
                          / {formatPoints(u.daily_limit_points, 8)}
                        </span>
                      </td>

                      <td className="py-2.5 px-3 text-right num-mono text-[12.5px] text-[#62666c] whitespace-nowrap">
                        {u.alert_5m_tokens.toLocaleString("zh-CN")}
                      </td>

                      <td className="py-2.5 px-3 text-center whitespace-nowrap">
                        <span
                          className={`num-mono text-[12.5px] ${
                            (u.active_keys_count ?? 0) > 0
                              ? "text-[#006265] font-semibold"
                              : "text-[#62666c]"
                          }`}
                        >
                          {u.active_keys_count ?? 0}/{u.keys_count ?? 0}
                        </span>
                      </td>

                      <td className="py-2.5 px-3 text-center">
                        <button
                          type="button"
                          role="switch"
                          aria-checked={u.is_enabled}
                          data-checked={String(u.is_enabled)}
                          disabled={togglingUserId === u.user_id}
                          onClick={() => handleToggleUserEnabled(u)}
                          className="gw-switch"
                        >
                          <span className="gw-switch-thumb" />
                        </button>
                      </td>

                      <td className="py-2.5 px-4 text-right whitespace-nowrap">
                        <div className="inline-flex items-center gap-1.5">
                          <button
                            type="button"
                            onClick={() => openBalanceModal(u)}
                            className="btn-primary-soft !py-1 !px-2.5 !text-[12px]"
                          >
                            调额
                          </button>
                          <button
                            type="button"
                            onClick={() => openEditModal(u)}
                            className="btn-secondary-soft !py-1 !px-2.5 !text-[12px]"
                          >
                            编辑
                          </button>
                          <button
                            type="button"
                            disabled={creatingKey}
                            onClick={() => openApiKeysModal(u)}
                            className="btn-secondary-soft !py-1 !px-2.5 !text-[12px]"
                          >
                            <KeyRound className="w-3.5 h-3.5 text-[#006265]" />
                            <span>API Keys</span>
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

      {/* Create / Edit Profile Modal */}
      {userModal && (
        <div
          className="fixed inset-0 z-50 bg-black/25 flex items-center justify-center p-4"
          onClick={() => setUserModal(null)}
        >
          <div
            className="gw-card w-full max-w-md p-5"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between pb-3 border-b border-[#dedfd7]">
              <h3 className="text-[15px] font-semibold text-[#202124]">
                {userModal.isNew ? "新增用户" : `编辑用户 · ${userModal.user_id}`}
              </h3>
              <button
                type="button"
                onClick={() => setUserModal(null)}
                className="text-[#62666c] hover:text-[#202124] cursor-pointer"
              >
                <X className="w-4 h-4" />
              </button>
            </div>

            <form onSubmit={handleSaveUser} className="mt-4 space-y-3">
              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">用户 ID *</label>
                  <input
                    type="text"
                    required
                    readOnly={!userModal.isNew}
                    value={userModal.user_id}
                    onChange={(e) =>
                      setUserModal((p) => (p ? { ...p, user_id: e.target.value } : p))
                    }
                    placeholder="u_dev"
                    className="gw-input num-mono"
                  />
                </div>
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">备注名</label>
                  <input
                    type="text"
                    value={userModal.display_name}
                    onChange={(e) =>
                      setUserModal((p) =>
                        p ? { ...p, display_name: e.target.value } : p
                      )
                    }
                    className="gw-input"
                  />
                </div>
              </div>

              <div className="grid grid-cols-2 gap-3">
                {userModal.isNew && (
                  <div>
                    <label className="block text-[12px] text-[#62666c] mb-1">初始积分</label>
                    <input
                      type="number"
                      min={0}
                      step="any"
                      value={userModal.initial_balance_points}
                      onChange={(e) =>
                        setUserModal((p) =>
                          p ? { ...p, initial_balance_points: e.target.value } : p
                        )
                      }
                      className="gw-input num-mono"
                    />
                  </div>
                )}
                <div className={userModal.isNew ? undefined : "col-span-2"}>
                  <label className="block text-[12px] text-[#62666c] mb-1">套餐</label>
                  <select
                    value={userModal.tier}
                    onChange={(e) =>
                      setUserModal((p) =>
                        p ? { ...p, tier: e.target.value as UserTier } : p
                      )
                    }
                    className="gw-input"
                  >
                    <option value="basic">basic</option>
                    <option value="pro">pro</option>
                  </select>
                </div>
              </div>

              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">
                    单日限额 (积分)
                  </label>
                  <input
                    type="number"
                    min={0}
                    step="any"
                    value={userModal.daily_limit_points}
                    onChange={(e) =>
                      setUserModal((p) =>
                        p ? { ...p, daily_limit_points: e.target.value } : p
                      )
                    }
                    className="gw-input num-mono"
                  />
                </div>
                <div>
                  <label className="block text-[12px] text-[#62666c] mb-1">
                    5分钟预警 (Tokens)
                  </label>
                  <input
                    type="number"
                    min={0}
                    value={userModal.alert_5m_tokens}
                    onChange={(e) =>
                      setUserModal((p) =>
                        p
                          ? {
                              ...p,
                              alert_5m_tokens: Math.max(
                                0,
                                parseInt(e.target.value || "0", 10)
                              ),
                            }
                          : p
                      )
                    }
                    className="gw-input num-mono"
                  />
                </div>
              </div>

              <div className="flex items-center justify-end gap-2 pt-2 border-t border-[#dedfd7]">
                <button
                  type="button"
                  onClick={() => setUserModal(null)}
                  className="btn-secondary-soft"
                >
                  取消
                </button>
                <button
                  type="submit"
                  disabled={savingUser}
                  className="btn-primary-soft"
                >
                  <Check className="w-4 h-4" />
                  <span>{savingUser ? "保存中..." : "保存"}</span>
                </button>
              </div>
            </form>
          </div>
        </div>
      )}

      {/* Idempotent Adjust Balance Modal */}
      {balanceModal && (
        <div
          className="fixed inset-0 z-50 bg-black/25 flex items-center justify-center p-4"
          onClick={() => setBalanceModal(null)}
        >
          <div
            className="gw-card w-full max-w-sm p-5"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between pb-3 border-b border-[#dedfd7]">
              <h3 className="text-[15px] font-semibold text-[#202124]">
                调额 · <span className="num-mono">{balanceModal.user_id}</span>
              </h3>
              <button
                type="button"
                onClick={() => setBalanceModal(null)}
                className="text-[#62666c] hover:text-[#202124] cursor-pointer"
              >
                <X className="w-4 h-4" />
              </button>
            </div>

            <form onSubmit={handleAdjustBalance} className="mt-4 space-y-3">
              <div className="rounded-lg bg-[#f1f1ec] px-3 py-2 flex items-center justify-between text-[12.5px]">
                <span className="text-[#62666c]">当前余额</span>
                <span className="inline-flex items-center">
                  <span
                    className={`num-mono font-semibold ${
                      isNegativePoints(balanceModal.current_balance_points)
                        ? "text-[#982633]"
                        : "text-[#006265]"
                    }`}
                  >
                    {formatPoints(balanceModal.current_balance_points, 8)}
                  </span>
                  {isNegativePoints(balanceModal.current_balance_points) && (
                    <span className="pill pill-error !px-1.5 !py-0 !text-[11px] ml-1.5">
                      欠费
                    </span>
                  )}
                </span>
              </div>

              <div>
                <label className="block text-[12px] text-[#62666c] mb-1">
                  积分增减（负数为扣减） *
                </label>
                <input
                  type="number"
                  required
                  step="any"
                  value={balanceModal.delta_points}
                  onChange={(e) =>
                    setBalanceModal((p) =>
                      p ? { ...p, delta_points: e.target.value } : p
                    )
                  }
                  placeholder="如 1000 或 -50"
                  className="gw-input num-mono"
                />
              </div>

              <div>
                <label className="block text-[12px] text-[#62666c] mb-1">备注原因</label>
                <input
                  type="text"
                  value={balanceModal.reason}
                  onChange={(e) =>
                    setBalanceModal((p) => (p ? { ...p, reason: e.target.value } : p))
                  }
                  placeholder="如 充值 / 人工核减"
                  className="gw-input"
                />
              </div>

              <div className="flex items-center justify-end gap-2 pt-2 border-t border-[#dedfd7]">
                <button
                  type="button"
                  onClick={() => setBalanceModal(null)}
                  className="btn-secondary-soft"
                >
                  取消
                </button>
                <button
                  type="submit"
                  disabled={savingBalance}
                  className="btn-primary-soft"
                >
                  <Check className="w-4 h-4" />
                  <span>{savingBalance ? "提交中..." : "确认调额"}</span>
                </button>
              </div>
            </form>
          </div>
        </div>
      )}

      {/* Sub-Key Management Modal */}
      {keysModalUser && (
        <div
          className="fixed inset-0 z-50 bg-black/25 flex items-center justify-center p-4 overflow-y-auto"
          onClick={creatingKey ? undefined : closeApiKeysModal}
        >
          <div
            className="gw-card w-full max-w-2xl p-5 space-y-4"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center justify-between pb-3 border-b border-[#dedfd7]">
              <h3 className="text-[15px] font-semibold text-[#202124]">
                API Keys · <span className="num-mono">{keysModalUser.user_id}</span>
              </h3>
              <button
                type="button"
                disabled={creatingKey}
                onClick={closeApiKeysModal}
                className="text-[#62666c] hover:text-[#202124] disabled:opacity-40 disabled:cursor-not-allowed cursor-pointer"
              >
                <X className="w-4 h-4" />
              </button>
            </div>

            {keysError && (
              <div className="rounded-lg border border-[#e3b2b7] bg-[#fbecef] px-3 py-2 text-[12.5px] text-[#982633]">
                {keysError}
              </div>
            )}

            <form onSubmit={handleCreateApiKey} className="flex items-center gap-2">
              <input
                type="text"
                value={newKeyName}
                onChange={(e) => setNewKeyName(e.target.value)}
                placeholder="子密钥名称（如 MCP平台 / RAG项目 / 本地Codex）"
                className="gw-input flex-1"
              />
              <button
                type="submit"
                disabled={creatingKey}
                className="btn-primary-soft shrink-0"
              >
                <Plus className="w-3.5 h-3.5" />
                <span>{creatingKey ? "生成中..." : "生成 Key"}</span>
              </button>
            </form>

            {createdPlainKey && (
              <div className="gw-card-amber p-3.5 space-y-2.5">
                <div className="flex items-center justify-between gap-2 text-[12px] text-[#794406]">
                  <span className="font-semibold">新密钥仅展示一次，请立即保存</span>
                  <button
                    type="button"
                    onClick={() => setCreatedPlainKey(null)}
                    className="text-[#794406] hover:underline cursor-pointer"
                  >
                    收起
                  </button>
                </div>
                <div className="rounded-lg bg-white/90 border border-[#e2be87] px-3 py-2 num-mono text-[12.5px] text-[#202124] break-all select-all">
                  {createdPlainKey}
                </div>
                <div className="flex items-center justify-end gap-2">
                  <button
                    type="button"
                    onClick={() =>
                      handleCopy(
                        `curl ${curlOrigin}/v1/chat/completions -H "Authorization: Bearer ${createdPlainKey}" -H "Content-Type: application/json" -d '{"model":"chat-default","messages":[{"role":"user","content":"hi"}]}'`,
                        "curl"
                      )
                    }
                    className="btn-secondary-soft !py-1 !px-2.5 !text-[12px]"
                  >
                    <Copy className="w-3.5 h-3.5" />
                    <span>{copiedField === "curl" ? "已复制" : "复制 curl"}</span>
                  </button>
                  <button
                    type="button"
                    onClick={() => handleCopy(createdPlainKey, "key")}
                    className="btn-primary-soft !py-1 !px-2.5 !text-[12px]"
                  >
                    <Copy className="w-3.5 h-3.5" />
                    <span>{copiedField === "key" ? "已复制" : "复制 Key"}</span>
                  </button>
                </div>
              </div>
            )}

            <div className="overflow-x-auto border border-[#dedfd7] rounded-lg max-h-[50vh] overflow-y-auto">
              <table className="w-full text-left border-collapse text-[12.5px]">
                <thead>
                  <tr className="bg-[#f1f1ec] text-[#62666c] text-[12px] border-b border-[#dedfd7] sticky top-0">
                    <th className="py-2 px-3 font-medium">名称</th>
                    <th className="py-2 px-3 font-medium">密钥</th>
                    <th className="py-2 px-3 font-medium">创建时间</th>
                    <th className="py-2 px-3 font-medium text-center">启用</th>
                    <th className="py-2 px-3 font-medium text-right">操作</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-[#dedfd7]">
                  {apiKeys.length === 0 ? (
                    <tr>
                      <td colSpan={5} className="py-6 text-center text-[#62666c]">
                        {keysLoading ? "加载中..." : "暂无子密钥"}
                      </td>
                    </tr>
                  ) : (
                    apiKeys.map((item) => (
                      <tr key={item.id} className="hover:bg-[#ecfafa] transition-colors">
                        <td className="py-2 px-3 text-[#202124] whitespace-nowrap">
                          {item.key_name || <span className="text-[#9aa0a6]">未命名</span>}
                        </td>
                        <td className="py-2 px-3 num-mono text-[12px] text-[#62666c] whitespace-nowrap">
                          {item.key_masked}
                        </td>
                        <td className="py-2 px-3 num-mono text-[12px] text-[#62666c] whitespace-nowrap">
                          {formatDateTime(item.created_at)}
                        </td>
                        <td className="py-2 px-3 text-center">
                          <button
                            type="button"
                            role="switch"
                            aria-checked={item.is_enabled}
                            data-checked={String(item.is_enabled)}
                            disabled={togglingKeyId === item.id}
                            onClick={() => handleToggleKeyEnabled(item)}
                            className="gw-switch"
                          >
                            <span className="gw-switch-thumb" />
                          </button>
                        </td>
                        <td className="py-2 px-3 text-right whitespace-nowrap">
                          {confirmDeleteKeyId === item.id ? (
                            <div className="inline-flex items-center gap-1.5">
                              <button
                                type="button"
                                disabled={deletingKeyId === item.id}
                                onClick={() => handleDeleteApiKey(item.id)}
                                className="btn-danger-soft !py-0.5 !px-2 !text-[12px]"
                              >
                                确认
                              </button>
                              <button
                                type="button"
                                onClick={() => setConfirmDeleteKeyId(null)}
                                className="btn-secondary-soft !py-0.5 !px-2 !text-[12px]"
                              >
                                取消
                              </button>
                            </div>
                          ) : (
                            <button
                              type="button"
                              onClick={() => setConfirmDeleteKeyId(item.id)}
                              className="btn-danger-soft !py-0.5 !px-2 !text-[12px]"
                            >
                              删除
                            </button>
                          )}
                        </td>
                      </tr>
                    ))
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
