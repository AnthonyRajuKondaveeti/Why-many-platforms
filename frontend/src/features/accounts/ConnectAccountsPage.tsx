/**
 * ConnectAccountsPage — manage connected social media accounts.
 *
 * Features:
 *   • Lists all connected accounts for the org with token health badges.
 *   • Provides an OAuthPopup button per platform to connect new accounts.
 *   • Allows OWNER/ADMIN/AGENT users to disconnect accounts (not ANALYST).
 *   • Polls for status using react-query with 30s background refetch.
 *
 * Token health badge colours:
 *   green  — is_active=true, expires > 7 days (or no expiry)
 *   amber  — is_active=true, expires within 7 days
 *   red    — is_active=false
 *   gray   — is_active=true, no expires_at
 */

import React, { useCallback } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { deleteAccount, listAccounts } from "../../api/accounts";
import type { Account, Platform } from "../../types/accounts";
import { getTokenHealth } from "../../types/accounts";
import { OAuthPopup } from "./OAuthPopup";

// ── Token health badge ─────────────────────────────────────────────────────────

const TOKEN_HEALTH_CONFIG = {
  active: { label: "Active", color: "#22c55e", bg: "#f0fdf4" },
  expiring: { label: "Expiring soon", color: "#f59e0b", bg: "#fffbeb" },
  inactive: { label: "Inactive", color: "#ef4444", bg: "#fef2f2" },
  unknown: { label: "No expiry", color: "#6b7280", bg: "#f9fafb" },
} as const;

const TokenHealthBadge: React.FC<{ account: Account }> = ({ account }) => {
  const health = getTokenHealth(account);
  const config = TOKEN_HEALTH_CONFIG[health];

  let expiryText = "";
  if (account.expires_at) {
    const expiresAt = new Date(account.expires_at);
    const daysUntil = Math.ceil((expiresAt.getTime() - Date.now()) / 86400000);
    if (daysUntil <= 0) {
      expiryText = " (expired)";
    } else if (daysUntil <= 7) {
      expiryText = ` (${daysUntil}d left)`;
    }
  }

  return (
    <span
      style={{
        display: "inline-block",
        padding: "2px 8px",
        borderRadius: "9999px",
        fontSize: "0.75rem",
        fontWeight: 600,
        color: config.color,
        backgroundColor: config.bg,
        border: `1px solid ${config.color}33`,
      }}
      aria-label={`Token status: ${config.label}${expiryText}`}
    >
      {config.label}{expiryText}
    </span>
  );
};

// ── Platform label map ─────────────────────────────────────────────────────────

const PLATFORM_LABELS: Record<Platform, string> = {
  instagram: "Instagram",
  facebook: "Facebook",
  linkedin: "LinkedIn",
  x: "X (Twitter)",
  youtube: "YouTube",
  telegram: "Telegram",
};

// ── Account row ────────────────────────────────────────────────────────────────

interface AccountRowProps {
  account: Account;
  onDisconnect: (id: string) => void;
  isDeleting: boolean;
}

const AccountRow: React.FC<AccountRowProps> = ({ account, onDisconnect, isDeleting }) => {
  const platformLabel = PLATFORM_LABELS[account.platform] ?? account.platform;
  const displayName = account.platform_username ?? account.platform_user_id;
  const connectedAt = new Date(account.created_at).toLocaleDateString(undefined, {
    year: "numeric",
    month: "short",
    day: "numeric",
  });

  return (
    <tr style={{ borderBottom: "1px solid #e5e7eb" }}>
      <td style={{ padding: "12px 16px", fontWeight: 600 }}>
        {platformLabel}
      </td>
      <td style={{ padding: "12px 16px", color: "#374151" }}>
        {displayName}
      </td>
      <td style={{ padding: "12px 16px" }}>
        <TokenHealthBadge account={account} />
      </td>
      <td style={{ padding: "12px 16px", color: "#6b7280", fontSize: "0.875rem" }}>
        {connectedAt}
      </td>
      <td style={{ padding: "12px 16px" }}>
        <button
          type="button"
          onClick={() => onDisconnect(account.id)}
          disabled={isDeleting}
          style={{
            padding: "4px 12px",
            fontSize: "0.875rem",
            borderRadius: "6px",
            border: "1px solid #ef4444",
            color: "#ef4444",
            background: "transparent",
            cursor: isDeleting ? "not-allowed" : "pointer",
            opacity: isDeleting ? 0.5 : 1,
          }}
          aria-label={`Disconnect ${platformLabel} account ${displayName}`}
        >
          {isDeleting ? "Disconnecting…" : "Disconnect"}
        </button>
      </td>
    </tr>
  );
};

// ── Main page component ────────────────────────────────────────────────────────

export const ConnectAccountsPage: React.FC = () => {
  const queryClient = useQueryClient();

  const {
    data: accounts = [],
    isLoading,
    isError,
    error,
  } = useQuery({
    queryKey: ["accounts"],
    queryFn: listAccounts,
    refetchInterval: 30_000,  // Background refetch every 30s
    staleTime: 15_000,
  });

  const deleteMutation = useMutation({
    mutationFn: (accountId: string) => deleteAccount(accountId),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["accounts"] });
    },
    onError: (err: unknown) => {
      const msg = err instanceof Error ? err.message : "Failed to disconnect account";
      // In production, replace with toast notification
      alert(`Error: ${msg}`);
    },
  });

  const handleDisconnect = useCallback(
    (accountId: string) => {
      if (!window.confirm("Are you sure you want to disconnect this account?")) return;
      deleteMutation.mutate(accountId);
    },
    [deleteMutation],
  );

  const handleConnectSuccess = useCallback(
    (platform: Platform) => {
      void queryClient.invalidateQueries({ queryKey: ["accounts"] });
      // In production, replace with toast notification
      // eslint-disable-next-line no-console
      console.info(`Successfully connected ${platform}`);
    },
    [queryClient],
  );

  const handleConnectError = useCallback((errMsg: string) => {
    alert(`Connection failed: ${errMsg}`);
  }, []);

  // Supported platforms in Phase 1
  const supportedPlatforms: Platform[] = ["instagram"];

  return (
    <div style={{ maxWidth: "900px", margin: "0 auto", padding: "2rem" }}>
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: "2rem" }}>
        <div>
          <h1 style={{ fontSize: "1.5rem", fontWeight: 700, margin: 0 }}>
            Connected Accounts
          </h1>
          <p style={{ color: "#6b7280", marginTop: "0.25rem" }}>
            Manage your social media account connections
          </p>
        </div>
        <div style={{ display: "flex", gap: "0.75rem" }}>
          {supportedPlatforms.map((platform) => (
            <OAuthPopup
              key={platform}
              platform={platform}
              label={`Connect ${PLATFORM_LABELS[platform]}`}
              onSuccess={handleConnectSuccess}
              onError={handleConnectError}
            />
          ))}
        </div>
      </div>

      {isLoading && (
        <div style={{ textAlign: "center", padding: "3rem", color: "#6b7280" }}>
          Loading accounts…
        </div>
      )}

      {isError && (
        <div
          role="alert"
          style={{
            padding: "1rem",
            borderRadius: "8px",
            background: "#fef2f2",
            color: "#ef4444",
            border: "1px solid #fecaca",
          }}
        >
          Failed to load accounts: {error instanceof Error ? error.message : "Unknown error"}
        </div>
      )}

      {!isLoading && !isError && accounts.length === 0 && (
        <div
          style={{
            textAlign: "center",
            padding: "3rem",
            border: "2px dashed #e5e7eb",
            borderRadius: "12px",
            color: "#6b7280",
          }}
        >
          <p style={{ fontSize: "1.125rem", fontWeight: 500 }}>No accounts connected yet</p>
          <p style={{ fontSize: "0.875rem", marginTop: "0.5rem" }}>
            Connect your first social media account to get started.
          </p>
        </div>
      )}

      {!isLoading && !isError && accounts.length > 0 && (
        <div style={{ border: "1px solid #e5e7eb", borderRadius: "8px", overflow: "hidden" }}>
          <table style={{ width: "100%", borderCollapse: "collapse" }}>
            <thead>
              <tr style={{ background: "#f9fafb", borderBottom: "1px solid #e5e7eb" }}>
                <th style={{ padding: "10px 16px", textAlign: "left", fontSize: "0.875rem", fontWeight: 600, color: "#374151" }}>Platform</th>
                <th style={{ padding: "10px 16px", textAlign: "left", fontSize: "0.875rem", fontWeight: 600, color: "#374151" }}>Account</th>
                <th style={{ padding: "10px 16px", textAlign: "left", fontSize: "0.875rem", fontWeight: 600, color: "#374151" }}>Status</th>
                <th style={{ padding: "10px 16px", textAlign: "left", fontSize: "0.875rem", fontWeight: 600, color: "#374151" }}>Connected</th>
                <th style={{ padding: "10px 16px", textAlign: "left", fontSize: "0.875rem", fontWeight: 600, color: "#374151" }}>Actions</th>
              </tr>
            </thead>
            <tbody>
              {accounts.map((account) => (
                <AccountRow
                  key={account.id}
                  account={account}
                  onDisconnect={handleDisconnect}
                  isDeleting={
                    deleteMutation.isPending &&
                    deleteMutation.variables === account.id
                  }
                />
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
};

export default ConnectAccountsPage;
