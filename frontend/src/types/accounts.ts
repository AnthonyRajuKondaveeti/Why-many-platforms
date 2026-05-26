/**
 * accounts.ts — TypeScript types for connected social accounts.
 *
 * Security: NO token fields are ever returned by the API or stored client-side.
 * The backend returns platform_user_id for display, but access/refresh tokens
 * are encrypted server-side and never cross the API boundary.
 */

/** A connected social account as returned by GET /api/v1/accounts */
export interface Account {
  id: string;
  platform: Platform;
  platform_user_id: string;
  platform_username: string | null;
  is_active: boolean;
  expires_at: string | null;   // ISO-8601 UTC string
  scopes: string[];
  created_at: string;          // ISO-8601 UTC string
}

/** Supported social platforms (Phase 1: Instagram only) */
export type Platform = "instagram" | "facebook" | "linkedin" | "x" | "youtube" | "telegram";

/** Response from GET /api/v1/connect/{platform} */
export interface ConnectResponse {
  auth_url: string;
  state: string;
}

/** Message posted by OAuthCallback to window.opener */
export interface OAuthCallbackMessage {
  type: "oauth_callback";
  success: boolean;
  platform?: Platform;
  error?: string;
}

/** Token health status derived from expires_at and is_active */
export type TokenHealth =
  | "active"      // is_active=true, expires_at > 7 days away (or null)
  | "expiring"    // is_active=true, expires_at within 7 days
  | "inactive"    // is_active=false
  | "unknown";    // expires_at is null and is_active=true

/** Compute token health from an account */
export function getTokenHealth(account: Account): TokenHealth {
  if (!account.is_active) return "inactive";
  if (!account.expires_at) return "unknown";

  const expiresAt = new Date(account.expires_at);
  const now = new Date();
  const sevenDaysFromNow = new Date(now.getTime() + 7 * 24 * 60 * 60 * 1000);

  if (expiresAt <= now) return "inactive";
  if (expiresAt <= sevenDaysFromNow) return "expiring";
  return "active";
}
