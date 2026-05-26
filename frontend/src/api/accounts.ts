/**
 * accounts.ts — API functions for connected account management.
 *
 * All requests include the Bearer token via the apiClient interceptor.
 * Token fields are never present in request or response payloads.
 */

import { apiClient } from "./client";
import type { Account, ConnectResponse, Platform } from "../types/accounts";

/**
 * Fetch all connected accounts for the authenticated org.
 * GET /api/v1/accounts
 */
export async function listAccounts(): Promise<Account[]> {
  const { data } = await apiClient.get<Account[]>("/accounts");
  return data;
}

/**
 * Start the OAuth connect flow for a platform.
 * GET /api/v1/connect/{platform}
 *
 * Returns a ConnectResponse containing the auth_url to open in a popup.
 * The Bearer token is automatically injected by the apiClient interceptor.
 */
export async function initiateConnect(platform: Platform): Promise<ConnectResponse> {
  const { data } = await apiClient.get<ConnectResponse>(`/connect/${platform}`);
  return data;
}

/**
 * Revoke and delete a connected account.
 * DELETE /api/v1/accounts/{id}
 *
 * Returns void on success (HTTP 204).
 */
export async function deleteAccount(accountId: string): Promise<void> {
  await apiClient.delete(`/accounts/${accountId}`);
}
