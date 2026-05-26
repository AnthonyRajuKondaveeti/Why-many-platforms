/**
 * OAuthPopup — initiates an OAuth connect flow in a browser popup window.
 *
 * Flow:
 *   1. Call initiateConnect(platform) via Bearer-authenticated axios request.
 *   2. Open the returned auth_url in window.open() (popup).
 *   3. Listen for a postMessage from the OAuthCallback page.
 *   4. On success message: call onSuccess() and refresh account list.
 *   5. On error or popup close: call onError().
 *
 * Security: The Bearer token is included by axios interceptor; it never
 * appears in the popup URL. The postMessage origin is validated against
 * window.location.origin.
 */

import React, { useCallback, useEffect, useRef, useState } from "react";
import { initiateConnect } from "../../api/accounts";
import type { OAuthCallbackMessage, Platform } from "../../types/accounts";

interface OAuthPopupProps {
  platform: Platform;
  label?: string;
  onSuccess: (platform: Platform) => void;
  onError?: (error: string) => void;
  disabled?: boolean;
}

const POPUP_WIDTH = 600;
const POPUP_HEIGHT = 700;
const POPUP_POLL_INTERVAL_MS = 500;

export const OAuthPopup: React.FC<OAuthPopupProps> = ({
  platform,
  label,
  onSuccess,
  onError,
  disabled = false,
}) => {
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const popupRef = useRef<Window | null>(null);
  const pollRef = useRef<ReturnType<typeof setInterval> | null>(null);
  const listenerRef = useRef<((event: MessageEvent) => void) | null>(null);

  /** Clean up popup, poll timer, and message listener. */
  const cleanup = useCallback(() => {
    if (pollRef.current) {
      clearInterval(pollRef.current);
      pollRef.current = null;
    }
    if (listenerRef.current) {
      window.removeEventListener("message", listenerRef.current);
      listenerRef.current = null;
    }
    if (popupRef.current && !popupRef.current.closed) {
      popupRef.current.close();
    }
    popupRef.current = null;
    setLoading(false);
  }, []);

  // Clean up on unmount
  useEffect(() => {
    return () => cleanup();
  }, [cleanup]);

  const handleClick = async () => {
    if (loading || disabled) return;

    setLoading(true);
    setError(null);

    let connectResp;
    try {
      connectResp = await initiateConnect(platform);
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : "Failed to initiate connect";
      setError(msg);
      setLoading(false);
      onError?.(msg);
      return;
    }

    // Open popup centered on the screen
    const left = Math.round(window.screenX + (window.outerWidth - POPUP_WIDTH) / 2);
    const top = Math.round(window.screenY + (window.outerHeight - POPUP_HEIGHT) / 2);
    const popup = window.open(
      connectResp.auth_url,
      `oauth_${platform}`,
      `width=${POPUP_WIDTH},height=${POPUP_HEIGHT},left=${left},top=${top},` +
        "scrollbars=yes,resizable=yes,menubar=no,toolbar=no,location=no,status=no",
    );

    if (!popup) {
      const msg = "Popup was blocked. Please allow popups for this site and try again.";
      setError(msg);
      setLoading(false);
      onError?.(msg);
      return;
    }

    popupRef.current = popup;

    // Listen for postMessage from OAuthCallback page
    const messageListener = (event: MessageEvent) => {
      // Validate origin — only accept messages from our own domain
      if (event.origin !== window.location.origin) return;

      const msg = event.data as OAuthCallbackMessage;
      if (!msg || msg.type !== "oauth_callback") return;

      cleanup();

      if (msg.success && msg.platform) {
        onSuccess(msg.platform);
      } else {
        const errMsg = msg.error ?? "OAuth flow failed";
        setError(errMsg);
        onError?.(errMsg);
      }
    };

    listenerRef.current = messageListener;
    window.addEventListener("message", messageListener);

    // Poll for popup close without a message (user closed it manually)
    pollRef.current = setInterval(() => {
      if (popup.closed) {
        cleanup();
        // If we get here, the popup closed without a message — treat as cancel
        // (no error shown — user deliberately closed the popup)
        setLoading(false);
      }
    }, POPUP_POLL_INTERVAL_MS);
  };

  const displayLabel = label ?? `Connect ${platform.charAt(0).toUpperCase() + platform.slice(1)}`;

  return (
    <div className="oauth-popup-wrapper">
      <button
        type="button"
        onClick={handleClick}
        disabled={disabled || loading}
        className={`btn btn-connect btn-${platform} ${loading ? "loading" : ""}`}
        aria-busy={loading}
        aria-label={displayLabel}
      >
        {loading ? "Connecting…" : displayLabel}
      </button>
      {error && (
        <p className="oauth-error" role="alert">
          {error}
        </p>
      )}
    </div>
  );
};

export default OAuthPopup;
