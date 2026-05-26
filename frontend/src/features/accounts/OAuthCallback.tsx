/**
 * OAuthCallback — landing page for the OAuth redirect from Instagram.
 *
 * This page is opened in a popup by OAuthPopup. It is the target of
 * Instagram's redirect after the user grants permission. The server handles
 * the actual token exchange and redirects here with a simple HTML page
 * (services/social-api/routers/oauth_router.py _popup_success/_popup_error).
 *
 * This React component is a client-side fallback route at /oauth/callback
 * for development and direct navigation. In production, the server's HTML
 * response (from /api/v1/oauth/callback/instagram) handles the postMessage
 * and window.close() directly without loading this React component.
 *
 * Usage: Route this component at /oauth/callback in react-router.
 * The backend HTML response is what actually runs in the popup; this is
 * a UI safety net for cases where React routing intercepts the URL.
 */

import React, { useEffect, useState } from "react";
import { useSearchParams } from "react-router-dom";

type Status = "loading" | "success" | "error";

export const OAuthCallback: React.FC = () => {
  const [searchParams] = useSearchParams();
  const [status, setStatus] = useState<Status>("loading");
  const [message, setMessage] = useState("");

  useEffect(() => {
    const error = searchParams.get("error");
    const errorDesc = searchParams.get("error_description");

    if (error) {
      setStatus("error");
      setMessage(errorDesc ?? error);
      // Notify opener and close
      notifyAndClose(false, errorDesc ?? error);
      return;
    }

    // The code/state params are handled server-side. If we land here after
    // the server's HTML callback page, a postMessage was already sent.
    // This component handles the rare case where React routing intercepts.
    const platform = searchParams.get("platform") ?? "instagram";
    setStatus("success");
    setMessage(`Successfully connected ${platform}!`);
    notifyAndClose(true, undefined, platform);
  }, []); // eslint-disable-line react-hooks/exhaustive-deps

  return (
    <div
      style={{
        display: "flex",
        flexDirection: "column",
        alignItems: "center",
        justifyContent: "center",
        minHeight: "100vh",
        fontFamily: "system-ui, sans-serif",
        padding: "2rem",
        textAlign: "center",
      }}
    >
      {status === "loading" && (
        <>
          <div className="spinner" aria-label="Connecting…" />
          <p style={{ marginTop: "1rem", color: "#666" }}>Completing connection…</p>
        </>
      )}

      {status === "success" && (
        <>
          <div style={{ fontSize: "3rem" }}>✅</div>
          <h2 style={{ color: "#22c55e" }}>Connected!</h2>
          <p style={{ color: "#666" }}>{message}</p>
          <p style={{ color: "#999", fontSize: "0.875rem" }}>
            This window will close automatically.
          </p>
        </>
      )}

      {status === "error" && (
        <>
          <div style={{ fontSize: "3rem" }}>❌</div>
          <h2 style={{ color: "#ef4444" }}>Connection failed</h2>
          <p style={{ color: "#666" }}>{message}</p>
          <p style={{ color: "#999", fontSize: "0.875rem" }}>
            You can close this window and try again.
          </p>
          <button
            type="button"
            onClick={() => window.close()}
            style={{ marginTop: "1rem", padding: "0.5rem 1rem", cursor: "pointer" }}
          >
            Close
          </button>
        </>
      )}
    </div>
  );
};

function notifyAndClose(
  success: boolean,
  error?: string,
  platform?: string,
): void {
  const opener = window.opener as Window | null;
  if (opener) {
    try {
      opener.postMessage(
        {
          type: "oauth_callback",
          success,
          ...(platform ? { platform } : {}),
          ...(error ? { error } : {}),
        },
        window.location.origin,
      );
    } catch {
      // opener may have navigated away — ignore
    }
  }
  // Delay close slightly so the user sees the status for a moment
  setTimeout(() => window.close(), 1500);
}

export default OAuthCallback;
