"""Security response headers middleware for FastAPI/Starlette API services.

Adds defence-in-depth HTTP security headers to every response.

Headers applied
───────────────
  X-Content-Type-Options: nosniff
      Prevents MIME-sniffing in browsers — content is served with the declared type.

  X-Frame-Options: DENY
      Blocks all framing; eliminates clickjacking for any browser-rendered API error pages.

  Strict-Transport-Security: max-age=31536000; includeSubDomains
      Forces HTTPS for 1 year, including all subdomains.
      Enable only when TLS termination is confirmed at the load balancer or the service itself.

  Referrer-Policy: no-referrer
      Prevents Referer headers from leaking internal API paths to third-party origins.

  Content-Security-Policy: default-src 'none'
      This is a pure-JSON API; no resources (scripts, images, etc.) should be served.
      The policy is maximally restrictive because no HTML is ever returned.

Usage:
    from shared.middleware.security_headers import SecurityHeadersMiddleware
    # Add AFTER CORSMiddleware so CORS headers are not overwritten.
    app.add_middleware(SecurityHeadersMiddleware)
    app.add_middleware(CORSMiddleware, ...)
"""

from __future__ import annotations

from starlette.types import ASGIApp, Message, Receive, Scope, Send

_SECURITY_HEADERS: list[tuple[bytes, bytes]] = [
    (b"x-content-type-options", b"nosniff"),
    (b"x-frame-options", b"DENY"),
    (b"strict-transport-security", b"max-age=31536000; includeSubDomains"),
    (b"referrer-policy", b"no-referrer"),
    (b"content-security-policy", b"default-src 'none'"),
]


class SecurityHeadersMiddleware:
    """ASGI middleware that appends security headers to every HTTP response.

    Only adds a header if the response does not already include it so that
    route-level overrides are respected (e.g. an endpoint that serves HTML
    may want a different CSP).

    Install BEFORE business middleware so security headers are always the last
    thing added (outermost middleware runs last on response)::

        app.add_middleware(SecurityHeadersMiddleware)        # outermost
        app.add_middleware(PrometheusMiddleware, ...)
        app.add_middleware(CORSMiddleware, ...)
    """

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        async def _send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers: list[tuple[bytes, bytes]] = list(message.get("headers", []))
                existing_names = {h[0].lower() for h in headers}
                for name, value in _SECURITY_HEADERS:
                    if name not in existing_names:
                        headers.append((name, value))
                message = {**message, "headers": headers}
            await send(message)

        await self._app(scope, receive, _send_with_headers)
