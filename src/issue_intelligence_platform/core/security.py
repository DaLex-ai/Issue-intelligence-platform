"""Bound network inputs before parsing; optional shared-key authentication."""

import asyncio
import hmac
import logging
from time import monotonic

from starlette.responses import JSONResponse

from issue_intelligence_platform.core.config import settings
from issue_intelligence_platform.core.identity import (
    AuthenticationError,
    authenticate,
    permitted,
)

logger = logging.getLogger("issue_intelligence.security")


class SecurityMiddleware:
    def __init__(self, app):
        self.app = app
        self.window = 0.0
        self.count = 0

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        path = scope["path"]
        protected = path.startswith("/api/") or path in {
            "/process",
            "/docs",
            "/redoc",
            "/openapi.json",
        }
        headers = dict(scope.get("headers", []))

        async def reject(code, detail, headers=None):
            logger.warning("security_request_rejected", extra={"status_code": code})
            await JSONResponse({"detail": detail}, status_code=code, headers=headers)(
                scope, receive, send
            )

        if protected and settings.api_auth_mode == "oidc":
            try:
                identity = await asyncio.to_thread(
                    authenticate,
                    headers.get(b"authorization", b""),
                    issuer=settings.jwt_issuer,
                    audience=settings.jwt_audience,
                    jwks_file=settings.jwt_jwks_file,
                )
            except AuthenticationError:
                return await reject(
                    401, "Authentication required", {"WWW-Authenticate": "Bearer"}
                )
            if not permitted(identity, path, scope["method"]):
                return await reject(403, "Insufficient permission")
            scope.setdefault("state", {})["identity"] = identity
        elif protected and settings.api_key:
            supplied = headers.get(b"x-api-key", b"")
            if not hmac.compare_digest(supplied, settings.api_key.encode()):
                return await reject(401, "Authentication required")
        if protected and settings.api_requests_per_minute:
            now = monotonic()
            if now - self.window >= 60:
                self.window, self.count = now, 0
            if self.count >= settings.api_requests_per_minute:
                return await reject(429, "Rate limit exceeded", {"Retry-After": "60"})
            self.count += 1
        if scope["method"] in {"POST", "PUT", "PATCH"}:
            limit = settings.api_max_body_bytes
            try:
                declared = int(headers.get(b"content-length", b"0"))
            except ValueError:
                return await reject(400, "Invalid Content-Length")
            if declared < 0:
                return await reject(400, "Invalid Content-Length")
            if declared > limit:
                return await reject(413, "Request too large")
            body = bytearray()
            try:
                async with asyncio.timeout(10):
                    while True:
                        message = await receive()
                        if message["type"] == "http.disconnect":
                            return
                        body.extend(message.get("body", b""))
                        if len(body) > limit:
                            return await reject(413, "Request too large")
                        if not message.get("more_body", False):
                            break
            except TimeoutError:
                return await reject(408, "Request body timed out")
            original_receive = receive
            delivered = False

            async def replay():
                nonlocal delivered
                if delivered:
                    return await original_receive()
                delivered = True
                return {"type": "http.request", "body": bytes(body), "more_body": False}

            receive = replay

        async def secure_send(message):
            if message["type"] == "http.response.start":
                message.setdefault("headers", []).extend(
                    [
                        (b"x-content-type-options", b"nosniff"),
                        (b"x-frame-options", b"DENY"),
                        (b"referrer-policy", b"no-referrer"),
                        (b"cache-control", b"no-store"),
                    ]
                )
            await send(message)

        await self.app(scope, receive, secure_send)
