"""API gateway concerns: authentication (JWT / OIDC), authorization (tenant + role) and rate limiting."""
from __future__ import annotations

import logging
from dataclasses import dataclass

import jwt
from fastapi import Depends, HTTPException, Request
from jwt import PyJWKClient

from . import metrics
from .cache import Cache
from .config import Settings

log = logging.getLogger("jobsched.auth")
READ_ROLES = frozenset({"viewer", "submitter", "admin"})
WRITE_ROLES = frozenset({"submitter", "admin"})


@dataclass(frozen=True)
class Principal:
    sub: str
    tenant: str
    roles: frozenset


class Authenticator:
    """Verifies bearer tokens. Claims used: sub, exp, aud, tenant (the tenant id) and roles (viewer|submitter|admin).
    The signing key comes from an OIDC JWKS endpoint, a PEM public key, or a shared secret (dev/test only)."""

    def __init__(self, s: Settings):
        if not (s.jwt_secret or s.jwt_public_key or s.jwt_jwks_url):
            raise RuntimeError("no JWT verification key configured (set JOBSCHED_JWT_JWKS_URL, _JWT_PUBLIC_KEY or _JWT_SECRET)")
        self.s = s
        self.algorithms = [a.strip() for a in s.jwt_algorithms.split(",")]
        self.jwks = PyJWKClient(s.jwt_jwks_url, cache_keys=True) if s.jwt_jwks_url else None

    def verify(self, token: str) -> Principal:
        try:
            key = self.jwks.get_signing_key_from_jwt(token).key if self.jwks else (self.s.jwt_public_key or self.s.jwt_secret)
            claims = jwt.decode(token, key, algorithms=self.algorithms, audience=self.s.jwt_audience,
                                issuer=self.s.jwt_issuer or None, options={"require": ["exp", "sub", "aud"]})
        except jwt.PyJWTError as e:
            raise HTTPException(401, f"invalid token: {e}", headers={"WWW-Authenticate": "Bearer"})
        tenant, roles = claims.get("tenant"), claims.get("roles") or []
        if not isinstance(tenant, str) or not tenant or not isinstance(roles, list):
            raise HTTPException(401, "token has no tenant / roles claim", headers={"WWW-Authenticate": "Bearer"})
        return Principal(sub=str(claims["sub"]), tenant=tenant, roles=frozenset(map(str, roles)))


def bearer(request: Request) -> str:
    h = request.headers.get("authorization", "")
    scheme, _, token = h.partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise HTTPException(401, "missing bearer token", headers={"WWW-Authenticate": "Bearer"})
    return token


def make_dependencies(s: Settings, auth: Authenticator, cache: Cache):
    def principal(request: Request) -> Principal:
        p = auth.verify(bearer(request))
        write = request.method not in ("GET", "HEAD", "OPTIONS")
        # rate limit per tenant and class, shared by every API replica through Redis (token bucket in Lua)
        try:
            ok, retry, remaining = cache.rate_limit(p.tenant, "write" if write else "read",
                                                    s.rate_limit_write_per_min if write else s.rate_limit_read_per_min)
        except Exception as e:   # noqa: BLE001 - fail open: a Redis outage must not take the API down
            log.warning("rate limiter unavailable, allowing request: %s", e)
            ok, retry, remaining = True, 0.0, -1.0
        if not ok:
            metrics.RATE_LIMITED.labels(p.tenant).inc()
            raise HTTPException(429, "rate limit exceeded", headers={"Retry-After": str(max(1, int(retry + 0.999)))})
        request.state.rate_remaining = remaining
        return p

    def reader(p: Principal = Depends(principal)) -> Principal:
        if not p.roles & READ_ROLES:
            raise HTTPException(403, "this token has no role that can read jobs")
        return p

    def writer(p: Principal = Depends(principal)) -> Principal:
        if not p.roles & WRITE_ROLES:
            raise HTTPException(403, "this token is read-only (needs the submitter or admin role)")
        return p

    return reader, writer
