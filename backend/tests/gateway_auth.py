"""Build request headers the way the platform gateway does (synthetic identities only)."""

import hashlib
import hmac
import os
import time

import jwt


def user_token(sub: str = 'user-1', tenant: str = 'tenant-a') -> str:
    """A JWT-shaped token; the gateway validated it upstream, the module only reads its claims."""
    return jwt.encode({'sub': sub, 'tenant_id': tenant, 'exp': int(time.time()) + 600},
                      'not-the-keycloak-key', algorithm='HS256')


def signature(token: str, tenant: str, *, secret: str | None = None, ts: int | None = None) -> str:
    ts = int(time.time()) if ts is None else ts
    key = (os.environ['HMAC_SECRET'] if secret is None else secret).encode()
    sig = hmac.new(key, f'{token}|{tenant}|{ts}'.encode(), hashlib.sha256).hexdigest()
    return f'{sig}:{ts}'


def signed(tenant: str = 'tenant-a', *, sub: str | None = 'user-1', user_header: str | None = None) -> dict:
    """Headers for a signed call. sub=None: a platform service call signed over an empty token."""
    headers = {'X-Tenant-ID': tenant}
    token = user_token(sub, tenant) if sub is not None else ''
    if token:
        headers['Authorization'] = f'Bearer {token}'
    headers['X-Auth-Signature'] = signature(token, tenant)
    if user_header is not None:
        headers['X-User-ID'] = user_header
    return headers
