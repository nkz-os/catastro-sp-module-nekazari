#!/usr/bin/env python3
# =============================================================================
# Authentication Middleware for Catastro Spain Module
# =============================================================================
# Every user route requires the gateway's X-Auth-Signature (HMAC over the
# exact bearer token and tenant, canonical platform format). No signature, or
# a signature that does not verify, is a 401, with or without a token.
#
# Identity comes only from what the signature covers: the tenant is the signed
# X-Tenant-ID; the user is the `sub` of the signed token (the gateway validated
# that exact token before signing it, so its claims are read without a second
# JWKS check). A call signed over an empty token is a platform service.
#
# HMAC_SECRET is mandatory: assert_configured() stops the process at startup
# when it is empty or when REQUIRE_HMAC_SIGNATURE is anything but "true".

import os
import hashlib
import hmac
import logging
import re
import time
from functools import wraps

from flask import request, jsonify, g

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
def _secret() -> str:
    return os.getenv('HMAC_SECRET', '')


def assert_configured() -> None:
    """Stop the process when the gateway signature cannot be checked (never run open)."""
    if not _secret().strip():
        logger.critical('HMAC_SECRET is empty: refusing to start (gateway signatures cannot be verified)')
        raise RuntimeError('HMAC_SECRET is required')
    override = os.getenv('SKIP_AUTH_PREFIXES')
    if override is not None and _parse_prefixes(override) != SKIP_AUTH_PREFIXES:
        logger.critical('SKIP_AUTH_PREFIXES=%r: refusing to start (the public paths are fixed)', override)
        raise RuntimeError('SKIP_AUTH_PREFIXES cannot be changed')
    flag = os.getenv('REQUIRE_HMAC_SIGNATURE', 'true').strip().lower()
    if flag != 'true':
        logger.critical('REQUIRE_HMAC_SIGNATURE=%r: refusing to start (the signature is always required)', flag)
        raise RuntimeError('REQUIRE_HMAC_SIGNATURE must be true')


# ---------------------------------------------------------------------------
# Public-prefix check
# ---------------------------------------------------------------------------
# Endpoints starting with these prefixes skip require_auth (they carry their own checks).
# Fixed in code: an environment override could open every route, so assert_configured refuses one.


def _parse_prefixes(value: str) -> tuple:
    return tuple(p.strip() for p in value.split(',') if p.strip())


SKIP_AUTH_PREFIXES = ('/health', '/readyz', '/orion/')


def _should_skip_auth(path: str) -> bool:
    """Return True if *path* starts with any SKIP_AUTH_PREFIXES prefix."""
    return path.startswith(SKIP_AUTH_PREFIXES)


# ---------------------------------------------------------------------------
# HMAC helpers — canonical format (aligned with keycloak_auth.py)
#
# Platform-wide HMAC format (MANDATORY):
#   Internal payload: {data}|{tenant_id}|{timestamp}   (pipe-separated)
#   Output:           {HMAC-SHA256 hexdigest}:{timestamp} (colon-separated, sig first)
#   Algorithm:        HMAC-SHA256, full hex digest (64 chars), NO truncation
#   Verification:     hmac.compare_digest() + timestamp window (5 min)
#
# See services/common/keycloak_auth.py for the canonical reference.
# ---------------------------------------------------------------------------


def _generate_timestamped_signature(token: str, tenant_id: str, timestamp: int) -> str:
    """Generate HMAC-SHA256 signature for given token+tenant+timestamp."""
    secret = _secret()
    if not secret:
        return ''
    # Pipe separator matches keycloak_auth.py
    payload = f'{token}|{tenant_id}|{timestamp}'
    return hmac.new(
        secret.encode(),
        payload.encode(),
        hashlib.sha256,
    ).hexdigest()


def generate_hmac_signature(token: str, tenant_id: str) -> str:
    """Generate an HMAC-SHA256 signature for a token + tenant pair.

    Canonical platform format (mirrors keycloak_auth.py:generate_hmac_signature):
      payload  = {token}|{tenant_id}|{timestamp}
      output   = {hexdigest}:{timestamp}

    Returns:
        Empty string if HMAC_SECRET not configured, else "{sig}:{timestamp}".
    """
    if not _secret():
        return ''
    timestamp = int(time.time())
    sig = _generate_timestamped_signature(token, tenant_id, timestamp)
    return f'{sig}:{timestamp}'


_TIMESTAMP = re.compile(r'[1-9][0-9]{0,19}')  # ASCII epoch seconds, as the gateway writes them


def _validate_hmac(signature: str, token: str, tenant_id: str) -> bool:
    """Validate an HMAC signature against the canonical platform format.

    Parses "{sig}:{timestamp}", verifies HMAC and checks timestamp is
    within 5-minute window (matching keycloak_auth.py:verify_hmac_signature).

    False when anything is missing or does not verify; never True by default.
    """
    if not _secret() or not signature:
        return False

    try:
        parts = signature.split(':')
        if len(parts) != 2:
            logger.warning('Invalid HMAC signature format (expected sig:ts)')
            return False

        provided_sig, timestamp_str = parts
        if not _TIMESTAMP.fullmatch(timestamp_str):
            logger.warning('Invalid HMAC signature timestamp')
            return False
        timestamp = int(timestamp_str)

        # Check 5-minute window
        if abs(int(time.time()) - timestamp) > 300:
            logger.warning('HMAC signature timestamp outside 5min window')
            return False

        expected = _generate_timestamped_signature(token, tenant_id, timestamp)
        return hmac.compare_digest(provided_sig.encode(), expected.encode())

    except (ValueError, IndexError, UnicodeEncodeError) as e:
        logger.warning('HMAC validation error: %s', e)
        return False


# ---------------------------------------------------------------------------
# Require-auth decorator
# ---------------------------------------------------------------------------

def require_auth(f):
    """
    Authentication decorator for Flask routes.

    Validates, for every path outside SKIP_AUTH_PREFIXES:
      1. X-Tenant-ID header (mandatory)
      2. X-Auth-Signature over the bearer token (or "" for a service call) and that tenant
         (mandatory, always: no signature or a bad one is 401, token or not)

    Stores in Flask *g*: g.tenant_id (signed header), g.user_id (`sub` of the signed token,
    or ``service:<caller>`` for a call signed over an empty token), g.current_user (claims).
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        # ---- Skip auth for public endpoints (their own checks: /orion/* verify_notification) ----
        path = request.path
        if _should_skip_auth(path):
            logger.debug('Skipping auth for public path: %s', path)
            return f(*args, **kwargs)

        tenant_id = request.headers.get('X-Tenant-ID', '')
        signature = request.headers.get('X-Auth-Signature', '')
        bearer = _get_bearer_token()

        if not tenant_id:
            logger.warning('Missing X-Tenant-ID')
            return jsonify({'error': 'Missing X-Tenant-ID'}), 401

        # ---- Gateway signature: always required ----
        if not _validate_hmac(signature, bearer, tenant_id):
            logger.warning('Missing or invalid X-Auth-Signature for tenant %s', tenant_id)
            return jsonify({'error': 'Missing or invalid signature'}), 401

        # ---- Identity, only from what the signature covers ----
        current_user = None
        if bearer:
            import jwt as pyjwt

            try:
                # The signature covers this exact token: the gateway validated it before signing.
                current_user = pyjwt.decode(
                    bearer,
                    options={'verify_signature': False, 'verify_exp': True},
                )
            except Exception:  # noqa: BLE001 - the gateway only signs JWTs
                logger.warning('Signed token is not a valid JWT for tenant %s', tenant_id)
                return jsonify({'error': 'Invalid token'}), 401
            user_id = current_user.get('sub')
            if not isinstance(user_id, str) or not user_id:
                return jsonify({'error': 'Invalid token'}), 401
        else:
            # Signed over an empty token: a platform service holding HMAC_SECRET. X-User-ID is not
            # signed, so it never names the caller.
            user_id = 'service:platform'

        g.current_user = current_user
        g.tenant_id = tenant_id
        g.user_id = user_id

        logger.info('Auth OK: tenant=%s user=%s', g.tenant_id, g.user_id)
        return f(*args, **kwargs)

    return decorated_function


# ---------------------------------------------------------------------------
# Helpers for route handlers
# ---------------------------------------------------------------------------

def _get_bearer_token() -> str:
    """The token the gateway forwards and signs (Authorization: Bearer), or ""."""
    auth_header = request.headers.get('Authorization', '')
    if auth_header.startswith('Bearer '):
        return auth_header.split(' ', 1)[1].strip()
    return ''


def get_current_user():
    """Return current user dict from Flask g, or None."""
    return getattr(g, 'current_user', None)


def get_current_tenant():
    """Return tenant ID from Flask g, or None."""
    return getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None)
