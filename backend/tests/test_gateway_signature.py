"""Every user route requires the gateway signature; identity comes only from what it covers.

Synthetic tenants and users only.
"""

import time

import pytest
from flask import Flask, g, jsonify

from app import auth_middleware as am
from app.cadastral_api import app as module_app
from gateway_auth import signature, signed, user_token


@pytest.fixture
def probe():
    """A minimal app with one protected route that echoes the resolved identity."""
    app = Flask('probe')

    @app.route('/api/cadastral-api/whoami')
    @am.require_auth
    def whoami():
        return jsonify({'tenant': g.tenant_id, 'user': g.user_id})

    return app.test_client()


URL = '/api/cadastral-api/whoami'


def test_no_signature_with_a_made_up_token_is_401(probe):
    r = probe.get(URL, headers={'X-Tenant-ID': 'tenant-b', 'Authorization': f'Bearer {user_token("x", "tenant-b")}'})
    assert r.status_code == 401


def test_no_signature_and_no_token_is_401(probe):
    assert probe.get(URL, headers={'X-Tenant-ID': 'tenant-b'}).status_code == 401


def test_signature_made_with_another_key_is_401(probe):
    token = user_token('user-1', 'tenant-a')
    bad = signature(token, 'tenant-a', secret='some-other-key')
    r = probe.get(URL, headers={'X-Tenant-ID': 'tenant-a', 'Authorization': f'Bearer {token}', 'X-Auth-Signature': bad})
    assert r.status_code == 401


def test_a_signature_for_one_tenant_does_not_open_another(probe):
    h = signed('tenant-a')
    h['X-Tenant-ID'] = 'tenant-b'
    assert probe.get(URL, headers=h).status_code == 401


def test_a_signature_for_one_token_does_not_cover_another(probe):
    h = signed('tenant-a', sub='user-1')
    h['Authorization'] = f'Bearer {user_token("someone-else", "tenant-a")}'
    assert probe.get(URL, headers=h).status_code == 401


def test_an_old_signature_is_401(probe):
    token = user_token('user-1', 'tenant-a')
    old = signature(token, 'tenant-a', ts=int(time.time()) - 301)
    r = probe.get(URL, headers={'X-Tenant-ID': 'tenant-a', 'Authorization': f'Bearer {token}', 'X-Auth-Signature': old})
    assert r.status_code == 401


def test_malformed_signature_is_401(probe):
    h = signed('tenant-a')
    h['X-Auth-Signature'] = 'not-a-signature'
    assert probe.get(URL, headers=h).status_code == 401


def test_missing_tenant_is_401(probe):
    h = signed('tenant-a')
    del h['X-Tenant-ID']
    assert probe.get(URL, headers=h).status_code == 401


def test_a_signed_token_that_is_not_a_jwt_is_401(probe):
    r = probe.get(URL, headers={'X-Tenant-ID': 'tenant-a', 'Authorization': 'Bearer opaque',
                                'X-Auth-Signature': signature('opaque', 'tenant-a')})
    assert r.status_code == 401


def test_good_signature_passes_and_the_user_is_the_signed_token_subject(probe):
    h = signed('tenant-a', sub='user-1', user_header='spoofed-user')
    r = probe.get(URL, headers=h)
    assert r.status_code == 200
    assert r.get_json() == {'tenant': 'tenant-a', 'user': 'user-1'}  # never the unsigned X-User-ID


def test_a_service_call_signed_over_an_empty_token_is_a_service_identity(probe):
    r = probe.get(URL, headers=signed('tenant-a', sub=None, user_header='someone-unsigned'))
    assert r.status_code == 200
    assert r.get_json() == {'tenant': 'tenant-a', 'user': 'service:platform'}  # X-User-ID is unsigned


@pytest.mark.parametrize('spelling', ['+{ts}', ' {ts}', '0{ts}', '{ts} ', '\u0661{ts}', '-{ts}', ''])
def test_only_the_canonical_timestamp_spelling_verifies(probe, spelling):
    token = user_token('user-1', 'tenant-a')
    ts = int(time.time())
    raw = spelling.format(ts=ts)
    import hashlib
    import hmac as _hmac
    import os
    sig = _hmac.new(os.environ['HMAC_SECRET'].encode(), f'{token}|tenant-a|{int(ts)}'.encode(),
                    hashlib.sha256).hexdigest()
    r = probe.get(URL, headers={'X-Tenant-ID': 'tenant-a', 'Authorization': f'Bearer {token}',
                                'X-Auth-Signature': f'{sig}:{raw}'})
    assert r.status_code == 401


def test_a_signed_but_expired_token_is_401(probe):
    import jwt
    token = jwt.encode({'sub': 'user-1', 'exp': int(time.time()) - 10}, 'k' * 32, algorithm='HS256')
    r = probe.get(URL, headers={'X-Tenant-ID': 'tenant-a', 'Authorization': f'Bearer {token}',
                                'X-Auth-Signature': signature(token, 'tenant-a')})
    assert r.status_code == 401


def test_non_ascii_headers_are_401_not_500(probe):
    h = signed('tenant-a')
    h['X-Auth-Signature'] = 'é' * 64 + ':1'
    assert probe.get(URL, headers=h).status_code == 401


def test_module_user_route_refuses_an_unsigned_request():
    client = module_app.test_client()
    r = client.get('/api/cadastral-api/parcels/p1/sigpac',
                   headers={'X-Tenant-ID': 'tenant-a', 'Authorization': f'Bearer {user_token()}'})
    assert r.status_code == 401


# ---- startup ----

def test_startup_refuses_an_empty_secret(monkeypatch):
    monkeypatch.setenv('HMAC_SECRET', '')
    with pytest.raises(RuntimeError, match='HMAC_SECRET'):
        am.assert_configured()


def test_startup_refuses_the_signature_switched_off(monkeypatch):
    monkeypatch.setenv('REQUIRE_HMAC_SIGNATURE', 'false')
    with pytest.raises(RuntimeError, match='REQUIRE_HMAC_SIGNATURE'):
        am.assert_configured()


def test_startup_refuses_a_blank_secret(monkeypatch):
    monkeypatch.setenv('HMAC_SECRET', '   ')
    with pytest.raises(RuntimeError, match='HMAC_SECRET'):
        am.assert_configured()


@pytest.mark.parametrize('value', ['/', '/api/', '/health,/readyz,/orion/,/api/cadastral-api'])
def test_startup_refuses_changed_public_paths(monkeypatch, value):
    monkeypatch.setenv('SKIP_AUTH_PREFIXES', value)
    with pytest.raises(RuntimeError, match='SKIP_AUTH_PREFIXES'):
        am.assert_configured()


def test_startup_accepts_the_default_public_paths_spelled_out(monkeypatch):
    monkeypatch.setenv('SKIP_AUTH_PREFIXES', '/health,/readyz,/orion/')
    am.assert_configured()


def test_startup_accepts_a_configured_secret():
    am.assert_configured()


def test_an_empty_secret_never_validates(monkeypatch):
    monkeypatch.setenv('HMAC_SECRET', '')
    assert am._validate_hmac('abc:1', '', 'tenant-a') is False


def test_an_unsigned_parcel_creation_is_refused_before_anything_is_written(monkeypatch):
    # The screen sends a parcel creation again after a 401 and a renewal. That is safe only because a 401 comes
    # before the route does anything: nothing is looked up, and no parcel is asked for.
    from app import sigpac_routes
    calls = []
    monkeypatch.setattr(sigpac_routes, 'em_create_parcel', lambda *a, **k: calls.append('create') or 'p-1')
    monkeypatch.setattr(sigpac_routes, '_tenant_parcels', lambda *a, **k: calls.append('read') or [])
    client = module_app.test_client()
    r = client.post('/api/cadastral-api/sigpac/parcels', json={'references': ['31:1:0:0:1:2:9']},
                    headers={'X-Tenant-ID': 'tenant-a', 'Authorization': f'Bearer {user_token()}'})
    assert r.status_code == 401
    assert calls == []
