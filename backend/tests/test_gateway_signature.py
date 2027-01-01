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
    r = probe.get(URL, headers=signed('tenant-a', sub=None, user_header='entity-manager'))
    assert r.status_code == 200
    assert r.get_json() == {'tenant': 'tenant-a', 'user': 'service:entity-manager'}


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


def test_startup_accepts_a_configured_secret():
    am.assert_configured()


def test_an_empty_secret_never_validates(monkeypatch):
    monkeypatch.setenv('HMAC_SECRET', '')
    assert am._validate_hmac('abc:1', '', 'tenant-a') is False
