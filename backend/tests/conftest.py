"""Test environment: the gateway signature is mandatory, so tests sign like the gateway does."""

import os

# Before any app import: the app refuses to start without it.
os.environ.setdefault('HMAC_SECRET', 'unit-test-hmac-secret')
os.environ.setdefault('REQUIRE_HMAC_SIGNATURE', 'true')
