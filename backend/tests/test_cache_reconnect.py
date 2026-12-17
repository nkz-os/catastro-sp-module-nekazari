"""The cache starts working when Redis arrives after the service."""
import redis

from app.cache_service import CadastralCache


class _LateRedis:
    def __init__(self):
        self.up = False
        self.store = {}

    def _check(self):
        if not self.up:
            raise redis.ConnectionError("refused")

    def ping(self):
        self._check()

    def get(self, key):
        self._check()
        return self.store.get(key)

    def setex(self, key, _ttl, value):
        self._check()
        self.store[key] = value


def test_cache_recovers_when_redis_comes_up_late(monkeypatch):
    server = _LateRedis()
    monkeypatch.setattr(redis, "from_url", lambda *a, **k: server)
    cache = CadastralCache("redis://cache:6379/0")

    assert cache.get_geometry("REF") is None
    assert cache.set_geometry("REF", {"type": "Point"}) is False

    server.up = True
    assert cache.is_available
    assert cache.set_geometry("REF", {"type": "Point"}) is True
    assert cache.get_geometry("REF") == {"type": "Point"}


def test_unusable_url_disables_the_cache():
    cache = CadastralCache("not-a-redis-url")
    assert not cache.is_available
    assert cache.get_geometry("REF") is None
