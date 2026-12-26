from __future__ import annotations

import asyncio
import fnmatch
import sys
import time
import urllib.parse
from collections.abc import AsyncIterator, Callable, Coroutine
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app"))

import main


class FakeAsyncRedis:
    """In-memory async Redis fake implementing AsyncRedisProtocol."""

    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.strings: dict[str, str] = {}
        self.zsets: dict[str, dict[str, float]] = {}
        self.ttls: dict[str, int] = {}
        self.closed = False

    async def zremrangebyscore(self, name: str, min: float, max: float) -> int:
        zset = self.zsets.get(name, {})
        to_remove = [k for k, score in zset.items() if min <= score <= max]
        for k in to_remove:
            del zset[k]
        return len(to_remove)

    async def zcard(self, name: str) -> int:
        return len(self.zsets.get(name, {}))

    async def zadd(self, name: str, mapping: dict[str, float]) -> int:
        zset = self.zsets.setdefault(name, {})
        added = 0
        for member, score in mapping.items():
            if member not in zset:
                added += 1
            zset[member] = score
        return added

    async def hlen(self, name: str) -> int:
        return len(self.hashes.get(name, {}))

    async def hkeys(self, name: str) -> list[str]:
        return list(self.hashes.get(name, {}).keys())

    async def hdel(self, name: str, *keys: str) -> int:
        mapping = self.hashes.get(name)
        if mapping is None:
            return 0
        removed = 0
        for key in keys:
            if key in mapping:
                del mapping[key]
                removed += 1
        return removed

    async def hgetall(self, name: str) -> dict[str, str]:
        return dict(self.hashes.get(name, {}))

    async def hset(self, name: str, key: str, value: str) -> int:
        mapping = self.hashes.setdefault(name, {})
        is_new = key not in mapping
        mapping[key] = value
        return 1 if is_new else 0

    async def incr(self, name: str) -> int:
        current = int(self.strings.get(name, "0")) + 1
        self.strings[name] = str(current)
        return current

    async def expire(self, name: str, time: int) -> bool:
        self.ttls[name] = time
        return True

    async def get(self, name: str) -> str | None:
        return self.strings.get(name)

    async def delete(self, *names: str) -> int:
        removed = 0
        for name in names:
            if name in self.hashes:
                del self.hashes[name]
                removed += 1
            if name in self.strings:
                del self.strings[name]
                removed += 1
            if name in self.zsets:
                del self.zsets[name]
                removed += 1
        return removed

    async def exists(self, *names: str) -> int:
        return sum(
            1
            for name in names
            if name in self.hashes or name in self.strings or name in self.zsets
        )

    async def scan_iter(self, match: str | None = None) -> AsyncIterator[str]:
        all_keys = list(
            set(self.hashes.keys()) | set(self.strings.keys()) | set(self.zsets.keys())
        )
        for key in all_keys:
            if match is None or fnmatch.fnmatch(key, match):
                yield key

    async def aclose(self) -> None:
        self.closed = True


class TrackingAsyncByteStream(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            yield chunk

    async def aclose(self) -> None:
        self.closed = True


def _seed_cache(
    redis: FakeAsyncRedis,
    entries: list[tuple[str, str, float]],
) -> None:
    for image_id, raw_url, ts in entries:
        redis.hashes.setdefault(main.CACHE_KEY, {})[image_id] = f"{raw_url},{ts}"


def _make_settings(**overrides: object) -> main.Settings:
    base = main.Settings(
        unsplash_access_key="test-key",
        cache_size=10,
        replace_count_per_hour=2,
        hours_to_live=1.0,
        max_calls_per_hour=5,
        unsplash_query="landscape",
        debug_mode=False,
    )
    return main.Settings(
        unsplash_access_key=str(
            overrides.get("unsplash_access_key", base.unsplash_access_key)
        ),
        redis_host=str(overrides.get("redis_host", base.redis_host)),
        redis_port=int(str(overrides.get("redis_port", base.redis_port))),
        cache_size=int(str(overrides.get("cache_size", base.cache_size))),
        replace_count_per_hour=int(
            str(overrides.get("replace_count_per_hour", base.replace_count_per_hour))
        ),
        hours_to_live=float(str(overrides.get("hours_to_live", base.hours_to_live))),
        max_calls_per_hour=int(
            str(overrides.get("max_calls_per_hour", base.max_calls_per_hour))
        ),
        unsplash_query=str(overrides.get("unsplash_query", base.unsplash_query)),
        debug_mode=bool(overrides.get("debug_mode", base.debug_mode)),
    )


MockHandler = (
    Callable[[httpx.Request], httpx.Response]
    | Callable[[httpx.Request], Coroutine[None, None, httpx.Response]]
)


def _make_client_and_service(
    handler: MockHandler,
    redis: FakeAsyncRedis | None = None,
    settings: main.Settings | None = None,
) -> tuple[main.ProxyService, FakeAsyncRedis, httpx.AsyncClient]:
    fake_redis = redis if redis is not None else FakeAsyncRedis()
    cfg = settings if settings is not None else _make_settings()
    transport = httpx.MockTransport(handler)
    http_client = httpx.AsyncClient(transport=transport, follow_redirects=True)
    service = main.ProxyService(cfg, fake_redis, http_client)
    return service, fake_redis, http_client


@pytest_asyncio.fixture(autouse=True)
async def clear_dependency_overrides() -> AsyncIterator[None]:
    yield
    main.app.dependency_overrides.clear()


# --- Pure helper tests ---


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (100, 480),
        (480, 480),
        (481, 640),
        (1000, 1080),
        (1920, 1920),
        (2000, 2048),
        (2560, 2560),
        (3840, 3840),
        (5000, 3840),
    ],
)
def test_snap_dimension_boundaries(raw: int, expected: int) -> None:
    assert main.snap_dimension(raw) == expected


@pytest.mark.parametrize(
    ("accept", "explicit", "expected"),
    [
        (None, None, main.ImageFormat.JPG),
        ("", None, main.ImageFormat.JPG),
        ("image/jpeg, */*;q=0.8", None, main.ImageFormat.JPG),
        ("image/jpeg;q=1.0, image/webp;q=0.5", None, main.ImageFormat.JPG),
        ("image/avif;q=0, image/webp;q=0.5, image/jpeg;q=0.8", None, main.ImageFormat.JPG),
        ("image/jpeg;q=0.8, image/webp;q=0.8", None, main.ImageFormat.WEBP),
        ("image/webp, */*;q=0.8", None, main.ImageFormat.WEBP),
        ("image/avif, image/webp, */*;q=0.8", None, main.ImageFormat.AVIF),
        ("image/avif;q=0.8, image/webp;q=0.9", None, main.ImageFormat.WEBP),
        ("image/avif;q=0.8, image/webp;q=0.8", None, main.ImageFormat.AVIF),
        ("image/avif;q=0, image/webp;q=0.8, */*;q=0.5", None, main.ImageFormat.WEBP),
        ("image/avif;q=0, image/webp;q=0, image/jpeg", None, main.ImageFormat.JPG),
        ("image/avif;q=invalid, image/webp;q=0.5", None, main.ImageFormat.AVIF),
        ("image/avif, image/webp", main.ImageFormat.JPG, main.ImageFormat.JPG),
        ("image/jpeg", main.ImageFormat.WEBP, main.ImageFormat.WEBP),
    ],
)
def test_negotiate_image_format(
    accept: str | None,
    explicit: main.ImageFormat | None,
    expected: main.ImageFormat,
) -> None:
    assert main.negotiate_image_format(accept, explicit) == expected


def test_build_cdn_image_url_merges_without_duplicates() -> None:
    base = "https://images.unsplash.com/photo-1?ixid=abc123&w=9999&h=9999&fit=min&q=10&fm=png"
    spec = main.ImageSpec(w=960, h=600, q=75, fit="crop")
    built = main.build_cdn_image_url(base, spec, main.ImageFormat.WEBP)
    parsed = urllib.parse.urlsplit(built)
    qs = urllib.parse.parse_qs(parsed.query)
    assert qs == {
        "ixid": ["abc123"],
        "w": ["960"],
        "h": ["600"],
        "fit": ["crop"],
        "q": ["75"],
        "fm": ["webp"],
    }


def test_build_cdn_image_url_omits_unset_height() -> None:
    base = "https://images.unsplash.com/photo-2?ixid=xyz&h=1080"
    spec = main.ImageSpec(w=1280, h=None, q=80, fit="max")
    built = main.build_cdn_image_url(base, spec, main.ImageFormat.AVIF)
    qs = urllib.parse.parse_qs(urllib.parse.urlsplit(built).query)
    assert qs == {
        "ixid": ["xyz"],
        "w": ["1280"],
        "fit": ["max"],
        "q": ["80"],
        "fm": ["avif"],
    }


def test_settings_from_env_requires_access_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("UNSPLASH_ACCESS_KEY", raising=False)
    monkeypatch.setattr(main, "load_dotenv", lambda: False)
    with pytest.raises(ValueError, match="UNSPLASH_ACCESS_KEY"):
        main.Settings.from_env()


# --- Endpoint preset, snapping, format, Sakurairo & CORS tests ---


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("path", "expected_w", "expected_h", "expected_q"),
    [
        ("/random/card", "960", "600", "75"),
        ("/random/mobile", "1080", "1920", "75"),
        ("/random/tablet", "2048", "1536", "80"),
        ("/random/desktop", "1920", "1080", "80"),
        ("/random/4k", "3840", "2160", "80"),
    ],
)
async def test_preset_endpoints(
    path: str, expected_w: str, expected_h: str, expected_q: str
) -> None:
    seen_urls: list[str] = []
    streams: list[TrackingAsyncByteStream] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        stream = TrackingAsyncByteStream([b"img-bytes"])
        streams.append(stream)
        return httpx.Response(
            200,
            headers={"Content-Type": "image/avif"},
            stream=stream,
        )

    redis = FakeAsyncRedis()
    now = time.time()
    _seed_cache(
        redis,
        [
            ("id1", "https://images.unsplash.com/photo-1?ixid=one", now),
            ("id2", "https://images.unsplash.com/photo-2?ixid=two", now),
        ],
    )
    service, _, upstream_client = _make_client_and_service(
        handler, redis=redis, settings=_make_settings(cache_size=2)
    )
    main.app.dependency_overrides[main.get_proxy_service] = lambda: service

    try:
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            resp = await client.get(
                path, headers={"Accept": "image/avif, image/webp, */*;q=0.8"}
            )
    finally:
        await service.close()
        assert upstream_client.is_closed

    assert resp.status_code == 200
    assert resp.content == b"img-bytes"
    assert resp.headers["content-type"] == "image/avif"
    vary_tokens = {token.strip().lower() for token in resp.headers["vary"].split(",")}
    assert "accept" in vary_tokens
    assert resp.headers["cache-control"] == "no-store"
    assert len(seen_urls) == 1
    qs = urllib.parse.parse_qs(urllib.parse.urlsplit(seen_urls[0]).query)
    assert qs["w"] == [expected_w]
    assert qs["h"] == [expected_h]
    assert qs["q"] == [expected_q]
    assert qs["fit"] == ["crop"]
    assert qs["fm"] == ["avif"]
    assert streams[0].closed is True


@pytest.mark.asyncio
async def test_sakurairo_cache_buster_and_parameter_snapping() -> None:
    seen_urls: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        return httpx.Response(
            200,
            headers={"Content-Type": "image/webp"},
            stream=TrackingAsyncByteStream([b"ok"]),
        )

    redis = FakeAsyncRedis()
    now = time.time()
    _seed_cache(
        redis,
        [
            ("a", "https://images.unsplash.com/photo-a?ixid=1", now),
            ("b", "https://images.unsplash.com/photo-b?ixid=2", now),
        ],
    )
    service, _, _ = _make_client_and_service(
        handler, redis=redis, settings=_make_settings(cache_size=2)
    )
    main.app.dependency_overrides[main.get_proxy_service] = lambda: service

    try:
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            r1 = await client.get(
                "/random/card?42", headers={"Accept": "image/webp"}
            )
            r2 = await client.get(
                "/random?preset=card&w=1000&42", headers={"Accept": "image/webp"}
            )
            r3 = await client.get(
                "/random?w=700&h=500&fm=jpg&q=85",
                headers={"Accept": "image/avif,image/webp"},
            )
            r4 = await client.get("/random?w=9999")
    finally:
        await service.close()

    assert r1.status_code == 200
    assert r2.status_code == 200
    assert r3.status_code == 200
    assert r4.status_code == 422

    qs1 = urllib.parse.parse_qs(urllib.parse.urlsplit(seen_urls[0]).query)
    assert (qs1["w"], qs1["h"], qs1["fit"], qs1["fm"]) == (
        ["960"],
        ["600"],
        ["crop"],
        ["webp"],
    )
    qs2 = urllib.parse.parse_qs(urllib.parse.urlsplit(seen_urls[1]).query)
    assert qs2["w"] == ["1080"]
    assert "h" not in qs2
    assert qs2["fit"] == ["max"]
    assert qs2["q"] == ["75"]
    qs3 = urllib.parse.parse_qs(urllib.parse.urlsplit(seen_urls[2]).query)
    assert (qs3["w"], qs3["h"], qs3["fit"], qs3["fm"], qs3["q"]) == (
        ["800"],
        ["640"],
        ["crop"],
        ["jpg"],
        ["85"],
    )


@pytest.mark.asyncio
async def test_cors_disables_credentials_with_wildcard_origin() -> None:
    async def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=TrackingAsyncByteStream([b"x"]))

    redis = FakeAsyncRedis()
    _seed_cache(
        redis,
        [("id1", "https://images.unsplash.com/p1?ixid=1", time.time())],
    )
    service, _, _ = _make_client_and_service(handler, redis=redis)
    main.app.dependency_overrides[main.get_proxy_service] = lambda: service

    try:
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            resp = await client.get(
                "/random/card", headers={"Origin": "https://blog.example.com"}
            )
    finally:
        await service.close()

    assert resp.status_code == 200
    assert resp.headers.get("access-control-allow-origin") == "*"
    assert resp.headers.get("access-control-allow-credentials") is None


# --- Concurrency & non-blocking background refresh tests ---


@pytest.mark.asyncio
async def test_concurrent_requests_stream_in_parallel_without_blocking_on_refresh() -> None:
    unsplash_calls = 0
    refresh_started = asyncio.Event()
    allow_refresh_finish = asyncio.Event()
    all_cdn_entered = asyncio.Event()
    active_cdn = 0
    total_requests = 4

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal unsplash_calls, active_cdn
        if request.url.host == "api.unsplash.com":
            unsplash_calls += 1
            refresh_started.set()
            await allow_refresh_finish.wait()
            return httpx.Response(
                200,
                json=[
                    {
                        "id": f"new-{unsplash_calls}",
                        "urls": {
                            "raw": f"https://images.unsplash.com/new-{unsplash_calls}?ixid=n"
                        },
                    }
                ],
            )
        active_cdn += 1
        if active_cdn == total_requests:
            all_cdn_entered.set()
        await asyncio.wait_for(all_cdn_entered.wait(), timeout=2.0)
        return httpx.Response(
            200,
            headers={"Content-Type": "image/webp"},
            stream=TrackingAsyncByteStream([b"chunk-a", b"chunk-b"]),
        )

    redis = FakeAsyncRedis()
    now = time.time()
    # Under capacity (2 < 10) so each request schedules a background refresh
    _seed_cache(
        redis,
        [
            ("id1", "https://images.unsplash.com/p1?ixid=1", now),
            ("id2", "https://images.unsplash.com/p2?ixid=2", now),
        ],
    )
    settings = _make_settings(cache_size=10)
    service, _, _ = _make_client_and_service(handler, redis=redis, settings=settings)
    main.app.dependency_overrides[main.get_proxy_service] = lambda: service

    try:
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            responses = await asyncio.wait_for(
                asyncio.gather(
                    *[
                        client.get("/random/card", headers={"Accept": "image/webp"})
                        for _ in range(total_requests)
                    ]
                ),
                timeout=2.0,
            )
            # All 4 responses completed while background Unsplash refresh is still blocked
            assert refresh_started.is_set()
            assert "new-1" not in await redis.hgetall(main.CACHE_KEY)
            allow_refresh_finish.set()
            # Yield until background task finishes writing new-1
            await asyncio.gather(*list(service._background_tasks))
    finally:
        await service.close()

    assert all(r.status_code == 200 and r.content == b"chunk-achunk-b" for r in responses)
    assert unsplash_calls == 1
    assert "new-1" in await redis.hgetall(main.CACHE_KEY)


@pytest.mark.asyncio
async def test_cold_start_concurrent_requests_seed_cache_once() -> None:
    unsplash_calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal unsplash_calls
        if request.url.host == "api.unsplash.com":
            unsplash_calls += 1
            await asyncio.sleep(0.05)
            return httpx.Response(
                200,
                json=[
                    {
                        "id": f"seed-{unsplash_calls}",
                        "urls": {
                            "raw": f"https://images.unsplash.com/seed-{unsplash_calls}?ixid=s"
                        },
                    }
                ],
            )
        return httpx.Response(
            200,
            headers={"Content-Type": "image/webp"},
            stream=TrackingAsyncByteStream([b"seeded"]),
        )

    redis = FakeAsyncRedis()
    service, _, _ = _make_client_and_service(
        handler, redis=redis, settings=_make_settings(cache_size=10)
    )
    main.app.dependency_overrides[main.get_proxy_service] = lambda: service

    try:
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            responses = await asyncio.gather(
                *[
                    client.get("/random/card", headers={"Accept": "image/webp"})
                    for _ in range(5)
                ]
            )
    finally:
        await service.close()

    assert all(r.status_code == 200 and r.content == b"seeded" for r in responses)
    assert unsplash_calls == 1
    assert "seed-1" in await redis.hgetall(main.CACHE_KEY)


@pytest.mark.asyncio
async def test_transient_cdn_errors_preserve_cached_ids_while_404_410_evict() -> None:
    async def transient_handler(request: httpx.Request) -> httpx.Response:
        if "timeout" in str(request.url):
            raise httpx.ConnectTimeout("timed out", request=request)
        if "server-err" in str(request.url):
            return httpx.Response(503, text="unavailable")
        if "gone" in str(request.url):
            return httpx.Response(410, text="gone")
        return httpx.Response(404, text="not found")

    redis = FakeAsyncRedis()
    now = time.time()
    _seed_cache(
        redis,
        [
            ("t1", "https://images.unsplash.com/timeout?ixid=1", now),
            ("s1", "https://images.unsplash.com/server-err?ixid=2", now),
            ("g1", "https://images.unsplash.com/gone?ixid=3", now),
            ("m1", "https://images.unsplash.com/missing?ixid=4", now),
        ],
    )
    service, _, _ = _make_client_and_service(
        transient_handler, redis=redis, settings=_make_settings(cache_size=4)
    )
    main.app.dependency_overrides[main.get_proxy_service] = lambda: service

    try:
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            resp = await client.get("/random/card")
    finally:
        await service.close()

    assert resp.status_code == 500
    remaining = await redis.hgetall(main.CACHE_KEY)
    assert "t1" in remaining
    assert "s1" in remaining
    assert "g1" not in remaining
    assert "m1" not in remaining


@pytest.mark.asyncio
async def test_duplicate_id_during_expired_replacement_preserves_cache_size() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "api.unsplash.com"
        return httpx.Response(
            200,
            json=[
                {
                    "id": "existing-recent",
                    "urls": {
                        "raw": "https://images.unsplash.com/recent?ixid=r"
                    },
                }
            ],
        )

    redis = FakeAsyncRedis()
    now = time.time()
    _seed_cache(
        redis,
        [
            ("oldest", "https://images.unsplash.com/oldest?ixid=o", now - 7200),
            ("existing-recent", "https://images.unsplash.com/recent?ixid=r", now - 60),
        ],
    )
    settings = _make_settings(
        cache_size=2,
        replace_count_per_hour=1,
        hours_to_live=1.0,
        max_calls_per_hour=10,
    )
    service, _, _ = _make_client_and_service(handler, redis=redis, settings=settings)

    try:
        await service.manage_cache_for_request()
        entries = await redis.hgetall(main.CACHE_KEY)
        assert len(entries) == 2
        assert "oldest" in entries
        assert "existing-recent" in entries
        assert await redis.get(main.get_current_hour_key()) == "1"
    finally:
        await service.close()


# --- Cache eviction, replacement, rate limit & retry tests ---


@pytest.mark.asyncio
async def test_expired_replacement_avoids_double_eviction_and_respects_hourly_limit() -> None:
    call_num = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_num
        assert request.url.host == "api.unsplash.com"
        call_num += 1
        return httpx.Response(
            200,
            json=[
                {
                    "id": f"fresh-{call_num}",
                    "urls": {
                        "raw": f"https://images.unsplash.com/fresh-{call_num}?ixid=f"
                    },
                }
            ],
        )

    redis = FakeAsyncRedis()
    now = time.time()
    _seed_cache(
        redis,
        [
            ("oldest", "https://images.unsplash.com/oldest?ixid=o", now - 7200),
            ("second-old", "https://images.unsplash.com/old2?ixid=o2", now - 5400),
            ("recent", "https://images.unsplash.com/recent?ixid=r", now - 60),
        ],
    )
    settings = _make_settings(
        cache_size=3,
        replace_count_per_hour=1,
        hours_to_live=1.0,
        max_calls_per_hour=10,
    )
    service, _, _ = _make_client_and_service(handler, redis=redis, settings=settings)

    try:
        await service.manage_cache_for_request()
        # Size must remain exactly 3 (no double eviction)
        entries = await redis.hgetall(main.CACHE_KEY)
        assert len(entries) == 3
        assert "oldest" not in entries
        assert "second-old" in entries
        assert "recent" in entries
        assert "fresh-1" in entries

        # Second call hits replace_count_per_hour=1, must not call Unsplash again
        await service.manage_cache_for_request()
        assert call_num == 1
        entries_after = await redis.hgetall(main.CACHE_KEY)
        assert len(entries_after) == 3
        assert "second-old" in entries_after
    finally:
        await service.close()


@pytest.mark.asyncio
async def test_failed_replacement_keeps_existing_cache_intact() -> None:
    async def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="boom")

    redis = FakeAsyncRedis()
    now = time.time()
    _seed_cache(
        redis,
        [
            ("oldest", "https://images.unsplash.com/oldest?ixid=o", now - 7200),
            ("recent", "https://images.unsplash.com/recent?ixid=r", now - 60),
        ],
    )
    settings = _make_settings(cache_size=2, replace_count_per_hour=5, hours_to_live=1.0)
    service, _, _ = _make_client_and_service(handler, redis=redis, settings=settings)

    try:
        await service.manage_cache_for_request()
        entries = await redis.hgetall(main.CACHE_KEY)
        assert set(entries.keys()) == {"oldest", "recent"}
    finally:
        await service.close()


@pytest.mark.asyncio
async def test_rate_limit_boundary_blocks_extra_api_call() -> None:
    calls = 0

    async def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            json=[
                {
                    "id": f"id-{calls}",
                    "urls": {"raw": f"https://images.unsplash.com/p-{calls}?ixid=1"},
                }
            ],
        )

    settings = _make_settings(max_calls_per_hour=2, cache_size=5)
    service, _, _ = _make_client_and_service(handler, settings=settings)

    try:
        assert await service.add_new_id_to_cache() is True
        assert await service.add_new_id_to_cache() is True
        assert await service.add_new_id_to_cache() is False
        assert calls == 2
        with pytest.raises(main.RateLimitExceededError):
            await service.call_unsplash_api_once()
    finally:
        await service.close()


@pytest.mark.asyncio
async def test_cold_start_fill_and_retry_on_corrupted_and_404_entries() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.unsplash.com":
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "good-cold",
                        "urls": {"raw": "https://images.unsplash.com/good-cold?ixid=c"},
                    }
                ],
            )
        if "broken" in str(request.url):
            return httpx.Response(404, text="not found")
        return httpx.Response(
            200,
            headers={"Content-Type": "image/jpeg"},
            stream=TrackingAsyncByteStream([b"valid-img"]),
        )

    # Cold start empty cache fills once and streams
    cold_service, cold_redis, _ = _make_client_and_service(handler)
    main.app.dependency_overrides[main.get_proxy_service] = lambda: cold_service
    try:
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            resp = await client.get("/random/desktop")
            assert resp.status_code == 200
            assert resp.content == b"valid-img"
            assert "good-cold" in await cold_redis.hgetall(main.CACHE_KEY)
    finally:
        await cold_service.close()

    # Corrupted + 404 entries are pruned and valid entry is served
    retry_redis = FakeAsyncRedis()
    now = time.time()
    retry_redis.hashes[main.CACHE_KEY] = {
        "corrupt": "no-comma-timestamp",
        "broken": f"https://images.unsplash.com/broken?ixid=b,{now}",
        "good": f"https://images.unsplash.com/good?ixid=g,{now}",
    }
    retry_service, _, _ = _make_client_and_service(
        handler,
        redis=retry_redis,
        settings=_make_settings(cache_size=3),
    )
    main.app.dependency_overrides[main.get_proxy_service] = lambda: retry_service
    try:
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            resp = await client.get("/random/card")
            assert resp.status_code == 200
            assert resp.content == b"valid-img"
            remaining = await retry_redis.hgetall(main.CACHE_KEY)
            assert "good" in remaining
    finally:
        await retry_service.close()


@pytest.mark.asyncio
async def test_debug_endpoints_respect_flag_and_error_mapping() -> None:
    async def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="unsplash down")

    # DEBUG_MODE=False -> 403
    off_service, _, _ = _make_client_and_service(
        handler, settings=_make_settings(debug_mode=False)
    )
    main.app.dependency_overrides[main.get_proxy_service] = lambda: off_service
    try:
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            assert (await client.get("/debug/unsplash-api")).status_code == 403
            assert (await client.get("/debug/clear-cache-and-logs")).status_code == 403
    finally:
        await off_service.close()

    # DEBUG_MODE=True -> 502 on upstream failure, 429 when rate limited, clear removes hourly_count:*
    redis = FakeAsyncRedis()
    redis.strings["hourly_count:2026010101"] = "5"
    redis.hashes[main.CACHE_KEY] = {"id1": f"https://example.com/1,{time.time()}"}
    on_service, _, _ = _make_client_and_service(
        handler,
        redis=redis,
        settings=_make_settings(debug_mode=True, max_calls_per_hour=1),
    )
    main.app.dependency_overrides[main.get_proxy_service] = lambda: on_service
    try:
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            assert (await client.get("/debug/unsplash-api")).status_code == 502
            assert (await client.get("/debug/unsplash-api")).status_code == 429
            cleared = await client.get("/debug/clear-cache-and-logs")
            assert cleared.status_code == 200
            assert await redis.get("hourly_count:2026010101") is None
            assert await redis.hlen(main.CACHE_KEY) == 0
    finally:
        await on_service.close()
