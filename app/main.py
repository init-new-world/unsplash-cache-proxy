from __future__ import annotations

import asyncio
import logging
import os
import random
import time
import urllib.parse
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Literal, Protocol, cast

import httpx
import redis.asyncio as aioredis
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from starlette.background import BackgroundTask

logger = logging.getLogger("unsplash_cache_proxy")

CACHE_KEY = "unsplash_image_data"
API_CALL_LOG = "unsplash_api_call_log"
UNSPLASH_RANDOM_URL = "https://api.unsplash.com/photos/random"
STREAM_CHUNK_SIZE = 65536
MAX_STREAM_ATTEMPTS = 5
HOURLY_COUNT_TTL_SECONDS = 3900

DIMENSION_BUCKETS: tuple[int, ...] = (
    480,
    640,
    800,
    960,
    1080,
    1280,
    1440,
    1536,
    1600,
    1920,
    2048,
    2160,
    2560,
    3840,
)

ImageFit = Literal["crop", "max"]


class ImagePreset(StrEnum):
    CARD = "card"
    MOBILE = "mobile"
    TABLET = "tablet"
    DESKTOP = "desktop"
    UHD_4K = "4k"


class ImageFormat(StrEnum):
    AVIF = "avif"
    WEBP = "webp"
    JPG = "jpg"


_FORMAT_CONTENT_TYPES: dict[ImageFormat, str] = {
    ImageFormat.AVIF: "image/avif",
    ImageFormat.WEBP: "image/webp",
    ImageFormat.JPG: "image/jpeg",
}


@dataclass(frozen=True)
class ImageSpec:
    w: int | None
    h: int | None
    q: int
    fit: ImageFit


PRESETS: dict[ImagePreset, ImageSpec] = {
    ImagePreset.CARD: ImageSpec(w=960, h=600, q=75, fit="crop"),
    ImagePreset.MOBILE: ImageSpec(w=1080, h=1920, q=75, fit="crop"),
    ImagePreset.TABLET: ImageSpec(w=2048, h=1536, q=80, fit="crop"),
    ImagePreset.DESKTOP: ImageSpec(w=1920, h=1080, q=80, fit="crop"),
    ImagePreset.UHD_4K: ImageSpec(w=3840, h=2160, q=80, fit="crop"),
}


@dataclass(frozen=True)
class Settings:
    unsplash_access_key: str
    redis_host: str = "redis"
    redis_port: int = 6379
    cache_size: int = 100
    replace_count_per_hour: int = 10
    hours_to_live: float = 1.0
    max_calls_per_hour: int = 50
    unsplash_query: str = "landscape"
    debug_mode: bool = False

    @classmethod
    def from_env(cls) -> Settings:
        load_dotenv()
        access_key = os.getenv("UNSPLASH_ACCESS_KEY", "").strip()
        if not access_key:
            raise ValueError(
                "UNSPLASH_ACCESS_KEY must be set in .env file or environment variables"
            )
        return cls(
            unsplash_access_key=access_key,
            redis_host=os.getenv("REDIS_HOST", "redis"),
            redis_port=int(os.getenv("REDIS_PORT", "6379")),
            cache_size=int(os.getenv("CACHE_SIZE", "100")),
            replace_count_per_hour=int(os.getenv("REPLACE_COUNT_PER_HOUR", "10")),
            hours_to_live=float(os.getenv("HOURS_TO_LIVE", "1.0")),
            max_calls_per_hour=int(os.getenv("MAX_CALLS_PER_HOUR", "50")),
            unsplash_query=os.getenv("UNSPLASH_QUERY", "landscape"),
            debug_mode=os.getenv("DEBUG_MODE", "False").lower() in ("true", "1", "t"),
        )


class RateLimitExceededError(Exception):
    """Raised when the configured hourly Unsplash API call cap is reached."""


class UpstreamAPIError(Exception):
    """Raised when the Unsplash API fails or returns an invalid payload."""


class AsyncRedisProtocol(Protocol):
    async def zremrangebyscore(self, name: str, min: float, max: float) -> int: ...
    async def zcard(self, name: str) -> int: ...
    async def zadd(self, name: str, mapping: dict[str, float]) -> int: ...
    async def hlen(self, name: str) -> int: ...
    async def hkeys(self, name: str) -> list[str]: ...
    async def hdel(self, name: str, *keys: str) -> int: ...
    async def hgetall(self, name: str) -> dict[str, str]: ...
    async def hset(self, name: str, key: str, value: str) -> int: ...
    async def incr(self, name: str) -> int: ...
    async def expire(self, name: str, time: int) -> bool: ...
    async def get(self, name: str) -> str | None: ...
    async def delete(self, *names: str) -> int: ...
    async def exists(self, *names: str) -> int: ...
    def scan_iter(self, match: str | None = None) -> AsyncIterator[str]: ...
    async def aclose(self) -> None: ...


def get_current_hour_key() -> str:
    """获取当前小时的唯一计数键，用于小时重置。"""
    return f"hourly_count:{time.strftime('%Y%m%d%H')}"


def snap_dimension(value: int) -> int:
    """将请求尺寸吸附到预定义档位上限，避免产生过多碎片化 CDN URL。"""
    for bucket in DIMENSION_BUCKETS:
        if value <= bucket:
            return bucket
    return DIMENSION_BUCKETS[-1]


def _parse_accept_q(params: list[str]) -> float:
    for param in params:
        key, sep, raw_value = param.strip().partition("=")
        if sep and key.strip().lower() == "q":
            try:
                q_value = float(raw_value.strip())
            except ValueError:
                return 1.0
            if 0.0 <= q_value <= 1.0:
                return q_value
            return 1.0
    return 1.0


def negotiate_image_format(
    accept_header: str | None,
    explicit_format: ImageFormat | None = None,
) -> ImageFormat:
    """根据显式 fm 参数或请求头 Accept 协商最优图片格式。"""
    if explicit_format is not None:
        return explicit_format
    if not accept_header:
        return ImageFormat.JPG

    avif_q: float | None = None
    webp_q: float | None = None
    jpg_q: float | None = None

    for entry in accept_header.split(","):
        parts = entry.split(";")
        media_type = parts[0].strip().lower()
        q_value = _parse_accept_q(parts[1:])
        if q_value <= 0.0:
            continue
        if media_type == "image/avif":
            avif_q = q_value if avif_q is None else max(avif_q, q_value)
        elif media_type == "image/webp":
            webp_q = q_value if webp_q is None else max(webp_q, q_value)
        elif media_type in ("image/jpeg", "image/jpg"):
            jpg_q = q_value if jpg_q is None else max(jpg_q, q_value)

    candidates: list[tuple[float, int, ImageFormat]] = []
    if avif_q is not None:
        candidates.append((avif_q, 2, ImageFormat.AVIF))
    if webp_q is not None:
        candidates.append((webp_q, 1, ImageFormat.WEBP))
    if jpg_q is not None:
        candidates.append((jpg_q, 0, ImageFormat.JPG))
    if not candidates:
        return ImageFormat.JPG
    return max(candidates)[2]


def resolve_image_spec(
    preset: ImagePreset | None,
    w: int | None,
    h: int | None,
    q: int | None,
) -> ImageSpec:
    """将预设与可选宽高/质量参数解析为最终的受控 ImageSpec。"""
    if w is None and h is None:
        base = PRESETS[preset or ImagePreset.DESKTOP]
        if q is None:
            return base
        return ImageSpec(w=base.w, h=base.h, q=q, fit=base.fit)

    snapped_w = snap_dimension(w) if w is not None else None
    snapped_h = snap_dimension(h) if h is not None else None
    fit: ImageFit = "crop" if (w is not None and h is not None) else "max"
    effective_q = (
        q if q is not None else (PRESETS[preset].q if preset is not None else 80)
    )
    return ImageSpec(w=snapped_w, h=snapped_h, q=effective_q, fit=fit)


def build_cdn_image_url(
    base_url: str,
    spec: ImageSpec,
    image_format: ImageFormat,
) -> str:
    """合并/覆盖 Unsplash CDN 参数，同时保留原始 URL 中的 ixid 等参数。"""
    parts = urllib.parse.urlsplit(base_url)
    query_pairs = urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
    managed_keys = {"w", "h", "fit", "q", "fm"}
    merged: dict[str, str] = {}
    for key, value in query_pairs:
        if key not in managed_keys:
            merged[key] = value

    if spec.w is not None:
        merged["w"] = str(spec.w)
    if spec.h is not None:
        merged["h"] = str(spec.h)
    merged["fit"] = spec.fit
    merged["q"] = str(spec.q)
    merged["fm"] = image_format.value

    new_query = urllib.parse.urlencode(merged)
    return urllib.parse.urlunsplit(
        (parts.scheme, parts.netloc, parts.path, new_query, parts.fragment)
    )


def _extract_photo_entry(payload: list[dict[str, object]]) -> tuple[str, str]:
    if not payload:
        raise UpstreamAPIError("Unsplash API returned an empty photo list.")
    first = payload[0]
    image_id = first.get("id")
    urls = first.get("urls")
    raw_url = urls.get("raw") if isinstance(urls, dict) else None
    if not isinstance(image_id, str) or not image_id:
        raise UpstreamAPIError("Unsplash API response missing valid photo 'id'.")
    if not isinstance(raw_url, str) or not raw_url:
        raise UpstreamAPIError("Unsplash API response missing valid 'urls.raw'.")
    return (image_id, raw_url)


class ProxyService:
    def __init__(
        self,
        settings: Settings,
        redis_client: AsyncRedisProtocol,
        http_client: httpx.AsyncClient,
    ) -> None:
        self.settings = settings
        self.redis = redis_client
        self.http_client = http_client
        self._refresh_lock = asyncio.Lock()
        self._background_tasks: set[asyncio.Task[None]] = set()

    def check_debug_mode(self) -> None:
        if not self.settings.debug_mode:
            raise HTTPException(
                status_code=403,
                detail="Debugging endpoints are disabled. Set DEBUG_MODE=True in environment variables to enable.",
            )

    async def cache_size(self) -> int:
        return await self.redis.hlen(CACHE_KEY)

    async def can_call_unsplash_api(self, log_call: bool = True) -> bool:
        """检查过去一小时内的 API 调用次数是否超过 max_calls_per_hour。"""
        now = time.time()
        one_hour_ago = now - 3600

        await self.redis.zremrangebyscore(API_CALL_LOG, 0, one_hour_ago)
        current_calls = await self.redis.zcard(API_CALL_LOG)

        if current_calls >= self.settings.max_calls_per_hour:
            logger.warning(
                "API rate limit hit: current=%s max=%s",
                current_calls,
                self.settings.max_calls_per_hour,
            )
            return False

        if log_call:
            await self.redis.zadd(API_CALL_LOG, {f"{now}:{random.random()}": now})

        return True

    async def call_unsplash_api_once(self) -> list[dict[str, object]]:
        """执行一次 Unsplash 随机照片 API 调用，失败时抛出领域异常。"""
        if not await self.can_call_unsplash_api(log_call=True):
            raise RateLimitExceededError(
                f"API Rate Limit HIT! Max calls: {self.settings.max_calls_per_hour} per hour."
            )

        headers = {"Authorization": f"Client-ID {self.settings.unsplash_access_key}"}
        params: dict[str, str | int] = {
            "count": 1,
            "query": self.settings.unsplash_query,
        }

        try:
            response = await self.http_client.get(
                UNSPLASH_RANDOM_URL, headers=headers, params=params
            )
            response.raise_for_status()
            decoded: object = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise UpstreamAPIError(f"Unsplash API call failed: {exc}") from exc

        if not isinstance(decoded, list) or not all(
            isinstance(item, dict) for item in decoded
        ):
            raise UpstreamAPIError("Unsplash API returned unexpected JSON structure.")

        items: list[dict[str, object]] = []
        for item in decoded:
            typed_item: dict[str, object] = {}
            for key, value in item.items():
                if isinstance(key, str):
                    typed_item[key] = value
            items.append(typed_item)
        return items

    async def fetch_new_id_from_unsplash(self) -> tuple[str, str]:
        """从 Unsplash API 获取 (image_id, raw_url)。"""
        payload = await self.call_unsplash_api_once()
        return _extract_photo_entry(payload)

    async def add_new_id_to_cache(
        self,
        update_hourly_count: bool = False,
        evict_id: str | None = None,
    ) -> bool:
        """拉取一张新图写入缓存；替换时仅删除 evict_id，避免双重淘汰。"""
        try:
            image_id, raw_url = await self.fetch_new_id_from_unsplash()
        except RateLimitExceededError:
            return False
        except UpstreamAPIError as exc:
            logger.warning("Skipping cache fill due to upstream error: %s", exc)
            return False

        # 先写入新图（HSET 返回 1 表示新增，0 表示命中重复 ID 的原地更新）
        # 仅在真正新增字段时才淘汰旧图，避免重复 ID 碰撞导致缓存池缩容或空窗
        added = await self.redis.hset(CACHE_KEY, image_id, f"{raw_url},{time.time()}")
        if added == 1:
            if evict_id is not None and evict_id != image_id:
                await self.redis.hdel(CACHE_KEY, evict_id)
            elif await self.redis.hlen(CACHE_KEY) > self.settings.cache_size:
                candidates = [
                    k for k in await self.redis.hkeys(CACHE_KEY) if k != image_id
                ]
                if candidates:
                    await self.redis.hdel(CACHE_KEY, random.choice(candidates))

        if update_hourly_count:
            hourly_key = get_current_hour_key()
            await self.redis.incr(hourly_key)
            await self.redis.expire(hourly_key, HOURLY_COUNT_TTL_SECONDS)

        return True

    async def ensure_cache_seeded(self) -> None:
        """冷启动单飞填充：多个并发请求同时看到空缓存时，仅拉取首张图片。"""
        if await self.cache_size() > 0:
            return
        async with self._refresh_lock:
            if await self.cache_size() == 0:
                await self.add_new_id_to_cache(update_hourly_count=False)

    async def manage_cache_for_request(self) -> None:
        """串行化的缓存维护逻辑：未满则补齐一张，已满则替换一张过期旧图。"""
        async with self._refresh_lock:
            if await self.redis.hlen(CACHE_KEY) < self.settings.cache_size:
                await self.add_new_id_to_cache(update_hourly_count=False)
                return

            image_data = await self.redis.hgetall(CACHE_KEY)
            if not image_data:
                return

            oldest_id: str | None = None
            oldest_time = float("inf")
            valid_count = 0

            for image_id, raw_value in image_data.items():
                parts = raw_value.rsplit(",", 1)
                if len(parts) != 2 or not parts[0]:
                    await self.redis.hdel(CACHE_KEY, image_id)
                    continue
                try:
                    cached_at = float(parts[1])
                except ValueError:
                    await self.redis.hdel(CACHE_KEY, image_id)
                    continue

                valid_count += 1
                if cached_at < oldest_time:
                    oldest_time = cached_at
                    oldest_id = image_id

            if valid_count < self.settings.cache_size:
                await self.add_new_id_to_cache(update_hourly_count=False)
                return

            if oldest_id is None:
                return

            if time.time() - oldest_time > self.settings.hours_to_live * 3600:
                hourly_count_key = get_current_hour_key()
                current_count_raw = await self.redis.get(hourly_count_key)
                current_count = int(current_count_raw) if current_count_raw else 0
                if current_count < self.settings.replace_count_per_hour:
                    replaced = await self.add_new_id_to_cache(
                        update_hourly_count=True,
                        evict_id=oldest_id,
                    )
                    if replaced:
                        logger.info(
                            "Replaced oldest expired ID %s (hourly count: %s)",
                            oldest_id,
                            current_count + 1,
                        )

    def _on_refresh_done(self, task: asyncio.Task[None]) -> None:
        self._background_tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.error("Background cache refresh failed: %s", exc, exc_info=exc)

    def schedule_background_refresh(self) -> None:
        """非阻塞调度缓存刷新，若已有任务在执行则合并跳过。"""
        if self._refresh_lock.locked() or self._background_tasks:
            return
        task = asyncio.create_task(self.manage_cache_for_request())
        self._background_tasks.add(task)
        task.add_done_callback(self._on_refresh_done)

    async def clear_cache_and_logs(self) -> None:
        await self.redis.delete(CACHE_KEY)
        await self.redis.delete(API_CALL_LOG)
        await self.redis.delete(get_current_hour_key())
        async for key in self.redis.scan_iter("hourly_count:*"):
            await self.redis.delete(key)

    async def close(self) -> None:
        tasks = list(self._background_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self.http_client.aclose()
        await self.redis.aclose()


class _ServiceContainer:
    def __init__(self) -> None:
        self.service: ProxyService | None = None


_container = _ServiceContainer()


def get_proxy_service() -> ProxyService:
    if _container.service is None:
        raise HTTPException(status_code=503, detail="Proxy service is not initialized.")
    return _container.service


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    settings = Settings.from_env()
    redis_client = aioredis.Redis(
        host=settings.redis_host,
        port=settings.redis_port,
        decode_responses=True,
    )
    timeout = httpx.Timeout(connect=10.0, read=30.0, write=10.0, pool=10.0)
    http_client = httpx.AsyncClient(timeout=timeout, follow_redirects=True)
    # redis-py stubs type methods as T | Awaitable[T] with bytes | str even with decode_responses=True
    typed_redis = cast(AsyncRedisProtocol, redis_client)
    service = ProxyService(settings, typed_redis, http_client)
    _container.service = service
    try:
        yield
    finally:
        _container.service = None
        await service.close()


ProxyServiceDep = Annotated[ProxyService, Depends(get_proxy_service)]
AcceptHeader = Annotated[str | None, Header()]
QualityQuery = Annotated[int | None, Query(ge=40, le=95)]
DimensionQuery = Annotated[int | None, Query(ge=100, le=3840)]

app = FastAPI(title="Unsplash Cache Proxy", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["GET", "OPTIONS"],
    allow_headers=["*"],
)


def _build_streaming_response(
    upstream: httpx.Response,
    content_type: str,
) -> StreamingResponse:
    closed = False

    async def close_upstream() -> None:
        nonlocal closed
        if not closed:
            closed = True
            await upstream.aclose()

    async def iter_stream() -> AsyncIterator[bytes]:
        try:
            async for chunk in upstream.aiter_bytes(chunk_size=STREAM_CHUNK_SIZE):
                yield chunk
        finally:
            await close_upstream()

    return StreamingResponse(
        iter_stream(),
        media_type=content_type,
        headers={
            "Vary": "Accept",
            "Cache-Control": "no-store",
        },
        background=BackgroundTask(close_upstream),
    )


async def stream_random_image(
    service: ProxyService,
    spec: ImageSpec,
    image_format: ImageFormat,
) -> StreamingResponse:
    if await service.cache_size() == 0:
        await service.ensure_cache_seeded()
    else:
        service.schedule_background_refresh()

    if await service.cache_size() == 0:
        raise HTTPException(
            status_code=503,
            detail="Cache is empty. Initialization failed or all attempts failed.",
        )

    failed_ids: set[str] = set()
    for attempt in range(MAX_STREAM_ATTEMPTS):
        id_map = await service.redis.hgetall(CACHE_KEY)
        candidates = [image_id for image_id in id_map if image_id not in failed_ids]
        if not candidates:
            break

        random_id = random.choice(candidates)
        raw_value = id_map[random_id]
        parts = raw_value.rsplit(",", 1)
        if len(parts) != 2 or not parts[0]:
            await service.redis.hdel(CACHE_KEY, random_id)
            failed_ids.add(random_id)
            logger.warning("Corrupted cache entry removed for ID: %s", random_id)
            continue

        image_url = build_cdn_image_url(parts[0], spec, image_format)
        request = service.http_client.build_request("GET", image_url)

        try:
            upstream = await service.http_client.send(request, stream=True)
        except httpx.HTTPError as exc:
            failed_ids.add(random_id)
            logger.warning(
                "Transient transport error streaming ID %s (attempt %s/%s): %s",
                random_id,
                attempt + 1,
                MAX_STREAM_ATTEMPTS,
                exc,
            )
            continue

        try:
            upstream.raise_for_status()
        except httpx.HTTPStatusError as exc:
            await upstream.aclose()
            status_code = exc.response.status_code
            if status_code in (404, 410):
                await service.redis.hdel(CACHE_KEY, random_id)
            failed_ids.add(random_id)
            logger.warning(
                "Upstream CDN returned %s for ID %s (attempt %s/%s)",
                status_code,
                random_id,
                attempt + 1,
                MAX_STREAM_ATTEMPTS,
            )
            continue

        content_type = upstream.headers.get(
            "Content-Type", _FORMAT_CONTENT_TYPES[image_format]
        )
        return _build_streaming_response(upstream, content_type)

    raise HTTPException(
        status_code=500,
        detail="Error streaming image. Multiple cached IDs were invalid, and retry failed. Please check logs.",
    )


async def _serve_preset(
    preset: ImagePreset,
    accept: str | None,
    fm: ImageFormat | None,
    q: int | None,
    service: ProxyService,
) -> StreamingResponse:
    spec = resolve_image_spec(preset=preset, w=None, h=None, q=q)
    image_format = negotiate_image_format(accept, explicit_format=fm)
    return await stream_random_image(service, spec, image_format)


@app.get("/debug/unsplash-api")
async def debug_unsplash_api(
    service: ProxyServiceDep,
) -> list[dict[str, object]]:
    """调试接口：执行一次 Unsplash API 调用并返回原始 JSON 响应。"""
    service.check_debug_mode()
    try:
        return await service.call_unsplash_api_once()
    except RateLimitExceededError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except UpstreamAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.get("/debug/clear-cache-and-logs")
async def debug_clear_cache(
    service: ProxyServiceDep,
) -> dict[str, str]:
    """清空所有缓存的图片 ID、API 调用日志和小时替换计数。"""
    service.check_debug_mode()
    await service.clear_cache_and_logs()
    return {
        "status": "success",
        "message": "All image cache IDs, API call logs, and hourly count limits have been cleared. Internal rate limit is reset.",
    }


@app.get("/random")
async def get_random_image(
    service: ProxyServiceDep,
    preset: ImagePreset | None = None,
    w: DimensionQuery = None,
    h: DimensionQuery = None,
    q: QualityQuery = None,
    fm: ImageFormat | None = None,
    accept: AcceptHeader = None,
) -> StreamingResponse:
    spec = resolve_image_spec(preset=preset, w=w, h=h, q=q)
    image_format = negotiate_image_format(accept, explicit_format=fm)
    return await stream_random_image(service, spec, image_format)


@app.get("/random/card")
async def get_card_image(
    service: ProxyServiceDep,
    q: QualityQuery = None,
    fm: ImageFormat | None = None,
    accept: AcceptHeader = None,
) -> StreamingResponse:
    return await _serve_preset(ImagePreset.CARD, accept, fm, q, service)


@app.get("/random/mobile")
async def get_mobile_image(
    service: ProxyServiceDep,
    q: QualityQuery = None,
    fm: ImageFormat | None = None,
    accept: AcceptHeader = None,
) -> StreamingResponse:
    return await _serve_preset(ImagePreset.MOBILE, accept, fm, q, service)


@app.get("/random/tablet")
async def get_tablet_image(
    service: ProxyServiceDep,
    q: QualityQuery = None,
    fm: ImageFormat | None = None,
    accept: AcceptHeader = None,
) -> StreamingResponse:
    return await _serve_preset(ImagePreset.TABLET, accept, fm, q, service)


@app.get("/random/desktop")
async def get_desktop_image(
    service: ProxyServiceDep,
    q: QualityQuery = None,
    fm: ImageFormat | None = None,
    accept: AcceptHeader = None,
) -> StreamingResponse:
    return await _serve_preset(ImagePreset.DESKTOP, accept, fm, q, service)


@app.get("/random/4k")
async def get_4k_image(
    service: ProxyServiceDep,
    q: QualityQuery = None,
    fm: ImageFormat | None = None,
    accept: AcceptHeader = None,
) -> StreamingResponse:
    return await _serve_preset(ImagePreset.UHD_4K, accept, fm, q, service)
