import os
import hashlib
from typing import Literal
import random
import time
import requests
import redis
import urllib.parse
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response, StreamingResponse
from dotenv import load_dotenv

# 加载 .env 文件中的环境变量
load_dotenv()

# --- 配置 ---
UNSPLASH_ACCESS_KEY = os.getenv("UNSPLASH_ACCESS_KEY")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))

# 从环境变量读取，支持外部配置，如果不存在则使用默认值
CACHE_SIZE = int(os.getenv("CACHE_SIZE", 100))
REPLACE_COUNT_PER_HOUR = int(os.getenv("REPLACE_COUNT_PER_HOUR", 10))
HOURS_TO_LIVE = float(os.getenv("HOURS_TO_LIVE", 1.0))
MAX_CALLS_PER_HOUR = int(os.getenv("MAX_CALLS_PER_HOUR", 50)) 
UNSPLASH_QUERY = os.getenv("UNSPLASH_QUERY", "landscape")

# 调试模式开关
DEBUG_MODE = os.getenv("DEBUG_MODE", "False").lower() in ('true', '1', 't')

# Redis 键名
CACHE_KEY = "unsplash_image_data"
API_CALL_LOG = "unsplash_api_call_log"
LOW_IMAGE_CACHE_PREFIX = "unsplash_low_image:v1:"
LOW_IMAGE_CACHE_TTL = 3600

# =========================================================
# === 调整后的桌面和移动端的尺寸配置 (Unsplash CDN 参数) ===
# =========================================================

# 桌面端：4K (UHD) 分辨率
# w=3840, h=2160
DESKTOP_PARAMS = {"w": 3840, "h": 2160, "fit": "crop", "q": 80} # 提高质量 Q=80

# 移动端：通用高分辨率（接近 iPhone 14 Pro Max）
# w=1284, h=2778 是常见尺寸，我们使用接近的通用高分辨率
MOBILE_PARAMS = {"w": 1284, "h": 2778, "fit": "crop", "q": 75} # 质量 Q=75

LOW_DESKTOP_PARAMS = {"w": 960, "h": 540, "fit": "crop", "q": 60}
LOW_MOBILE_PARAMS = {"w": 428, "h": 926, "fit": "crop", "q": 60}

# =========================================================

if not UNSPLASH_ACCESS_KEY:
    raise ValueError("UNSPLASH_ACCESS_KEY must be set in .env file or environment variables")

app = FastAPI(title="Unsplash Cache Proxy")

origins = [
    "*", # 允许所有源访问（即允许任何网站调用您的代理）
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],    # 允许所有方法 (GET, POST 等)
    allow_headers=["*"],    # 允许所有头部
)

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
# 图片字节不能通过 decode_responses=True 的客户端读取。
image_cache = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=False)

# --- 权限和工具函数 ---
def check_debug_mode():
    """检查 DEBUG_MODE 是否启用，如果未启用则抛出 403 错误"""
    if not DEBUG_MODE:
        raise HTTPException(status_code=403, detail="Debugging endpoints are disabled. Set DEBUG_MODE=True in environment variables to enable.")

def get_current_hour_key() -> str:
    """获取当前小时的唯一计数键，用于小时重置"""
    return f"hourly_count:{time.strftime('%Y%m%d%H')}"

def get_image_url_from_id(base_url: str, dimensions: dict) -> str:
    """
    根据 Unsplash 返回的原始 URL (包含 ixid)，加上 CDN 尺寸参数来获取动态图片 URL。
    """
    query_string = urllib.parse.urlencode(dimensions)
    
    # 检查 base_url 是否已包含查询参数
    separator = '&' if '?' in base_url else '?'
    
    return f"{base_url}{separator}{query_string}"

def can_call_unsplash_api(log_call: bool = True) -> bool:
    """
    检查过去一小时内的 API 调用次数是否超过 MAX_CALLS_PER_HOUR。
    """
    now = time.time()
    one_hour_ago = now - 3600
    
    r.zremrangebyscore(API_CALL_LOG, 0, one_hour_ago)
    current_calls = r.zcard(API_CALL_LOG)
    
    if current_calls >= MAX_CALLS_PER_HOUR:
        print(f"API Rate Limit HIT! Current calls: {current_calls}. Max: {MAX_CALLS_PER_HOUR}")
        return False
        
    if log_call:
        r.zadd(API_CALL_LOG, {f"{now}:{random.random()}": now})
    
    return True

def call_unsplash_api_once() -> dict | None:
    """执行 Unsplash 随机照片 API 调用，返回原始 JSON 数据或 None/抛出异常。"""

    if not can_call_unsplash_api(log_call=True):
        return {"error": f"API Rate Limit HIT! Max calls: {MAX_CALLS_PER_HOUR} per hour."}

    url = "https://api.unsplash.com/photos/random"
    headers = {"Authorization": f"Client-ID {UNSPLASH_ACCESS_KEY}"}
    params = {"count": 1, "query": UNSPLASH_QUERY}

    try:
        response = requests.get(url, headers=headers, params=params)
        response.raise_for_status() 
        return response.json()
    except requests.RequestException as e:
        raise HTTPException(status_code=500, detail=f"Unsplash API call failed: {e}")


# --- 缓存和 API 交互 ---

def fetch_new_id_from_unsplash() -> tuple[str, str] | None:
    """
    从 Unsplash API 获取图片 ID 和 RAW URL (消耗 API 限制)。
    返回一个包含 (图片ID, 原始URL) 的元组，用于存储。
    """
    try:
        data = call_unsplash_api_once()
        if isinstance(data, dict) and data.get("error"):
            return None
        
        if data and data[0]['id'] and data[0]['urls']['raw']:
            image_id = data[0]['id']
            # 存储 raw url (带 ixid)，并作为 Value 存储
            raw_url = data[0]['urls']['raw']
            return (image_id, raw_url)
        
        return None
        
    except HTTPException as e:
        print(f"Error fetching new ID from Unsplash API: {e.detail}")
        return None

def add_new_id_to_cache(update_hourly_count: bool = False):
    """获取一个新 URL，更新其缓存时间，并可选地更新小时计数"""
    
    # new_id_url 是 (image_id, raw_url) 元组
    new_id_url = fetch_new_id_from_unsplash()
    if not new_id_url:
        return False 
    
    image_id, raw_url = new_id_url

    # 1. 如果缓存已满，随机移除一个旧 ID（保证列表大小恒定）
    if r.hlen(CACHE_KEY) >= CACHE_SIZE:
        r.hdel(CACHE_KEY, random.choice(list(r.hkeys(CACHE_KEY))))
    
    # 2. 如果是替换操作，则增加小时计数
    if update_hourly_count:
        hourly_key = get_current_hour_key()
        r.incr(hourly_key)
        r.expire(hourly_key, 3900) 
    
    # 3. 存储：Key=ID, Value=原始URL和时间戳 (用逗号分隔)
    value_to_store = f"{raw_url},{time.time()}"
    r.hset(CACHE_KEY, image_id, value_to_store)
    
    return True

def manage_cache_for_request():
    """管理缓存：检查是否需要替换过期 ID 或尝试单次填充。"""
    
    # 1. 缓存填充逻辑：如果缓存未满，只尝试添加一张图片（单次 API 调用）
    if r.hlen(CACHE_KEY) < CACHE_SIZE:
        print("Cache is under capacity. Attempting single fill.")
        add_new_id_to_cache(update_hourly_count=False)
        return

    # 2. 查找缓存时间最久的 ID
    image_data = r.hgetall(CACHE_KEY)
    if not image_data:
        return 

    oldest_id = None
    cached_time = float('inf')
    
    # 遍历缓存，找到最早的时间戳
    try:
        for image_id, raw_value in image_data.items():
            # 值现在是 "raw_url,timestamp"
            parts = raw_value.rsplit(',', 1)
            if len(parts) == 2:
                current_time = float(parts[1])
                if current_time < cached_time:
                    cached_time = current_time
                    oldest_id = image_id
            else:
                 # 数据格式错误，删除并跳过
                 r.hdel(CACHE_KEY, image_id)
                 continue
    except Exception as e:
        r.delete(CACHE_KEY)
        print(f"Cache data corrupted: {e}. Cache cleared.")
        return

    if not oldest_id:
        return # 缓存为空或数据全被清理

    # 3. 执行替换检查逻辑
    
    # 检查时间是否过期
    if time.time() - cached_time > HOURS_TO_LIVE * 3600:
        # 检查本小时替换次数是否已达上限 (10次)
        hourly_count_key = get_current_hour_key()
        current_count = int(r.get(hourly_count_key) or 0)
        
        if current_count < REPLACE_COUNT_PER_HOUR:
            # add_new_id_to_cache 会检查全局 50 次限制
            if add_new_id_to_cache(update_hourly_count=True):
                 print(f"Replacing OLDEST expired ID: {oldest_id}. Current count: {current_count+1}")
                 r.hdel(CACHE_KEY, oldest_id)

# --- API 端点 ---

# 调试接口 1: 检查 Unsplash API 连通性和认证
@app.get("/debug/unsplash-api")
async def debug_unsplash_api():
    """
    调试接口：执行一次 Unsplash API 调用并返回原始 JSON 响应。
    注意：此操作会消耗一次 API 调用限制。
    """
    check_debug_mode() # 权限检查
    try:
        return call_unsplash_api_once()
    except HTTPException as e:
        raise e

# 调试接口 2: 清空缓存和日志
@app.get("/debug/clear-cache-and-logs")
async def debug_clear_cache():
    """
    清空所有缓存的图片 ID、API 调用日志和小时替换计数。
    用于重置内部速率限制计数器。
    """
    check_debug_mode() # 权限检查
    
    # 清空图片 ID 缓存
    r.delete(CACHE_KEY)
    
    # 清空 API 调用日志 (内部速率限制计数器)
    r.delete(API_CALL_LOG)
    
    # 清空小时替换计数 (如果存在的话)
    current_hourly_key = get_current_hour_key()
    r.delete(current_hourly_key)
    
    # 同时清除所有其他小时计数（使用 KEYS 命令，可能在生产环境性能较差，但调试时没问题）
    for key in r.scan_iter("hourly_count:*"):
        r.delete(key)
        
    for key in image_cache.scan_iter(f"{LOW_IMAGE_CACHE_PREFIX}*"):
        image_cache.delete(key)

    return {
        "status": "success", 
        "message": "All image cache IDs, API call logs, and hourly count limits have been cleared. Internal rate limit is reset."
    }

async def stream_random_image(dimensions: dict, cache_low: bool = False):
    MAX_ATTEMPTS = 5 
    
    # 每次请求都尝试管理缓存（填充或替换）
    manage_cache_for_request() 

    if not r.exists(CACHE_KEY) or r.hlen(CACHE_KEY) == 0:
        raise HTTPException(status_code=503, detail="Cache is empty. Initialization failed or all attempts failed.")

    # 引入内部重试逻辑，解决无效 ID 的问题
    for attempt in range(MAX_ATTEMPTS):
        
        id_map = r.hgetall(CACHE_KEY)
        if not id_map:
             break

        # 随机选择一个 ID (Key)
        random_id = random.choice(list(id_map.keys()))
        
        # 从 Value 中解析出 raw_url
        raw_value = id_map[random_id]
        parts = raw_value.rsplit(',', 1)
        
        if len(parts) != 2:
            r.hdel(CACHE_KEY, random_id)
            print(f"Corrupted value found for ID: {random_id}. Removed.")
            continue
            
        base_url = parts[0]
        
        # 使用新的函数生成包含 CDN 参数的 URL
        image_url = get_image_url_from_id(base_url, dimensions)
        
        cache_key = LOW_IMAGE_CACHE_PREFIX + hashlib.sha256(image_url.encode()).hexdigest()
        if cache_low:
            cached = image_cache.hgetall(cache_key)
            if b"body" in cached and b"content_type" in cached:
                return Response(cached[b"body"], media_type=cached[b"content_type"].decode())

        try:
            if cache_low:
                # 仅缓存按需请求的低清版本；事务保证内容与 TTL 同时写入。
                with requests.get(image_url, timeout=(5, 30)) as img_response:
                    img_response.raise_for_status()
                    content_type = img_response.headers.get('Content-Type', 'image/jpeg')
                    body = img_response.content
                    with image_cache.pipeline() as pipe:
                        pipe.hset(cache_key, mapping={"body": body, "content_type": content_type})
                        pipe.expire(cache_key, LOW_IMAGE_CACHE_TTL)
                        pipe.execute()
                    return Response(body, media_type=content_type)
            img_response = requests.get(image_url, stream=True)
            img_response.raise_for_status()
            
            content_type = img_response.headers.get('Content-Type', 'image/jpeg')
            return StreamingResponse(img_response.iter_content(chunk_size=1024*1024), media_type=content_type)
            
        except requests.RequestException:
            r.hdel(CACHE_KEY, random_id)
            print(f"Failed to stream image for ID: {random_id}. Removed from cache. Attempt {attempt+1}/{MAX_ATTEMPTS}.")
            
    # 如果所有重试都失败，返回最终错误
    raise HTTPException(status_code=500, detail="Error streaming image. Multiple cached IDs were invalid, and retry failed. Please check logs.")


@app.get("/random/desktop")
async def get_desktop_image(quality: Literal["high", "low"] = "high"):
    return await stream_random_image(
        LOW_DESKTOP_PARAMS if quality == "low" else DESKTOP_PARAMS, cache_low=quality == "low"
    )

@app.get("/random/mobile")
async def get_mobile_image(quality: Literal["high", "low"] = "high"):
    return await stream_random_image(
        LOW_MOBILE_PARAMS if quality == "low" else MOBILE_PARAMS, cache_low=quality == "low"
    )
