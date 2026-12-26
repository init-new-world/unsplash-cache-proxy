# 🖼️ Unsplash 高效缓存代理 (Unsplash Cache Proxy)

本项目是一个高效、可靠的 **FastAPI / Redis / httpx** 异步代理服务。它的设计目标是为需要大量图片资源的博客、网页和应用提供低延迟、多分辨率自适应的随机图片流，同时严格遵守 Unsplash API 的速率限制。

**核心价值:** 让您能够在网页、应用等高流量场景中安全地使用 Unsplash 作为背景图和卡片封面图源，无需担心 API 限制、多图并发阻塞或过度加载 4K 大图。

## ✨ 主要功能

* **多分辨率档位 + 受控参数缩放:**
  * 内置 `card` / `mobile` / `tablet` / `desktop` / `4k` 五档常用分辨率接口。
  * 支持统一参数化端点 `/random?w=...&h=...`，服务端自动将宽高吸附到预定义档位（防碎片化、防刷爆）。
* **自动 WebP / AVIF 格式协商:**
  * 默认根据请求头 `Accept`（遵循 `q` 权重）自动向 Unsplash CDN 请求 `avif`、`webp` 或回退 `jpg`，并携带 `Vary: Accept`。
  * 也支持通过 `?fm=avif|webp|jpg` 显式指定格式。
* **真正异步非阻塞并发:**
  * 基于 `httpx.AsyncClient` 与 `redis.asyncio` 实现流式转发，多张文章卡片并发加载不再串行排队。
  * 仅在冷启动空缓存时等待拉取首张图片；缓存池已有图片时，缓存填充/替换在后台任务中合并执行，不阻塞图片响应。
* **智能缓存和全局速率限制保护:**
  * 维护图片 ID 缓存池（默认 100 张），按过期时间（默认 1 小时）和每小时替换上限（默认 10 次）平滑更新。
  * 通过 Redis 滑动窗口精确追踪每小时 API 调用总数（默认 50 次），触顶后停止新增调用，继续安全提供缓存图片。

## ⚙️ 配置说明

项目的核心行为通过 `.env` 文件中的环境变量控制：

| 环境变量 | 默认值 | 描述 |
| :--- | :--- | :--- |
| `UNSPLASH_ACCESS_KEY` | - | **必填。** 您的 Unsplash 开发者 Access Key。服务会在启动时验证该值是否存在。 |
| `REDIS_HOST` | `redis` | Redis 服务主机名（在 docker-compose 中通常为 `redis`）。 |
| `REDIS_PORT` | `6379` | Redis 服务端口。 |
| `CACHE_SIZE` | `100` | 缓存池中存储的图片 ID 总数。 |
| `HOURS_TO_LIVE` | `1.0` | 缓存图片被视为“过期”的时长（小时）。 |
| `REPLACE_COUNT_PER_HOUR` | `10` | 缓存替换机制中，每小时允许触发的替换次数上限。 |
| `MAX_CALLS_PER_HOUR` | `50` | **全局速率限制。** 每小时所有 Unsplash API 调用的总次数上限。 |
| `UNSPLASH_QUERY` | `landscape` | 向 Unsplash 查询图片时使用的关键词（例如 `landscape`, `nature`, `city`）。 |
| `DEBUG_MODE` | `False` | 启用调试端点（布尔）。设置为 `True` 可访问 `/debug/*`。 |

## 🚀 部署和启动

### 1. 准备环境变量

```bash
cp .env.sample .env
```

修改 `.env` 中的 `UNSPLASH_ACCESS_KEY` 为你自己的 Access Key（注意不是 Secret Key）。

### 2. 启动服务

```bash
docker-compose up --build -d
```

服务默认监听宿主机 `25613` 端口（可在 `docker-compose.yaml` 中修改）。

### 3. 停止服务

```bash
docker-compose down
```

## 🔌 API 用法

> **⚠️ 变更说明（Breaking Change）:**
> `/random/desktop` 的默认分辨率已从 `3840×2160` 调整为 `1920×1080`（减少普通 PC/iPad 首屏卡顿与带宽消耗）。如需 4K 原生分辨率，请改用 `/random/4k`。

### 预设端点

| 端点 | 目标尺寸 | 质量 (`q`) | 裁切 (`fit`) | 适用场景 |
| :--- | :--- | :--- | :--- | :--- |
| `/random/card` | `960×600` | `75` | `crop` | 文章列表卡片、缩略图封面 |
| `/random/mobile` | `1080×1920` | `75` | `crop` | 手机竖屏全屏背景 |
| `/random/tablet` | `2048×1536` | `80` | `crop` | iPad / 平板横屏背景 |
| `/random/desktop` | `1920×1080` | `80` | `crop` | 普通桌面 PC 全屏背景（默认） |
| `/random/4k` | `3840×2160` | `80` | `crop` | 4K / 高分大屏全屏背景 |

所有预设端点均支持可选查询参数：
- `fm`: 显式指定输出格式（`avif` / `webp` / `jpg`），不传则根据请求头 `Accept` 自动协商。
- `q`: 覆盖图片质量（`40`–`95`）。

### 通用参数化端点：`GET /random`

支持按需组合参数：

| 参数 | 类型与范围 | 说明 |
| :--- | :--- | :--- |
| `preset` | `card` / `mobile` / `tablet` / `desktop` / `4k` | 可选基础预设（未传 `w`/`h` 时默认 `desktop`） |
| `w` | 整数 `100`–`3840` | 目标宽度（自动向上吸附到档位） |
| `h` | 整数 `100`–`3840` | 目标高度（自动向上吸附到档位） |
| `q` | 整数 `40`–`95` | 质量参数 |
| `fm` | `avif` / `webp` / `jpg` | 显式格式覆盖（默认按 `Accept` 自动协商） |

**档位吸附表（`DIMENSION_BUCKETS`）：**
`480, 640, 800, 960, 1080, 1280, 1440, 1536, 1600, 1920, 2048, 2160, 2560, 3840`
- 同时传入 `w` 和 `h` 时使用 `fit=crop`。
- 只传 `w` 或只传 `h` 时使用 `fit=max`（保持原图比例）。

## 🌸 Sakurairo 博客主题配置指南

Sakurairo 原生已支持首页封面与文章卡片使用不同随机图接口，无需修改主题代码即可消除“卡片也加载 4K 图”的卡顿：

假设你的代理地址为 `https://img.example.com`：

1. **首页桌面端封面图**（`random_graphs_link`）：
   ```text
   https://img.example.com/random/desktop
   ```
2. **首页移动端封面图**（开启 `random_graphs_mts` 多端分离后，填 `random_graphs_link_mobile`）：
   ```text
   https://img.example.com/random/mobile
   ```
3. **文章卡片默认封面图**：
   - 将后台「文章区域特色图选项」（`post_cover_options`）切换为 **外部 API 随机图（`type_2`）**。
   - 在 `post_cover` 中填入：
     ```text
     https://img.example.com/random/card
     ```

> **提示：** Sakurairo 的 `get_random_url()` 会自动在地址后追加 `?12` 或 `&12`（1~100 随机数）防止卡片复用同一张浏览器缓存；本服务的所有 `/random*` 接口都会自动忽略该额外参数，可直接兼容使用。

### 响应式 CSS 示例

```css
body {
    background-image: url('https://img.example.com/random/desktop');
    background-size: cover;
}

@media (max-width: 768px) {
    body {
        background-image: url('https://img.example.com/random/mobile');
    }
}

@media (min-width: 1921px), (min-width: 1280px) and (min-resolution: 2dppx) {
    body {
        background-image: url('https://img.example.com/random/4k');
    }
}
```

### 调试模式

在 `.env` 中设置 `DEBUG_MODE=True` 后可启用：

| 端点 | 用途 |
| :--- | :--- |
| `/debug/unsplash-api` | 执行一次 Unsplash API 调用并返回原始 JSON（限流返回 `429`，上游异常返回 `502`） |
| `/debug/clear-cache-and-logs` | 清空图片缓存、API 调用日志及所有 `hourly_count:*` 计数 |

## 🧪 本地测试

```bash
python3 -m venv .venv
.venv/bin/pip install -r app/requirements.txt pytest pytest-asyncio
.venv/bin/pytest -v tests/test_proxy.py
```
