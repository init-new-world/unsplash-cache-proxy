# 🖼️ Unsplash 高效缓存代理 (Unsplash Cache Proxy)

本项目是一个高效、可靠的 **FastAPI/Redis** 代理服务。它的设计目标是为需要大量图片资源的应用程序提供稳定的图片流，同时严格遵守 Unsplash API 的速率限制。

**核心价值:** 让您能够在网页、应用等高流量场景中安全地使用 Unsplash 作为背景图源，无需担心 API 限制或性能问题。

## ✨ 主要功能

* **智能缓存和替换:**
  * 维护一个图片 ID 缓存池（默认 100 张）。
  * 每次请求时，服务都会检查缓存时间**最久**的图片是否已过期（默认 1 小时）。
  * 只有在图片过期且**每小时总替换次数未超过上限**（默认 10 次）时，服务才会调用 Unsplash API 获取新的 ID 进行替换。

* **全局速率限制保护:**
  * 通过 Redis 精确追踪**每小时所有** API 调用的总数（默认 50 次）。
  * 如果达到全局限制，服务将停止所有新的 API 调用（包括缓存填充和替换），仅提供缓存中的旧图片，保证您的 Unsplash 账户安全。

* **直接图片流 (CDN):**
  * API 端点直接返回图片二进制流 (`image/jpeg`)，无需客户端进行额外的 URL 跳转或解析。
  * 图片尺寸通过 Unsplash CDN 动态调整，不占用您的 API 限制。

## ⚙️ 配置说明

项目的核心行为通过 `.env` 文件中的环境变量进行控制。下面列出了当前代码实际使用的全部环境变量、默认值和简要说明：

| 环境变量 | 默认值 | 描述 |
| :--- | :--- | :--- |
| `UNSPLASH_ACCESS_KEY` | - | **必填。** 您的 Unsplash 开发者 Access Key。服务会在启动时验证该值是否存在。 |
| `REDIS_HOST` | `redis` | Redis 服务主机名（在 docker-compose 中通常为 `redis`）。 |
| `REDIS_PORT` | `6379` | Redis 服务端口。 |
| `CACHE_SIZE` | `100` | 缓存池中存储的图片 ID 总数（可调节以控制内存/命中率）。 |
| `HOURS_TO_LIVE` | `1.0` | 缓存图片被视为“过期”的时长（小时）。过期图片将在满足替换条件时被更新。 |
| `REPLACE_COUNT_PER_HOUR` | `10` | 缓存替换机制中，每小时允许触发的 API 调用次数上限（单独计数，用于限制替换频率）。 |
| `MAX_CALLS_PER_HOUR` | `50` | **全局速率限制。** 每小时所有 Unsplash API 调用的总次数上限（适用于填充、替换和手动调试调用）。 |
| `UNSPLASH_QUERY` | `landscape` | 向 Unsplash 查询图片时使用的关键词（例如 `landscape`, `nature`, `city`）。 |
| `DEBUG_MODE` | `False` | 启用调试端点（布尔）。设置为 `True` 可以访问 `/debug/*` 相关接口，用于测试和重置缓存/日志。 |

你可以将仓库根目录下的 `.env.sample` 拷贝为 `.env` 并根据需要修改这些值。下面给出一个简短的示例：

```ini
# 必填
UNSPLASH_ACCESS_KEY="[Your Access Key]"

# Redis 配置（如果你使用 docker-compose，默认无需修改）
REDIS_HOST=redis
REDIS_PORT=6379

# 限制 / 缓存 行为
CACHE_SIZE=100
HOURS_TO_LIVE=1.0
REPLACE_COUNT_PER_HOUR=10
MAX_CALLS_PER_HOUR=50

# 查询关键词（可选）
UNSPLASH_QUERY=landscape

# 调试开关（可选，默认关闭）
DEBUG_MODE=False
```

## 🚀 部署和启动

### 1. 准备工作

请确保您的系统中已安装 **Docker** 和 **Docker Compose**，并已创建包含配置文件的项目结构。

### 2. 启动服务

先移动`.env.sample`到`.env`

```bash
mv .env.sample .env
```

之后修改`API Key`的内容为你自己创建应用后生成的`Access Key`(注意不是`Secret Key`)

```text
UNSPLASH_ACCESS_KEY="[Your Access Key]"
```

之后在项目根目录下执行 Docker Compose 命令，即可启动所有服务（代理应用和 Redis 缓存）：

```bash
docker-compose up --build -d
```

### 3. 停止服务

要停止并移除容器和网络：

```bash
docker-compose down
```

## 🔌 用法

服务启动后，默认可通过宿主机的 `25613` 端口访问。您可以在 `docker-compose.yml` 中修改映射端口。

### API 端点

| 端点 | 目标尺寸 (近似) | 适用场景 |
| :--- | :--- | :--- |
| `/random/desktop` | 3840x2160 (横向) | 电脑屏幕背景、大屏幕展示 |
| `/random/mobile` | 1284x2778 (纵向) | 移动设备背景、手机应用 |

### 低清图片与缓存

现有接口默认使用 `quality=high`，保持原有尺寸。需要节省流量时使用：

| 端点 | 尺寸 | CDN 质量参数 |
| :--- | :--- | :--- |
| `/random/desktop?quality=low` | 960×540 | 60 |
| `/random/mobile?quality=low` | 428×926 | 60 |

`quality` 只接受 `high` 和 `low`，其他值返回 422。

高低清晰度共用 Redis 中的图片 ID/URL 池，生成低清版本不需要额外查询 Unsplash API；原有缓存池填充和替换仍可能调用 API。每次请求仍随机选图，因此连续请求不保证返回同一张图片。

低清版本首次请求时从 CDN 下载，并把图片字节及 Content-Type 按完整 CDN URL（含尺寸和质量）缓存到 Redis，固定有效期一小时；再次选中同一版本时直接使用缓存。桌面和手机低清版本分别缓存，高清仍从 CDN 流式返回。旧图片对应的低清缓存会在 TTL 到期后自动释放；Redis 内存占用会增加，具体流量节省取决于图片内容。调试清理接口会同时删除低清缓存。

### 示例：在前端项目中使用

您可以在任何需要图片 URL 的地方使用这些端点。

假设您的代理运行在 `http://yourdomain.com:25613`：

```css
/* CSS 示例：设置响应式背景 */
body {
    /* 默认使用桌面尺寸 */
    background-image: url('http://yourdomain.com:25613/random/desktop');
    background-size: cover;
}

@media (max-width: 768px) {
    body {
        /* 在移动端自动切换为移动尺寸 */
        background-image: url('http://yourdomain.com:25613/random/mobile');
    }
}
```

### 调试模式

在`.env`中开启`DEBUG_MODE=True`即可。

提供两个额外的端点：

| 端点 | 用途 |
| :--- | :--- |
| `/debug/clear-cache-and-logs` | 清空所有缓存 |
| `/debug/unsplash-api` | 访问一次API，验证返回值 |
