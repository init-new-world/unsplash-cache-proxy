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

项目的核心行为通过 `.env` 文件中的环境变量进行控制。

| 环境变量 | 默认值 | 描述 |
| :--- | :--- | :--- |
| `UNSPLASH_ACCESS_KEY` | - | **必填。** 您的 Unsplash 开发者 Access Key。 |
| `CACHE_SIZE` | `100` | 缓存池中存储的图片 ID 总数。 |
| `HOURS_TO_LIVE` | `1.0` | 缓存图片被视为“过期”的时长（小时）。 |
| `REPLACE_COUNT_PER_HOUR` | `10` | 缓存替换机制中，每小时允许触发的 API 调用次数上限。 |
| `MAX_CALLS_PER_HOUR` | `50` | **全局速率限制。** 每小时所有 Unsplash API 调用的总次数上限。 |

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

服务启动后，默认可通过宿主机的 `8000` 端口访问。您可以在 `docker-compose.yml` 中修改映射端口。

### API 端点

| 端点 | 目标尺寸 (近似) | 适用场景 |
| :--- | :--- | :--- |
| `/random/desktop` | 3840x2160 (横向) | 电脑屏幕背景、大屏幕展示 |
| `/random/mobile` | 720x1280 (纵向) | 移动设备背景、手机应用 |

### 示例：在前端项目中使用

您可以在任何需要图片 URL 的地方使用这些端点。

假设您的代理运行在 `http://yourdomain.com:8000`：

```css
/* CSS 示例：设置响应式背景 */
body {
    /* 默认使用桌面尺寸 */
    background-image: url('http://yourdomain.com:8000/random/desktop');
    background-size: cover;
}

@media (max-width: 768px) {
    body {
        /* 在移动端自动切换为移动尺寸 */
        background-image: url('http://yourdomain.com:8000/random/mobile');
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
