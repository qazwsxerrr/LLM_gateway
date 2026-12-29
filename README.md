# LLM Gateway

统一聚合多上游模型（LLM / 多模态 VLM / Embedding / Rerank / 扩展 JSON 接口）的轻量级异步中转与实时积分计费网关，内置 React 19 管理控制台并由 FastAPI 单端口托管。

## 核心特性

- **多协议统一转发**：提供 OpenAI 兼容的 `/v1/chat/completions`（SSE 零缓冲流式透传）、`/v1/embeddings`、`/v1/rerank`、`/v1/images/generations`、`/v1/ext/{model_name}` 与 `/v1/models`。
- **物理模型与路由组解耦**：物理模型（`llm_model_config`）与逻辑路由组（`llm_route_group`，预置 `chat-default`、`embedding-default`、`rerank-default`）分离，支持有序多备选容灾、跨午夜时段切换、模型级 RPM 限流与套餐权限控制（`basic` / `pro`）。
- **高可靠流式容灾与防漏账**：首包吐出前遇 `401/402/403/404/408/429/5xx`、网络异常或空 HTTP 200 流自动切备；支持流截断检测；客户端中途断连时执行 `15s / 256KB` 有界上游抽干以等待 `usage`，仍缺失则使用 `tiktoken`（`o200k_base`）分片兜底计量。
- **实时积分计费与异步结算**：采用整数微积分体系（`1 元 = 1,000 积分 = 1,000,000 微积分`），支持 4 桶互斥定价（输入 / 输出 / 缓存读 / 缓存写）与按次定价；请求前使用轻量估算与 Redis Lua 原子在途占额（15 分钟 TTL、5 分钟自动续期，无并发在途时正余额直通）；通过进程内 `asyncio.Queue`（`SettlementQueue`）异步幂等落账（`ON CONFLICT DO NOTHING`），事务提交后释放在途占额，并支持负余额欠费与充值冲抵。
- **鉴权、风控与渠道观测**：支持永久子密钥（`sk-gw-...`，SHA-256 哈希存储，按用途命名与流水归因）；基于 Redis 的 5 分钟滑动窗口 Token 异常预警；纯物理模型渠道健康监控（`90m / 24h / 7d / 30d` SLA、TTFT、平均延迟与最近 18 次调用状态条，无调用时如实返回空值，30 天历史自动清理）。
- **内置管理控制台**：基于 React 19 + TypeScript + Vite + Tailwind CSS v4 构建，包含「总览与预警」「渠道状态」「模型与计费」「用户与限额」4 个页签。

## 技术栈

| 层级 | 技术选型 |
| --- | --- |
| **后端服务** | Python 3.12+、FastAPI、Uvicorn、`httpx`、`pydantic-settings`、`loguru` |
| **数据与缓存** | PostgreSQL 16+（`psycopg[binary,pool]`，表前缀 `llm_*` 隔离）、Redis 6+（`redis.asyncio` + Lua） |
| **计量与缓存** | `tiktoken`（`o200k_base`）、`cachetools` |
| **管理控制台** | React 19、TypeScript 5.8、Vite 7、Tailwind CSS v4、`lucide-react` |

## 目录结构

```text
.
├── app/
│   ├── __init__.py
│   ├── auth.py          # 永久子密钥 SHA-256 鉴权与管理端鉴权
│   ├── billing.py       # 4 桶计费、Redis 在途占额、异步结算队列与预警
│   ├── main.py          # FastAPI 入口、生命周期管理与静态托管
│   ├── proxy.py         # 上游转发、多级主备容灾与流式 SSE 透传
│   ├── router_cfg.py    # 物理模型/路由组缓存解析与 RPM 限流
│   ├── routes.py        # 数据面 (/v1/*) 与管理面 (/admin/api/*) 路由
│   ├── schema.py        # PostgreSQL 建表与默认数据初始化
│   └── settings.py      # 环境变量与上游凭据解析
├── frontend/
│   ├── index.html
│   ├── package.json
│   ├── tsconfig.json
│   ├── vite.config.ts
│   └── src/
│       ├── App.tsx
│       ├── api.ts
│       ├── index.css
│       ├── main.tsx
│       └── tabs/
│           ├── ChannelsTab.tsx
│           ├── ModelsTab.tsx
│           ├── OverviewTab.tsx
│           └── UsersTab.tsx
├── .env.example
├── requirements.txt
└── README.md
```

## 快速开始

### 环境要求

- Python 3.12+
- Node.js 20+
- PostgreSQL 16+
- Redis 6+

### 1. 配置环境变量

复制配置模板并填写数据库连接、Redis 地址与上游 API Key：

```bash
cp .env.example .env
```

关键配置项：

- `DATABASE_URL` / `REDIS_URL`：PostgreSQL 与 Redis 连接地址（所有网关表统一以 `llm_*` 前缀隔离）。
- `GATEWAY_HOST` / `GATEWAY_PORT`：默认 `127.0.0.1:8010`。
- `ADMIN_API_TOKEN`：可选。未设置时管理接口（`/admin/api/*`）仅放行本机回环请求；设置后需通过 `Authorization: Bearer <token>` 或 `X-Admin-Token` 携带。
- `SILICONFLOW_API_KEY`、`OPENAI_BASE_URL` / `OPENAI_API_KEY`、`TENCENT_TOKENHUB_API_KEY` 等：按需配置各上游凭据。

### 2. 安装后端依赖

```bash
pip install -r requirements.txt
```

### 3. 构建前端控制台

```bash
cd frontend
npm install
npm run build
```

前端开发调试可运行 `npm run dev`（默认监听 `http://127.0.0.1:5174`，并代理 `/v1` 与 `/admin` 至 `http://127.0.0.1:8010`）。

### 4. 启动服务

返回仓库根目录启动：

```bash
python -m app.main
```

服务默认监听 `http://127.0.0.1:8010`（Windows 下自动切换 `SelectorEventLoop` 适配 `psycopg` 异步连接池），并直接托管 `frontend/dist` 管理控制台。启动时会自动幂等建表，并预置默认物理模型、路由组及示例用户（`u_common`、`u_analyst`、`u_admin`）。

## 接口概览

### 数据面（需 `Authorization: Bearer sk-gw-...`）

- `GET /v1/models` — 查询当前用户套餐可见的路由组与物理模型
- `POST /v1/chat/completions` — 对话与多模态补全（支持流式 SSE）
- `POST /v1/embeddings` — 文本向量化
- `POST /v1/rerank` — 文档重排
- `POST /v1/images/generations` — 图像生成（`ext_json`）
- `POST /v1/ext/{model_name}` — 扩展 JSON 计费接口

在管理控制台「用户与限额」中为用户签发永久子密钥后，可按标准 OpenAI 方式调用：

```bash
curl http://127.0.0.1:8010/v1/chat/completions \
  -H "Authorization: Bearer sk-gw-your-api-key" \
  -H "Content-Type: application/json" \
  -d '{"model":"chat-default","messages":[{"role":"user","content":"你好"}]}'
```

### 管理面与健康检查

- `GET /health` — 服务健康检查
- `GET /admin/api/overview` — 今日调用与预警概览
- `GET /admin/api/channels` — 物理模型渠道监控（`range=90m|24h|7d|30d`）
- `GET|POST|DELETE /admin/api/models` — 物理模型配置管理
- `GET|POST|DELETE /admin/api/route-groups` — 路由组与主备编排管理
- `GET|POST /admin/api/users` — 用户账户、额度与充值管理
- `GET|POST|PATCH|DELETE /admin/api/api-keys` — 永久子密钥签发与启停管理
- `GET /admin/api/alerts` / `POST /admin/api/alerts/{alert_id}/resolve` — 异常预警查询与处置
- `GET /admin/api/logs` — 调用计费流水查询
- `GET /admin/api/env-keys` — 可用的环境变量凭据名列表
