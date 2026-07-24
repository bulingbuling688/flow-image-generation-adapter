# Flow 生图适配层

## 在线地址

已上线：`https://flow-image-generation-adapter.chatapi.fun`

Coze OpenAPI：`https://flow-image-generation-adapter.chatapi.fun/coze-openapi-v3.json`

## 项目简介

这是一个面向 Coze 的独立 Flow2API 生图适配服务。它把一次简单的提示词请求展开为 1 至 20 个后台图片任务，负责排队、有限重试、永久保存和结果聚合，让非技术用户只需填写提示词、数量和参考图片。

项目只连接 Flow2API，不包含 ChatGPT2API 控制台、账号管理或 OpenAI 生图接口。

## 解决的问题与目标

Flow2API 单次调用适合生成一张图片，而 Coze 用户希望一次提交后获得多张有自然差异的候选图。此服务把长耗时生成从单次 HTTP 请求中拆出，通过持久化批次和长轮询查询避免超时、重复扣费和服务重启后任务丢失。

项目边界是 Coze 与 Flow2API 之间的图片批次适配；Google 账号选择、额度和上游协议仍由 Flow2API 负责。

## 核心功能

- 一个提示词展开为 1 至 20 个独立图片任务。
- 最多接收 3 张公共 HTTPS 参考图片，并保持输入顺序。
- SQLite WAL 持久化队列，服务重启后恢复未完成任务。
- 默认 2 个后台 Worker，可通过环境变量调整。
- 每项使用唯一且稳定的上游请求 ID，支持有限重试和账号排除。
- 图片生成成功后转存到本服务的持久目录。
- 最终结果按 1 至 20 的原始顺序返回 URL、尺寸和 Markdown 画廊。
- Bearer Token 认证以及批次所有者隔离。

## 我的工作

- 将已有适配层中经过测试的批次调度、Flow2API 调用和安全图片下载能力拆分为独立服务。
- 新建仅包含生图批次的 FastAPI 接口和 Coze OpenAPI 契约。
- 移除 ChatGPT2API 路由、旧控制台、账号管理、Veo 和无关代理组件。
- 补充本地永久图片存储、容器健康检查、测试和独立发布配置。
- 配置独立 GitHub 仓库、VPS 版本目录、Nginx、Cloudflare DNS 和 HTTPS。

## 系统架构

```text
Coze 智能体/工作流
  -> Flow 生图适配层（FastAPI + SQLite WAL + 2 Workers）
  -> Flow2API
  -> Google Flow/Gemini

生成结果
  -> 适配层持久图片目录
  -> HTTPS 图片 URL
  -> Coze 展示
```

## 技术栈

| 类别 | 技术 | 用途 |
| --- | --- | --- |
| API | FastAPI | 创建批次、查询状态和提供图片 |
| 队列 | asyncio Worker | 控制并发并异步处理任务 |
| 存储 | SQLite WAL | 批次、任务、重试和恢复状态 |
| 图片 | Pillow | 校验尺寸并转换永久图片 |
| HTTP | curl-cffi | 调用 Flow2API 和安全下载图片 |
| 部署 | Docker Compose | 独立运行与版本化发布 |
| 网关 | Nginx + Cloudflare | 反向代理、DNS 和 HTTPS |

## 项目截图

本项目是 API 服务，当前仓库暂未提供项目截图。

## 本地运行

要求 Python 3.13。

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
cp .env.example .env
.venv/bin/uvicorn app:app --host 127.0.0.1 --port 18448
```

也可以使用 Docker Compose：

```bash
cp .env.example .env
docker compose up -d --build
```

启动前必须把 `.env` 中的占位密钥替换为本地测试值，不要提交真实密钥。

## 环境变量

| 变量名 | 用途 | 是否必需 | 示例 |
| --- | --- | --- | --- |
| `ADAPTER_API_KEY` | Coze 调用适配层的 Bearer Token | 是 | `your-adapter-api-key` |
| `FLOW2API_BASE_URL` | 新版 Flow2API 地址 | 是 | `https://flow-api-service.chatapi.fun` |
| `FLOW2API_API_KEY` | 适配层调用 Flow2API 的密钥 | 是 | `your-flow2api-api-key` |
| `ADAPTER_PORT` | 本机监听端口 | 否 | `18448` |
| `ADAPTER_DATA_DIR` | SQLite 和永久图片目录 | 否 | `./data` |
| `COZE_IMAGE_BATCH_WORKERS` | 后台图片 Worker 数 | 否 | `2` |
| `COZE_IMAGE_BATCH_SIZE` | 未传数量时的默认生成数 | 否 | `20` |
| `COZE_IMAGE_ITEM_MAX_ATTEMPTS` | 单项最大尝试次数 | 否 | `3` |

其余可选变量及默认值见 `.env.example`。

## 部署信息

| 字段 | 内容 |
| --- | --- |
| 中文项目名 | Flow 生图适配层 |
| GitHub 仓库名 | `flow-image-generation-adapter` |
| GitHub 仓库 | `https://github.com/bulingbuling688/flow-image-generation-adapter` |
| Git 分支 | `main` |
| 包管理器 | `pip` |
| 安装命令 | `pip install -r requirements.txt` |
| 上线代码提交 | `41cc73d8e6e15d4e33d6c27e97c8f9be084e66df` |
| 文档提交 | `main` 分支中的 `docs: update deployment information` 提交 |
| VPS 项目目录 | `/opt/apps/flow-image-generation-adapter` |
| 源码目录 | 不适用，使用校验后的本地归档发布 |
| 版本目录 | `/opt/apps/flow-image-generation-adapter/releases` |
| 当前版本 | `/opt/apps/flow-image-generation-adapter/releases/41cc73d8e6e15d4e33d6c27e97c8f9be084e66df` |
| 上一版本 | 不适用，首次发布 |
| 静态入口 | 不适用 |
| 运行方式 | Docker Compose |
| 构建命令 | `docker compose build` |
| 启动命令 | `docker compose up -d --no-build` |
| 内部端口 | `127.0.0.1:18448` |
| 在线域名 | `https://flow-image-generation-adapter.chatapi.fun` |
| Nginx 配置 | `/etc/nginx/sites-available/flow-image-generation-adapter.conf` |
| Cloudflare DNS | 已验证，代理 A 记录指向 VPS |
| HTTPS | 已验证，Cloudflare 公网证书 + wildcard Origin CA |
| 环境文件 | `/etc/flow-image-generation-adapter.env` |
| 更新方式 | 重新运行 `github-vps-domain-publish` |
| 回滚方式 | 首次发布暂无上一版本 |

## 目录结构

```text
.
├── app.py                    # FastAPI 应用和 Coze 接口
├── coze-openapi-v3.json      # Coze 导入契约
├── services/
│   ├── batch_service.py      # SQLite 批次队列和 Worker
│   ├── flow2api.py           # Flow2API 客户端
│   ├── image_storage.py      # 永久图片存储
│   └── safe_image_fetcher.py # 公网图片安全下载
├── tests/                    # 自动化测试
├── Dockerfile
└── docker-compose.yml
```

## 常用命令

```bash
readlink -f /opt/apps/flow-image-generation-adapter/current
cd /opt/apps/flow-image-generation-adapter/current
docker compose --env-file /etc/flow-image-generation-adapter.env -p flow-image-generation-adapter ps
docker compose --env-file /etc/flow-image-generation-adapter.env -p flow-image-generation-adapter logs --tail=80
```

生产更新必须通过版本发布流程，不直接修改 `current`。

## 维护记录

- 2026-07-24：独立 Flow2API 生图适配服务上线；Docker 镜像、版本归档、Nginx、Cloudflare DNS、Origin TLS、公网健康接口和 Coze OpenAPI 均验证通过。

## 开源许可与第三方说明

项目采用 `LICENSE` 中的 MIT License。复用与改造来源说明见 `THIRD_PARTY_NOTICES.md`，不声明全部代码从零原创。
