# science-buddy2api

把 [ScienceBuddy](https://www.science-buddy.io)（PhAI Labs 的科研 Agent 产品）反代成 **OpenAI 兼容 API** 的多账号网关，带管理 WebUI 与数据大屏。另支持 Novita 等 OpenAI 兼容上游的直连透传通道。

## 原理（逆向结论）

ScienceBuddy 是 Biomni 系 agent harness（会话 cookie `biomni_sess`），后端 FastAPI `V0.7.0-agent`，模型 `custom:gpt-5.6-sol` 经 Novita 私有部署服务。前端调用链：

```
POST /api/auth/login {username,password}          -> cookie session
POST /api/conversations {model_id, effort}        -> 建会话
POST /api/conversations/{cid}/messages            -> **响应体即 SSE 流**
        events: queued|running|delta|trace|assistant|request|clarify|done|error|paused
POST /api/conversations/{cid}/requests/{rid}      -> agent 权限/输入请求应答
POST /api/conversations/{cid}/clarify             -> 澄清问题应答
POST /api/conversations/{cid}/steer               -> 运行中插话
GET  /api/conversations/{cid}/events              -> 断线重连回放通道
GET  /api/resources                               -> 科研数据集目录（Biomni 系）
GET  /api/health                                  -> 配额/并发水位（未认证可见）
GET  /docs + /openapi.json                        -> 全路由 schema（公开可访问）
```

本网关把 `POST /v1/chat/completions` 翻译成上述 agent turn，把 SSE 事件流翻译回 OpenAI chunk。

## 功能

- **号池**：N 个 ScienceBuddy 账号（用户名/邮箱+密码），每号独立代理、独立并发槽（上游 maxPerUser=2）、自动登录/401 重登/失败换号
- **多站点**：账号可配 `base_url`，跨 ScienceBuddy 兼容部署混池
- **双上游**：`custom:*` 走 SB 号池；Novita 模型（`nv:` 前缀或开关表 upstream=novita）直连 `api.novita.ai`，真实 token 计费
- **API Key**：`sk-*` 签发，每 key 独立 token 额度 + RPM 限流
- **模型开关**：白名单控制对外暴露的模型，支持一键同步上游目录
- **工具调用仿真**：客户端带 `tools` 时 prompt 注入 + JSON 解析回 `tool_calls`
- **日志与用量**：SQLite 落库；大屏展示各模型/各 Key/各账号 token 用量与 24h 走势
- **管理端**：`/admin` 单页 WebUI（大屏/号池/模型/密钥/日志/设置），默认密码 `admin123`，可用 `ADMIN_PASSWORD` 环境变量覆盖

## 运行

```bash
pip install -r requirements.txt
ADMIN_PASSWORD=yourpass python sb_gateway.py    # 默认 :8181
```

打开 `http://127.0.0.1:8181/admin` → 号池加账号 → 「API 密钥」签发 `sk-` key → 客户端接入：

```python
from openai import OpenAI
c = OpenAI(base_url="http://127.0.0.1:8181/v1", api_key="sk-xxx")
c.chat.completions.create(
    model="custom:gpt-5.6-sol",        # 或 custom:gpt-5.6-sol@high 控 effort
    messages=[{"role": "user", "content": "你好"}],
    stream=True,
)
```

客户端扩展头：`X-SB-Effort`（推理档位）、`X-SB-Cid` / `metadata.conversation_id`（续会话）、`X-SB-Account`（指定池内账号）。

Novita 通道：管理端「设置」填 Novita API Key → 「模型开关」点「同步 Novita 目录」一键导入 125 个公开模型，或直接用 `nv:deepseek/xxx` 前缀调用。

## 端点

| 路径 | 说明 |
|---|---|
| `POST /v1/chat/completions` | OpenAI 兼容补全（stream/非 stream） |
| `GET /v1/models` | 已启用模型列表 |
| `POST /v1/conversations/{cid}/steer` | 运行中插话 |
| `GET /v1/resources` | 上游科研资源目录透传 |
| `DELETE /v1/conversations/{cid}` | 删除会话 |
| `GET /v1/health` | 上游健康 + 号池状态 |
| `GET /admin` | 管理 WebUI |
| `POST /admin/api/*` | 管理 API（x-admin-token 鉴权） |

## 注意

- 上游每轮最低 $0.8 配额、每账号并发 2、日预算有限——它是完整 agent 不是裸模型，延迟 10s 起，适合做外层 agent 的一个"科研工具"而非通用 LLM 底座
- token 用量为估算（上游不返回 usage；Novita 通道为真实值）
- 仅用于你自有账号的接入；请遵守上游站点服务条款
- `gateway.db` 含账号密码明文（重登需要），注意文件权限

## License

MIT
