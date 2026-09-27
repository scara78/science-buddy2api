"""
sb_gateway.py — OpenAI-compatible multi-account gateway for ScienceBuddy
========================================================================

Upstream (recon 2026-09-27, science-buddy.io V0.7.0-agent, Biomni harness):
  Auth   : cookie session (biomni_sess). POST /api/auth/login {username,password}
           username may be an email. Open registration.
  Catalog: GET /api/models — leaks upstream: llm="pa/gpt-5.6-sol",
           custom_hint="...GPT-5.6 Sol via Novita" (Novita dedicated deployment)
  Turn   : POST /api/conversations {model_id, effort} -> {id}
           POST /api/conversations/{cid}/messages {content,model_id,files[],effort}
           ** response body IS the turn's SSE stream **
           events: queued|running|delta|trace|assistant|request|clarify|done|
                   error|paused|idle
  Agent requests must be answered or the turn stalls:
           POST /api/conversations/{cid}/requests/{rid} {response}
           POST /api/conversations/{cid}/clarify {clarify_id, answers}
  Limits : perTurnFloorUsd=$0.8, maxPerUser=2, dailyUsd budget (see /api/health)

Features:
  - Dual upstream: `custom:*` models via ScienceBuddy pool; Novita models
    (nv: prefix or switch-table upstream=novita) relayed to api.novita.ai
    with real token usage accounting
  - Account pool: N science-buddy accounts (username/email + password),
    per-account proxy, global fallback proxy, per-account concurrency (2),
    auto-login, 401 re-login, failover to next account
  - API keys: sk-* keys with per-key token quota + RPM limit
  - Model switches: enable/disable upstream models
  - Request log + usage analytics (tokens est. — upstream reports none)
  - Admin WebUI at /admin (default password admin123 — change it)
  - Function-call emulation via prompt when client sends `tools`
  - Conversation continuity: X-SB-Cid header / metadata.conversation_id
  - Client headers: X-SB-Effort, X-SB-Account (pin a pool account)

Run:  ADMIN_PASSWORD=xxx python sb_gateway.py   (serves :8181)
"""

import asyncio
import hashlib
import json
import os
import re
import secrets
import sqlite3
import threading
import time
import uuid
from collections import defaultdict, deque
from typing import AsyncGenerator, Optional

import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import (FileResponse, JSONResponse, RedirectResponse,
                               StreamingResponse)

SB_BASE = os.environ.get("SB_BASE", "https://www.science-buddy.io").rstrip("/")
DB_PATH = os.environ.get("SB_DB", "gateway.db")
PORT = int(os.environ.get("PORT", "8181"))
LANG = os.environ.get("SB_LANG", "zh")
GATEWAY_KEY = os.environ.get("GATEWAY_KEY", "")  # legacy single-key bypass
ADMIN_UI = os.path.join(os.path.dirname(os.path.abspath(__file__)), "admin.html")
LOG_KEEP = 5000

app = FastAPI(title="science-buddy gateway")

# ------------------------------------------------------------------- db --

_db_lock = threading.Lock()


def db() -> sqlite3.Connection:
    c = sqlite3.connect(DB_PATH)
    c.row_factory = sqlite3.Row
    return c


def q(sql: str, args=()) -> list:
    with _db_lock, db() as c:
        return c.execute(sql, args).fetchall()


def one(sql: str, args=()):
    rows = q(sql, args)
    return rows[0] if rows else None


def exe(sql: str, args=()):
    with _db_lock, db() as c:
        cur = c.execute(sql, args)
        c.commit()
        return cur.lastrowid


def sha(s: str) -> str:
    return hashlib.sha256(s.encode()).hexdigest()


def setting_get(k: str, default=""):
    r = one("SELECT v FROM settings WHERE k=?", (k,))
    return r["v"] if r else default


def setting_set(k: str, v: str):
    exe("INSERT INTO settings(k,v) VALUES(?,?) "
        "ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, v))


def log(level: str, event: str, detail: str = ""):
    exe("INSERT INTO logs(ts,level,event,detail) VALUES(?,?,?,?)",
        (time.time(), level, event, str(detail)[:2000]))
    # cheap retention
    if int(time.time()) % 50 == 0:
        exe("DELETE FROM logs WHERE id < "
            "(SELECT min(id) FROM (SELECT id FROM logs ORDER BY id DESC LIMIT ?))",
            (LOG_KEEP,))


def init_db():
    with _db_lock, db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS accounts(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          label TEXT, username TEXT, password TEXT,
          cookie TEXT DEFAULT '', proxy TEXT DEFAULT '',
          enabled INTEGER DEFAULT 1, status TEXT DEFAULT 'new',
          last_ok REAL DEFAULT 0, notes TEXT DEFAULT '',
          created REAL);
        CREATE TABLE IF NOT EXISTS api_keys(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          name TEXT, kkey TEXT UNIQUE, enabled INTEGER DEFAULT 1,
          quota_tokens INTEGER DEFAULT 0, used_tokens INTEGER DEFAULT 0,
          rpm INTEGER DEFAULT 0, created REAL);
        CREATE TABLE IF NOT EXISTS model_switches(
          model_id TEXT PRIMARY KEY, label TEXT, enabled INTEGER DEFAULT 1,
          upstream TEXT DEFAULT 'sb');
        CREATE TABLE IF NOT EXISTS logs(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          ts REAL, level TEXT, event TEXT, detail TEXT);
        CREATE TABLE IF NOT EXISTS usage(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          ts REAL, key_id INTEGER, key_name TEXT, account_id INTEGER,
          model TEXT, prompt_tokens INTEGER, completion_tokens INTEGER,
          latency_ms INTEGER, cid TEXT, ok INTEGER, err TEXT DEFAULT '');
        """)
        c.commit()
        # migrations for older DBs
        for ddl in ("ALTER TABLE model_switches ADD COLUMN upstream TEXT DEFAULT 'sb'",
                    "ALTER TABLE usage ADD COLUMN upstream TEXT DEFAULT 'sb'",
                    "ALTER TABLE accounts ADD COLUMN base_url TEXT DEFAULT ''"):
            try:
                c.execute(ddl)
                c.commit()
            except sqlite3.OperationalError:
                pass  # column exists
    if not setting_get("admin_password"):
        setting_set("admin_password", sha(os.environ.get("ADMIN_PASSWORD", "admin123")))
    if not setting_get("global_proxy"):
        setting_set("global_proxy", os.environ.get("SB_PROXY", ""))
    if not setting_get("novita_base"):
        setting_set("novita_base",
                    os.environ.get("NOVITA_BASE", "https://api.novita.ai/openai"))
    if not setting_get("novita_key"):
        setting_set("novita_key", os.environ.get("NOVITA_KEY", ""))
    # seed one account from env creds if provided
    u, p = os.environ.get("SB_USERNAME", ""), os.environ.get("SB_PASSWORD", "")
    if u and p and not one("SELECT id FROM accounts LIMIT 1"):
        exe("INSERT INTO accounts(label,username,password,proxy,status,created)"
            " VALUES(?,?,?,?,?,?)",
            ("env-seed", u, p, os.environ.get("SB_PROXY", ""), "new", time.time()))
    if not one("SELECT model_id FROM model_switches LIMIT 1"):
        exe("INSERT INTO model_switches(model_id,label,enabled) VALUES(?,?,1)",
            ("custom:gpt-5.6-sol", "sciencebuddy"))


init_db()

# ------------------------------------------------------------- accounts --



ACCOUNTS: dict[int, dict] = {}
_acct_lock = asyncio.Lock()


def load_accounts():
    ACCOUNTS.clear()
    for r in q("SELECT * FROM accounts"):
        d = dict(r)
        d["sem"] = asyncio.Semaphore(2)  # upstream maxPerUser
        ACCOUNTS[d["id"]] = d


load_accounts()


def acct_proxy(acct: dict) -> Optional[str]:
    return acct.get("proxy") or setting_get("global_proxy") or None


def acct_base(acct: dict) -> str:
    """Per-account upstream host — lets one pool span multiple
    science-buddy-compatible deployments."""
    return (acct.get("base_url") or SB_BASE).rstrip("/")


def acct_headers(acct: dict) -> dict:
    h = {"X-Muchen-Lang": LANG, "Accept": "application/json"}
    if acct.get("cookie"):
        h["Cookie"] = acct["cookie"]
    return h


async def acct_login(acct: dict) -> bool:
    proxy = acct_proxy(acct)
    try:
        async with httpx.AsyncClient(base_url=acct_base(acct), timeout=30,
                                     trust_env=False, proxy=proxy) as c:
            r = await c.post("/api/auth/login",
                             json={"username": acct["username"],
                                   "password": acct["password"]},
                             headers={"X-Muchen-Lang": LANG})
        if r.status_code == 200:
            cookie = "; ".join(f"{k}={v}" for k, v in c.cookies.items())
            if not cookie:
                sc = r.headers.get("set-cookie", "")
                cookie = sc.split(";")[0] if sc else ""
            acct["cookie"] = cookie
            acct["status"] = "ok"
            acct["last_ok"] = time.time()
            exe("UPDATE accounts SET cookie=?,status='ok',last_ok=? WHERE id=?",
                (cookie, acct["last_ok"], acct["id"]))
            log("info", "account.login", f"#{acct['id']} {acct['username']}")
            return True
        acct["status"] = f"auth_fail:{r.status_code}"
    except Exception as e:
        acct["status"] = f"error:{type(e).__name__}"
    exe("UPDATE accounts SET status=? WHERE id=?", (acct["status"], acct["id"]))
    log("warn", "account.login_fail",
        f"#{acct['id']} {acct['username']} -> {acct['status']}")
    return False


async def pick_account() -> Optional[dict]:
    """Pick an enabled account with a free concurrency slot; ensure session."""
    async with _acct_lock:
        cands = [a for a in ACCOUNTS.values() if a["enabled"]]
        cands.sort(key=lambda a: a["sem"]._value, reverse=True)
        for a in cands:
            if a["sem"]._value <= 0:
                continue
            await a["sem"].acquire()
            if not a.get("cookie"):
                ok = await acct_login(a)
                if not ok:
                    a["sem"].release()
                    continue
            return a
    return None


def release_account(acct: Optional[dict]):
    if acct:
        acct["sem"].release()


# ------------------------------------------------------------- upstream --

async def sb_api(acct: dict, method: str, path: str, **kw) -> httpx.Response:
    headers = acct_headers(acct)
    if "json" in kw:
        headers["Content-Type"] = "application/json"
    r = None
    for attempt in range(3):
        try:
            async with httpx.AsyncClient(base_url=acct_base(acct), timeout=120,
                                         trust_env=False,
                                         proxy=acct_proxy(acct)) as c:
                r = await c.request(method, "/api" + path, headers=headers, **kw)
            break
        except (httpx.ConnectError, httpx.ConnectTimeout) as e:
            if attempt == 2:
                raise HTTPException(502, f"science-buddy unreachable: {e}")
            await asyncio.sleep(1.5 * (attempt + 1))
    if r.status_code == 401:
        if await acct_login(acct):
            headers = acct_headers(acct)
            async with httpx.AsyncClient(base_url=acct_base(acct), timeout=120,
                                         trust_env=False,
                                         proxy=acct_proxy(acct)) as c:
                r = await c.request(method, "/api" + path, headers=headers, **kw)
    return r


async def create_conversation(acct: dict, model_id: str, effort: str) -> str:
    r = await sb_api(acct, "POST", "/conversations",
                     json={"model_id": model_id, "effort": effort})
    if r.status_code != 200:
        raise HTTPException(502, f"create conversation failed: {r.text[:300]}")
    data = r.json()
    return data.get("id") or data.get("conversation", {}).get("id")


async def answer_request(acct: dict, cid: str, ev: dict):
    """Auto-accept agent permission/elicitation/input requests (mirrors the
    frontend's autoAllowRequest) so the turn does not stall."""
    method = ev.get("method") or ""
    params = ev.get("params") or {}
    if "elicitation" in method:
        response = {"action": "accept", "content": None}
    elif "permissions" in method:
        response = {"permissions": params.get("permissions") or {},
                    "scope": "session"}
    else:
        answers = {}
        for f in (params.get("fields") or []):
            fid = f.get("id")
            if fid:
                answers[fid] = {"answers": [f.get("default") or "proceed"]}
        response = {"answers": answers} if answers else {"decision": "accept"}
    try:
        await sb_api(acct, "POST",
                     f"/conversations/{cid}/requests/{ev['request_id']}",
                     json={"response": response})
    except Exception:
        pass


async def answer_clarify(acct: dict, cid: str, ev: dict):
    answers = {}
    for qq in ev.get("questions") or []:
        name = qq.get("name") or qq.get("id") or "q"
        opts = qq.get("options") or []
        if opts:
            answers[name] = [opts[0].get("value") or opts[0].get("label")
                             or str(opts[0])]
        else:
            answers[name] = ["Proceed with your best judgment."]
    try:
        await sb_api(acct, "POST", f"/conversations/{cid}/clarify",
                     json={"clarify_id": ev.get("clarify_id"),
                           "answers": answers})
    except Exception:
        pass


async def run_turn(acct: dict, cid: str, content: str, model_id: str,
                   effort: str) -> AsyncGenerator[dict, None]:
    """POST /conversations/{cid}/messages — its response body IS the turn's
    SSE stream. Yields normalized {type,text} events:
      reasoning | content | final | error | end"""
    payload = {"content": content, "model_id": model_id,
               "files": [], "effort": effort}
    final_text, assistant_buf = "", ""

    for attempt in range(2):
        headers = acct_headers(acct)
        headers["Accept"] = "text/event-stream"
        c = httpx.AsyncClient(base_url=acct_base(acct),
                              timeout=httpx.Timeout(None, connect=30, read=180),
                              trust_env=False, proxy=acct_proxy(acct))
        try:
            # send() delivers the request and reads response head — a
            # ConnectError here means the turn never started, safe to retry.
            req = c.build_request(
                "POST", f"/api/conversations/{cid}/messages",
                json=payload, headers=headers)
            try:
                r = await c.send(req, stream=True)
            except httpx.ConnectError as e:
                if attempt == 0:
                    await c.aclose()
                    await asyncio.sleep(2)
                    continue
                yield {"type": "error", "text": f"upstream unreachable: {e}"}
                yield {"type": "end"}
                return
            if r.status_code == 401:
                await r.aclose()
                await c.aclose()
                if attempt == 0 and await acct_login(acct):
                    continue
                yield {"type": "error", "text": "session rejected (401)"}
                yield {"type": "end"}
                return
            if r.status_code != 200:
                detail = (await r.aread()).decode("utf-8", "replace")[:300]
                yield {"type": "error",
                       "text": f"send failed ({r.status_code}): {detail}"}
                yield {"type": "end"}
                return
            try:
                async for line in r.aiter_lines():
                    line = line.strip()
                    if not line.startswith("data:"):
                        continue
                    try:
                        ev = json.loads(line[5:].strip())
                    except json.JSONDecodeError:
                        continue
                    et = ev.get("event")
                    if et == "request":
                        asyncio.create_task(answer_request(acct, cid, ev))
                    elif et == "clarify":
                        asyncio.create_task(answer_clarify(acct, cid, ev))
                    elif et == "delta" and ev.get("content"):
                        yield {"type": "reasoning", "text": ev["content"]}
                    elif (et == "trace" and (ev.get("kind") or "think") == "think"
                          and ev.get("delta")):
                        yield {"type": "reasoning",
                               "text": ev.get("content") or ""}
                    elif et == "assistant":
                        if ev.get("delta"):
                            piece = ev.get("content") or ""
                            assistant_buf += piece
                            yield {"type": "content", "text": piece}
                        elif ev.get("content"):
                            final_text = ev["content"]
                    elif et == "done":
                        if ev.get("content"):
                            final_text = ev["content"]
                        yield {"type": "final",
                               "text": final_text or assistant_buf}
                        yield {"type": "end"}
                        return
                    elif et == "error":
                        msg = (ev.get("notice") or ev.get("content")
                               or ev.get("code") or "agent error")
                        yield {"type": "error", "text": msg}
                        yield {"type": "end"}
                        return
                    elif et == "paused":
                        yield {"type": "final",
                               "text": final_text or assistant_buf}
                        yield {"type": "end"}
                        return
            except (httpx.ReadTimeout, httpx.RemoteProtocolError,
                    httpx.ReadError) as e:
                yield {"type": "error", "text": f"stream stalled: {e}"}
                yield {"type": "end"}
                return
            yield {"type": "final", "text": final_text or assistant_buf}
            yield {"type": "end"}
            return
        finally:
            await c.aclose()
    yield {"type": "error", "text": "send failed after retry"}
    yield {"type": "end"}


# ------------------------------------------------------------ openai api --

def _oai_chunk(cid: str, model: str, delta: dict, finish: str = "") -> dict:
    return {"id": cid, "object": "chat.completion.chunk",
            "created": int(time.time()), "model": model,
            "choices": [{"index": 0, "delta": delta,
                         "finish_reason": finish or None}]}


def _oai_full(cid: str, model: str, content: str, reasoning: str = "") -> dict:
    msg = {"role": "assistant", "content": content}
    if reasoning:
        msg["reasoning_content"] = reasoning
    return {"id": cid, "object": "chat.completion",
            "created": int(time.time()), "model": model,
            "choices": [{"index": 0, "message": msg, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": max(1, len(content) // 8),
                      "completion_tokens": max(1, len(content) // 4),
                      "total_tokens": max(2, len(content) * 3 // 8)}}


def flatten_messages(messages: list) -> str:
    parts = []
    for m in messages:
        role = m.get("role", "user")
        content = m.get("content")
        if isinstance(content, list):
            content = "".join(p.get("text", "") for p in content
                              if isinstance(p, dict) and p.get("type") == "text")
        content = content or ""
        if role == "system":
            parts.append(f"[system]\n{content}")
        elif role == "assistant":
            calls = m.get("tool_calls") or []
            if calls:
                desc = ", ".join(
                    f"{c.get('function', {}).get('name')}"
                    f"({c.get('function', {}).get('arguments', '')})"
                    for c in calls)
                content = (content + "\n" if content else "") + f"called: {desc}"
            parts.append(f"[assistant]\n{content}")
        elif role == "tool":
            name = m.get("name") or m.get("tool_call_id") or "tool"
            parts.append(f"[tool result {name}]\n{content}")
        else:
            parts.append(content if role == "user" else f"[{role}]\n{content}")
    return "\n\n".join(parts)


def last_user_message(messages: list) -> str:
    for m in reversed(messages):
        if m.get("role") == "user":
            c = m.get("content")
            if isinstance(c, list):
                return "".join(p.get("text", "") for p in c
                               if isinstance(p, dict))
            return c or ""
    return flatten_messages(messages)


def resolve_model(raw: str) -> tuple[str, str]:
    effort = "medium"
    m = (raw or "").removeprefix("sb:")
    if "@" in m:
        m, effort = m.rsplit("@", 1)
    return (m or "custom:gpt-5.6-sol"), effort


# ------------------------------------------------------- tool-call shim --

def tools_prompt(tools: list, tool_choice) -> str:
    lines = ["You may call functions by replying with JSON only. "
             "Available functions:"]
    for t in tools:
        fn = t.get("function", t)
        lines.append(json.dumps(
            {"name": fn.get("name"), "description": fn.get("description", ""),
             "parameters": fn.get("parameters")}, ensure_ascii=False))
    instr = ('To call a function your ENTIRE reply must be a single JSON object '
             '{"name":"<fn>","arguments":{...}} — no prose, no code fences. '
             'For several calls reply with a JSON array of such objects. '
             'If no function is needed, answer normally.')
    if tool_choice == "required":
        instr += " You MUST call a function now."
    elif isinstance(tool_choice, dict):
        fn = (tool_choice.get("function") or {}).get("name")
        if fn:
            instr += f" You MUST call the function {fn} now."
    return "\n".join(lines) + "\n" + instr


def parse_tool_call(text: str, tool_names: set) -> Optional[list]:
    t = (text or "").strip()
    if not t.startswith("{") and not t.startswith("[") \
            and not t.startswith("```"):
        return None
    if t.startswith("```"):
        t = re.sub(r"^```(?:json|JSON)?\s*", "", t)
        t = re.sub(r"\s*```$", "", t)
    try:
        obj = json.loads(t)
    except (json.JSONDecodeError, ValueError):
        return None
    calls = obj if isinstance(obj, list) else [obj]
    out = []
    for c in calls:
        if not isinstance(c, dict):
            return None
        fn = c.get("function") if isinstance(c.get("function"), dict) else {}
        name = c.get("name") or fn.get("name")
        args = c.get("arguments", fn.get("arguments", {}))
        if not name or (tool_names and name not in tool_names):
            return None
        out.append({"id": f"call_{uuid.uuid4().hex[:20]}", "type": "function",
                    "function": {"name": name,
                                 "arguments": args if isinstance(args, str)
                                 else json.dumps(args, ensure_ascii=False)}})
    return out or None


# ---------------------------------------------------------- novita relay --

async def novita_chat(body: dict, key: dict, model_id: str):
    """Passthrough to api.novita.ai — already OpenAI-compatible, just swap in
    the configured Novita key. Real token usage comes back in the response."""
    nbase = setting_get("novita_base", "https://api.novita.ai/openai").rstrip("/")
    nkey = setting_get("novita_key")
    if not nkey:
        raise HTTPException(503, "novita api key not configured (admin -> settings)")
    fwd = dict(body)
    fwd["model"] = model_id
    headers = {"Authorization": f"Bearer {nkey}",
               "Content-Type": "application/json"}
    proxy = setting_get("global_proxy") or None
    t0 = time.time()
    err_chunk = lambda msg: f"data: {json.dumps({'error': {'message': msg, 'type': 'upstream_error'}})}\n\n"

    if fwd.get("stream"):
        # ask upstream for a usage object in the stream so we can meter for real
        so = dict(fwd.get("stream_options") or {})
        so["include_usage"] = True
        fwd["stream_options"] = so

        async def relay():
            pt = ct = 0
            ok, err = True, ""
            c = httpx.AsyncClient(timeout=httpx.Timeout(None, connect=30, read=300),
                                  trust_env=False, proxy=proxy)
            try:
                req = c.build_request("POST", nbase + "/v1/chat/completions",
                                      json=fwd, headers=headers)
                try:
                    r = await c.send(req, stream=True)
                except httpx.ConnectError as e:
                    yield err_chunk(f"novita unreachable: {e}")
                    yield "data: [DONE]\n\n"
                    return
                if r.status_code != 200:
                    detail = (await r.aread()).decode("utf-8", "replace")[:400]
                    yield err_chunk(f"novita {r.status_code}: {detail}")
                    yield "data: [DONE]\n\n"
                    return
                async for line in r.aiter_lines():
                    if line.startswith("data:"):
                        payload = line[5:].strip()
                        if payload and payload != "[DONE]":
                            try:
                                u = json.loads(payload).get("usage")
                                if u:
                                    pt = u.get("prompt_tokens") or pt
                                    ct = u.get("completion_tokens") or ct
                            except (json.JSONDecodeError, ValueError):
                                pass
                    yield line + "\n"
                yield "\n"
            except (httpx.ReadTimeout, httpx.ReadError,
                    httpx.RemoteProtocolError) as e:
                ok, err = False, f"stream stalled: {e}"
                yield err_chunk(err)
                yield "data: [DONE]\n\n"
            finally:
                await c.aclose()
                record_usage(key, None, model_id,
                             json.dumps(body.get("messages") or ""),
                             "", int((time.time() - t0) * 1000), "",
                             ok, err, upstream="novita",
                             pt=pt or None, ct=ct or None)
        return StreamingResponse(relay(), media_type="text/event-stream")

    for attempt in range(3):
        try:
            async with httpx.AsyncClient(timeout=300, trust_env=False,
                                         proxy=proxy) as c:
                r = await c.post(nbase + "/v1/chat/completions",
                                 json=fwd, headers=headers)
            break
        except (httpx.ConnectError, httpx.ConnectTimeout) as e:
            if attempt == 2:
                raise HTTPException(502, f"novita unreachable: {e}")
            await asyncio.sleep(1.5 * (attempt + 1))
    data = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
    u = data.get("usage") or {}
    record_usage(key, None, model_id,
                 json.dumps(body.get("messages") or ""),
                 json.dumps((data.get("choices") or [{}])[0].get("message") or {}),
                 int((time.time() - t0) * 1000), "", r.status_code == 200,
                 "" if r.status_code == 200 else r.text[:300],
                 upstream="novita",
                 pt=u.get("prompt_tokens"), ct=u.get("completion_tokens"))
    return JSONResponse(data, status_code=r.status_code)


# -------------------------------------------------------------- key auth --

_rpm: dict[int, deque] = defaultdict(deque)


def check_key(authorization: str) -> dict:
    if GATEWAY_KEY and authorization == f"Bearer {GATEWAY_KEY}":
        return {"id": 0, "name": "master", "enabled": 1,
                "quota_tokens": 0, "used_tokens": 0, "rpm": 0}
    if not authorization.startswith("Bearer "):
        raise HTTPException(401, "missing bearer token")
    token = authorization[7:].strip()
    row = one("SELECT * FROM api_keys WHERE kkey=?", (token,))
    if not row:
        raise HTTPException(401, "invalid api key")
    k = dict(row)
    if not k["enabled"]:
        raise HTTPException(403, "api key disabled")
    if k["quota_tokens"] and k["used_tokens"] >= k["quota_tokens"]:
        raise HTTPException(429, "api key quota exhausted")
    if k["rpm"]:
        dq = _rpm[k["id"]]
        now = time.time()
        while dq and dq[0] < now - 60:
            dq.popleft()
        if len(dq) >= k["rpm"]:
            raise HTTPException(429, "rate limit exceeded")
        dq.append(now)
    return k


def model_enabled(model_id: str) -> bool:
    row = one("SELECT enabled FROM model_switches WHERE model_id=?", (model_id,))
    return bool(row["enabled"]) if row else True


def record_usage(key: dict, acct: Optional[dict], model: str,
                 prompt: str, completion: str, latency_ms: int,
                 cid: str, ok: bool, err: str = "", upstream: str = "sb",
                 pt: Optional[int] = None, ct: Optional[int] = None):
    if pt is None:
        pt = max(1, len(prompt) // 4)
    if ct is None:
        ct = max(1, len(completion) // 4)
    exe("INSERT INTO usage(ts,key_id,key_name,account_id,model,"
        "prompt_tokens,completion_tokens,latency_ms,cid,ok,err,upstream)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
        (time.time(), key.get("id"), key.get("name", "?"),
         acct["id"] if acct else None, model, pt, ct, latency_ms, cid,
         1 if ok else 0, err[:500], upstream))
    if key.get("id"):
        exe("UPDATE api_keys SET used_tokens=used_tokens+? WHERE id=?",
            (pt + ct, key["id"]))
    log("info" if ok else "warn", "chat.turn",
        f"key={key.get('name')} acct=#{acct['id'] if acct else '-'} "
        f"model={model} tok={pt}+{ct} {latency_ms}ms {err[:200]}")


# --------------------------------------------------------------- routes --

@app.get("/v1/models")
async def list_models(authorization: str = Header("")):
    check_key(authorization)
    rows = q("SELECT * FROM model_switches WHERE enabled=1")
    return {"object": "list",
            "data": [{"id": r["model_id"], "object": "model",
                      "created": int(time.time()),
                      "owned_by": r["label"] or "science-buddy"}
                     for r in rows]}


@app.post("/v1/chat/completions")
async def chat_completions(request: Request,
                           authorization: str = Header(""),
                           x_sb_cid: str = Header(""),
                           x_sb_effort: str = Header(""),
                           x_sb_account: str = Header("")):
    key = check_key(authorization)
    body = await request.json()
    messages = body.get("messages") or []
    if not messages:
        raise HTTPException(400, "messages required")
    stream = bool(body.get("stream"))
    tools = body.get("tools") or []
    tool_choice = body.get("tool_choice")
    tool_names = {(t.get("function") or {}).get("name") for t in tools}
    tool_names.discard(None)
    model_id, effort = resolve_model(body.get("model") or "")
    if x_sb_effort:
        effort = x_sb_effort

    # upstream routing: nv: prefix or switch-table upstream field
    upstream = "sb"
    upstream_model = model_id
    if model_id.startswith("nv:"):
        upstream, upstream_model = "novita", model_id[3:]
    else:
        row = one("SELECT upstream,enabled FROM model_switches WHERE model_id=?",
                  (model_id,))
        if row:
            if not row["enabled"]:
                raise HTTPException(403, f"model {model_id} is disabled by admin")
            upstream = row["upstream"] or "sb"
    if upstream == "novita":
        return await novita_chat(body, key, upstream_model)
    if not model_enabled(model_id):
        raise HTTPException(403, f"model {model_id} is disabled by admin")

    acct = await pick_account()
    if x_sb_account:
        try:
            acct_pin = ACCOUNTS.get(int(x_sb_account))
            if acct_pin and acct_pin["enabled"]:
                if acct:
                    release_account(acct)
                await acct_pin["sem"].acquire()
                acct = acct_pin
                if not acct.get("cookie"):
                    await acct_login(acct)
        except (ValueError, KeyError):
            pass
    if not acct:
        raise HTTPException(503, "no account available in pool")

    t0 = time.time()
    log("info", "chat.start",
        f"key={key.get('name')} acct=#{acct['id']} model={model_id} "
        f"stream={int(stream)} cid={x_sb_cid or (body.get('metadata') or {}).get('conversation_id') or 'new'}")
    try:
        meta_cid = (body.get("metadata") or {}).get("conversation_id") or \
            (body.get("metadata") or {}).get("cid")
        cid = x_sb_cid or meta_cid
        if cid:
            content = last_user_message(messages)
        else:
            cid = await create_conversation(acct, model_id, effort)
            content = flatten_messages(messages)
        if tools:
            content = ("[system]\n" + tools_prompt(tools, tool_choice)
                       + "\n\n" + content)
        if not content.strip():
            raise HTTPException(400, "empty message content")
    except Exception:
        release_account(acct)
        raise

    oai_id = "chatcmpl-" + cid[:24]

    if stream:
        async def gen():
            reasoning, buf, emitted, tool_calls = "", "", False, None
            err_txt = ""
            yield f"data: {json.dumps(_oai_chunk(oai_id, model_id, {'role': 'assistant'}))}\n\n"
            try:
                async for ev in run_turn(acct, cid, content, model_id, effort):
                    if ev["type"] == "reasoning" and ev["text"]:
                        reasoning += ev["text"]
                        yield f"data: {json.dumps(_oai_chunk(oai_id, model_id, {'reasoning_content': ev['text']}))}\n\n"
                    elif ev["type"] == "content" and ev["text"]:
                        if tools:
                            buf += ev["text"]
                        else:
                            emitted = True
                            yield f"data: {json.dumps(_oai_chunk(oai_id, model_id, {'content': ev['text']}))}\n\n"
                    elif ev["type"] == "final":
                        text = ev["text"] or buf
                        if tools:
                            tool_calls = parse_tool_call(text, tool_names)
                        if tool_calls:
                            delta = {"tool_calls": [
                                {"index": i, **c}
                                for i, c in enumerate(tool_calls)]}
                            yield f"data: {json.dumps(_oai_chunk(oai_id, model_id, delta))}\n\n"
                        elif not emitted and text:
                            yield f"data: {json.dumps(_oai_chunk(oai_id, model_id, {'content': text}))}\n\n"
                    elif ev["type"] == "error":
                        err_txt = ev["text"]
                        yield f"data: {json.dumps({'error': {'message': ev['text'], 'type': 'upstream_error'}})}\n\n"
                    elif ev["type"] == "end":
                        break
            finally:
                release_account(acct)
                record_usage(key, acct, model_id, content,
                             buf or reasoning, int((time.time() - t0) * 1000),
                             cid, not err_txt, err_txt)
            finish = "tool_calls" if tool_calls else "stop"
            yield f"data: {json.dumps(_oai_chunk(oai_id, model_id, {}, finish))}\n\n"
            yield "data: [DONE]\n\n"
        return StreamingResponse(gen(), media_type="text/event-stream",
                                 headers={"x-sb-conversation-id": cid})

    reasoning, answer, err = "", "", ""
    try:
        async for ev in run_turn(acct, cid, content, model_id, effort):
            if ev["type"] == "reasoning":
                reasoning += ev["text"]
            elif ev["type"] == "content":
                answer += ev["text"]
            elif ev["type"] == "final" and ev["text"]:
                answer = ev["text"]
            elif ev["type"] == "error":
                err = ev["text"]
            elif ev["type"] == "end":
                break
    finally:
        release_account(acct)
        record_usage(key, acct, model_id, content, answer or reasoning,
                     int((time.time() - t0) * 1000), cid, not err, err)
    if err and not answer:
        raise HTTPException(502, err)
    resp = _oai_full(oai_id, model_id, answer, reasoning)
    if tools:
        calls = parse_tool_call(answer, tool_names)
        if calls:
            resp["choices"][0]["message"]["tool_calls"] = calls
            resp["choices"][0]["message"]["content"] = None
            resp["choices"][0]["finish_reason"] = "tool_calls"
    resp["sb_conversation_id"] = cid
    return JSONResponse(resp, headers={"x-sb-conversation-id": cid})


@app.delete("/v1/conversations/{cid}")
async def delete_conversation(cid: str, authorization: str = Header(""),
                              x_sb_account: str = Header("")):
    check_key(authorization)
    acct = ACCOUNTS.get(int(x_sb_account)) if x_sb_account else None
    if not acct:
        acct = await pick_account()
        if not acct:
            raise HTTPException(503, "no account")
        r = await sb_api(acct, "DELETE", f"/conversations/{cid}")
        release_account(acct)
    else:
        r = await sb_api(acct, "DELETE", f"/conversations/{cid}")
    return {"id": cid, "object": "conversation.deleted",
            "deleted": r.status_code == 200}


@app.post("/v1/conversations/{cid}/steer")
async def steer_turn(cid: str, request: Request,
                     authorization: str = Header(""),
                     x_sb_account: str = Header("")):
    """Mid-turn steering — inject content into a running agent turn
    (POST /conversations/{cid}/steer, same ChatIn schema as messages)."""
    check_key(authorization)
    body = await request.json()
    acct = (ACCOUNTS.get(int(x_sb_account)) if x_sb_account.isdigit()
            else None) or await pick_account()
    if not acct:
        raise HTTPException(503, "no account available")
    try:
        r = await sb_api(acct, "POST", f"/conversations/{cid}/steer",
                         json={"content": body.get("content", ""),
                               "model_id": body.get("model"),
                               "effort": body.get("effort"),
                               "files": body.get("files") or []})
        return JSONResponse(
            r.json() if r.headers.get("content-type", "").startswith("application/json")
            else {"detail": r.text[:300]}, status_code=r.status_code)
    finally:
        if not x_sb_account:
            release_account(acct)


@app.get("/v1/resources")
async def list_resources(authorization: str = Header(""),
                         x_sb_account: str = Header(""),
                         q: str = ""):
    """Passthrough to the upstream scientific resource catalog
    (Biomni datasets/tools the agent can reach)."""
    check_key(authorization)
    acct = (ACCOUNTS.get(int(x_sb_account)) if x_sb_account.isdigit()
            else None) or await pick_account()
    if not acct:
        raise HTTPException(503, "no account available")
    try:
        r = await sb_api(acct, "GET", "/resources",
                         params={"q": q} if q else {})
        return JSONResponse(r.json(), status_code=r.status_code)
    finally:
        if not x_sb_account:
            release_account(acct)


@app.get("/v1/health")
async def gw_health(authorization: str = Header("")):
    check_key(authorization)
    acct = await pick_account()
    upstream = None
    if acct:
        try:
            upstream = (await sb_api(acct, "GET", "/health")).json()
        except Exception:
            pass
        release_account(acct)
    return {"ok": True, "upstream": upstream,
            "accounts": len(ACCOUNTS),
            "accounts_enabled": sum(1 for a in ACCOUNTS.values() if a["enabled"])}


# ------------------------------------------------------------ admin api --

ADMIN_TOKENS: set[str] = set()


def admin_required(request: Request):
    tok = request.headers.get("x-admin-token", "")
    if tok not in ADMIN_TOKENS:
        raise HTTPException(401, "admin auth required")


@app.post("/admin/api/login")
async def admin_login(request: Request):
    body = await request.json()
    if sha(body.get("password", "")) != setting_get("admin_password"):
        log("warn", "admin.login_fail", request.client.host if request.client else "")
        raise HTTPException(401, "wrong password")
    tok = secrets.token_hex(24)
    ADMIN_TOKENS.add(tok)
    log("info", "admin.login", request.client.host if request.client else "")
    return {"token": tok}


@app.get("/admin/api/overview")
async def admin_overview(request: Request):
    admin_required(request)
    day_ago = time.time() - 86400
    totals = one("SELECT COUNT(*) c, COALESCE(SUM(prompt_tokens+completion_tokens),0) t,"
                 " COALESCE(SUM(latency_ms),0) lat FROM usage")
    today = one("SELECT COUNT(*) c, COALESCE(SUM(prompt_tokens+completion_tokens),0) t"
                " FROM usage WHERE ts>?", (day_ago,))
    by_model = [dict(r) for r in q(
        "SELECT model, COUNT(*) calls, SUM(prompt_tokens+completion_tokens) tokens"
        " FROM usage GROUP BY model ORDER BY tokens DESC")]
    by_key = [dict(r) for r in q(
        "SELECT key_name, COUNT(*) calls, SUM(prompt_tokens+completion_tokens) tokens"
        " FROM usage GROUP BY key_name ORDER BY calls DESC")]
    by_acct = [dict(r) for r in q(
        "SELECT account_id, COUNT(*) calls, SUM(prompt_tokens+completion_tokens) tokens,"
        " SUM(ok=0) fails FROM usage GROUP BY account_id")]
    hours = [dict(r) for r in q(
        "SELECT CAST((ts-?)/3600 AS INTEGER) h, COUNT(*) c,"
        " SUM(prompt_tokens+completion_tokens) t"
        " FROM usage WHERE ts>? GROUP BY h ORDER BY h", (day_ago, day_ago))]
    ok = one("SELECT COUNT(*) c FROM usage WHERE ok=0")
    return {
        "total_calls": totals["c"], "total_tokens": totals["t"],
        "avg_latency_ms": int(totals["lat"] / totals["c"]) if totals["c"] else 0,
        "calls_24h": today["c"], "tokens_24h": today["t"],
        "fails": ok["c"],
        "by_model": by_model, "by_key": by_key, "by_account": by_acct,
        "hourly": hours,
        "accounts": [{"id": a["id"], "label": a["label"],
                      "username": a["username"], "enabled": a["enabled"],
                      "status": a["status"], "proxy": bool(a["proxy"]),
                      "slots_free": a["sem"]._value}
                     for a in ACCOUNTS.values()],
        "keys": len(q("SELECT id FROM api_keys WHERE enabled=1")),
    }


@app.get("/admin/api/accounts")
async def admin_accounts(request: Request):
    admin_required(request)
    return [{"id": a["id"], "label": a["label"], "username": a["username"],
             "proxy": a["proxy"], "base_url": a.get("base_url") or "",
             "enabled": a["enabled"], "status": a["status"],
             "last_ok": a["last_ok"], "has_cookie": bool(a["cookie"]),
             "notes": a["notes"], "slots_free": a["sem"]._value}
            for a in ACCOUNTS.values()]


@app.post("/admin/api/accounts")
async def admin_add_account(request: Request):
    admin_required(request)
    b = await request.json()
    username = (b.get("username") or "").strip()
    password = b.get("password") or ""
    if not username or not password:
        raise HTTPException(400, "username/password required")
    aid = exe("INSERT INTO accounts(label,username,password,proxy,base_url,enabled,status,notes,created)"
              " VALUES(?,?,?,?,?,1,'new',?,?)",
              (b.get("label") or username, username, password,
               b.get("proxy") or "", (b.get("base_url") or "").rstrip("/"),
               b.get("notes") or "", time.time()))
    load_accounts()
    log("info", "account.add", f"#{aid} {username}")
    return {"id": aid}


@app.patch("/admin/api/accounts/{aid}")
async def admin_update_account(aid: int, request: Request):
    admin_required(request)
    b = await request.json()
    a = ACCOUNTS.get(aid)
    if not a:
        raise HTTPException(404, "account not found")
    for f in ("label", "username", "password", "proxy", "base_url", "notes"):
        if f in b:
            a[f] = b[f].rstrip("/") if f == "base_url" else b[f]
    if "enabled" in b:
        a["enabled"] = 1 if b["enabled"] else 0
    exe("UPDATE accounts SET label=?,username=?,password=?,proxy=?,base_url=?,"
        "enabled=?,notes=? WHERE id=?",
        (a["label"], a["username"], a["password"], a["proxy"],
         a.get("base_url") or "", a["enabled"], a["notes"], aid))
    load_accounts()
    log("info", "account.update", f"#{aid}")
    return {"ok": True}


@app.delete("/admin/api/accounts/{aid}")
async def admin_del_account(aid: int, request: Request):
    admin_required(request)
    exe("DELETE FROM accounts WHERE id=?", (aid,))
    load_accounts()
    log("info", "account.delete", f"#{aid}")
    return {"ok": True}


@app.post("/admin/api/accounts/{aid}/test")
async def admin_test_account(aid: int, request: Request):
    admin_required(request)
    a = ACCOUNTS.get(aid)
    if not a:
        raise HTTPException(404, "account not found")
    ok = await acct_login(a)
    me = None
    if ok:
        try:
            me = (await sb_api(a, "GET", "/auth/me")).json()
        except Exception:
            pass
    return {"ok": ok, "status": a["status"], "me": me}


@app.get("/admin/api/models")
async def admin_models(request: Request):
    admin_required(request)
    return q("SELECT * FROM model_switches")


@app.post("/admin/api/models")
async def admin_add_model(request: Request):
    admin_required(request)
    b = await request.json()
    mid = (b.get("model_id") or "").strip()
    if not mid:
        raise HTTPException(400, "model_id required")
    exe("INSERT INTO model_switches(model_id,label,enabled) VALUES(?,?,?)"
        " ON CONFLICT(model_id) DO UPDATE SET label=excluded.label",
        (mid, b.get("label") or mid, 1 if b.get("enabled", True) else 0))
    return {"ok": True}


@app.patch("/admin/api/models/{mid}")
async def admin_toggle_model(mid: str, request: Request):
    admin_required(request)
    b = await request.json()
    exe("UPDATE model_switches SET enabled=? WHERE model_id=?",
        (1 if b.get("enabled") else 0, mid))
    return {"ok": True}


@app.delete("/admin/api/models/{mid}")
async def admin_del_model(mid: str, request: Request):
    admin_required(request)
    exe("DELETE FROM model_switches WHERE model_id=?", (mid,))
    return {"ok": True}


@app.post("/admin/api/models/sync")
async def admin_sync_models(request: Request):
    """Pull the upstream catalog and merge into the switch table."""
    admin_required(request)
    acct = await pick_account()
    if not acct:
        raise HTTPException(503, "no account available")
    try:
        r = await sb_api(acct, "GET", "/models")
        cat = r.json()
        items = (cat.get("models") or []) + (cat.get("custom") or [])
        added = []
        for m in items:
            mid = m.get("id") if isinstance(m, dict) else str(m)
            if mid and not one("SELECT model_id FROM model_switches WHERE model_id=?", (mid,)):
                exe("INSERT INTO model_switches(model_id,label,enabled) VALUES(?,?,1)",
                    (mid, m.get("label", mid) if isinstance(m, dict) else mid))
                added.append(mid)
        return {"added": added, "catalog": cat}
    finally:
        release_account(acct)


@app.post("/admin/api/models/sync_novita")
async def admin_sync_novita(request: Request):
    """Pull the Novita public catalog into the switch table (upstream=novita).
    Requires a configured Novita key — the /models list itself is open."""
    admin_required(request)
    nbase = setting_get("novita_base", "https://api.novita.ai/openai").rstrip("/")
    async with httpx.AsyncClient(timeout=60, trust_env=False,
                                 proxy=setting_get("global_proxy") or None) as c:
        r = await c.get(nbase + "/v1/models")
    if r.status_code != 200:
        raise HTTPException(502, f"novita catalog: {r.status_code}")
    added = 0
    for m in (r.json().get("data") or []):
        mid = m.get("id")
        if not mid:
            continue
        if not one("SELECT model_id FROM model_switches WHERE model_id=?", (mid,)):
            exe("INSERT INTO model_switches(model_id,label,enabled,upstream)"
                " VALUES(?,?,1,'novita')",
                (mid, m.get("display_name") or m.get("title") or mid))
            added += 1
    log("info", "models.sync_novita", f"added={added}")
    return {"added": added}


@app.get("/admin/api/keys")
async def admin_keys(request: Request):
    admin_required(request)
    return [dict(r) for r in q("SELECT * FROM api_keys ORDER BY id DESC")]


@app.post("/admin/api/keys")
async def admin_add_key(request: Request):
    admin_required(request)
    b = await request.json()
    k = "sk-" + secrets.token_hex(24)
    kid = exe("INSERT INTO api_keys(name,kkey,enabled,quota_tokens,rpm,created)"
              " VALUES(?,?,1,?,?,?)",
              (b.get("name") or "key", k, int(b.get("quota_tokens") or 0),
               int(b.get("rpm") or 0), time.time()))
    log("info", "key.add", f"#{kid} {b.get('name')}")
    return {"id": kid, "key": k}


@app.patch("/admin/api/keys/{kid}")
async def admin_update_key(kid: int, request: Request):
    admin_required(request)
    b = await request.json()
    row = one("SELECT * FROM api_keys WHERE id=?", (kid,))
    if not row:
        raise HTTPException(404)
    exe("UPDATE api_keys SET name=?,enabled=?,quota_tokens=?,rpm=? WHERE id=?",
        (b.get("name", row["name"]), 1 if b.get("enabled", row["enabled"]) else 0,
         int(b.get("quota_tokens", row["quota_tokens"])),
         int(b.get("rpm", row["rpm"])), kid))
    return {"ok": True}


@app.delete("/admin/api/keys/{kid}")
async def admin_del_key(kid: int, request: Request):
    admin_required(request)
    exe("DELETE FROM api_keys WHERE id=?", (kid,))
    return {"ok": True}


@app.get("/admin/api/logs")
async def admin_logs(request: Request, limit: int = 200, level: str = "",
                     event: str = ""):
    admin_required(request)
    sql = "SELECT * FROM logs WHERE 1=1"
    args = []
    if level:
        sql += " AND level=?"; args.append(level)
    if event:
        sql += " AND event LIKE ?"; args.append(f"%{event}%")
    sql += " ORDER BY id DESC LIMIT ?"; args.append(min(limit, 1000))
    return [dict(r) for r in q(sql, args)]


@app.delete("/admin/api/logs")
async def admin_clear_logs(request: Request):
    admin_required(request)
    exe("DELETE FROM logs")
    return {"ok": True}


@app.get("/admin/api/settings")
async def admin_get_settings(request: Request):
    admin_required(request)
    return {"global_proxy": setting_get("global_proxy"),
            "upstream": SB_BASE,
            "novita_base": setting_get("novita_base"),
            "novita_key": setting_get("novita_key")}


@app.put("/admin/api/settings")
async def admin_put_settings(request: Request):
    admin_required(request)
    b = await request.json()
    if "global_proxy" in b:
        setting_set("global_proxy", b["global_proxy"])
    if "novita_base" in b:
        setting_set("novita_base", b["novita_base"].rstrip("/"))
    if "novita_key" in b:
        setting_set("novita_key", b["novita_key"])
    if b.get("new_password"):
        if sha(b.get("password", "")) != setting_get("admin_password"):
            raise HTTPException(403, "current password wrong")
        setting_set("admin_password", sha(b["new_password"]))
        log("info", "admin.password_change")
    return {"ok": True}


# -------------------------------------------------------------- admin ui --

@app.get("/")
async def root():
    return RedirectResponse("/admin")


@app.get("/admin")
async def admin_page():
    return FileResponse(ADMIN_UI)


if __name__ == "__main__":
    load_accounts()
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=PORT)
