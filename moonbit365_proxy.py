#!/usr/bin/env python3
"""MoonBit365 / OpenSeek -> local OpenAI-compatible gateway with a Web console.

v2 adds a SQLite-backed account pool, request analytics, local API keys,
and an embedded management panel inspired by workbuddy2api-panel.
Only Python stdlib + requests are required.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import hmac
import io
import ipaddress
import json
import logging
import math
import os
import random
import re
import secrets
import socket
import sqlite3
import struct
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional
from urllib.parse import parse_qs, urlsplit, urlunsplit

import requests
from requests.adapters import HTTPAdapter

VERSION = "2.3.0"
SERVICE_NAME = "moonbit365-openai-proxy"
APP_DIR = Path(__file__).resolve().parent
DEFAULT_AUTH_FILE = r"D:\MoonBit365\data\Local\SeekMoon\auth.json"
DEFAULT_UPSTREAM = "https://moonbit365.com/v1/deepseek"
MAX_REQUEST_BYTES = 64 * 1024 * 1024
MAX_PANEL_BYTES = 1024 * 1024
LOG = logging.getLogger("moonbit365-proxy")


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------

def now_ms() -> int:
    return int(time.time() * 1000)


def mask_token(token: str) -> str:
    if not token:
        return ""
    if len(token) <= 10:
        return token[:2] + "••••"
    return token[:5] + "…" + token[-4:]


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def num(value: Any, default: float = 0) -> float:
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float)):
        return float(value)
    return default


def extract_error_info(raw: bytes | str) -> tuple[str, str]:
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
    message, code = "", ""
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            err = obj.get("error")
            if isinstance(err, dict):
                message = str(err.get("message") or err.get("msg") or "")
                code = str(err.get("code") or err.get("type") or "")
            elif err:
                message = str(err)
            message = message or str(obj.get("message") or obj.get("detail") or obj.get("msg") or "")
            code = code or str(obj.get("code") or obj.get("error_code") or "")
    except (ValueError, TypeError):
        pass
    if not message:
        message = " ".join(text.split())
    message = message[:500] or "上游返回了空错误"
    return message, code


def extract_usage(parsed: Any) -> dict[str, int]:
    usage = parsed.get("usage") if isinstance(parsed, dict) else None
    if not isinstance(usage, dict):
        usage = {}
    prompt = int(num(usage.get("prompt_tokens", usage.get("input_tokens", 0))))
    completion = int(num(usage.get("completion_tokens", usage.get("output_tokens", 0))))
    total = int(num(usage.get("total_tokens", 0))) or prompt + completion
    cached = int(num(usage.get("prompt_cache_hit_tokens", usage.get("cached_tokens", 0))))
    if not cached:
        details = usage.get("prompt_tokens_details") or usage.get("input_tokens_details")
        if isinstance(details, dict):
            cached = int(num(details.get("cached_tokens", 0)))
    return {
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": total,
        "cached_tokens": cached,
    }


def parse_sse_usage(text: str) -> dict[str, int]:
    def last_int(key: str) -> int:
        found = re.findall(r'"' + re.escape(key) + r'"\s*:\s*(\d+)', text)
        return int(found[-1]) if found else 0

    prompt = last_int("prompt_tokens")
    completion = last_int("completion_tokens")
    total = last_int("total_tokens") or prompt + completion
    cached = last_int("prompt_cache_hit_tokens") or last_int("cached_tokens")
    return {
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": total,
        "cached_tokens": cached,
    }


DIAG = logging.getLogger("moonbit365-sse-diag")
_DIAG_LOCK = threading.Lock()
_DIAG_PATH = APP_DIR / "logs" / "sse-diag.jsonl"


def diag_sse(event: str, payload: dict) -> None:
    """Append one small, metadata-only JSON line for stream troubleshooting."""
    try:
        _DIAG_PATH.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps({"ts": datetime.now().isoformat(timespec="seconds"), "event": event, **payload}, ensure_ascii=False, separators=(",", ":"))
        with _DIAG_LOCK:
            with _DIAG_PATH.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")
    except Exception:
        pass


class SSEObserver:
    """Observe OpenAI-compatible SSE without retaining or logging its content."""

    def __init__(self) -> None:
        self._pending = bytearray()
        self._data_lines: list[str] = []
        self._event_type = ""
        self.total_bytes = 0
        self.event_count = 0
        self.json_events = 0
        self.malformed_events = 0
        self.comment_lines = 0
        self.done = False
        self.roles: set[str] = set()
        self.finish_reasons: set[str] = set()
        self.content_chars = 0
        self.reasoning_chars = 0
        self.tool_call_chunks = 0
        self.refusal_chars = 0
        self.usage_seen = False
        self.usage: dict[str, int] = {}
        self.error: Optional[tuple[str, str]] = None

    @property
    def has_output(self) -> bool:
        return bool(self.content_chars or self.reasoning_chars or self.tool_call_chunks or self.refusal_chars)

    @property
    def has_finish(self) -> bool:
        return bool(self.finish_reasons)

    def feed(self, chunk: bytes) -> None:
        if not chunk:
            return
        self.total_bytes += len(chunk)
        self._pending.extend(chunk)
        while True:
            pos = self._pending.find(b"\n")
            if pos < 0:
                break
            raw = bytes(self._pending[:pos])
            del self._pending[: pos + 1]
            if raw.endswith(b"\r"):
                raw = raw[:-1]
            self._line(raw.decode("utf-8", errors="replace"))

    def finish(self) -> None:
        if self._pending:
            raw = bytes(self._pending).rstrip(b"\r")
            self._pending.clear()
            self._line(raw.decode("utf-8", errors="replace"))
        self._dispatch()

    def _line(self, line: str) -> None:
        if line == "":
            self._dispatch()
        elif line.startswith(":"):
            self.comment_lines += 1
        elif line.startswith("event:"):
            self._event_type = line[6:].strip()
        elif line.startswith("data:"):
            value = line[5:]
            if value.startswith(" "):
                value = value[1:]
            self._data_lines.append(value)

    def _dispatch(self) -> None:
        if not self._data_lines:
            self._event_type = ""
            return
        raw = "\n".join(self._data_lines)
        self._data_lines.clear()
        event_type = self._event_type
        self._event_type = ""
        self.event_count += 1
        if raw.strip() == "[DONE]":
            self.done = True
            return
        try:
            obj = json.loads(raw)
        except (ValueError, TypeError):
            self.malformed_events += 1
            return
        if not isinstance(obj, dict):
            self.malformed_events += 1
            return
        self.json_events += 1
        err = obj.get("error")
        if err or event_type.lower() == "error" or str(obj.get("type") or "").lower() == "error":
            message, code = "", ""
            if isinstance(err, dict):
                message = str(err.get("message") or err.get("msg") or err.get("detail") or "")
                code = str(err.get("code") or err.get("type") or "")
            elif err:
                message = str(err)
            message = message or str(obj.get("message") or obj.get("detail") or obj.get("msg") or "")
            code = code or str(obj.get("code") or obj.get("type") or event_type or "upstream_sse_error")
            self.error = (message[:300] or "上游在流中返回了错误", code[:100])
            return
        usage = obj.get("usage")
        if isinstance(usage, dict) and usage:
            self.usage_seen = True
            self.usage = extract_usage(obj)
        choices = obj.get("choices")
        if not isinstance(choices, list):
            return
        for choice in choices:
            if not isinstance(choice, dict):
                continue
            finish = choice.get("finish_reason")
            if finish not in (None, ""):
                self.finish_reasons.add(str(finish)[:40])
            delta = choice.get("delta")
            if not isinstance(delta, dict):
                delta = choice.get("message")
            if not isinstance(delta, dict):
                continue
            role = delta.get("role")
            if role:
                self.roles.add(str(role)[:20])
            for key in ("content", "reasoning_content", "reasoning", "reasoning_text"):
                value = delta.get(key)
                if isinstance(value, str) and value:
                    if key == "content":
                        self.content_chars += len(value)
                    else:
                        self.reasoning_chars += len(value)
                elif isinstance(value, list) and value:
                    if key == "content":
                        self.content_chars += 1
                    else:
                        self.reasoning_chars += 1
            refusal = delta.get("refusal")
            if isinstance(refusal, str) and refusal:
                self.refusal_chars += len(refusal)
            tool_calls = delta.get("tool_calls")
            if isinstance(tool_calls, list) and tool_calls:
                self.tool_call_chunks += len(tool_calls)
            elif isinstance(tool_calls, dict) and tool_calls:
                self.tool_call_chunks += 1
            function_call = delta.get("function_call")
            if function_call:
                self.tool_call_chunks += 1

    def summary(self) -> dict[str, Any]:
        return {
            "bytes": self.total_bytes, "events": self.event_count, "json": self.json_events,
            "malformed": self.malformed_events, "comments": self.comment_lines, "done": self.done,
            "roles": sorted(self.roles), "finish": sorted(self.finish_reasons),
            "content_chars": self.content_chars, "reasoning_chars": self.reasoning_chars,
            "tool_chunks": self.tool_call_chunks, "refusal_chars": self.refusal_chars,
            "usage": self.usage if self.usage_seen else None,
            "error": {"message": self.error[0], "code": self.error[1]} if self.error else None,
        }


def is_loopback(host: str) -> bool:
    return host in {"127.0.0.1", "::1", "localhost", "::ffff:127.0.0.1"}


def parse_retry_after(value: Optional[str], fallback: int) -> int:
    try:
        seconds = int(float(value or ""))
        return max(3, min(seconds, 3600))
    except (TypeError, ValueError):
        return fallback


# ---------------------------------------------------------------------------
# exceptions
# ---------------------------------------------------------------------------

class UpstreamError(RuntimeError):
    def __init__(self, message: str, status: int = 502, code: str = "upstream_error"):
        super().__init__(message)
        self.status = status
        self.code = code


class UpstreamHTTPError(RuntimeError):
    def __init__(self, status: int, body: bytes, ctype: str, account: Optional[dict], message: str, code: str = ""):
        super().__init__(message)
        self.status = status
        self.body = body
        self.ctype = ctype
        self.account = account
        self.message = message
        self.code = code or f"upstream_http_{status}"


class InputError(RuntimeError):
    def __init__(self, status: int, message: str, code: str = "invalid_request"):
        super().__init__(message)
        self.status = status
        self.message = message
        self.code = code


# ---------------------------------------------------------------------------
# SQLite layer
# ---------------------------------------------------------------------------

class Database:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(path), check_same_thread=False, timeout=20)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=6000")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS accounts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    source TEXT NOT NULL DEFAULT 'manual',
                    auth_file TEXT,
                    token TEXT NOT NULL,
                    token_hash TEXT NOT NULL UNIQUE,
                    login TEXT,
                    user_id TEXT,
                    avatar_url TEXT,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    status TEXT NOT NULL DEFAULT 'active',
                    cooldown_until INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    last_used_ms INTEGER,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS requests (
                    id TEXT PRIMARY KEY,
                    ts INTEGER NOT NULL,
                    account_id INTEGER,
                    account_name TEXT,
                    endpoint TEXT,
                    model TEXT,
                    stream INTEGER NOT NULL DEFAULT 0,
                    status INTEGER NOT NULL DEFAULT 0,
                    success INTEGER NOT NULL DEFAULT 0,
                    latency_ms REAL NOT NULL DEFAULT 0,
                    ttft_ms REAL,
                    prompt_tokens INTEGER NOT NULL DEFAULT 0,
                    completion_tokens INTEGER NOT NULL DEFAULT 0,
                    total_tokens INTEGER NOT NULL DEFAULT 0,
                    cached_tokens INTEGER NOT NULL DEFAULT 0,
                    error_code TEXT,
                    error_message TEXT,
                    client TEXT,
                    user_agent TEXT,
                    key_label TEXT,
                    source TEXT NOT NULL DEFAULT 'api'
                );
                CREATE INDEX IF NOT EXISTS idx_requests_ts ON requests(ts DESC);
                CREATE INDEX IF NOT EXISTS idx_requests_account ON requests(account_id);
                CREATE TABLE IF NOT EXISTS api_keys (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    label TEXT NOT NULL,
                    key_prefix TEXT NOT NULL,
                    key_hash TEXT NOT NULL UNIQUE,
                    created_at INTEGER NOT NULL,
                    last_used_ms INTEGER,
                    requests INTEGER NOT NULL DEFAULT 0,
                    enabled INTEGER NOT NULL DEFAULT 1
                );
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                """
            )
            self._conn.commit()

    def execute(self, sql: str, params: tuple | list = ()) -> int:
        with self._lock:
            cur = self._conn.execute(sql, params)
            self._conn.commit()
            return int(cur.lastrowid or 0)

    def query(self, sql: str, params: tuple | list = ()) -> list[dict]:
        with self._lock:
            return [dict(row) for row in self._conn.execute(sql, params).fetchall()]

    def query_one(self, sql: str, params: tuple | list = ()) -> Optional[dict]:
        rows = self.query(sql, params)
        return rows[0] if rows else None


class Settings:
    DEFAULTS = {
        "upstreamBase": DEFAULT_UPSTREAM,
        "proxy": "",
        "modelCacheTtl": 300,
        "connectTimeout": 15,
        "readTimeout": 900,
        "authEnabled": False,
    }

    def __init__(self, db: Database, runtime_defaults: dict[str, Any]):
        self.db = db
        for key, value in {**self.DEFAULTS, **runtime_defaults}.items():
            self.db.execute("INSERT OR IGNORE INTO settings(key, value) VALUES(?, ?)", (key, json.dumps(value)))

    def all(self) -> dict[str, Any]:
        out = dict(self.DEFAULTS)
        for row in self.db.query("SELECT key, value FROM settings"):
            try:
                out[row["key"]] = json.loads(row["value"])
            except (ValueError, TypeError):
                out[row["key"]] = row["value"]
        return out

    def save(self, values: dict[str, Any]) -> None:
        for key, value in values.items():
            self.db.execute(
                "INSERT INTO settings(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, json.dumps(value, ensure_ascii=False)),
            )


# ---------------------------------------------------------------------------
# account pool
# ---------------------------------------------------------------------------

class AccountManager:
    def __init__(self, db: Database, desktop_auth_file: Optional[str]):
        self.db = db
        self.desktop_auth_file = Path(desktop_auth_file) if desktop_auth_file else None
        self._lock = threading.RLock()

    def _read_desktop_auth(self) -> Optional[dict]:
        if not self.desktop_auth_file or not self.desktop_auth_file.exists():
            return None
        data = json.loads(self.desktop_auth_file.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return None
        account = data.get("account") if isinstance(data.get("account"), dict) else data
        token = account.get("token")
        if not isinstance(token, str) or not token.strip():
            return None
        user = account.get("user") if isinstance(account.get("user"), dict) else {}
        return {
            "token": token.strip(),
            "token_hash": sha256_text(token.strip()),
            "login": str(user.get("login") or ""),
            "user_id": str(user.get("user_id") or ""),
            "avatar_url": str(user.get("avatar_url") or ""),
            "auth_file": str(self.desktop_auth_file),
        }

    def sync_desktop(self, force: bool = False) -> Optional[dict]:
        with self._lock:
            try:
                info = self._read_desktop_auth()
            except (OSError, ValueError) as exc:
                LOG.warning("读取桌面端登录凭据失败: %s", exc)
                return None
            if not info:
                return None
            now = now_ms()
            row = self.db.query_one("SELECT * FROM accounts WHERE source='desktop' ORDER BY id LIMIT 1")
            if row is None:
                new_id = self.db.execute(
                    """INSERT INTO accounts(name, source, auth_file, token, token_hash, login, user_id, avatar_url,
                       enabled, status, created_at, updated_at) VALUES(?, 'desktop', ?, ?, ?, ?, ?, ?, 1, 'active', ?, ?)""",
                    ("桌面端账号", info["auth_file"], info["token"], info["token_hash"], info["login"], info["user_id"], info["avatar_url"], now, now),
                )
                LOG.info("已发现桌面端账号: %s (uid %s)", info["login"] or "未知", info["user_id"] or "?")
                return self.db.query_one("SELECT * FROM accounts WHERE id=?", (new_id,))
            changed = (
                row["token_hash"] != info["token_hash"]
                or (row["login"] or "") != info["login"]
                or (row["user_id"] or "") != info["user_id"]
                or (row["avatar_url"] or "") != info["avatar_url"]
                or (row["auth_file"] or "") != info["auth_file"]
            )
            if changed or force:
                if changed:
                    self.db.execute(
                        """UPDATE accounts SET auth_file=?, token=?, token_hash=?, login=?, user_id=?, avatar_url=?,
                           status='active', cooldown_until=0, last_error=NULL, updated_at=? WHERE id=?""",
                        (info["auth_file"], info["token"], info["token_hash"], info["login"], info["user_id"], info["avatar_url"], now, row["id"]),
                    )
                    LOG.info("桌面端凭据已更新并热加载: %s", info["login"] or row["id"])
                else:
                    self.db.execute("UPDATE accounts SET auth_file=?, updated_at=? WHERE id=?", (info["auth_file"], now, row["id"]))
            return self.db.query_one("SELECT * FROM accounts WHERE id=?", (row["id"],))

    def add_manual(self, name: str, token: str, login: str = "", user_id: str = "", avatar_url: str = "") -> dict:
        token = token.strip()
        if not token:
            raise ValueError("token 为空")
        token_hash = sha256_text(token)
        with self._lock:
            if self.db.query_one("SELECT id FROM accounts WHERE token_hash=?", (token_hash,)):
                raise ValueError("这份凭据已经在账号池里")
            now = now_ms()
            new_id = self.db.execute(
                """INSERT INTO accounts(name, source, token, token_hash, login, user_id, avatar_url, enabled, status, created_at, updated_at)
                   VALUES(?, 'manual', ?, ?, ?, ?, ?, 1, 'active', ?, ?)""",
                (name.strip()[:60] or "手动账号", token, token_hash, login, user_id, avatar_url, now, now),
            )
            return self.db.query_one("SELECT * FROM accounts WHERE id=?", (new_id,))

    def list_accounts(self) -> list[dict]:
        self.sync_desktop()
        now = now_ms()
        self.db.execute("UPDATE accounts SET status='active', cooldown_until=0 WHERE status IN ('cooldown','invalid') AND cooldown_until>0 AND cooldown_until<=?", (now,))
        rows = self.db.query(
            "SELECT * FROM accounts ORDER BY CASE source WHEN 'desktop' THEN 0 ELSE 1 END, id"
        )
        out = []
        for row in rows:
            stats = self.db.query_one(
                "SELECT COUNT(*) AS total, COALESCE(SUM(success),0) AS success, COALESCE(SUM(CASE WHEN success=0 THEN 1 ELSE 0 END),0) AS errors, MAX(ts) AS last_request FROM requests WHERE account_id=?",
                (row["id"],),
            ) or {}
            item = self.serialize_account(row)
            item["totalRequests"] = int(stats.get("total") or 0)
            item["successCount"] = int(stats.get("success") or 0)
            item["errorCount"] = int(stats.get("errors") or 0)
            item["lastRequestMs"] = stats.get("last_request")
            out.append(item)
        return out

    def serialize_account(self, row: dict) -> dict:
        now = now_ms()
        status = row["status"]
        if status in ("cooldown", "invalid") and row["cooldown_until"] and row["cooldown_until"] <= now:
            status = "active"
        if not row["enabled"]:
            status = "paused"
        return {
            "id": row["id"],
            "name": row["name"],
            "source": row["source"],
            "login": row.get("login") or "",
            "userId": row.get("user_id") or "",
            "avatarUrl": row.get("avatar_url") or "",
            "tokenMask": mask_token(row.get("token") or ""),
            "enabled": bool(row["enabled"]),
            "status": status,
            "cooldownUntil": row.get("cooldown_until") or 0,
            "cooldownRemainingSec": max(0, int(((row.get("cooldown_until") or 0) - now) / 1000)) if status in ("cooldown", "invalid") else 0,
            "lastError": row.get("last_error") or "",
            "lastUsedMs": row.get("last_used_ms"),
            "createdAt": row.get("created_at"),
        }

    def pick(self, excluded_hashes: set[str]) -> Optional[dict]:
        with self._lock:
            self.sync_desktop()
            now = now_ms()
            self.db.execute("UPDATE accounts SET status='active', cooldown_until=0 WHERE status IN ('cooldown','invalid') AND cooldown_until>0 AND cooldown_until<=?", (now,))
            rows = self.db.query(
                "SELECT * FROM accounts WHERE enabled=1 AND status='active' ORDER BY COALESCE(last_used_ms,0) ASC, id ASC"
            )
            for row in rows:
                if row["token_hash"] not in excluded_hashes:
                    return row
            return None

    def touch(self, account_id: int) -> None:
        self.db.execute("UPDATE accounts SET last_used_ms=?, updated_at=? WHERE id=?", (now_ms(), now_ms(), account_id))

    def mark_success(self, account_id: int) -> None:
        self.db.execute("UPDATE accounts SET status='active', cooldown_until=0, last_error=NULL, updated_at=? WHERE id=?", (now_ms(), account_id))

    def mark_failure(self, account_id: int, kind: str, message: str, cooldown_ms: int) -> None:
        now = now_ms()
        status = "invalid" if kind == "auth" else "cooldown"
        self.db.execute(
            "UPDATE accounts SET status=?, cooldown_until=?, last_error=?, updated_at=? WHERE id=? AND enabled=1",
            (status, now + max(1000, cooldown_ms), (message or "")[:300], now, account_id),
        )

    def set_enabled(self, account_id: int, enabled: bool) -> None:
        row = self.db.query_one("SELECT * FROM accounts WHERE id=?", (account_id,))
        if not row:
            raise ValueError("账号不存在")
        now = now_ms()
        if enabled:
            self.db.execute("UPDATE accounts SET enabled=1, status='active', cooldown_until=0, last_error=NULL, updated_at=? WHERE id=?", (now, account_id))
            if row["source"] == "desktop":
                self.sync_desktop()
        else:
            self.db.execute("UPDATE accounts SET enabled=0, updated_at=? WHERE id=?", (now, account_id))

    def remove(self, account_id: int) -> None:
        row = self.db.query_one("SELECT * FROM accounts WHERE id=?", (account_id,))
        if not row:
            raise ValueError("账号不存在")
        if row["source"] == "desktop":
            raise ValueError("桌面端账号由 auth.json 自动维护，可暂停或直接退出桌面端登录")
        self.db.execute("DELETE FROM accounts WHERE id=?", (account_id,))


# ---------------------------------------------------------------------------
# true direct transport: bypass TUN / fake-IP proxies by binding a physical NIC
# ---------------------------------------------------------------------------

_FAKE_IP_NET = ipaddress.ip_network("198.18.0.0/15")
_LINK_LOCAL_NET = ipaddress.ip_network("169.254.0.0/16")
_LOOPBACK_NET = ipaddress.ip_network("127.0.0.0/8")
_VIRTUAL_IFACE_HINTS = (
    "flclash", "clash", "mihomo", "meta tunnel", "sing-box", "singbox",
    "tun", "tap", "virtual", "vmware", "virtualbox", "vbox", "hyper-v",
    "vethernet", "wsl", "loopback", "tailscale", "zerotier", "wireguard",
    "openvpn", "vpn", "proxy",
)


def _usable_source_ip(value: str) -> bool:
    try:
        addr = ipaddress.ip_address(str(value).strip())
    except ValueError:
        return False
    if addr.version != 4 or addr.is_loopback or addr.is_link_local or addr.is_multicast or addr.is_unspecified:
        return False
    return addr not in _FAKE_IP_NET and addr not in _LINK_LOCAL_NET and addr not in _LOOPBACK_NET


def _usable_public_ip(value: str) -> bool:
    try:
        addr = ipaddress.ip_address(str(value).strip())
    except ValueError:
        return False
    return addr.version == 4 and addr.is_global and addr not in _FAKE_IP_NET


def _usable_dns_server(value: str) -> bool:
    try:
        addr = ipaddress.ip_address(str(value).strip())
    except ValueError:
        return False
    if addr.version != 4 or addr.is_unspecified or addr.is_multicast or addr.is_loopback:
        return False
    return addr not in _FAKE_IP_NET and addr not in _LINK_LOCAL_NET


def _skip_dns_name(data: bytes, off: int) -> int:
    """Return the offset just past a (possibly compressed) DNS name."""
    while off < len(data):
        length = data[off]
        if length == 0:
            return off + 1
        if length & 0xC0 == 0xC0:
            return off + 2
        off += 1 + length
    return len(data)


def _dns_query_a(host: str, server: str, source_ip: str, timeout: float = 1.8) -> tuple[list[str], int]:
    """Resolve A records over UDP from a socket bound to source_ip.

    Binding both the UDP socket and the later TCP socket to the physical NIC's
    address is what makes this independent of a TUN fake-IP DNS resolver.
    """
    labels = [label for label in host.rstrip(".").split(".") if label]
    qname = b"".join(bytes([len(label)]) + label.encode("ascii") for label in labels) + b"\x00"
    tid = random.randint(0, 0xFFFF)
    packet = struct.pack(">HHHHHH", tid, 0x0100, 1, 0, 0, 0) + qname + struct.pack(">HH", 1, 1)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.bind((source_ip, 0))
        sock.settimeout(timeout)
        sock.sendto(packet, (server, 53))
        data, _peer = sock.recvfrom(4096)
    finally:
        sock.close()
    if len(data) < 12:
        return [], 0
    rid, flags, qdcount, ancount, _ns, _ar = struct.unpack(">HHHHHH", data[:12])
    if rid != tid or flags & 0x000F:
        return [], 0
    off = 12
    for _ in range(qdcount):
        off = _skip_dns_name(data, off) + 4
        if off > len(data):
            return [], 0
    ips: list[str] = []
    ttl_min: Optional[int] = None
    for _ in range(ancount):
        off = _skip_dns_name(data, off)
        if off + 10 > len(data):
            break
        rtype, rclass, ttl, rdlen = struct.unpack(">HHIH", data[off:off + 10])
        off += 10
        if off + rdlen > len(data):
            break
        if rtype == 1 and rclass == 1 and rdlen == 4:
            ip = socket.inet_ntoa(data[off:off + 4])
            if ip not in ips:
                ips.append(ip)
            ttl_min = ttl if ttl_min is None else min(ttl_min, ttl)
        off += rdlen
    return ips, int(ttl_min if ttl_min is not None else 60)


def _tcp_reachable(source_ip: str, ip: str, port: int, timeout: float = 2.0) -> bool:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind((source_ip, 0))
        sock.settimeout(timeout)
        sock.connect((ip, port))
        return True
    except OSError:
        return False
    finally:
        sock.close()


def _query_physical_interfaces() -> list[dict]:
    """Ask Windows for up interfaces with IPv4 + DNS, dropping virtual/TUN ones."""
    script = (
        "$ErrorActionPreference='SilentlyContinue';"
        "[Console]::OutputEncoding=[System.Text.Encoding]::UTF8;"
        "@(Get-NetIPConfiguration | Where-Object { $_.NetAdapter.Status -eq 'Up' -and $_.IPv4Address } | ForEach-Object {"
        "  [pscustomobject]@{ alias=[string]$_.InterfaceAlias; desc=[string]$_.InterfaceDescription;"
        "    ips=@($_.IPv4Address | ForEach-Object { [string]$_.IPAddress });"
        "    dns=@($_.DNSServer | Where-Object { $_.AddressFamily -eq 2 } | ForEach-Object { [string]$_.ServerAddresses }) } })"
        " | ConvertTo-Json -Compress -Depth 4"
    )
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    try:
        done = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", script],
            capture_output=True, timeout=8, creationflags=flags,
        )
        text = done.stdout.decode("utf-8", errors="replace").lstrip("\ufeff").strip()
        data = json.loads(text) if text else []
    except (OSError, subprocess.SubprocessError, ValueError):
        return []
    if isinstance(data, dict):
        data = [data]
    if not isinstance(data, list):
        return []
    interfaces: list[dict] = []
    for item in data:
        if not isinstance(item, dict):
            continue
        alias = str(item.get("alias") or "")
        desc = str(item.get("desc") or "")
        label = f"{alias} {desc}".lower()
        if any(hint in label for hint in _VIRTUAL_IFACE_HINTS):
            continue
        ips = item.get("ips") or []
        dns = item.get("dns") or []
        if isinstance(ips, str):
            ips = [ips]
        if isinstance(dns, str):
            dns = [dns]
        for ip in ips:
            if _usable_source_ip(ip):
                interfaces.append({
                    "alias": alias or desc or "physical",
                    "src": str(ip).strip(),
                    "dns": [str(d).strip() for d in dns if _usable_dns_server(d)],
                })
    return interfaces


def _fallback_interfaces() -> list[dict]:
    """Enumerate local IPv4s via the OS hostname table (fast, no subprocess)."""
    result: list[dict] = []
    seen: set[str] = set()
    try:
        infos = socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET, socket.SOCK_STREAM)
    except OSError:
        return result
    for info in infos:
        ip = str(info[4][0])
        if ip not in seen and _usable_source_ip(ip):
            seen.add(ip)
            result.append({"alias": "physical", "src": ip, "dns": []})
    # VirtualBox host-only adapters commonly use 192.168.56.0/24; probe them
    # after real LAN/WLAN addresses so discovery does not wait on their timeout.
    result.sort(key=lambda item: item["src"].startswith("192.168.56."))
    return result


class DirectRouteResolver:
    """Find (physical source IP, real upstream IP) pairs for direct traffic.

    FlClash/Mihomo-style TUN mode installs a default route and fake-IP DNS
    (198.18.0.0/15). ``requests`` honouring or ignoring HTTP_PROXY therefore
    still goes through the proxy core. Binding DNS + TCP to the physical
    adapter's own address sends the packets out of that adapter instead.
    """

    def __init__(self, ttl: float = 300.0, negative_ttl: float = 20.0):
        self.ttl = ttl
        self.negative_ttl = negative_ttl
        self._lock = threading.RLock()
        self._cache: dict[tuple[str, int], tuple[float, Optional[dict]]] = {}
        self._iface_cache: tuple[float, list[dict]] = (0.0, [])
        self._last_log = ""

    def _interfaces(self, refresh: bool = False) -> list[dict]:
        now = time.time()
        if not refresh and self._iface_cache[1] and now - self._iface_cache[0] < 60:
            return self._iface_cache[1]
        items = _fallback_interfaces()
        if not items:
            items = _query_physical_interfaces()
        self._iface_cache = (now, items)
        return items

    def _discover(self, host: str, port: int) -> Optional[dict]:
        for iface in self._interfaces(refresh=True):
            src = iface["src"]
            servers = list(iface.get("dns") or [])
            for extra in ("223.5.5.5", "119.29.29.29"):
                if extra not in servers:
                    servers.append(extra)
            for server in servers:
                try:
                    ips, _ttl = _dns_query_a(host, server, src)
                except (OSError, UnicodeError, struct.error, ValueError):
                    continue
                for ip in ips:
                    if _usable_public_ip(ip) and _tcp_reachable(src, ip, port):
                        return {"src": src, "ip": ip, "port": port, "iface": iface.get("alias", "physical"), "dns": server}
        return None

    def resolve(self, host: str, port: int = 443) -> Optional[dict]:
        host = (host or "").strip().lower().rstrip(".")
        if not host:
            return None
        key = (host, port)
        with self._lock:
            now = time.time()
            cached = self._cache.get(key)
            if cached and cached[0] > now:
                return cached[1]
            route = self._discover(host, port)
            self._cache[key] = (now + (self.ttl if route else self.negative_ttl), route)
            if route:
                label = f"{route['iface']} {route['src']} -> {host} ({route['ip']}:{port})"
                if label != self._last_log:
                    LOG.info("直连路由已就绪：%s，绕过 TUN/系统代理", label)
                    self._last_log = label
            else:
                LOG.warning("未找到可绕过 TUN 的物理直连路由：%s:%s（将回退普通直连）", host, port)
            return route

    def invalidate(self, host: str, port: int = 443) -> None:
        with self._lock:
            self._cache.pop(((host or "").strip().lower().rstrip("."), port), None)
            self._iface_cache = (0.0, [])

    def status(self) -> dict:
        now = time.time()
        with self._lock:
            routes = [
                {"host": host, "port": port, "interface": route.get("iface", ""), "source": route["src"], "address": route["ip"], "dns": route.get("dns", "")}
                for (host, port), (expires, route) in self._cache.items()
                if route and expires > now
            ]
        return {"mode": "physical-bypass" if routes else "plain-or-pending", "routes": routes}


class _PinnedSourceAdapter(HTTPAdapter):
    """requests adapter that binds the local NIC and keeps TLS SNI/cert host."""

    def __init__(self, source_ip: str, server_hostname: Optional[str] = None, **kwargs: Any):
        self._source_ip = source_ip
        self._server_hostname = server_hostname
        super().__init__(**kwargs)

    def init_poolmanager(self, connections, maxsize, block=False, **pool_kwargs):
        pool_kwargs["source_address"] = (self._source_ip, 0)
        if self._server_hostname:
            pool_kwargs["server_hostname"] = self._server_hostname
            pool_kwargs["assert_hostname"] = self._server_hostname
        return super().init_poolmanager(connections, maxsize, block, **pool_kwargs)


# ---------------------------------------------------------------------------
# upstream client with round-robin failover
# ---------------------------------------------------------------------------

class UpstreamClient:
    def __init__(self, db: Database, settings: Settings, accounts: AccountManager):
        self.db = db
        self.settings = settings
        self.accounts = accounts
        self.session_id = str(uuid.uuid4())
        self._models_lock = threading.Lock()
        self._models_cache: Optional[tuple[int, bytes, str]] = None
        self._models_time = 0.0
        self._models_base = ""
        self.direct = DirectRouteResolver()
        try:
            cfg = self.settings.all()
            if not str(cfg.get("proxy") or "").strip():
                parts = urlsplit(str(cfg["upstreamBase"]))
                if parts.scheme == "https" and parts.hostname:
                    threading.Thread(
                        target=self._prewarm_direct,
                        args=(parts.hostname, parts.port or 443),
                        daemon=True,
                        name="moongate-direct-prewarm",
                    ).start()
        except Exception:
            pass

    def _prewarm_direct(self, host: str, port: int) -> None:
        try:
            self.direct.resolve(host, port)
        except Exception:
            pass

    def invalidate_models(self) -> None:
        with self._models_lock:
            self._models_cache = None
            self._models_time = 0.0

    def _headers(self, token: str, stream: bool) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "text/event-stream" if stream else "application/json",
            "User-Agent": "OpenSeek/0.2.76",
            "X-MoonBit-Session-Id": self.session_id,
            "X-MoonBit-Turn-Id": str(uuid.uuid4()),
        }

    @staticmethod
    def _proxies(proxy: str) -> Optional[dict[str, str]]:
        return {"http": proxy, "https": proxy} if proxy else None

    def _direct_request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str],
        timeout: tuple[int, int],
        stream: bool = False,
        data: Optional[bytes] = None,
    ) -> tuple[requests.Session, requests.Response, str, Optional[dict]]:
        """Send one request without any proxy.

        Order: (1) physical-NIC bypass for TUN/fake-IP interception, (2) plain
        trust_env=False direct. If the bypass path fails before a response is
        received it is invalidated and the plain path is tried immediately.
        """
        parts = urlsplit(url)
        scheme = parts.scheme.lower()
        host = parts.hostname or ""
        port = parts.port or (443 if scheme == "https" else 80)
        route: Optional[dict] = None
        if scheme in ("http", "https") and host:
            try:
                route = self.direct.resolve(host, port)
            except Exception:
                route = None
        plans: list[tuple[str, Optional[dict]]] = []
        if route:
            plans.append(("physical-direct", route))
        plans.append(("plain-direct", None))
        last_exc: Optional[Exception] = None
        for label, chosen in plans:
            session = requests.Session()
            session.trust_env = False
            target = url
            send_headers = dict(headers)
            try:
                if chosen:
                    session.mount(
                        scheme + "://",
                        _PinnedSourceAdapter(chosen["src"], host if scheme == "https" else None, pool_connections=1, pool_maxsize=1),
                    )
                    netloc = f"{chosen['ip']}:{parts.port}" if parts.port else chosen["ip"]
                    target = urlunsplit((scheme, netloc, parts.path, parts.query, ""))
                    send_headers["Host"] = parts.netloc
                resp = session.request(
                    method, target, data=data, headers=send_headers, stream=stream,
                    timeout=timeout, proxies=None,
                )
                return session, resp, label, chosen
            except requests.RequestException as exc:
                session.close()
                last_exc = exc
                if chosen:
                    self.direct.invalidate(host, port)
        raise last_exc if last_exc is not None else requests.RequestException("没有可用的直连线路")

    def _open(
        self,
        method: str,
        path: str,
        body: Optional[bytes] = None,
        *,
        stream: bool = False,
        timeout: Optional[tuple[int, int]] = None,
        touch_account: bool = True,
    ) -> tuple[requests.Session, requests.Response, dict]:
        cfg = self.settings.all()
        base = str(cfg["upstreamBase"]).rstrip("/")
        proxy = str(cfg.get("proxy") or "").strip()
        timeout = timeout or (int(cfg["connectTimeout"]), int(cfg["readTimeout"]))
        attempted: set[str] = set()
        last_http: Optional[UpstreamHTTPError] = None
        last_exc: Optional[Exception] = None
        max_attempts = 5
        while True:
            acc = self.accounts.pick(attempted)
            if acc is None:
                break
            attempted.add(acc["token_hash"])
            # 只读观测（如余额）不应改变账号轮转顺序。
            if touch_account:
                self.accounts.touch(acc["id"])
            resp: Optional[requests.Response] = None
            # 上游偶发 SSL EOF、RemoteDisconnected、连接重置。这些错误发生在
            # 收到任何响应头之前，不代表 token 失效。指数退避 + 抖动重试；
            # 直连模式下 _direct_request 会先尝试绑定物理网卡的真直连（绕过
            # FlClash 等 TUN 接管），失败再回退普通直连；绝不因此冷却账号。
            for attempt in range(1, max_attempts + 1):
                route_name = "configured-proxy" if proxy else "direct"
                session: Optional[requests.Session] = None
                try:
                    if proxy:
                        session = requests.Session()
                        session.trust_env = False
                        resp = session.request(
                            method,
                            base + path,
                            data=body,
                            headers=self._headers(acc["token"], stream),
                            stream=stream,
                            timeout=timeout,
                            proxies={"http": proxy, "https": proxy},
                        )
                    else:
                        session, resp, route_name, _route = self._direct_request(
                            method,
                            base + path,
                            headers=self._headers(acc["token"], stream),
                            data=body,
                            stream=stream,
                            timeout=timeout,
                        )
                    break
                except requests.RequestException as exc:
                    if session is not None:
                        session.close()
                    last_exc = exc
                    if attempt < max_attempts:
                        delay = min(4.0, 0.5 * (2 ** (attempt - 1))) + random.uniform(0.0, 0.25)
                        LOG.warning(
                            "账号 %s 网络错误（第 %d/%d 次，route=%s，%.2fs 后重试）: %s: %s",
                            acc["name"], attempt, max_attempts, route_name, delay, type(exc).__name__, str(exc)[:200],
                        )
                        time.sleep(delay)
                        continue
                    LOG.warning("账号 %s 网络错误（route=%s，已尝试 %d 次）: %s: %s", acc["name"], route_name, max_attempts, type(exc).__name__, str(exc)[:260])
            if resp is None:
                continue
            code = resp.status_code
            if code in (401, 403):
                raw = resp.content
                ctype = resp.headers.get("Content-Type", "application/json; charset=utf-8")
                msg, err_code = extract_error_info(raw)
                resp.close()
                session.close()
                # 凭据轮换时，桌面端可能刚写完新的 auth.json。先强制重读一次本机
                # 登录态；若拿到了新 token，直接把它当作同一账号的刷新后凭据重试，
                # 不把刚登录成功的账号误标成失效。未变化才进入认证失败冷却。
                if acc.get("source") == "desktop":
                    fresh = self.accounts.sync_desktop(force=True)
                    if fresh and fresh.get("token_hash") != acc.get("token_hash") and fresh.get("enabled"):
                        LOG.info("桌面端凭据已轮换，认证失败后自动使用新登录态重试")
                        continue
                self.accounts.mark_failure(acc["id"], "auth", msg, 300_000)
                last_http = UpstreamHTTPError(code, raw, ctype, acc, msg, err_code)
                LOG.warning("账号 %s 认证失败 %s: %s", acc["name"], code, msg)
                continue
            if code == 429 or code >= 500:
                raw = resp.content
                ctype = resp.headers.get("Content-Type", "application/json; charset=utf-8")
                msg, err_code = extract_error_info(raw)
                cooldown_sec = parse_retry_after(resp.headers.get("Retry-After"), 60 if code == 429 else 15)
                resp.close()
                session.close()
                self.accounts.mark_failure(acc["id"], "rate" if code == 429 else "server", msg, cooldown_sec * 1000)
                last_http = UpstreamHTTPError(code, raw, ctype, acc, msg, err_code)
                LOG.warning("账号 %s 暂时不可用 %s（冷却 %ss）: %s", acc["name"], code, cooldown_sec, msg)
                continue
            return session, resp, acc
        if last_http is not None:
            raise last_http
        if last_exc is not None:
            raise UpstreamError(f"连接上游失败: {type(last_exc).__name__}: {str(last_exc)[:260]}", 502, "upstream_unreachable")
        raise UpstreamError("账号池中没有可用账号（可能全部暂停、冷却或凭据失效）；请到控制台检查账号状态", 503, "pool_unavailable")

    def open_chat(self, payload: bytes, *, stream: bool, timeout: Optional[tuple[int, int]] = None):
        return self._open("POST", "/chat/completions", payload, stream=stream, timeout=timeout)

    def list_models(self, force: bool = False) -> tuple[int, bytes, str]:
        cfg = self.settings.all()
        base = str(cfg["upstreamBase"]).rstrip("/")
        ttl = int(cfg.get("modelCacheTtl") or 300)
        with self._models_lock:
            if not force and self._models_cache is not None and self._models_base == base and time.time() - self._models_time < ttl:
                return self._models_cache
        try:
            session, resp, _acc = self._open("GET", "/models", timeout=(int(cfg["connectTimeout"]), min(60, int(cfg["readTimeout"]))))
        except UpstreamHTTPError as exc:
            return exc.status, exc.body, exc.ctype
        try:
            result = (resp.status_code, resp.content, resp.headers.get("Content-Type", "application/json; charset=utf-8"))
        finally:
            resp.close()
            session.close()
        if result[0] == 200:
            with self._models_lock:
                self._models_cache = result
                self._models_time = time.time()
                self._models_base = base
        return result

    def verify_token(self, token: str) -> dict:
        cfg = self.settings.all()
        parts = urlsplit(str(cfg["upstreamBase"]))
        url = f"{parts.scheme}://{parts.netloc}/v1/auth/me"
        proxy = str(cfg.get("proxy") or "").strip()
        headers = {"Authorization": f"Bearer {token.strip()}", "User-Agent": "OpenSeek/0.2.76", "Accept": "application/json"}
        timeout = (int(cfg["connectTimeout"]), 20)
        session: Optional[requests.Session] = None
        try:
            if proxy:
                session = requests.Session()
                session.trust_env = False
                resp = session.get(url, headers=headers, proxies=self._proxies(proxy), timeout=timeout)
            else:
                session, resp, _label, _route = self._direct_request("GET", url, headers=headers, timeout=timeout)
            if resp.status_code != 200:
                msg, _ = extract_error_info(resp.content)
                raise ValueError(f"凭据校验失败（HTTP {resp.status_code}）: {msg[:180]}")
            data = resp.json()
            if not isinstance(data, dict) or not data.get("user_id"):
                raise ValueError("上游没有返回有效的用户信息")
            return data
        except requests.RequestException as exc:
            raise ValueError(f"连接上游校验凭据失败: {type(exc).__name__}: {str(exc)[:160]}") from exc
        finally:
            if session is not None:
                session.close()


class BalanceService:
    """Read MoonBit365's real quota/credit status with a short-lived cache.

    This is strictly observability: it never writes requests/logs, never changes
    the account rotation, and never exposes a token. A refresh runs on a
    daemon thread so a slow upstream cannot block the rest of the console.
    """

    TTL = 30.0
    ERROR_TTL = 8.0

    def __init__(self, upstream: UpstreamClient):
        self.upstream = upstream
        self._lock = threading.Lock()
        self._data: Optional[dict] = None
        self._ok = False
        self._error: Optional[dict] = None
        self._last_attempt = 0.0
        self._last_success = 0.0
        self._inflight = False
        self._generation = 0
        self._event: Optional[threading.Event] = None

    @staticmethod
    def _price(value: Any) -> Optional[float]:
        if value is None or isinstance(value, bool):
            return None
        try:
            number = float(value)
        except (TypeError, ValueError):
            return None
        return round(number, 8) if math.isfinite(number) else None

    @staticmethod
    def _stamp(value: Any) -> Optional[int]:
        if value is None or isinstance(value, bool):
            return None
        try:
            number = int(value)
        except (TypeError, ValueError):
            return None
        return number if number > 0 else None

    @classmethod
    def _normalize(cls, raw: dict) -> dict:
        def window(name: str, reset: str = "") -> dict:
            out: dict[str, Any] = {
                "usedCny": cls._price(raw.get(f"{name}_used_cny")),
                "limitCny": cls._price(raw.get(f"{name}_limit_cny")),
            }
            if reset:
                out["resetsAt"] = cls._stamp(raw.get(reset))
            return out

        return {
            "currency": "CNY",
            "enabled": raw.get("enabled") is True,
            "creditsEnabled": raw.get("credits_enabled") is True,
            "configured": raw.get("configured") is True,
            "availableCny": cls._price(raw.get("available_credits_cny")),
            "windows": {
                "fiveHour": window("five_hour"),
                "weekly": window("weekly", "weekly_resets_at"),
                "monthly": window("monthly", "resets_at"),
                "total": window("total"),
            },
            "resetsAt": cls._stamp(raw.get("resets_at")),
            "nextExpiresAt": cls._stamp(raw.get("next_expires_at")),
        }

    def invalidate(self) -> None:
        """Drop cached data after upstream settings change."""
        with self._lock:
            self._generation += 1
            self._data = None
            self._error = None
            self._ok = False
            self._last_attempt = 0.0
            self._last_success = 0.0
            self._inflight = False
            self._event = None

    def _start_locked(self) -> threading.Event:
        self._inflight = True
        event = threading.Event()
        self._event = event
        generation = self._generation
        threading.Thread(
            target=self._refresh, args=(generation, event),
            daemon=True, name="moongate-balance",
        ).start()
        return event

    def _refresh(self, generation: int, event: threading.Event) -> None:
        data: Optional[dict] = None
        account: Optional[dict] = None
        error: Optional[dict] = None
        try:
            session, resp, acc = self.upstream._open(
                "GET", "/status", timeout=(5, 20), touch_account=False,
            )
            try:
                code = resp.status_code
                raw = resp.content
                ctype = resp.headers.get("Content-Type", "")
                if code != 200:
                    msg, err_code = extract_error_info(raw)
                    raise UpstreamHTTPError(code, raw, ctype, acc, msg, err_code)
                try:
                    payload = resp.json()
                except ValueError as exc:
                    raise UpstreamError("上游余额响应不是有效的 JSON", 502, "invalid_balance_response") from exc
                if not isinstance(payload, dict):
                    raise UpstreamError("上游余额响应格式异常", 502, "invalid_balance_response")
                data = self._normalize(payload)
                account = {
                    "id": acc.get("id"), "name": acc.get("name") or "",
                    "login": acc.get("login") or "", "source": acc.get("source") or "",
                    "avatarUrl": acc.get("avatar_url") or "",
                }
            finally:
                resp.close()
                session.close()
        except UpstreamHTTPError as exc:
            detail = f"HTTP {exc.status}: {exc.message[:240]}" if exc.message else f"HTTP {exc.status}"
            error = {"code": exc.code, "message": detail}
            LOG.warning("读取余额失败: %s", detail)
        except UpstreamError as exc:
            error = {"code": exc.code, "message": str(exc)[:300]}
            LOG.warning("读取余额失败: %s", str(exc)[:260])
        except Exception as exc:
            error = {"code": "balance_internal_error", "message": f"读取余额异常: {type(exc).__name__}: {str(exc)[:200]}"}
            LOG.exception("读取余额时发生异常")
        finished = time.time()
        with self._lock:
            if generation == self._generation:
                self._inflight = False
                self._last_attempt = finished
                if data is not None:
                    self._data = {**data, "account": account}
                    self._ok = True
                    self._last_success = finished
                    self._error = None
                    available = data.get("availableCny")
                    LOG.info("余额已刷新: 可用 %s 元，账号 %s", f"{available:.2f}" if isinstance(available, (int, float)) else "—", account.get("name") if account else "")
                else:
                    self._ok = False
                    self._error = error or {"code": "balance_unavailable", "message": "暂时没有取得余额数据"}
                if self._event is event:
                    self._event = None
        # 即使这一轮结果因配置变更被丢弃，也要唤醒等待旧 event 的调用方。
        event.set()

    def get(self, *, force: bool = False, wait: float = 0.0) -> dict:
        with self._lock:
            now = time.time()
            age = now - self._last_attempt if self._last_attempt else float("inf")
            ttl = self.TTL if self._ok else self.ERROR_TTL
            if not self._inflight and (force or age >= ttl):
                event = self._start_locked()
            else:
                event = self._event if self._inflight else None
        if wait > 0 and event is not None:
            event.wait(wait)
        return self.snapshot()

    def snapshot(self) -> dict:
        with self._lock:
            data = dict(self._data) if self._data is not None else None
            if data is not None and isinstance(data.get("windows"), dict):
                data["windows"] = {k: dict(v) for k, v in data["windows"].items()}
            ok = bool(self._ok and data is not None)
            if ok:
                state = "ready"
            elif data is not None:
                state = "stale"
            elif self._inflight and not self._last_attempt:
                state = "loading"
            else:
                state = "error"
            return {
                "ok": ok,
                "state": state,
                "available": data is not None,
                "stale": bool(data is not None and not ok),
                "refreshing": bool(self._inflight),
                "fetchedAt": int(self._last_success * 1000) if self._last_success else None,
                "checkedAt": int(self._last_attempt * 1000) if self._last_attempt else None,
                "ttlSeconds": int(self.TTL),
                **(data or {}),
                "error": dict(self._error) if self._error else None,
            }


# ---------------------------------------------------------------------------
# application context: persistence, analytics, panel operations
# ---------------------------------------------------------------------------

RANGE_SECONDS = {"1h": 3600, "24h": 86400, "7d": 7 * 86400, "30d": 30 * 86400}


class AppContext:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.started_at = time.time()
        self.data_dir = Path(args.data_dir).resolve()
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db = Database(self.data_dir / "gateway.db")
        runtime_defaults = {
            "upstreamBase": args.upstream.rstrip("/"),
            "proxy": args.proxy or "",
        }
        self.settings = Settings(self.db, runtime_defaults)
        self.accounts = AccountManager(self.db, args.auth_file)
        self.accounts.sync_desktop()
        self.upstream = UpstreamClient(self.db, self.settings, self.accounts)
        self.balance = BalanceService(self.upstream)
        self.balance.get(wait=0.0)

    # ---------- auth ----------
    @property
    def legacy_key_enabled(self) -> bool:
        return bool(self.args.api_key)

    def active_keys_count(self) -> int:
        row = self.db.query_one("SELECT COUNT(*) AS n FROM api_keys WHERE enabled=1")
        return int(row["n"] if row else 0)

    def auth_required(self) -> bool:
        # 一旦生成过控制台密钥，就保持入站鉴权开启——即使随后撤销了全部密钥，
        # 已撤销的旧密钥也只能得到 401，不能因为“0 枚有效密钥”退回匿名放行。
        return bool(
            self.legacy_key_enabled
            or self.active_keys_count() > 0
            or self.settings.all().get("authEnabled")
        )

    def authenticate(self, headers: Any) -> tuple[bool, str]:
        raw = str(headers.get("Authorization", "") or "").strip()
        supplied = raw[7:].strip() if raw.lower().startswith("bearer ") else raw
        if not supplied:
            supplied = str(headers.get("x-api-key", "") or "").strip()
        if supplied:
            if self.legacy_key_enabled and hmac.compare_digest(supplied, self.args.api_key):
                return True, "启动参数"
            row = self.db.query_one("SELECT id, label FROM api_keys WHERE key_hash=? AND enabled=1", (sha256_text(supplied),))
            if row:
                now = now_ms()
                self.db.execute("UPDATE api_keys SET last_used_ms=?, requests=requests+1 WHERE id=?", (now, row["id"]))
                return True, row["label"]
        if not self.auth_required():
            return True, "匿名"
        return False, ""

    # ---------- keys ----------
    def list_keys(self) -> list[dict]:
        rows = self.db.query("SELECT id, label, key_prefix, created_at, last_used_ms, requests FROM api_keys WHERE enabled=1 ORDER BY id DESC")
        return [{
            "id": r["id"], "label": r["label"], "keyPrefix": r["key_prefix"] + "…",
            "createdAt": r["created_at"], "lastUsedMs": r["last_used_ms"], "requests": r["requests"],
        } for r in rows]

    def create_key(self, label: str) -> dict:
        raw = "sk-mb365-" + secrets.token_urlsafe(32)
        prefix = raw[:14]
        now = now_ms()
        new_id = self.db.execute(
            "INSERT INTO api_keys(label, key_prefix, key_hash, created_at) VALUES(?, ?, ?, ?)",
            (label.strip()[:48] or "未命名密钥", prefix, sha256_text(raw), now),
        )
        self.settings.save({"authEnabled": True})
        return {"key": raw, "item": {"id": new_id, "label": label.strip()[:48] or "未命名密钥", "keyPrefix": prefix + "…", "createdAt": now, "lastUsedMs": None, "requests": 0}}

    def revoke_key(self, key_id: int) -> None:
        self.db.execute("DELETE FROM api_keys WHERE id=?", (key_id,))

    # ---------- settings ----------
    @property
    def base_url(self) -> str:
        host = "127.0.0.1" if self.args.host in ("0.0.0.0", "::") else self.args.host
        return f"http://{host}:{self.args.port}"

    def panel_settings(self) -> dict:
        cfg = self.settings.all()
        return {
            "upstreamBase": cfg["upstreamBase"],
            "proxy": cfg.get("proxy") or "",
            "modelCacheTtl": int(cfg["modelCacheTtl"]),
            "connectTimeout": int(cfg["connectTimeout"]),
            "readTimeout": int(cfg["readTimeout"]),
            "gatewayBase": self.base_url,
            "dataDir": str(self.data_dir),
            "authFile": str(self.args.auth_file or ""),
            "authFileExists": bool(self.args.auth_file and Path(self.args.auth_file).exists()),
            "legacyKeyEnabled": self.legacy_key_enabled,
            "panelPublic": bool(getattr(self.args, "panel_public", False)),
            "version": VERSION,
        }

    def save_panel_settings(self, body: dict) -> dict:
        updates: dict[str, Any] = {}
        if "upstreamBase" in body:
            value = str(body["upstreamBase"] or "").strip().rstrip("/")
            parts = urlsplit(value)
            if parts.scheme not in ("http", "https") or not parts.netloc:
                raise ValueError("上游地址必须是 http(s):// 开头的完整 URL")
            updates["upstreamBase"] = value[:300]
        if "proxy" in body:
            value = str(body["proxy"] or "").strip()
            if value and not re.match(r"^(http|https|socks5h?|socks4a?)://", value, re.I):
                raise ValueError("上游代理需要以 http://、https:// 或 socks5:// 开头；留空表示真直连（自动绑定物理网卡绕过 TUN/系统代理）")
            updates["proxy"] = value[:300]
        for key, lo, hi, label in [
            ("modelCacheTtl", 0, 86400, "模型缓存时间"),
            ("connectTimeout", 3, 120, "连接超时"),
            ("readTimeout", 30, 3600, "读取超时"),
        ]:
            if key in body:
                try:
                    value = int(body[key])
                except (TypeError, ValueError):
                    raise ValueError(f"{label}必须是整数")
                if value < lo or value > hi:
                    raise ValueError(f"{label}范围 {lo}–{hi}")
                updates[key] = value
        if updates:
            self.settings.save(updates)
            self.upstream.invalidate_models()
            if "upstreamBase" in updates or "proxy" in updates:
                self.balance.invalidate()
                self.balance.get(wait=0.0)
        return self.panel_settings()

    # ---------- request logging ----------
    def log_request(self, **r: Any) -> None:
        try:
            fields = [
                "id", "ts", "account_id", "account_name", "endpoint", "model", "stream", "status", "success",
                "latency_ms", "ttft_ms", "prompt_tokens", "completion_tokens", "total_tokens", "cached_tokens",
                "error_code", "error_message", "client", "user_agent", "key_label", "source",
            ]
            r.setdefault("ts", now_ms())
            r.setdefault("account_id", None)
            r.setdefault("account_name", "")
            r.setdefault("endpoint", "")
            r.setdefault("model", "")
            r.setdefault("stream", 0)
            r.setdefault("status", 0)
            r.setdefault("success", 0)
            r.setdefault("latency_ms", 0)
            r.setdefault("ttft_ms", None)
            r.setdefault("prompt_tokens", 0)
            r.setdefault("completion_tokens", 0)
            r.setdefault("total_tokens", 0)
            r.setdefault("cached_tokens", 0)
            r.setdefault("error_code", None)
            r.setdefault("error_message", None)
            r.setdefault("client", "")
            r.setdefault("user_agent", "")
            r.setdefault("key_label", "")
            r.setdefault("source", "api")
            self.db.execute(
                f"INSERT OR REPLACE INTO requests({', '.join(fields)}) VALUES({', '.join('?' for _ in fields)})",
                [r.get(f) for f in fields],
            )
        except Exception:
            LOG.exception("写入请求日志失败")

    def serialize_request(self, r: dict) -> dict:
        return {
            "id": r["id"], "ts": r["ts"], "accountId": r.get("account_id"), "accountName": r.get("account_name") or "",
            "endpoint": r.get("endpoint") or "", "model": r.get("model") or "", "stream": bool(r.get("stream")),
            "status": int(r.get("status") or 0), "success": bool(r.get("success")),
            "latencyMs": round(float(r.get("latency_ms") or 0), 1), "ttftMs": (round(float(r["ttft_ms"]), 1) if r.get("ttft_ms") is not None else None),
            "promptTokens": int(r.get("prompt_tokens") or 0), "completionTokens": int(r.get("completion_tokens") or 0),
            "totalTokens": int(r.get("total_tokens") or 0), "cachedTokens": int(r.get("cached_tokens") or 0),
            "errorCode": r.get("error_code") or "", "errorMessage": r.get("error_message") or "",
            "client": r.get("client") or "", "userAgent": r.get("user_agent") or "",
            "keyLabel": r.get("key_label") or "", "source": r.get("source") or "api",
        }

    # ---------- analytics ----------
    @staticmethod
    def normalize_range(range_key: str) -> str:
        return range_key if range_key in RANGE_SECONDS or range_key == "all" else "24h"

    @staticmethod
    def since_ms(range_key: str) -> Optional[int]:
        if range_key == "all":
            return None
        return now_ms() - RANGE_SECONDS[range_key] * 1000

    def overview(self, range_key: str) -> dict:
        range_key = self.normalize_range(range_key)
        since = self.since_ms(range_key)
        where = "WHERE ts>=?" if since is not None else ""
        params: tuple = (since,) if since is not None else ()
        t = self.db.query_one(
            f"""SELECT COUNT(*) AS requests, COALESCE(SUM(success),0) AS success,
                COALESCE(AVG(CASE WHEN success=1 THEN latency_ms END),0) AS avg_latency,
                COALESCE(AVG(CASE WHEN stream=1 AND success=1 THEN ttft_ms END),0) AS avg_ttft,
                COALESCE(SUM(prompt_tokens),0) AS prompt_tokens, COALESCE(SUM(completion_tokens),0) AS completion_tokens,
                COALESCE(SUM(total_tokens),0) AS total_tokens, COALESCE(SUM(cached_tokens),0) AS cached_tokens,
                COALESCE(SUM(CASE WHEN stream=1 THEN 1 ELSE 0 END),0) AS stream_requests
                FROM requests {where}""",
            params,
        ) or {}
        requests_count = int(t.get("requests") or 0)
        success = int(t.get("success") or 0)
        totals = {
            "requests": requests_count,
            "success": success,
            "errors": requests_count - success,
            "successRate": round(success * 100 / requests_count, 1) if requests_count else 100.0,
            "avgLatencyMs": round(float(t.get("avg_latency") or 0), 1),
            "avgTtftMs": round(float(t.get("avg_ttft") or 0), 1),
            "promptTokens": int(t.get("prompt_tokens") or 0),
            "completionTokens": int(t.get("completion_tokens") or 0),
            "totalTokens": int(t.get("total_tokens") or 0),
            "cachedTokens": int(t.get("cached_tokens") or 0),
            "streamRequests": int(t.get("stream_requests") or 0),
        }
        # previous-period request delta for comparable ranges
        delta_pct: Optional[float] = None
        prev_count = 0
        if since is not None:
            span = RANGE_SECONDS[range_key] * 1000
            prev = self.db.query_one("SELECT COUNT(*) AS n FROM requests WHERE ts>=? AND ts<?", (since - span, since)) or {}
            prev_count = int(prev.get("n") or 0)
            if prev_count > 0:
                delta_pct = round((requests_count - prev_count) * 100 / prev_count, 1)

        # time series buckets
        end_now = now_ms()
        if range_key == "24h":
            bucket_ms, count = 3600_000, 24
        elif range_key == "7d":
            bucket_ms, count = 6 * 3600_000, 28
        elif range_key == "30d":
            bucket_ms, count = 86400_000, 30
        elif range_key == "1h":
            bucket_ms, count = 5 * 60_000, 12
        else:
            oldest = self.db.query_one("SELECT MIN(ts) AS m FROM requests") or {}
            min_ts = int(oldest.get("m") or end_now - 24 * 3600_000)
            span = max(3600_000, end_now - min_ts)
            bucket_ms = max(3600_000, int(math.ceil(span / 30 / 3600_000)) * 3600_000)
            count = 30
        bucket_ms = int(bucket_ms)
        end_bucket = (end_now // bucket_ms) * bucket_ms
        start_bucket = end_bucket - (count - 1) * bucket_ms
        rows = self.db.query(
            """SELECT (ts / ?) * ? AS bucket, COUNT(*) AS requests, COALESCE(SUM(success),0) AS success,
                      COALESCE(SUM(total_tokens),0) AS tokens
               FROM requests WHERE ts>=? GROUP BY bucket ORDER BY bucket""",
            (bucket_ms, bucket_ms, start_bucket),
        )
        by_bucket = {int(r["bucket"]): r for r in rows}
        series = []
        for i in range(count):
            stamp = start_bucket + i * bucket_ms
            r = by_bucket.get(stamp) or {}
            req = int(r.get("requests") or 0)
            ok = int(r.get("success") or 0)
            series.append({"t": stamp, "requests": req, "errors": req - ok, "tokens": int(r.get("tokens") or 0)})

        model_rows = self.db.query(
            f"""SELECT COALESCE(NULLIF(model,''),'未指定') AS model, COUNT(*) AS requests, COALESCE(SUM(success),0) AS success,
                       COALESCE(SUM(total_tokens),0) AS tokens, COALESCE(AVG(latency_ms),0) AS avg_latency
                FROM requests {where} GROUP BY model ORDER BY requests DESC, tokens DESC LIMIT 8""",
            params,
        )
        models = [{
            "model": r["model"], "requests": int(r["requests"]), "success": int(r["success"]),
            "successRate": round(int(r["success"]) * 100 / int(r["requests"]), 1) if r["requests"] else 100.0,
            "tokens": int(r["tokens"]), "avgLatencyMs": round(float(r["avg_latency"] or 0), 1),
        } for r in model_rows]

        accounts = self.accounts.list_accounts()
        summary = {
            "total": len(accounts),
            "active": sum(1 for a in accounts if a["status"] == "active"),
            "cooldown": sum(1 for a in accounts if a["status"] == "cooldown"),
            "invalid": sum(1 for a in accounts if a["status"] == "invalid"),
            "paused": sum(1 for a in accounts if a["status"] == "paused"),
        }
        recent = [self.serialize_request(r) for r in self.db.query("SELECT * FROM requests ORDER BY ts DESC LIMIT 8")]
        return {
            "range": range_key, "totals": totals, "prevRequests": prev_count, "requestsDeltaPct": delta_pct,
            "series": series, "bucketMs": bucket_ms, "models": models, "accountsSummary": summary,
            "accounts": accounts, "recent": recent,
            "service": {
                "name": SERVICE_NAME, "version": VERSION, "uptimeSeconds": int(time.time() - self.started_at),
                "baseUrl": self.base_url, "authRequired": self.auth_required(), "legacyKeyEnabled": self.legacy_key_enabled,
                "keyCount": self.active_keys_count(), "upstreamBase": self.settings.all()["upstreamBase"],
            },
        }

    def _request_filters(self, *, range_key: str, status: str, model: str, q: str) -> tuple[str, list]:
        range_key = self.normalize_range(range_key)
        clauses, params = ["1=1"], []
        since = self.since_ms(range_key)
        if since is not None:
            clauses.append("ts>=?")
            params.append(since)
        if status == "success":
            clauses.append("success=1")
        elif status == "error":
            clauses.append("success=0")
        if model:
            clauses.append("model=?")
            params.append(model)
        if q.strip():
            like = "%" + q.strip()[:120] + "%"
            clauses.append("(id LIKE ? OR model LIKE ? OR endpoint LIKE ? OR account_name LIKE ? OR error_code LIKE ? OR error_message LIKE ? OR key_label LIKE ? OR client LIKE ?)")
            params.extend([like] * 8)
        return "WHERE " + " AND ".join(clauses), params

    def list_requests(self, *, range_key: str = "24h", status: str = "", model: str = "", q: str = "", limit: int = 50, offset: int = 0) -> dict:
        range_key = self.normalize_range(range_key)
        where, params = self._request_filters(range_key=range_key, status=status, model=model, q=q)
        limit = max(1, min(int(limit), 200))
        offset = max(0, int(offset))
        total_row = self.db.query_one(f"SELECT COUNT(*) AS n FROM requests {where}", params) or {}
        rows = self.db.query(f"SELECT * FROM requests {where} ORDER BY ts DESC LIMIT ? OFFSET ?", params + [limit, offset])
        return {"items": [self.serialize_request(r) for r in rows], "total": int(total_row.get("n") or 0), "limit": limit, "offset": offset, "range": range_key}

    def export_requests_csv(self, *, range_key: str, status: str, model: str, q: str) -> bytes:
        where, params = self._request_filters(range_key=range_key, status=status, model=model, q=q)
        rows = self.db.query(f"SELECT * FROM requests {where} ORDER BY ts DESC", params)
        buf = io.StringIO(newline="")
        writer = csv.writer(buf)
        writer.writerow(["请求ID", "时间", "来源", "模型", "接口", "账号", "HTTP状态", "成功", "流式", "耗时ms", "首字节ms", "输入tokens", "输出tokens", "总tokens", "缓存命中tokens", "错误码", "错误信息", "客户端IP", "User-Agent", "API Key标签"])
        for r in rows:
            stamp = datetime.fromtimestamp((r.get("ts") or 0) / 1000).strftime("%Y-%m-%d %H:%M:%S")
            writer.writerow([
                r.get("id"), stamp, r.get("source") or "api", r.get("model") or "", r.get("endpoint") or "", r.get("account_name") or "",
                r.get("status"), "是" if r.get("success") else "否", "是" if r.get("stream") else "否",
                round(float(r.get("latency_ms") or 0), 1), (round(float(r.get("ttft_ms") or 0), 1) if r.get("ttft_ms") is not None else ""),
                r.get("prompt_tokens") or 0, r.get("completion_tokens") or 0, r.get("total_tokens") or 0, r.get("cached_tokens") or 0,
                r.get("error_code") or "", r.get("error_message") or "", r.get("client") or "", r.get("user_agent") or "", r.get("key_label") or "",
            ])
        return ("\ufeff" + buf.getvalue()).encode("utf-8")

    def clear_requests(self) -> int:
        row = self.db.query_one("SELECT COUNT(*) AS n FROM requests") or {}
        self.db.execute("DELETE FROM requests")
        return int(row.get("n") or 0)

    # ---------- models / playground ----------
    def models_panel(self, force: bool = False) -> dict:
        try:
            status, body, _ctype = self.upstream.list_models(force=force)
        except UpstreamError as exc:
            return {"ok": False, "status": exc.status, "error": str(exc), "code": exc.code}
        if status != 200:
            msg, code = extract_error_info(body)
            return {"ok": False, "status": status, "error": msg, "code": code or f"upstream_http_{status}"}
        try:
            raw = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            return {"ok": False, "status": 502, "error": f"上游模型目录不是有效 JSON: {exc}"}
        return {"ok": True, "status": 200, "fetchedAt": now_ms(), "raw": raw, "cacheTtl": int(self.settings.all()["modelCacheTtl"])}

    def playground(self, body: dict, meta: dict) -> tuple[int, dict]:
        messages = body.get("messages")
        if not isinstance(messages, list) or not messages:
            return 400, {"ok": False, "error": "消息列表为空"}
        cleaned = []
        for item in messages[:40]:
            if not isinstance(item, dict):
                continue
            role = item.get("role")
            content = item.get("content")
            if role not in ("system", "user", "assistant") or not isinstance(content, str):
                continue
            if content.strip():
                cleaned.append({"role": role, "content": content[:32000]})
        if not cleaned:
            return 400, {"ok": False, "error": "没有可发送的有效消息"}
        model = str(body.get("model") or "deepseek-flash")[:100]
        payload: dict[str, Any] = {"model": model, "messages": cleaned, "stream": False}
        if isinstance(body.get("temperature"), (int, float)) and not isinstance(body.get("temperature"), bool):
            payload["temperature"] = max(0.0, min(float(body["temperature"]), 2.0))
        if isinstance(body.get("maxTokens"), (int, float)) and not isinstance(body.get("maxTokens"), bool):
            mt = int(body["maxTokens"])
            if mt > 0:
                payload["max_tokens"] = min(mt, 131072)
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        rid = "req_" + uuid.uuid4().hex[:24]
        started = time.time()
        base_log = {
            "id": rid, "endpoint": "/panel/playground", "model": model, "stream": 0, "source": "playground",
            "client": meta.get("client", ""), "user_agent": meta.get("user_agent", ""), "key_label": "控制台",
        }
        try:
            session, resp, acc = self.upstream.open_chat(raw, stream=False)
        except UpstreamHTTPError as exc:
            elapsed = (time.time() - started) * 1000
            self.log_request(**{**base_log, "account_id": (exc.account or {}).get("id"), "account_name": (exc.account or {}).get("name", ""), "status": exc.status, "success": 0, "latency_ms": elapsed, "error_code": exc.code, "error_message": exc.message})
            return exc.status, {"ok": False, "error": exc.message, "code": exc.code, "requestId": rid}
        except UpstreamError as exc:
            elapsed = (time.time() - started) * 1000
            self.log_request(**{**base_log, "status": exc.status, "success": 0, "latency_ms": elapsed, "error_code": exc.code, "error_message": str(exc)})
            return exc.status, {"ok": False, "error": str(exc), "code": exc.code, "requestId": rid}
        try:
            data = resp.content
            status = resp.status_code
            elapsed = (time.time() - started) * 1000
            if status != 200:
                msg, code = extract_error_info(data)
                self.log_request(**{**base_log, "account_id": acc["id"], "account_name": acc["name"], "status": status, "success": 0, "latency_ms": elapsed, "error_code": code or f"upstream_http_{status}", "error_message": msg})
                return status, {"ok": False, "error": msg, "code": code, "requestId": rid}
            try:
                parsed = json.loads(data.decode("utf-8"))
                if not isinstance(parsed, dict):
                    raise ValueError("响应不是 JSON 对象")
            except (UnicodeDecodeError, ValueError) as exc:
                self.log_request(**{**base_log, "account_id": acc["id"], "account_name": acc["name"], "status": 502, "success": 0, "latency_ms": elapsed, "error_code": "invalid_upstream_json", "error_message": str(exc)})
                return 502, {"ok": False, "error": f"上游响应无法解析: {exc}", "requestId": rid}
            usage = extract_usage(parsed)
            choice = (parsed.get("choices") or [{}])[0] if isinstance(parsed.get("choices"), list) else {}
            message = choice.get("message") if isinstance(choice, dict) else {}
            if not isinstance(message, dict):
                message = {}
            self.accounts.mark_success(acc["id"])
            self.log_request(**{**base_log, "account_id": acc["id"], "account_name": acc["name"], "status": 200, "success": 1, "latency_ms": elapsed, "prompt_tokens": usage["prompt_tokens"], "completion_tokens": usage["completion_tokens"], "total_tokens": usage["total_tokens"], "cached_tokens": usage["cached_tokens"], "model": str(parsed.get("model") or model)})
            return 200, {
                "ok": True, "requestId": rid, "model": str(parsed.get("model") or model), "account": acc["name"],
                "content": message.get("content") or "", "reasoningContent": message.get("reasoning_content") or "",
                "finishReason": choice.get("finish_reason") or "",
                "usage": {"promptTokens": usage["prompt_tokens"], "completionTokens": usage["completion_tokens"], "totalTokens": usage["total_tokens"], "cachedTokens": usage["cached_tokens"]},
                "latencyMs": round(elapsed, 1),
            }
        finally:
            resp.close()
            session.close()


# ---------------------------------------------------------------------------
# HTTP server
# ---------------------------------------------------------------------------

class ProxyHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 64


class ProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = f"MoonBit365Proxy/{VERSION}"
    ctx: AppContext  # type: ignore[assignment]

    def handle_one_request(self) -> None:
        # 浏览器关闭标签页或客户端在 401 后主动断开属于正常现象，不输出堆栈。
        try:
            super().handle_one_request()
        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
            self.close_connection = True

    def log_message(self, fmt: str, *args: Any) -> None:
        LOG.debug("%s %s", self.address_string(), fmt % args)

    # ---------- response helpers ----------
    def _send_bytes(self, status: int, data: bytes, content_type: str, extra_headers: Optional[dict[str, str]] = None) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if self.close_connection:
                self.send_header("Connection", "close")
            for key, value in (extra_headers or {}).items():
                self.send_header(key, value)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _send_json(self, status: int, obj: Any, extra_headers: Optional[dict[str, str]] = None) -> None:
        data = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._send_bytes(status, data, "application/json; charset=utf-8", extra_headers)

    def _send_error_json(self, status: int, message: str, code: str, err_type: str = "proxy_error", rid: Optional[str] = None) -> None:
        self._send_json(status, {"error": {"message": message, "type": err_type, "code": code}}, {"X-Request-Id": rid} if rid else None)

    def _path(self) -> str:
        path = urlsplit(self.path).path or "/"
        if path != "/":
            path = path.rstrip("/")
        return path

    def _key_label(self) -> str:
        return str(getattr(self, "_authenticated_label", "") or "")

    def _check_local_auth(self, rid: Optional[str] = None) -> bool:
        ok, label = self.ctx.authenticate(self.headers)
        if ok:
            self._authenticated_label = label
            return True
        # 此时尚未读取请求体。必须关闭 keep-alive 连接，否则客户端复用的
        # 同一连接会把上一次未消费的 JSON body 当成下一个请求行。
        self.close_connection = True
        self._send_error_json(
            401,
            "本地网关 API key 不正确，请填写启动参数 --api-key 或在控制台「API 密钥」中生成的密钥。",
            "invalid_local_api_key", "authentication_error", rid,
        )
        return False

    def _read_raw_body(self, limit: int) -> bytes:
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            self.close_connection = True
            raise InputError(411, "请求缺少 Content-Length", "length_required")
        if length < 0 or length > limit:
            self.close_connection = True
            raise InputError(413, f"请求体过大（上限 {limit} 字节）", "payload_too_large")
        return self.rfile.read(length)

    def _read_panel_json(self) -> dict:
        raw = self._read_raw_body(MAX_PANEL_BYTES)
        if not raw:
            return {}
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise InputError(400, f"请求 JSON 无效: {exc}", "invalid_json")
        if not isinstance(data, dict):
            raise InputError(400, "JSON 根节点必须是对象", "invalid_json")
        return data

    def _panel_allowed(self) -> bool:
        if getattr(self.ctx.args, "panel_public", False):
            return True
        return is_loopback(self.client_address[0])

    # ---------- GET ----------
    def do_GET(self) -> None:
        parsed = urlsplit(self.path)
        path = self._path()
        query = parse_qs(parsed.query)
        if path == "/":
            self._send_bytes(302, b"", "text/plain; charset=utf-8", {"Location": "/panel/"})
            return
        if path in ("/panel", "/panel/"):
            if not self._panel_allowed():
                self._send_error_json(403, "控制台默认仅允许本机访问；远程访问请使用 --panel-public 并自行置于可信反向代理之后。", "panel_local_only")
                return
            self._serve_panel()
            return
        if path == "/favicon.ico":
            self._send_bytes(204, b"", "image/x-icon")
            return
        if path.startswith("/panel/api/"):
            if not self._panel_allowed():
                self._send_error_json(403, "控制台接口仅允许本机访问。", "panel_local_only")
                return
            try:
                self._handle_panel_get(path, query)
            except Exception:
                LOG.exception("GET %s 面板接口异常", path)
                self._send_error_json(500, "控制台接口内部错误，请查看服务日志", "panel_internal_error")
            return
        if path in {"/health", "/healthz"}:
            cfg = self.ctx.settings.all()
            accounts = self.ctx.accounts.list_accounts()
            self._send_json(200, {
                "ok": True, "service": SERVICE_NAME, "version": VERSION,
                "upstream": cfg["upstreamBase"], "uptimeSeconds": int(time.time() - self.ctx.started_at),
                "accountsActive": sum(1 for a in accounts if a["status"] == "active"),
                "accountsTotal": len(accounts), "authRequired": self.ctx.auth_required(),
                "models": ["deepseek-flash", "deepseek-v4-pro"], "panel": self.ctx.base_url + "/panel/",
                "direct": self.ctx.upstream.direct.status(),
            })
            return
        if path in {"/models", "/v1/models", "/v1/deepseek/models", "/deepseek/models"}:
            if not self._check_local_auth():
                return
            rid = "req_" + uuid.uuid4().hex[:24]
            started = time.time()
            try:
                status, body, ctype = self.ctx.upstream.list_models()
                LOG.info("GET %s -> %s %.2fs", path, status, time.time() - started)
                self._send_bytes(status, body, ctype, {"X-Request-Id": rid})
            except UpstreamError as exc:
                self._send_error_json(exc.status, str(exc), exc.code, "upstream_error", rid)
            return
        self._send_error_json(404, f"未知路径: {path}", "not_found", "invalid_request_error")

    def _serve_panel(self) -> None:
        panel_path = APP_DIR / "panel.html"
        try:
            data = panel_path.read_bytes()
        except OSError as exc:
            self._send_error_json(500, f"找不到控制台界面文件 panel.html: {exc}", "panel_missing")
            return
        self._send_bytes(200, data, "text/html; charset=utf-8", {
            "Cache-Control": "no-store",
            "Referrer-Policy": "no-referrer",
            "X-Frame-Options": "DENY",
        })

    def _handle_panel_get(self, path: str, query: dict[str, list[str]]) -> None:
        def q(name: str, default: str = "") -> str:
            return (query.get(name) or [default])[0]

        ctx = self.ctx
        if path == "/panel/api/overview":
            self._send_json(200, ctx.overview(q("range", "24h")))
            return
        if path == "/panel/api/balance":
            force = q("refresh") == "1"
            self._send_json(200, ctx.balance.get(force=force, wait=25.0 if force else 1.2))
            return
        if path == "/panel/api/accounts":
            items = ctx.accounts.list_accounts()
            self._send_json(200, {"items": items, "total": len(items)})
            return
        if path == "/panel/api/requests":
            try:
                limit = int(q("limit", "50"))
                offset = int(q("offset", "0"))
            except ValueError:
                limit, offset = 50, 0
            self._send_json(200, ctx.list_requests(range_key=q("range", "24h"), status=q("status"), model=q("model"), q=q("q"), limit=limit, offset=offset))
            return
        if path == "/panel/api/requests/export":
            data = ctx.export_requests_csv(range_key=q("range", "24h"), status=q("status"), model=q("model"), q=q("q"))
            self._send_bytes(200, data, "text/csv; charset=utf-8", {"Content-Disposition": 'attachment; filename="moonbit365-requests.csv"'})
            return
        if path == "/panel/api/models":
            self._send_json(200, ctx.models_panel(force=q("refresh") == "1"))
            return
        if path == "/panel/api/keys":
            self._send_json(200, {"items": ctx.list_keys(), "authRequired": ctx.auth_required(), "legacyKeyEnabled": ctx.legacy_key_enabled, "count": ctx.active_keys_count()})
            return
        if path == "/panel/api/settings":
            self._send_json(200, ctx.panel_settings())
            return
        self._send_error_json(404, f"未知控制台接口: {path}", "not_found")

    # ---------- POST ----------
    def do_POST(self) -> None:
        path = self._path()
        if path.startswith("/panel/api/"):
            if not self._panel_allowed():
                self._send_error_json(403, "控制台接口仅允许本机访问。", "panel_local_only")
                return
            try:
                self._handle_panel_post(path)
            except InputError as exc:
                self._send_error_json(exc.status, exc.message, exc.code, "invalid_request_error")
            except Exception:
                LOG.exception("POST %s 面板接口异常", path)
                self._send_error_json(500, "控制台接口内部错误，请查看服务日志", "panel_internal_error")
            return
        if path in {
            "/chat/completions", "/v1/chat/completions",
            "/deepseek/chat/completions", "/v1/deepseek/chat/completions",
        }:
            self._handle_chat(path)
            return
        self._send_error_json(404, f"未知路径: {path}", "not_found", "invalid_request_error")

    def _handle_panel_post(self, path: str) -> None:
        body = self._read_panel_json()
        ctx = self.ctx
        if path == "/panel/api/accounts/sync":
            ctx.accounts.sync_desktop(force=True)
            ctx.balance.get(force=True, wait=0.0)
            items = ctx.accounts.list_accounts()
            self._send_json(200, {"ok": True, "items": items, "total": len(items)})
            return
        if path == "/panel/api/accounts/add":
            token = str(body.get("token") or "").strip()
            name = str(body.get("name") or "").strip() or "手动账号"
            if not token:
                raise InputError(400, "请填写 MoonBit365 账号 token")
            try:
                info = ctx.upstream.verify_token(token)
            except ValueError as exc:
                raise InputError(400, str(exc))
            try:
                row = ctx.accounts.add_manual(name, token, str(info.get("login") or ""), str(info.get("user_id") or ""), str(info.get("avatar_url") or ""))
            except ValueError as exc:
                raise InputError(409, str(exc))
            ctx.balance.get(force=True, wait=0.0)
            self._send_json(200, {"ok": True, "account": ctx.accounts.serialize_account(row)})
            return
        if path == "/panel/api/accounts/toggle":
            account_id = int(body.get("id") or 0)
            if not account_id:
                raise InputError(400, "缺少账号 id")
            try:
                ctx.accounts.set_enabled(account_id, bool(body.get("enabled")))
            except ValueError as exc:
                raise InputError(404, str(exc))
            self._send_json(200, {"ok": True})
            return
        if path == "/panel/api/accounts/delete":
            account_id = int(body.get("id") or 0)
            if not account_id:
                raise InputError(400, "缺少账号 id")
            try:
                ctx.accounts.remove(account_id)
            except ValueError as exc:
                raise InputError(400, str(exc))
            self._send_json(200, {"ok": True})
            return
        if path == "/panel/api/requests/clear":
            removed = ctx.clear_requests()
            self._send_json(200, {"ok": True, "removed": removed})
            return
        if path == "/panel/api/playground":
            meta = {"client": self.client_address[0], "user_agent": str(self.headers.get("User-Agent", ""))[:300]}
            status, result = ctx.playground(body, meta)
            self._send_json(status, result)
            return
        if path == "/panel/api/keys/create":
            label = str(body.get("label") or "").strip()
            created = ctx.create_key(label)
            self._send_json(200, {"ok": True, **created})
            return
        if path == "/panel/api/keys/revoke":
            key_id = int(body.get("id") or 0)
            if not key_id:
                raise InputError(400, "缺少密钥 id")
            ctx.revoke_key(key_id)
            self._send_json(200, {"ok": True})
            return
        if path == "/panel/api/settings":
            try:
                saved = ctx.save_panel_settings(body)
            except ValueError as exc:
                raise InputError(400, str(exc))
            self._send_json(200, {"ok": True, "settings": saved})
            return
        self._send_error_json(404, f"未知控制台接口: {path}", "not_found")

    # ---------- chat proxy ----------
    def _handle_chat(self, path: str) -> None:
        if not self._check_local_auth():
            return
        rid = "req_" + uuid.uuid4().hex[:24]
        started = time.time()
        try:
            raw = self._read_raw_body(MAX_REQUEST_BYTES)
        except InputError as exc:
            self._send_error_json(exc.status, exc.message, exc.code, "invalid_request_error", rid)
            return
        try:
            body = json.loads(raw.decode("utf-8"))
            if not isinstance(body, dict):
                raise ValueError("JSON 根节点不是对象")
        except (UnicodeDecodeError, ValueError) as exc:
            self._send_error_json(400, f"请求 JSON 无效: {exc}", "invalid_json", "invalid_request_error", rid)
            return
        # DSH / pi-ai 的 openai-completions 客户端会携带 OpenAI 的 `store: false`。
        # MoonBit365 的 DeepSeek 上游只做无状态转发，不识别这个可选扩展字段，
        # 会直接返回 `unsupported parameter for DeepSeek Messages: store`。
        # 这里在 OpenAI 兼容层吸收它，再把标准 Chat Completions 参数交给上游。
        client_ua = str(self.headers.get("User-Agent", ""))
        original_keys = sorted(body.keys())
        if body.pop("store", None) is not None and client_ua.startswith("deepseek-harness/"):
            LOG.info("DSH 兼容层：已移除上游不识别的可选参数 store（request=%s）", rid)
        # DSH / pi-ai 会把输出上限放在新版字段 `max_completion_tokens`；
        # MoonBit365 的 DeepSeek 入口只认经典 `max_tokens`。两者语义一致，
        # 转发前做等价映射，不改变调用方的生成限制。
        if body.get("max_completion_tokens") is not None:
            completion_limit = body.pop("max_completion_tokens")
            if body.get("max_tokens") is None:
                body["max_tokens"] = completion_limit
            if client_ua.startswith("deepseek-harness/"):
                LOG.info("DSH 兼容层：max_completion_tokens=%s -> max_tokens（request=%s）", completion_limit, rid)
        if client_ua.startswith("deepseek-harness/"):
            shape = {
                "original_keys": original_keys,
                "tools": len(body["tools"]) if isinstance(body.get("tools"), list) else 0,
                "messages": len(body["messages"]) if isinstance(body.get("messages"), list) else 0,
                "stream_options": body.get("stream_options"),
                "max_tokens": body.get("max_tokens"),
                "max_completion_tokens": body.get("max_completion_tokens"),
                "tool_choice": body.get("tool_choice"),
            }
            LOG.info("DSH 请求形态：%s", json.dumps(shape, ensure_ascii=False, separators=(",", ":"))[:1600])
        body.setdefault("model", "deepseek-flash")
        model = str(body.get("model", "deepseek-flash"))[:120]
        want_stream = body.get("stream") is True
        payload = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        meta = {
            "id": rid, "endpoint": path, "model": model, "stream": 1 if want_stream else 0, "source": "api",
            "client": self.client_address[0], "user_agent": str(self.headers.get("User-Agent", ""))[:300],
            "key_label": self._key_label(),
        }
        stream_retries = 3 if want_stream else 1
        for stream_try in range(1, stream_retries + 1):
            try:
                session, resp, acc = self.ctx.upstream.open_chat(payload, stream=want_stream)
            except UpstreamHTTPError as exc:
                elapsed = (time.time() - started) * 1000
                LOG.warning("POST %s model=%s -> %s %s", path, model, exc.status, exc.message)
                self.ctx.log_request(**{**meta, "account_id": (exc.account or {}).get("id"), "account_name": (exc.account or {}).get("name", ""), "status": exc.status, "success": 0, "latency_ms": elapsed, "error_code": exc.code, "error_message": exc.message})
                self._send_bytes(exc.status, exc.body, exc.ctype, {"X-Request-Id": rid})
                return
            except UpstreamError as exc:
                elapsed = (time.time() - started) * 1000
                LOG.warning("POST %s model=%s -> %s %s", path, model, exc.status, exc)
                self.ctx.log_request(**{**meta, "status": exc.status, "success": 0, "latency_ms": elapsed, "error_code": exc.code, "error_message": str(exc)})
                self._send_error_json(exc.status, str(exc), exc.code, "upstream_error", rid)
                return

            retry_info: dict[str, Any] = {}
            try:
                status = resp.status_code
                ctype = resp.headers.get("Content-Type", "application/json; charset=utf-8")
                if status != 200:
                    data = resp.content
                    elapsed = (time.time() - started) * 1000
                    msg, code = extract_error_info(data)
                    LOG.warning("POST %s model=%s stream=%s -> %s %.2fs %s", path, model, want_stream, status, elapsed / 1000, msg[:160])
                    self.ctx.log_request(**{**meta, "account_id": acc["id"], "account_name": acc["name"], "status": status, "success": 0, "latency_ms": elapsed, "error_code": code or f"upstream_http_{status}", "error_message": msg})
                    self._send_bytes(status, data, ctype, {"X-Request-Id": rid})
                    return

                if want_stream:
                    result = self._relay_stream(resp, meta, started, acc)
                    if result.get("committed"):
                        return
                    retry_info = result
                else:
                    data = resp.content
                    elapsed = (time.time() - started) * 1000
                    usage = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "cached_tokens": 0}
                    try:
                        parsed = json.loads(data.decode("utf-8"))
                        usage = extract_usage(parsed)
                    except (UnicodeDecodeError, ValueError):
                        pass
                    self.ctx.accounts.mark_success(acc["id"])
                    self.ctx.log_request(**{**meta, "account_id": acc["id"], "account_name": acc["name"], "status": 200, "success": 1, "latency_ms": elapsed, **usage})
                    LOG.info("POST %s model=%s stream=False -> 200 %.2fs tokens=%s+%s account=%s", path, model, elapsed / 1000, usage["prompt_tokens"], usage["completion_tokens"], acc["name"])
                    self._send_bytes(200, data, ctype, {"X-Request-Id": rid})
                    return
            finally:
                resp.close()
                session.close()

            code = str(retry_info.get("code") or "upstream_stream_failed")
            detail = str(retry_info.get("detail") or "上游流没有返回有效内容")
            if stream_try >= stream_retries:
                elapsed = (time.time() - started) * 1000
                LOG.warning("POST %s model=%s 流式请求重试 %d 次仍失败（%s）: %s", path, model, stream_retries, code, detail[:200])
                self.ctx.log_request(**{**meta, "account_id": acc["id"], "account_name": acc["name"], "status": 502, "success": 0, "latency_ms": elapsed, "error_code": code, "error_message": detail[:500]})
                self._send_error_json(502, f"上游流式响应重试 {stream_retries} 次仍失败：{detail}", code, "upstream_error", rid)
                return
            delay = min(3.0, 0.5 * (2 ** (stream_try - 1))) + random.uniform(0.0, 0.25)
            LOG.warning("上游流未提交给客户端（第 %d/%d 次，%s），%.2fs 后重建连接: %s", stream_try, stream_retries, code, delay, detail[:180])
            time.sleep(delay)

    @staticmethod
    def _sse_error_event(message: str, code: str) -> bytes:
        payload = {"error": {"message": str(message)[:500], "type": "upstream_error", "code": code}}
        return b"\n\ndata: " + json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n\n"

    def _relay_stream(self, resp: requests.Response, meta: dict, started: float, acc: dict) -> dict:
        """Relay SSE with pre-commit buffering, integrity checks and retry handoff.

        The upstream stream is tapped until the first real delta (content,
        reasoning or tool call), finish_reason or error. Until then nothing is
        sent to the client, so an empty 200 stream or a connection that dies
        before producing output can be retried transparently. Once committed,
        chunks are forwarded immediately. A later interruption becomes an
        in-band OpenAI-style error event instead of a fake successful stream.
        """
        rid = meta["id"]
        obs = SSEObserver()
        chunks = resp.iter_content(chunk_size=None)
        buffered: list[bytes] = []
        committed = False
        ttft_ms: Optional[float] = None
        aborted = False
        read_error: Optional[Exception] = None

        def write_chunk(data: bytes) -> None:
            self.wfile.write(f"{len(data):X}\r\n".encode("ascii") + data + b"\r\n")
            self.wfile.flush()

        def finish_chunked() -> None:
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()

        def precommit_failure(code: str, detail: str) -> dict:
            diag_sse("precommit_failure", {"rid": rid, "elapsed_ms": round((time.time() - started) * 1000, 1), "code": code, "detail": detail[:300], "summary": obs.summary()})
            return {"committed": False, "code": code, "detail": detail}

        # ---- phase 1: wait for something worth committing to the client ----
        try:
            while not committed:
                try:
                    chunk = next(chunks)
                except StopIteration:
                    chunk = None
                except (requests.RequestException, OSError) as exc:
                    detail = f"{type(exc).__name__}: {str(exc)[:280]}"
                    return precommit_failure("upstream_stream_interrupted", detail)
                if chunk is None:
                    obs.finish()
                    if obs.error:
                        msg, code = obs.error
                        return precommit_failure("upstream_sse_error", f"{msg} ({code})")
                    detail = "上游流已结束，但没有输出内容、finish_reason 或正常完成标记"
                    return precommit_failure("upstream_empty_stream", detail)
                if not chunk:
                    continue
                obs.feed(chunk)
                buffered.append(chunk)
                if obs.error:
                    msg, code = obs.error
                    return precommit_failure("upstream_sse_error", f"{msg} ({code})")
                if obs.has_output or obs.has_finish:
                    committed = True
                    ttft_ms = (time.time() - started) * 1000
                    ctype = resp.headers.get("Content-Type", "text/event-stream; charset=utf-8")
                    if "text/event-stream" not in ctype.lower():
                        ctype = "text/event-stream; charset=utf-8"
                    self.send_response(200)
                    self.send_header("Content-Type", ctype)
                    self.send_header("Cache-Control", "no-cache, no-store")
                    self.send_header("X-Accel-Buffering", "no")
                    self.send_header("X-Request-Id", rid)
                    self.send_header("Transfer-Encoding", "chunked")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.close_connection = True
                    for part in buffered:
                        write_chunk(part)
                    buffered.clear()

            # ---- phase 2: stream live until upstream closes or breaks ----
            while True:
                try:
                    chunk = next(chunks)
                except StopIteration:
                    break
                except (requests.RequestException, OSError) as exc:
                    read_error = exc
                    break
                if not chunk:
                    continue
                obs.feed(chunk)
                try:
                    write_chunk(chunk)
                except OSError:
                    aborted = True
                    break
            if not aborted:
                obs.finish()
        except OSError:
            # A write to the downstream client failed while sending the
            # committed headers/buffer.
            aborted = True

        elapsed = (time.time() - started) * 1000
        summary = obs.summary()
        if aborted:
            self.ctx.log_request(**{**meta, "account_id": acc["id"], "account_name": acc["name"], "status": 499, "success": 0, "latency_ms": elapsed, "ttft_ms": ttft_ms, "error_code": "client_closed", "error_message": "客户端提前断开了连接"})
            LOG.info("POST %s model=%s client disconnected during stream", meta["endpoint"], meta["model"])
            diag_sse("client_aborted", {"rid": rid, "elapsed_ms": round(elapsed, 1), "ttft_ms": round(ttft_ms or 0, 1), "summary": summary})
            return {"committed": True}

        # A complete SSE ending whose only issue is a missing final HTTP chunk
        # terminator is still usable by the client.
        if read_error is not None and obs.done and obs.has_finish and not obs.error:
            diag_sse("upstream_trailing_error_after_done", {"rid": rid, "detail": f"{type(read_error).__name__}: {str(read_error)[:280]}", "summary": summary})
            read_error = None

        failure_code, failure_detail = "", ""
        error_already_forwarded = False
        if read_error is not None:
            failure_code = "upstream_stream_interrupted"
            failure_detail = f"{type(read_error).__name__}: {str(read_error)[:280]}"
        elif obs.error:
            msg, err_code = obs.error
            failure_code = err_code or "upstream_sse_error"
            failure_detail = msg
            error_already_forwarded = True
        elif not (obs.has_finish or obs.done):
            failure_code = "upstream_incomplete_stream"
            failure_detail = "上游流结束时没有 finish_reason 或 [DONE]"

        try:
            if failure_code:
                if not error_already_forwarded:
                    write_chunk(self._sse_error_event(f"上游流式响应中断（{failure_detail}）", failure_code))
                if not obs.done:
                    write_chunk(b"\n\ndata: [DONE]\n\n")
                finish_chunked()
                LOG.warning("POST %s model=%s 流式响应失败（%s）: %s | %s", meta["endpoint"], meta["model"], failure_code, failure_detail[:160], json.dumps(summary, ensure_ascii=False)[:500])
                self.ctx.log_request(**{**meta, "account_id": acc["id"], "account_name": acc["name"], "status": 502, "success": 0, "latency_ms": elapsed, "ttft_ms": ttft_ms, "error_code": "upstream_stream_error" if obs.error else failure_code, "error_message": failure_detail[:500]})
                diag_sse("stream_failed", {"rid": rid, "elapsed_ms": round(elapsed, 1), "ttft_ms": round(ttft_ms or 0, 1), "code": failure_code, "detail": failure_detail[:300], "summary": summary})
            else:
                if not obs.done:
                    # Some compatible upstreams omit [DONE] but still send a
                    # real finish_reason. Normalise the terminator so OpenAI
                    # streaming clients finish cleanly.
                    write_chunk(b"\n\ndata: [DONE]\n\n")
                finish_chunked()
                usage = obs.usage if obs.usage_seen else {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "cached_tokens": 0}
                self.ctx.accounts.mark_success(acc["id"])
                self.ctx.log_request(**{**meta, "account_id": acc["id"], "account_name": acc["name"], "status": 200, "success": 1, "latency_ms": elapsed, "ttft_ms": ttft_ms, **usage})
                LOG.info("POST %s model=%s stream=True -> 200 %.2fs ttfb=%s tokens=%s+%s usage=%s account=%s", meta["endpoint"], meta["model"], elapsed / 1000, (f"{ttft_ms:.0f}ms" if ttft_ms is not None else "?"), usage["prompt_tokens"], usage["completion_tokens"], "yes" if obs.usage_seen else "missing", acc["name"])
                if not obs.usage_seen or not obs.done:
                    diag_sse("stream_anomaly", {"rid": rid, "elapsed_ms": round(elapsed, 1), "ttft_ms": round(ttft_ms or 0, 1), "summary": summary})
        except OSError:
            # Client vanished while we were writing an error/normal terminator.
            self.ctx.log_request(**{**meta, "account_id": acc["id"], "account_name": acc["name"], "status": 499, "success": 0, "latency_ms": elapsed, "ttft_ms": ttft_ms, "error_code": "client_closed", "error_message": "客户端提前断开了连接"})
            LOG.info("POST %s model=%s client disconnected while finalising stream", meta["endpoint"], meta["model"])
        return {"committed": True}


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="MoonBit365 积分 -> 本地 OpenAI 兼容反代 + Web 控制台")
    parser.add_argument("--host", default=os.environ.get("MOONBIT365_PROXY_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("MOONBIT365_PROXY_PORT", "18080")))
    parser.add_argument("--auth-file", default=os.environ.get("MOONBIT365_AUTH_FILE", DEFAULT_AUTH_FILE))
    parser.add_argument("--upstream", default=os.environ.get("MOONBIT365_UPSTREAM", DEFAULT_UPSTREAM))
    parser.add_argument("--proxy", default=os.environ.get("MOONBIT365_UPSTREAM_PROXY", ""), help="访问上游用的 HTTP/SOCKS 代理，例如 http://127.0.0.1:7890；留空则真直连：自动绑定物理网卡绕过 TUN/系统/环境代理")
    parser.add_argument("--api-key", default=os.environ.get("MOONBIT365_PROXY_KEY", ""), help="给本地反代加一层固定 API key（也可在控制台生成多个密钥）")
    parser.add_argument("--data-dir", default=os.environ.get("MOONBIT365_DATA_DIR", str(APP_DIR / "data")), help="SQLite、配置等持久化数据目录")
    parser.add_argument("--panel-public", action="store_true", help="允许非本机访问控制台；默认仅本机回环可访问")
    parser.add_argument("--log-level", default=os.environ.get("MOONBIT365_PROXY_LOG_LEVEL", "INFO"))
    return parser


def main() -> int:
    args = build_parser().parse_args()
    logging.basicConfig(level=getattr(logging, str(args.log_level).upper(), logging.INFO), format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    try:
        ctx = AppContext(args)
    except Exception as exc:
        LOG.error("初始化失败: %s", exc)
        return 2
    ProxyHandler.ctx = ctx
    try:
        server = ProxyHTTPServer((args.host, args.port), ProxyHandler)
    except OSError as exc:
        LOG.error("无法监听 %s:%s: %s", args.host, args.port, exc)
        return 2
    LOG.info("MoonBit365 网关 v%s 已启动: %s/v1", VERSION, ctx.base_url)
    LOG.info("Web 控制台: %s/panel/", ctx.base_url)
    LOG.info("上游: %s/chat/completions（支持桌面端账号 + 手动导入账号轮转）", ctx.settings.all()["upstreamBase"])
    if ctx.accounts.list_accounts():
        LOG.info("账号池: 共 %s 个账号，当前可用 %s 个", len(ctx.accounts.list_accounts()), sum(1 for a in ctx.accounts.list_accounts() if a["status"] == "active"))
    else:
        LOG.warning("账号池为空：请登录 MoonBit365 桌面端，或在控制台「账号池」中手动添加 token。")
    if not ctx.auth_required():
        LOG.info("入站鉴权: 当前未启用（仅建议监听 127.0.0.1）；可在控制台「API 密钥」生成密钥")
    if not is_loopback(args.host) and not args.api_key:
        LOG.warning("正在监听非回环地址 %s 且未设置 --api-key，任何能连上端口的人都可能消耗账号额度。", args.host)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        LOG.info("收到 Ctrl+C，正在关闭…")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
