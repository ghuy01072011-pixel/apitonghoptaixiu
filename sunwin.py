from __future__ import annotations
import argparse
import base64
import datetime
import gzip
import hashlib
import http.client
import json
import os
import queue
import re
import select
import signal
import socket
import ssl
import struct
import sys
import threading
import time
import unicodedata
import urllib.parse
import zlib
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional, Tuple, Union


# ===================== CONSTANTS =====================

DEFAULT_PROXY_BASE_URL = "https://sunwin-id-proxy.nguyennhanytbbbb.workers.dev"
DEFAULT_PROXY_API_URL = f"{DEFAULT_PROXY_BASE_URL}/id"
DEFAULT_PROXY_WS_JSON = f"wss://{DEFAULT_PROXY_BASE_URL.split('://', 1)[-1]}/websocket"

DEFAULT_API_URL = "https://api.azhkthg1.net/id"
DEFAULT_MINI_WS_JSON = "wss://websocket.azhkthg1.net/websocket"
DEFAULT_MINI_WS_BIN = "wss://websocket.azhkthg1.net/wsbinary"
DEFAULT_HOST_DOMAIN = "https://cfg.azhkthg1.com/"
DEFAULT_APP_NAME = "sunprod"
DEFAULT_BUNDLE_ID = "com.gamebai.sunclub"
DEFAULT_GAME_CONFIG_VERSION_WEB = 20

DEFAULT_ORIGIN = "https://web.sunwin.amsterdam"
DEFAULT_REFERER = "https://web.sunwin.amsterdam/"
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/157.0.0.0 Safari/537.36"
)

CONFIG_BOOTSTRAP_URLS = [
    "https://raw.githubusercontent.com/code-ngay-code-dem/web_s_config/refs/heads/main/swebv363.json",
    "https://bitbucket.org/dev_kay_config/web_s_config/raw/cd97f025a3c7f40ef1916a4c7d0cf02877a40253/swebv363.json",
]

PERSISTENT_CLASS_CID = "c62bdViyN5KdIfEsx7PdAzQ"
PERSISTENT_PREFAB_PATH = "data/prefabs/persistent"
DISCOVERY_CACHE_TTL_MS = 30 * 60 * 1000

NON_ACCENT_DISALLOWED_RE = re.compile(
    r"[\u0300-\u036F\u0111\u0110\u00C0-\u00FF\u0100-\u017F\u0180-\u024F]"
)
BASE64_RE = re.compile(r"^[A-Za-z0-9+/=]+$")
AUTH_NOTICE_RE = re.compile(
    r"(hết hạn|het han|expired|token|invalid session|unauthorized|đăng nhập|login)",
    re.IGNORECASE,
)

# MiniGame WebSocket protocol constants
MSG_REQ_LOGIN = 1
MSG_REQ_ZONE_PLUGIN = 6
MSG_REQ_PING = 7

MSG_RES_LOGIN = 1
MSG_RES_EXTENSION = 5
MSG_RES_PING = 6

TAIXIU_CMD_START_GAME = 1002
TAIXIU_CMD_SHOW_RESULT = 1003
TAIXIU_CMD_SUBSCRIBE_INFO = 1005
TAIXIU_CMD_SESSION_ANALYTIC = 1007
GLOBAL_CMD_ERROR_MESSAGE = 1

DEFAULT_ENTRY_AUTHOR_ID = "@HuyDaiXuVn"

CORS_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, DELETE, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Authorization, X-Requested-With, x-proxy-key",
}


# ===================== UTILITY HELPERS =====================

def now_ms() -> int:
    return int(time.time() * 1000)


def iso_now_utc() -> str:
    return (
        datetime.datetime.now(datetime.timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def format_epoch_ms(ms: Optional[Union[int, float]]) -> str:
    if not ms:
        return ""
    try:
        dt = datetime.datetime.fromtimestamp(float(ms) / 1000.0)
        return dt.strftime("%d/%m/%Y %H:%M:%S")
    except Exception:
        return str(ms)


def to_finite_dice(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if num != num or num in (float("inf"), float("-inf")):
        return None
    return int(num) if num.is_integer() else int(round(num))


def get_tai_xiu(d1: int, d2: int, d3: int) -> str:
    return "Tài" if (int(d1) + int(d2) + int(d3)) >= 11 else "Xỉu"


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _configure_stdio_utf8() -> None:
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            try:
                reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass


def normalize_proxy_endpoints(
    proxy_url: Optional[str] = None,
    api_url: Optional[str] = None,
    ws_url: Optional[str] = None,
) -> Tuple[str, str]:
    """
    Chuẩn hoá link proxy chính thành cặp (api_url, ws_url).
    Nếu truyền `proxy_url` (ví dụ https://sunwin-id-proxy.nguyennhanytbbbb.workers.dev
    hoặc http://127.0.0.1:8787), tự suy ra `<base>/id` và `ws(s)://<host>/websocket`.
    """
    resolved_api = (api_url or "").strip()
    resolved_ws = (ws_url or "").strip()

    if proxy_url and proxy_url.strip():
        base = proxy_url.strip().rstrip("/")
        if not resolved_api:
            resolved_api = base if base.endswith("/id") else f"{base}/id"
        if not resolved_ws:
            ws_base = re.sub(r"/id$", "", base)
            ws_base = re.sub(r"^https://", "wss://", re.sub(r"^http://", "ws://", ws_base, flags=re.I), flags=re.I)
            resolved_ws = ws_base if ws_base.endswith("/websocket") else f"{ws_base}/websocket"

    if not resolved_api:
        resolved_api = DEFAULT_PROXY_API_URL
    if not resolved_ws:
        resolved_ws = DEFAULT_PROXY_WS_JSON

    return resolved_api, resolved_ws


# ===================== EXCEPTIONS =====================

class SunWinError(Exception):
    """Base error for SunWin client operations."""


class SunWinAuthError(SunWinError):
    """Authentication error returned by SunWin `/id` or cooldown protection."""

    def __init__(
        self,
        message: str,
        *,
        http_status: Optional[int] = None,
        app_status: Optional[int] = None,
        otp_required: bool = False,
        cooldown_ms: int = 0,
        is_cooldown: bool = False,
    ) -> None:
        super().__init__(message)
        self.http_status = http_status
        self.app_status = app_status
        self.otp_required = otp_required
        self.cooldown_ms = cooldown_ms
        self.is_cooldown = is_cooldown


class WebSocketHandshakeError(SunWinError):
    """Raised when RFC 6455 HTTP upgrade fails (e.g. HTTP 401 or 403)."""

    def __init__(self, message: str, status_code: int = 0) -> None:
        super().__init__(message)
        self.status_code = status_code


# ===================== CONFIGURATION =====================

@dataclass
class SunWinConfig:
    """Configuration for SunWin authentication, WebSocket, and history storage."""

    username: str = field(default_factory=lambda: os.environ.get("SUNWIN_USERNAME", "ThienNhanVn111"))
    password: str = field(default_factory=lambda: os.environ.get("SUNWIN_PASSWORD", "nhan123"))
    platform_id: int = field(default_factory=lambda: int(os.environ.get("SUNWIN_PLATFORM_ID", "4") or "4"))
    device_id: str = field(default_factory=lambda: os.environ.get("SUNWIN_DEVICE_ID", ""))
    brand: str = field(default_factory=lambda: os.environ.get("SUNWIN_BRAND", "sun.win"))
    hw: str = field(default_factory=lambda: os.environ.get("SUNWIN_HW", ""))
    hsk: str = field(default_factory=lambda: os.environ.get("SUNWIN_HSK", ""))

    # Proxy chính mặc định: tự trỏ thẳng vào proxy-sunwin.js / Worker proxy
    proxy_url: str = field(default_factory=lambda: os.environ.get("SUNWIN_PROXY_URL", DEFAULT_PROXY_BASE_URL))
    api_url: str = field(default_factory=lambda: os.environ.get("SUNWIN_API_URL", DEFAULT_PROXY_API_URL))
    mini_ws_json_url: str = field(default_factory=lambda: os.environ.get("SUNWIN_WS_URL", DEFAULT_PROXY_WS_JSON))
    mini_ws_binary_url: str = field(default_factory=lambda: os.environ.get("SUNWIN_WS_BIN_URL", ""))
    ws_url_override: str = ""
    proxy_key: str = field(default_factory=lambda: os.environ.get("SUNWIN_PROXY_KEY", ""))
    binary: bool = field(default_factory=lambda: _env_bool("SUNWIN_BINARY", False))
    skip_acs: bool = False
    skip_discovery_cache: bool = False
    verify_ssl: bool = True

    # Lifecycle & anti-spam timings (milliseconds)
    proactive_refresh_margin_ms: int = field(
        default_factory=lambda: int(os.environ.get("SUNWIN_REFRESH_MARGIN_MS", "90000") or "90000")
    )
    heartbeat_interval_ms: int = 15000
    pong_timeout_ms: int = 20000
    reconnect_base_ms: int = 1500
    reconnect_max_ms: int = 15000
    min_relogin_interval_ms: int = 15000
    login_backoff_base_ms: int = 30000
    waf_cooldown_base_ms: int = 60000
    login_backoff_max_ms: int = 300000
    handshake_timeout_ms: int = 20000
    http_timeout_ms: int = 12000

    # Persistence settings
    persist_session: bool = True
    persist_history: bool = True
    session_file: Optional[str] = None
    history_file: Optional[str] = None
    max_history: int = 100
    author_id: str = DEFAULT_ENTRY_AUTHOR_ID


# ===================== LOW-LATENCY IPv4-FIRST SOCKET & HTTP CLIENT =====================

def connect_ipv4_first(
    host: str,
    port: int,
    timeout: float = 10.0,
    *,
    use_tls: bool = False,
    verify_ssl: bool = True,
) -> socket.socket:
    infos = socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM)
    ipv4 = [i for i in infos if i[0] == socket.AF_INET]
    other = [i for i in infos if i[0] != socket.AF_INET]
    ordered = ipv4 + other if ipv4 else infos

    last_err: Optional[Exception] = None
    raw_sock: Optional[socket.socket] = None

    for family, socktype, proto, _, sockaddr in ordered:
        s: Optional[socket.socket] = None
        try:
            s = socket.socket(family, socktype, proto)
            s.settimeout(timeout)
            try:
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            s.connect(sockaddr)
            raw_sock = s
            break
        except OSError as exc:
            last_err = exc
            if s is not None:
                try:
                    s.close()
                except OSError:
                    pass

    if raw_sock is None:
        raise last_err or OSError(f"Không kết nối được tới {host}:{port}")

    if not use_tls:
        return raw_sock

    try:
        ctx = ssl.create_default_context()
        if not verify_ssl:
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
        return ctx.wrap_socket(raw_sock, server_hostname=host)
    except Exception:
        try:
            raw_sock.close()
        except OSError:
            pass
        raise


class _IPv4HTTPConnection(http.client.HTTPConnection):
    def connect(self) -> None:
        self.sock = connect_ipv4_first(self.host, self.port, self.timeout or 10.0, use_tls=False)


class _IPv4HTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host: str, port: Optional[int] = None, timeout: float = 10.0, verify_ssl: bool = True):
        super().__init__(host, port=port, timeout=timeout)
        self._verify_ssl = verify_ssl

    def connect(self) -> None:
        self.sock = connect_ipv4_first(
            self.host,
            self.port,
            self.timeout or 10.0,
            use_tls=True,
            verify_ssl=self._verify_ssl,
        )


def _decode_http_body(raw: bytes, content_encoding: str) -> str:
    enc = (content_encoding or "").lower().strip()
    if enc in ("gzip", "x-gzip"):
        data = gzip.decompress(raw)
    elif enc == "deflate":
        try:
            data = zlib.decompress(raw)
        except zlib.error:
            data = zlib.decompress(raw, -zlib.MAX_WBITS)
    else:
        data = raw
    return data.decode("utf-8", errors="replace")


DEFAULT_HTTP_HEADERS = {
    "User-Agent": DEFAULT_USER_AGENT,
    "Accept": "application/json, text/plain, */*",
    "Accept-Encoding": "gzip, deflate",
    "Connection": "close",
}


def http_request(
    url: str,
    *,
    method: str = "GET",
    headers: Optional[Dict[str, str]] = None,
    body: Optional[Union[str, bytes]] = None,
    timeout_ms: int = 10000,
    verify_ssl: bool = True,
    max_redirects: int = 5,
) -> Dict[str, Any]:
    current_url = url
    current_method = method.upper()
    current_body: Optional[bytes]
    if body is None:
        current_body = None
    elif isinstance(body, bytes):
        current_body = body
    else:
        current_body = str(body).encode("utf-8")

    timeout_s = max(0.5, float(timeout_ms) / 1000.0)
    custom_headers = dict(headers or {})

    for hop in range(max_redirects + 1):
        parsed = urllib.parse.urlsplit(current_url)
        if parsed.scheme not in ("http", "https"):
            raise ValueError(f"Unsupported URL scheme: {parsed.scheme}")

        host = parsed.hostname or ""
        is_https = parsed.scheme == "https"
        port = parsed.port or (443 if is_https else 80)
        path_qs = parsed.path or "/"
        if parsed.query:
            path_qs += "?" + parsed.query

        req_headers: Dict[str, str] = dict(DEFAULT_HTTP_HEADERS)
        lower_to_key = {k.lower(): k for k in req_headers}
        for hk, hv in custom_headers.items():
            if hv is None:
                continue
            existing = lower_to_key.get(hk.lower())
            if existing and existing != hk:
                del req_headers[existing]
            req_headers[hk] = str(hv)
            lower_to_key[hk.lower()] = hk

        if current_body is not None and "content-length" not in {k.lower() for k in req_headers}:
            req_headers["Content-Length"] = str(len(current_body))

        conn: http.client.HTTPConnection
        if is_https:
            conn = _IPv4HTTPSConnection(host, port=port, timeout=timeout_s, verify_ssl=verify_ssl)
        else:
            conn = _IPv4HTTPConnection(host, port=port, timeout=timeout_s)

        try:
            conn.request(current_method, path_qs, body=current_body, headers=req_headers)
            resp = conn.getresponse()
            raw_bytes = resp.read()
            status_code = resp.status
            resp_headers = {k.lower(): v for k, v in resp.getheaders()}
        finally:
            try:
                conn.close()
            except Exception:
                pass

        location = resp_headers.get("location")
        if location and status_code in (301, 302, 303, 307, 308) and hop < max_redirects:
            current_url = urllib.parse.urljoin(current_url, location)
            if status_code == 303 or (status_code in (301, 302) and current_method == "POST"):
                current_method = "GET"
                current_body = None
                custom_headers = {
                    k: v for k, v in custom_headers.items() if k.lower() not in ("content-type", "content-length")
                }
            continue

        text = _decode_http_body(raw_bytes, resp_headers.get("content-encoding", ""))
        return {
            "status_code": status_code,
            "headers": resp_headers,
            "body": text,
        }

    raise SunWinError("Quá số lần redirect tối đa")


def fetch_json(
    url: str,
    *,
    timeout_ms: int = 10000,
    headers: Optional[Dict[str, str]] = None,
    verify_ssl: bool = True,
    http_request_fn: Callable[..., Dict[str, Any]] = http_request,
) -> Any:
    res = http_request_fn(url, method="GET", headers=headers, timeout_ms=timeout_ms, verify_ssl=verify_ssl)
    code = int(res.get("status_code", 0))
    if code < 200 or code >= 400:
        err = SunWinError(f"HTTP {code}")
        err.status_code = code  # type: ignore[attr-defined]
        raise err
    return json.loads(res["body"])


# ===================== MESSAGEPACK CODEC =====================

def encode_msgpack(value: Any) -> bytes:
    parts: List[bytes] = []

    def write_float64(num: float) -> None:
        parts.append(struct.pack(">Bd", 0xCB, num))

    def write_int(num: int) -> None:
        if num >= 0:
            if num <= 0x7F:
                parts.append(bytes([num]))
            elif num <= 0xFF:
                parts.append(bytes([0xCC, num]))
            elif num <= 0xFFFF:
                parts.append(struct.pack(">BH", 0xCD, num))
            elif num <= 0xFFFFFFFF:
                parts.append(struct.pack(">BI", 0xCE, num))
            elif num <= 0xFFFFFFFFFFFFFFFF:
                parts.append(struct.pack(">BQ", 0xCF, num))
            else:
                write_float64(float(num))
            return

        if num >= -32:
            parts.append(bytes([num & 0xFF]))
        elif num >= -128:
            parts.append(struct.pack(">Bb", 0xD0, num))
        elif num >= -32768:
            parts.append(struct.pack(">Bh", 0xD1, num))
        elif num >= -2147483648:
            parts.append(struct.pack(">Bi", 0xD2, num))
        elif num >= -9223372036854775808:
            parts.append(struct.pack(">Bq", 0xD3, num))
        else:
            write_float64(float(num))

    def write_str(text: str) -> None:
        raw = text.encode("utf-8")
        ln = len(raw)
        if ln <= 31:
            parts.append(bytes([0xA0 | ln]))
        elif ln <= 0xFF:
            parts.append(bytes([0xD9, ln]))
        elif ln <= 0xFFFF:
            parts.append(struct.pack(">BH", 0xDA, ln))
        else:
            parts.append(struct.pack(">BI", 0xDB, ln))
        parts.append(raw)

    def write_len_header(ln: int, fix_base: int, mask16: int, mask32: int) -> None:
        if ln <= 15:
            parts.append(bytes([fix_base | ln]))
        elif ln <= 0xFFFF:
            parts.append(struct.pack(">BH", mask16, ln))
        else:
            parts.append(struct.pack(">BI", mask32, ln))

    def encode_any(val: Any) -> None:
        if val is None:
            parts.append(b"\xc0")
        elif isinstance(val, bool):
            parts.append(b"\xc3" if val else b"\xc2")
        elif isinstance(val, int):
            write_int(val)
        elif isinstance(val, float):
            write_float64(val)
        elif isinstance(val, str):
            write_str(val)
        elif isinstance(val, (bytes, bytearray, memoryview)):
            raw = bytes(val)
            ln = len(raw)
            if ln <= 0xFF:
                parts.append(bytes([0xC4, ln]))
            elif ln <= 0xFFFF:
                parts.append(struct.pack(">BH", 0xC5, ln))
            else:
                parts.append(struct.pack(">BI", 0xC6, ln))
            parts.append(raw)
        elif isinstance(val, (list, tuple)):
            write_len_header(len(val), 0x90, 0xDC, 0xDD)
            for item in val:
                encode_any(item)
        elif isinstance(val, dict):
            write_len_header(len(val), 0x80, 0xDE, 0xDF)
            for k, v in val.items():
                write_str(str(k))
                encode_any(v)
        else:
            write_str(str(val))

    encode_any(value)
    return b"".join(parts)


def decode_msgpack(data: Union[bytes, bytearray, memoryview]) -> Any:
    buf = bytes(data)
    length = len(buf)
    offset = 0

    def ensure(n: int) -> None:
        if offset + n > length:
            raise ValueError("Truncated MessagePack payload")

    def read_str(n: int) -> str:
        nonlocal offset
        ensure(n)
        out = buf[offset : offset + n].decode("utf-8", errors="replace")
        offset += n
        return out

    def read_bin(n: int) -> bytes:
        nonlocal offset
        ensure(n)
        out = buf[offset : offset + n]
        offset += n
        return out

    def read_array(n: int) -> List[Any]:
        return [read_next() for _ in range(n)]

    def read_map(n: int) -> Dict[Any, Any]:
        out: Dict[Any, Any] = {}
        for _ in range(n):
            k = read_next()
            v = read_next()
            out[k] = v
        return out

    def read_next() -> Any:
        nonlocal offset
        ensure(1)
        b = buf[offset]
        offset += 1

        if b <= 0x7F:
            return b
        if b >= 0xE0:
            return b - 256
        if (b & 0xF0) == 0x80:
            return read_map(b & 0x0F)
        if (b & 0xF0) == 0x90:
            return read_array(b & 0x0F)
        if (b & 0xE0) == 0xA0:
            return read_str(b & 0x1F)

        if b == 0xC0:
            return None
        if b == 0xC2:
            return False
        if b == 0xC3:
            return True
        if b == 0xC4:
            ensure(1)
            n = buf[offset]
            offset += 1
            return read_bin(n)
        if b == 0xC5:
            ensure(2)
            n = struct.unpack_from(">H", buf, offset)[0]
            offset += 2
            return read_bin(n)
        if b == 0xC6:
            ensure(4)
            n = struct.unpack_from(">I", buf, offset)[0]
            offset += 4
            return read_bin(n)
        if b == 0xCA:
            ensure(4)
            v = struct.unpack_from(">f", buf, offset)[0]
            offset += 4
            return v
        if b == 0xCB:
            ensure(8)
            v = struct.unpack_from(">d", buf, offset)[0]
            offset += 8
            return v
        if b == 0xCC:
            ensure(1)
            v = buf[offset]
            offset += 1
            return v
        if b == 0xCD:
            ensure(2)
            v = struct.unpack_from(">H", buf, offset)[0]
            offset += 2
            return v
        if b == 0xCE:
            ensure(4)
            v = struct.unpack_from(">I", buf, offset)[0]
            offset += 4
            return v
        if b == 0xCF:
            ensure(8)
            v = struct.unpack_from(">Q", buf, offset)[0]
            offset += 8
            return v
        if b == 0xD0:
            ensure(1)
            v = struct.unpack_from(">b", buf, offset)[0]
            offset += 1
            return v
        if b == 0xD1:
            ensure(2)
            v = struct.unpack_from(">h", buf, offset)[0]
            offset += 2
            return v
        if b == 0xD2:
            ensure(4)
            v = struct.unpack_from(">i", buf, offset)[0]
            offset += 4
            return v
        if b == 0xD3:
            ensure(8)
            v = struct.unpack_from(">q", buf, offset)[0]
            offset += 8
            return v
        if b == 0xD9:
            ensure(1)
            n = buf[offset]
            offset += 1
            return read_str(n)
        if b == 0xDA:
            ensure(2)
            n = struct.unpack_from(">H", buf, offset)[0]
            offset += 2
            return read_str(n)
        if b == 0xDB:
            ensure(4)
            n = struct.unpack_from(">I", buf, offset)[0]
            offset += 4
            return read_str(n)
        if b == 0xDC:
            ensure(2)
            n = struct.unpack_from(">H", buf, offset)[0]
            offset += 2
            return read_array(n)
        if b == 0xDD:
            ensure(4)
            n = struct.unpack_from(">I", buf, offset)[0]
            offset += 4
            return read_array(n)
        if b == 0xDE:
            ensure(2)
            n = struct.unpack_from(">H", buf, offset)[0]
            offset += 2
            return read_map(n)
        if b == 0xDF:
            ensure(4)
            n = struct.unpack_from(">I", buf, offset)[0]
            offset += 4
            return read_map(n)

        raise ValueError(f"Unsupported MessagePack byte: 0x{b:02x}")

    return read_next()


# ===================== NATIVE RFC 6455 WEBSOCKET CLIENT =====================

def _build_ws_frame(opcode: int, data: bytes = b"") -> bytes:
    payload = data if isinstance(data, bytes) else bytes(data)
    mask_key = os.urandom(4)
    ln = len(payload)

    header = bytearray()
    header.append(0x80 | (opcode & 0x0F))
    if ln < 126:
        header.append(0x80 | ln)
    elif ln <= 0xFFFF:
        header.append(0x80 | 126)
        header.extend(struct.pack(">H", ln))
    else:
        header.append(0x80 | 127)
        header.extend(struct.pack(">Q", ln))

    header.extend(mask_key)
    masked = bytearray(ln)
    for i, b in enumerate(payload):
        masked[i] = b ^ mask_key[i & 3]
    return bytes(header) + bytes(masked)


class NativeWebSocket:
    def __init__(
        self,
        url: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        handshake_timeout_s: float = 20.0,
        verify_ssl: bool = True,
    ) -> None:
        self.url = url
        self.headers = dict(headers or {})
        self.handshake_timeout_s = max(1.0, float(handshake_timeout_s))
        self.verify_ssl = verify_ssl
        self.sock: Optional[socket.socket] = None
        self.closed = True
        self._recv_buf = bytearray()
        self._fragments: List[bytes] = []
        self._fragment_opcode = 0
        self._outbox: "queue.Queue[Optional[Tuple[int, bytes]]]" = queue.Queue()
        self._close_requested = False

    def connect(self) -> int:
        t0 = now_ms()
        parsed = urllib.parse.urlsplit(self.url)
        if parsed.scheme not in ("ws", "wss"):
            raise ValueError(f"Unsupported WebSocket scheme: {parsed.scheme}")

        is_tls = parsed.scheme == "wss"
        host = parsed.hostname or ""
        port = parsed.port or (443 if is_tls else 80)
        path_qs = parsed.path or "/"
        if parsed.query:
            path_qs += "?" + parsed.query

        ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
        expected_accept = base64.b64encode(
            hashlib.sha1((ws_key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")).digest()
        ).decode("ascii")

        host_header = f"{host}:{parsed.port}" if parsed.port else host
        reserved = {"host", "upgrade", "connection", "sec-websocket-key", "sec-websocket-version"}
        lines = [
            f"GET {path_qs} HTTP/1.1",
            f"Host: {host_header}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {ws_key}",
            "Sec-WebSocket-Version: 13",
        ]
        for hk, hv in self.headers.items():
            if hv is not None and hk.lower() not in reserved:
                lines.append(f"{hk}: {hv}")
        req_bytes = ("\r\n".join(lines) + "\r\n\r\n").encode("utf-8")

        sock = connect_ipv4_first(
            host,
            port,
            timeout=self.handshake_timeout_s,
            use_tls=is_tls,
            verify_ssl=self.verify_ssl,
        )
        self.sock = sock
        try:
            sock.sendall(req_bytes)

            buf = bytearray()
            deadline = time.monotonic() + self.handshake_timeout_s
            header_end = -1
            while header_end == -1:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"WebSocket handshake timeout ({int(self.handshake_timeout_s * 1000)}ms)")
                sock.settimeout(remaining)
                chunk = sock.recv(4096)
                if not chunk:
                    raise ConnectionError("WebSocket server closed connection during handshake")
                buf.extend(chunk)
                header_end = buf.find(b"\r\n\r\n")
                if len(buf) > 16384 and header_end == -1:
                    raise WebSocketHandshakeError("WebSocket handshake header too large", status_code=0)

            raw_head = buf[:header_end].decode("utf-8", errors="replace")
            rest = bytes(buf[header_end + 4 :])
            head_lines = raw_head.split("\r\n")
            status_line = head_lines[0] if head_lines else ""
            m = re.match(r"^HTTP/\S+\s+(\d+)", status_line)
            status_code = int(m.group(1)) if m else 0
            if status_code != 101:
                raise WebSocketHandshakeError(
                    f"Unexpected WebSocket server response: {status_line}",
                    status_code=status_code,
                )

            accept_header = ""
            for line in head_lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    if k.strip().lower() == "sec-websocket-accept":
                        accept_header = v.strip()
                        break
            if accept_header != expected_accept:
                raise WebSocketHandshakeError("Invalid Sec-WebSocket-Accept from server", status_code=status_code)

            self._recv_buf = bytearray(rest)
            self.closed = False
            self._close_requested = False
            sock.settimeout(5.0)
            return max(0, now_ms() - t0)
        except Exception:
            self.force_close()
            raise

    def enqueue_send(self, payload: Union[str, bytes, bytearray]) -> None:
        if self.closed:
            return
        if isinstance(payload, (bytes, bytearray)):
            self._outbox.put((0x2, bytes(payload)))
        else:
            self._outbox.put((0x1, str(payload).encode("utf-8")))

    def enqueue_ping(self, payload: bytes = b"") -> None:
        if not self.closed:
            self._outbox.put((0x9, payload))

    def request_close(self, code: int = 1000, reason: str = "") -> None:
        self._close_requested = True
        body = struct.pack(">H", code) + reason.encode("utf-8")
        self._outbox.put((0x8, body))

    def send_now(self, payload: Union[str, bytes, bytearray]) -> None:
        if self.closed or self.sock is None:
            raise ConnectionError("WebSocket is not open")
        if isinstance(payload, (bytes, bytearray)):
            frame = _build_ws_frame(0x2, bytes(payload))
        else:
            frame = _build_ws_frame(0x1, str(payload).encode("utf-8"))
        self.sock.sendall(frame)

    def flush_outbox(self) -> bool:
        if self.closed or self.sock is None:
            return False
        while True:
            try:
                item = self._outbox.get_nowait()
            except queue.Empty:
                break
            if item is None:
                continue
            opcode, data = item
            try:
                self.sock.sendall(_build_ws_frame(opcode, data))
            except OSError:
                self.force_close()
                return False
            if opcode == 0x8:
                self.force_close()
                return False
        return not self.closed

    def poll_messages(self, wait_s: float = 0.05) -> List[Tuple[bytes, bool]]:
        if self.closed or self.sock is None:
            raise ConnectionError("WebSocket closed")

        if not self.flush_outbox():
            raise ConnectionError("WebSocket closed")

        messages = self._extract_messages()
        if messages:
            return messages

        has_pending_tls = bool(getattr(self.sock, "pending", None) and self.sock.pending() > 0)
        readable = has_pending_tls
        if not readable:
            try:
                rlist, _, _ = select.select([self.sock], [], [], max(0.005, wait_s))
                readable = bool(rlist)
            except (OSError, ValueError) as exc:
                self.force_close()
                raise ConnectionError(f"WebSocket select error: {exc}") from exc

        if readable:
            try:
                chunk = self.sock.recv(65536)
            except socket.timeout:
                chunk = b""
            except ssl.SSLWantReadError:
                chunk = b""
            except OSError as exc:
                self.force_close()
                raise ConnectionError(f"WebSocket recv error: {exc}") from exc

            if not chunk and not has_pending_tls:
                self.force_close()
                raise ConnectionError("WebSocket closed by remote peer")

            if chunk:
                self._recv_buf.extend(chunk)
                messages = self._extract_messages()

        self.flush_outbox()
        return messages

    def _extract_messages(self) -> List[Tuple[bytes, bool]]:
        out: List[Tuple[bytes, bool]] = []
        buf = self._recv_buf
        while len(buf) >= 2:
            b0 = buf[0]
            b1 = buf[1]
            fin = (b0 & 0x80) != 0
            opcode = b0 & 0x0F
            masked = (b1 & 0x80) != 0
            payload_len = b1 & 0x7F
            offset = 2

            if payload_len == 126:
                if len(buf) < 4:
                    break
                payload_len = struct.unpack_from(">H", buf, 2)[0]
                offset = 4
            elif payload_len == 127:
                if len(buf) < 10:
                    break
                payload_len = struct.unpack_from(">Q", buf, 2)[0]
                offset = 10

            mask_len = 4 if masked else 0
            total_len = offset + mask_len + payload_len
            if len(buf) < total_len:
                break

            payload = bytearray(buf[offset + mask_len : total_len])
            if masked:
                mask_key = buf[offset : offset + 4]
                for i in range(len(payload)):
                    payload[i] ^= mask_key[i & 3]
            del buf[:total_len]

            payload_bytes = bytes(payload)
            if opcode == 0x8:
                if not self.closed and self.sock is not None:
                    try:
                        self.sock.sendall(_build_ws_frame(0x8, payload_bytes[:2]))
                    except OSError:
                        pass
                self.force_close()
                raise ConnectionError("WebSocket close frame received")

            if opcode == 0x9:
                if not self.closed and self.sock is not None:
                    try:
                        self.sock.sendall(_build_ws_frame(0xA, payload_bytes))
                    except OSError:
                        pass
                continue

            if opcode == 0xA:
                continue

            if opcode != 0x0:
                self._fragment_opcode = opcode
                self._fragments = [payload_bytes]
            else:
                self._fragments.append(payload_bytes)

            if fin:
                full = self._fragments[0] if len(self._fragments) == 1 else b"".join(self._fragments)
                eff_op = self._fragment_opcode
                self._fragments = []
                self._fragment_opcode = 0
                out.append((full, eff_op == 0x2))

        return out

    def force_close(self) -> None:
        self.closed = True
        sock = self.sock
        self.sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass


# ===================== SUNWIN AUTHENTICATION & COCOS DISCOVERY =====================

_discovery_lock = threading.Lock()
_cached_discovery: Optional[Dict[str, Any]] = None


def is_non_accent(text: str) -> bool:
    if not text:
        return True
    normalized = unicodedata.normalize("NFD", str(text))
    return NON_ACCENT_DISALLOWED_RE.search(normalized) is None


def normalize_username(raw_username: Optional[str]) -> str:
    return str(raw_username or "").lower()


def validate_credentials(raw_username: Optional[str], password: Optional[str]) -> Tuple[bool, str]:
    if not raw_username or not password:
        return False, "Vui lòng điền đủ username và password."
    if " " in raw_username:
        return False, "Username không được chứa khoảng trắng!"
    if len(password) < 6 or len(password) > 30:
        return False, "Mật khẩu phải từ 6 tới 30 ký tự."
    if not is_non_accent(raw_username) or not is_non_accent(password):
        return False, "Username và mật khẩu không được nhập có dấu!"
    return True, ""


def decode_hw(hw_base64: Optional[str]) -> str:
    raw = str(hw_base64 or "").strip()
    if not raw:
        return ""
    if not BASE64_RE.match(raw):
        raise ValueError("Giá trị hw không phải Base64 hợp lệ.")
    padded = raw + "=" * ((4 - (len(raw) % 4)) % 4)
    return base64.b64decode(padded).decode("latin-1")


def md5_hex(text: str) -> str:
    s = str(text or "")
    has_high = any(ord(ch) > 0xFF for ch in s)
    raw = s.encode("utf-8" if has_high else "latin-1")
    return hashlib.md5(raw).hexdigest().lower()


def build_signature_input(
    *,
    username: str,
    password: str,
    platform_id: int = 4,
    device_id: str = "",
    timestamp: str = "",
    hsk: str = "",
    is_browser: bool = True,
) -> str:
    norm_user = normalize_username(username)
    ts_part = str(timestamp) if is_browser else ""
    return f"{norm_user}{password}{platform_id}{device_id}{ts_part}{hsk}"


def compute_login_hash(
    *,
    username: str,
    password: str,
    platform_id: int = 4,
    device_id: str = "",
    timestamp: str = "",
    hsk: str = "",
    is_browser: bool = True,
) -> str:
    return md5_hex(
        build_signature_input(
            username=username,
            password=password,
            platform_id=platform_id,
            device_id=device_id,
            timestamp=timestamp,
            hsk=hsk,
            is_browser=is_browser,
        )
    )


def build_login_payload(
    *,
    username: str,
    password: str,
    hash_val: str,
    platform_id: int = 4,
    device_id: str = "",
    brand: str = "sun.win",
    adv_id: str = "",
    session_id: str = "",
    timestamp: str = "",
    is_browser: bool = True,
) -> Dict[str, Any]:
    payload: Dict[str, Any] = {
        "command": "loginWebHash" if is_browser else "loginHash",
        "username": normalize_username(username),
        "password": password,
        "platformId": platform_id,
        "advId": adv_id,
        "deviceId": device_id,
        "hash": hash_val,
        "brand": brand,
        "sessionId": session_id,
    }
    if is_browser:
        payload["timestamp"] = str(timestamp)
    return payload


def decode_jwt_payload(token: Optional[str]) -> Dict[str, Any]:
    if not isinstance(token, str) or not token:
        return {}
    parts = token.split(".")
    if len(parts) != 3 or not parts[1]:
        return {}
    try:
        b64 = parts[1].replace("-", "+").replace("_", "/")
        padded = b64 + "=" * ((4 - (len(b64) % 4)) % 4)
        parsed = json.loads(base64.b64decode(padded).decode("utf-8"))
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


def resolve_cocos_import_url(bundle_url: str, cfg: Dict[str, Any], target_path: str) -> Optional[str]:
    if not isinstance(cfg, dict):
        return None
    uuids = cfg.get("uuids") if isinstance(cfg.get("uuids"), list) else []
    paths = cfg.get("paths") if isinstance(cfg.get("paths"), dict) else {}
    packs = cfg.get("packs") if isinstance(cfg.get("packs"), dict) else {}
    versions = cfg.get("versions") if isinstance(cfg.get("versions"), dict) else {}
    versions_imp = versions.get("import") if isinstance(versions.get("import"), list) else []
    import_base = str(cfg.get("importBase") or "import").strip("/")

    target_idx: Optional[int] = None
    target_uuid: Optional[str] = None
    for key, val in paths.items():
        if isinstance(val, list) and len(val) > 0 and val[0] == target_path:
            if str(key).isdigit() and int(key) < len(uuids):
                target_idx = int(key)
                target_uuid = str(uuids[target_idx])
            else:
                target_uuid = str(key)
                if target_uuid in uuids:
                    target_idx = uuids.index(target_uuid)
            break

    if not target_uuid:
        return None

    ver_map: Dict[str, str] = {}
    for i in range(0, len(versions_imp) - 1, 2):
        raw_k = versions_imp[i]
        raw_v = str(versions_imp[i + 1])
        ver_map[str(raw_k)] = raw_v
        if isinstance(raw_k, int) and not isinstance(raw_k, bool) and 0 <= raw_k < len(uuids):
            ver_map[str(uuids[raw_k])] = raw_v

    for pack_id, items in packs.items():
        if not isinstance(items, list):
            continue
        in_pack = target_uuid in items or (
            target_idx is not None and (target_idx in items or str(target_idx) in items)
        )
        if in_pack:
            pack_str = str(pack_id)
            ver_hash = ver_map.get(pack_str, "")
            suffix = f".{ver_hash}" if ver_hash else ""
            return f"{bundle_url}/{import_base}/{pack_str[:2]}/{pack_str}{suffix}.json"

    ver_hash = ver_map.get(target_uuid) or (ver_map.get(str(target_idx), "") if target_idx is not None else "")
    suffix = f".{ver_hash}" if ver_hash else ""
    return f"{bundle_url}/{import_base}/{target_uuid[:2]}/{target_uuid}{suffix}.json"


def _walk_packed_for_hw(node: Any, hw_positions: Dict[int, int]) -> Optional[str]:
    if not isinstance(node, list):
        return None
    if len(node) > 0 and isinstance(node[0], int) and not isinstance(node[0], bool):
        pos = hw_positions.get(node[0])
        if pos is not None and pos < len(node) and isinstance(node[pos], str) and node[pos]:
            return node[pos]
    for item in node:
        found = _walk_packed_for_hw(item, hw_positions)
        if found:
            return found
    return None


def _walk_dict_for_hw(node: Any) -> Optional[str]:
    if isinstance(node, list):
        for item in node:
            found = _walk_dict_for_hw(item)
            if found:
                return found
        return None
    if isinstance(node, dict):
        if node.get("__type__") == PERSISTENT_CLASS_CID and isinstance(node.get("hw"), str) and node.get("hw"):
            return node["hw"]
        for val in node.values():
            found = _walk_dict_for_hw(val)
            if found:
                return found
    return None


def extract_hw_from_cocos_asset(asset_data: Any) -> Optional[str]:
    if isinstance(asset_data, list) and len(asset_data) >= 6:
        classes = asset_data[3]
        masks = asset_data[4]
        instances = asset_data[5]
        if isinstance(classes, list) and isinstance(masks, list):
            target_cls_idx: Optional[int] = None
            hw_prop_idx: Optional[int] = None
            for cls_idx, cls_entry in enumerate(classes):
                if (
                    isinstance(cls_entry, list)
                    and len(cls_entry) >= 2
                    and cls_entry[0] == PERSISTENT_CLASS_CID
                    and isinstance(cls_entry[1], list)
                ):
                    if "hw" in cls_entry[1]:
                        target_cls_idx = cls_idx
                        hw_prop_idx = cls_entry[1].index("hw")
                        break

            if target_cls_idx is not None and hw_prop_idx is not None:
                hw_positions: Dict[int, int] = {}
                for mask_idx, mask in enumerate(masks):
                    if isinstance(mask, list) and len(mask) >= 3 and mask[0] == target_cls_idx:
                        prop_map = mask[1:-1]
                        if hw_prop_idx in prop_map:
                            hw_positions[mask_idx] = 1 + prop_map.index(hw_prop_idx)
                if hw_positions:
                    found = _walk_packed_for_hw(instances, hw_positions)
                    if found:
                        return found

    return _walk_dict_for_hw(asset_data)


def fetch_bootstrap_config(
    *,
    timeout_ms: int = 10000,
    verify_ssl: bool = True,
    get_json: Optional[Callable[..., Any]] = None,
) -> Dict[str, str]:
    getter = get_json or (lambda u, **kw: fetch_json(u, timeout_ms=timeout_ms, verify_ssl=verify_ssl))
    ts_ms = str(now_ms())
    errors: List[str] = []
    for base_url in CONFIG_BOOTSTRAP_URLS:
        try:
            data = getter(f"{base_url}?_={ts_ms}")
            if isinstance(data, dict) and isinstance(data.get("rs_domain"), str) and data["rs_domain"]:
                host_domain = data.get("host_domain")
                return {
                    "rs_domain": data["rs_domain"].rstrip("/") + "/",
                    "host_domain": (
                        host_domain.rstrip("/") + "/"
                        if isinstance(host_domain, str) and host_domain
                        else DEFAULT_HOST_DOMAIN
                    ),
                    "app_name": str(data.get("appName") or DEFAULT_APP_NAME),
                    "brand": str(data.get("brand") or "sun.win"),
                }
            errors.append(f"Thiếu rs_domain trong {base_url}")
        except Exception as exc:
            errors.append(f"{base_url}: {exc}")
    raise SunWinError("Không tải được bootstrap config: " + " | ".join(errors))


def fetch_hw_from_bundle(
    *,
    timeout_ms: int = 10000,
    verify_ssl: bool = True,
    get_json: Optional[Callable[..., Any]] = None,
    bootstrap: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    getter = get_json or (lambda u, **kw: fetch_json(u, timeout_ms=timeout_ms, verify_ssl=verify_ssl))
    bs = bootstrap or fetch_bootstrap_config(timeout_ms=timeout_ms, verify_ssl=verify_ssl, get_json=getter)
    ts_ms = str(now_ms())

    bundle_cfg = getter(f"{bs['rs_domain']}bundles/bundle_config.json?time={ts_ms}")
    base_entry = bundle_cfg.get("base") if isinstance(bundle_cfg, dict) else None
    if not isinstance(base_entry, dict) or not base_entry.get("md5") or not base_entry.get("version"):
        raise SunWinError("bundle_config.json thiếu thông tin base.")

    bundle_url = f"{bs['rs_domain']}bundles/base-{base_entry['md5']}"
    base_cfg = getter(f"{bundle_url}/config.{base_entry['version']}.json")
    import_url = resolve_cocos_import_url(bundle_url, base_cfg, PERSISTENT_PREFAB_PATH)
    if not import_url:
        raise SunWinError(f"Không tìm thấy {PERSISTENT_PREFAB_PATH} trong base config.")

    asset_data = getter(import_url)
    hw_val = extract_hw_from_cocos_asset(asset_data)
    if not hw_val:
        raise SunWinError("Không trích xuất được PersistentNodeController.hw.")
    return {"hw": hw_val, "bootstrap": bs}


def fetch_acs_endpoints(
    *,
    timeout_ms: int = 10000,
    verify_ssl: bool = True,
    platform_id: int = 4,
    host_domain: str = DEFAULT_HOST_DOMAIN,
    bundle_id: str = DEFAULT_BUNDLE_ID,
    app_name: str = DEFAULT_APP_NAME,
    get_json: Optional[Callable[..., Any]] = None,
) -> Dict[str, str]:
    getter = get_json or (lambda u, **kw: fetch_json(u, timeout_ms=timeout_ms, verify_ssl=verify_ssl))
    host = (host_domain or DEFAULT_HOST_DOMAIN).rstrip("/") + "/"

    dis_url = (
        f"{host}distributor?command=regdis"
        f"&bundle={urllib.parse.quote(bundle_id, safe='')}"
        f"&appName={urllib.parse.quote(app_name, safe='')}"
    )
    dis_res = getter(dis_url)
    dis_data = dis_res.get("data") if isinstance(dis_res, dict) else None
    dist_id = dis_data.get("distId") if isinstance(dis_data, dict) else None
    app_id = dis_data.get("applicationId") if isinstance(dis_data, dict) else None
    if not dist_id or not app_id:
        raise SunWinError("Distributor thiếu distId/applicationId.")

    acs_url = (
        f"{host}acs?command=get-bid"
        f"&distId={urllib.parse.quote(str(dist_id), safe='')}"
        f"&versionId={DEFAULT_GAME_CONFIG_VERSION_WEB}"
        f"&platformId={urllib.parse.quote(str(platform_id), safe='')}"
        f"&appId={urllib.parse.quote(str(app_id), safe='')}"
    )
    acs_res = getter(acs_url)
    acs_data = acs_res.get("data") if isinstance(acs_res, dict) else None
    cfg = acs_data.get("config") if isinstance(acs_data, dict) and isinstance(acs_data.get("config"), dict) else {}
    services = cfg.get("services") if isinstance(cfg.get("services"), dict) else {}
    mini = cfg.get("miniGameServer") if isinstance(cfg.get("miniGameServer"), dict) else {}

    return {
        "apiUrl": str(services.get("id") or DEFAULT_API_URL),
        "miniWsJsonUrl": str(mini.get("websocketEndpoint") or DEFAULT_MINI_WS_JSON),
        "miniWsBinaryUrl": str(mini.get("binaryWebsocketEndpoint") or DEFAULT_MINI_WS_BIN),
    }


def interpret_login_response(
    http_status: int,
    raw_text: str,
    headers: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    hdrs = {k.lower(): v for k, v in (headers or {}).items()}
    try:
        parsed = json.loads(raw_text)
    except Exception:
        cf_ray = hdrs.get("cf-ray") or hdrs.get("x-upstream-cf-ray")
        suffix = f" [cf-ray={cf_ray}]" if cf_ray else ""
        return {
            "ok": False,
            "httpStatus": http_status,
            "appStatus": None,
            "message": f"Phản hồi không phải JSON hợp lệ (HTTP {http_status}){suffix}.",
            "otpRequired": False,
        }

    if not isinstance(parsed, dict):
        return {
            "ok": False,
            "httpStatus": http_status,
            "appStatus": None,
            "message": "JSON không hợp lệ.",
            "otpRequired": False,
        }

    app_status = parsed.get("status")
    outer_data = parsed.get("data") if isinstance(parsed.get("data"), dict) else {}
    data = outer_data.get("data") if isinstance(outer_data.get("data"), dict) else outer_data
    api_message = str(data.get("message") or outer_data.get("message") or parsed.get("message") or "Không rõ phản hồi")

    if app_status == 0:
        if not data.get("accessToken") or not data.get("wsToken") or not data.get("signature") or not data.get("info"):
            return {
                "ok": False,
                "httpStatus": http_status,
                "appStatus": app_status,
                "message": "Thiếu token/info/signature từ /id.",
                "otpRequired": False,
            }
        raw_info = data["info"]
        if isinstance(raw_info, str):
            info_obj = json.loads(raw_info)
            login_info_str = raw_info
        else:
            info_obj = raw_info
            login_info_str = json.dumps(info_obj, separators=(",", ":"), ensure_ascii=False)

        jwt = decode_jwt_payload(str(data["wsToken"]))
        expire_raw = data.get("expireIn")
        expire_in_ms: Optional[int] = None
        if expire_raw is not None:
            try:
                val = int(expire_raw)
                if val > 0:
                    expire_in_ms = val
            except (TypeError, ValueError):
                pass

        cust_raw = jwt.get("customerId")
        if cust_raw is None and isinstance(info_obj, dict):
            cust_raw = info_obj.get("customerId")
        customer_id: Optional[int] = None
        if cust_raw is not None:
            try:
                customer_id = int(cust_raw)
            except (TypeError, ValueError):
                pass

        return {
            "ok": True,
            "httpStatus": http_status,
            "appStatus": app_status,
            "message": api_message,
            "otpRequired": False,
            "wsToken": str(data["wsToken"]),
            "signature": str(data["signature"]),
            "loginInfoStr": login_info_str,
            "info": info_obj,
            "accessToken": str(data["accessToken"]),
            "refreshToken": str(data.get("refreshToken") or ""),
            "expireInMs": expire_in_ms,
            "username": str((info_obj.get("username") if isinstance(info_obj, dict) else "") or jwt.get("username") or ""),
            "displayName": str(jwt.get("displayName") or (info_obj.get("displayName") if isinstance(info_obj, dict) else "") or ""),
            "customerId": customer_id,
        }

    return {
        "ok": False,
        "httpStatus": http_status,
        "appStatus": app_status,
        "message": api_message,
        "otpRequired": app_status == 110,
    }


def clear_discovery_cache() -> None:
    global _cached_discovery
    with _discovery_lock:
        _cached_discovery = None


def resolve_discovery(
    config: SunWinConfig,
    *,
    http_request_fn: Callable[..., Dict[str, Any]] = http_request,
    get_json_fn: Optional[Callable[..., Any]] = None,
    force_refresh: bool = False,
) -> Dict[str, Any]:
    global _cached_discovery

    eff_api_url, eff_ws_url = normalize_proxy_endpoints(
        proxy_url=config.proxy_url,
        api_url=config.api_url,
        ws_url=config.mini_ws_json_url,
    )

    if get_json_fn is not None:
        getter = get_json_fn
    else:
        def getter(u: str) -> Any:
            return fetch_json(
                u,
                timeout_ms=config.http_timeout_ms,
                verify_ssl=config.verify_ssl,
                http_request_fn=http_request_fn,
            )

    platform_id = int(config.platform_id)
    if config.hsk:
        return {
            "hsk": config.hsk,
            "platformId": platform_id,
            "apiUrl": eff_api_url,
            "miniWsJsonUrl": eff_ws_url,
            "miniWsBinaryUrl": config.mini_ws_binary_url or DEFAULT_MINI_WS_BIN,
        }

    current_ms = now_ms()
    with _discovery_lock:
        if (
            not force_refresh
            and not config.hw
            and _cached_discovery is not None
            and _cached_discovery.get("platformId") == platform_id
            and current_ms < int(_cached_discovery.get("expiresAt", 0))
        ):
            cached = dict(_cached_discovery)
            cached["apiUrl"] = eff_api_url
            cached["miniWsJsonUrl"] = eff_ws_url
            cached["miniWsBinaryUrl"] = config.mini_ws_binary_url or cached["miniWsBinaryUrl"]
            return cached

    bootstrap: Optional[Dict[str, str]] = None
    if config.hw:
        hsk = decode_hw(config.hw)
    else:
        fetched = fetch_hw_from_bundle(
            timeout_ms=config.http_timeout_ms,
            verify_ssl=config.verify_ssl,
            get_json=getter,
        )
        hsk = decode_hw(fetched["hw"])
        bootstrap = fetched["bootstrap"]

    endpoints = {
        "apiUrl": eff_api_url,
        "miniWsJsonUrl": eff_ws_url,
        "miniWsBinaryUrl": config.mini_ws_binary_url or DEFAULT_MINI_WS_BIN,
    }

    need_ws_url = not (config.mini_ws_binary_url if config.binary else eff_ws_url)
    need_acs = (not eff_api_url) or need_ws_url

    if not config.skip_acs and need_acs:
        try:
            acs = fetch_acs_endpoints(
                timeout_ms=config.http_timeout_ms,
                verify_ssl=config.verify_ssl,
                platform_id=platform_id,
                host_domain=(bootstrap or {}).get("host_domain", DEFAULT_HOST_DOMAIN),
                app_name=(bootstrap or {}).get("app_name", DEFAULT_APP_NAME),
                get_json=getter,
            )
            endpoints = {
                "apiUrl": eff_api_url or acs["apiUrl"],
                "miniWsJsonUrl": eff_ws_url or acs["miniWsJsonUrl"],
                "miniWsBinaryUrl": config.mini_ws_binary_url or acs["miniWsBinaryUrl"],
            }
        except Exception:
            pass

    discovery = {
        "hsk": hsk,
        "platformId": platform_id,
        **endpoints,
        "expiresAt": now_ms() + DISCOVERY_CACHE_TTL_MS,
    }
    if not config.hw and not config.skip_discovery_cache:
        with _discovery_lock:
            _cached_discovery = dict(discovery)
    return discovery


def perform_http_login(
    config: SunWinConfig,
    *,
    http_request_fn: Callable[..., Dict[str, Any]] = http_request,
    get_json_fn: Optional[Callable[..., Any]] = None,
    attempt: int = 0,
) -> Dict[str, Any]:
    ok, err_msg = validate_credentials(config.username, config.password)
    if not ok:
        raise SunWinAuthError(err_msg)

    force_refresh = attempt > 0
    disc = resolve_discovery(
        config,
        http_request_fn=http_request_fn,
        get_json_fn=get_json_fn,
        force_refresh=force_refresh,
    )

    platform_id = int(config.platform_id)
    device_id = str(config.device_id or "")
    brand = str(config.brand or "sun.win")
    timestamp = str(now_ms())
    norm_user = normalize_username(config.username)

    login_hash = compute_login_hash(
        username=norm_user,
        password=config.password,
        platform_id=platform_id,
        device_id=device_id,
        timestamp=timestamp,
        hsk=disc["hsk"],
        is_browser=True,
    )

    payload = build_login_payload(
        username=norm_user,
        password=config.password,
        platform_id=platform_id,
        device_id=device_id,
        brand=brand,
        timestamp=timestamp,
        hash_val=login_hash,
        is_browser=True,
    )

    login_headers: Dict[str, str] = {
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.5",
        "Content-Type": "application/json; charset=UTF-8",
        "Origin": DEFAULT_ORIGIN,
        "Referer": DEFAULT_REFERER,
        "User-Agent": DEFAULT_USER_AGENT,
    }
    if config.proxy_key:
        login_headers["x-proxy-key"] = str(config.proxy_key)

    res = http_request_fn(
        disc["apiUrl"],
        method="POST",
        headers=login_headers,
        body=json.dumps(payload, separators=(",", ":")),
        timeout_ms=config.http_timeout_ms,
        verify_ssl=config.verify_ssl,
    )

    result = interpret_login_response(int(res.get("status_code", 0)), str(res.get("body", "")), res.get("headers"))
    if not result.get("ok"):
        if result.get("appStatus") == 402 and attempt == 0 and not config.hsk and not config.hw:
            clear_discovery_cache()
            return perform_http_login(
                config,
                http_request_fn=http_request_fn,
                get_json_fn=get_json_fn,
                attempt=1,
            )

        app_status = result.get("appStatus")
        http_status = result.get("httpStatus")
        label = f"status={app_status}" if app_status is not None else f"HTTP {http_status}"
        raise SunWinAuthError(
            f"Đăng nhập Sunwin thất bại ({label}): {result.get('message', '')}",
            http_status=http_status,
            app_status=app_status,
            otp_required=bool(result.get("otpRequired")),
        )

    result["apiUrl"] = disc["apiUrl"]
    result["miniWsJsonUrl"] = disc["miniWsJsonUrl"]
    result["miniWsBinaryUrl"] = disc["miniWsBinaryUrl"]
    return result


# ===================== HISTORY STORE =====================

class HistoryStore:
    def __init__(
        self,
        *,
        history_file: Optional[str] = None,
        max_history: int = 100,
        author_id: str = DEFAULT_ENTRY_AUTHOR_ID,
    ) -> None:
        self.history_file = history_file
        self.max_history = max(1, int(max_history))
        self.author_id = author_id
        self._lock = threading.RLock()
        self._history: List[Dict[str, Any]] = []
        self._latest: Dict[str, Any] = self.make_empty_latest()
        self.load_from_disk()

    def make_empty_latest(self) -> Dict[str, Any]:
        return {
            "ket_qua": "Chưa có",
            "phien": 0,
            "thoi_gian": "",
            "tong": 0,
            "xuc_xac_1": 0,
            "xuc_xac_2": 0,
            "xuc_xac_3": 0,
            "id": self.author_id,
        }

    def load_from_disk(self) -> int:
        if not self.history_file or not os.path.exists(self.history_file):
            return 0
        try:
            with open(self.history_file, "r", encoding="utf-8") as fh:
                parsed = json.load(fh)
            if isinstance(parsed, list):
                with self._lock:
                    self._history = [item for item in parsed if isinstance(item, dict)][: self.max_history]
                    if self._history:
                        self._latest = dict(self._history[0])
                    return len(self._history)
        except Exception:
            pass
        return 0

    def save_to_disk(self) -> None:
        if not self.history_file:
            return
        with self._lock:
            snapshot = list(self._history[: self.max_history])
        try:
            parent = os.path.dirname(os.path.abspath(self.history_file))
            if parent:
                os.makedirs(parent, exist_ok=True)
            tmp_path = f"{self.history_file}.tmp"
            with open(tmp_path, "w", encoding="utf-8") as fh:
                json.dump(snapshot, fh, ensure_ascii=False, indent=2)
            os.replace(tmp_path, self.history_file)
        except Exception:
            pass

    def process_result(
        self,
        phien: Any,
        d1: Any,
        d2: Any,
        d3: Any,
        *,
        custom_tong: Optional[int] = None,
        custom_kq: Optional[str] = None,
        thoi_gian: Optional[str] = None,
        force: bool = False,
        defer_persist: bool = False,
    ) -> Optional[Dict[str, Any]]:
        if phien is None or phien == "":
            return None
        n1 = to_finite_dice(d1)
        n2 = to_finite_dice(d2)
        n3 = to_finite_dice(d3)
        if n1 is None or n2 is None or n3 is None:
            return None

        phien_str = str(phien)
        with self._lock:
            if not force and str(self._latest.get("phien", "")) == phien_str:
                return None

            tong = int(custom_tong) if (custom_tong is not None and int(custom_tong) > 0) else (n1 + n2 + n3)
            ket_qua = custom_kq or get_tai_xiu(n1, n2, n3)
            entry = {
                "phien": phien_str,
                "thoi_gian": thoi_gian or iso_now_utc(),
                "tong": tong,
                "xuc_xac_1": n1,
                "xuc_xac_2": n2,
                "xuc_xac_3": n3,
                "ket_qua": ket_qua,
                "id": self.author_id,
            }

            self._history = [h for h in self._history if str(h.get("phien", "")) != phien_str]
            self._history.insert(0, entry)
            if len(self._history) > self.max_history:
                del self._history[self.max_history :]
            self._latest = dict(entry)

        if not defer_persist:
            self.save_to_disk()
        return entry

    def ingest_snapshot_newest_first(self, items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        if not items:
            return []

        added: List[Dict[str, Any]] = []
        with self._lock:
            current_latest = str(self._latest.get("phien", "") or "")
            has_existing = current_latest != "" and current_latest != "0"
            current_num = int(current_latest) if re.fullmatch(r"\d{1,15}", current_latest) else None

            seen = set()
            pending: List[Dict[str, Any]] = []

            for item in items:
                if not isinstance(item, dict):
                    continue
                raw_phien = item.get("phien")
                if raw_phien is None or raw_phien == "":
                    continue
                phien_str = str(raw_phien)
                if has_existing:
                    if phien_str == current_latest:
                        break
                    if current_num is not None and re.fullmatch(r"\d{1,15}", phien_str):
                        if int(phien_str) <= current_num:
                            break
                if phien_str in seen:
                    continue

                n1 = to_finite_dice(item.get("d1"))
                n2 = to_finite_dice(item.get("d2"))
                n3 = to_finite_dice(item.get("d3"))
                if n1 is None or n2 is None or n3 is None:
                    continue

                seen.add(phien_str)
                pending.append(
                    {
                        "phien": phien_str,
                        "d1": n1,
                        "d2": n2,
                        "d3": n3,
                        "tong": item.get("tong"),
                        "ket_qua": item.get("ket_qua"),
                        "thoi_gian": item.get("thoi_gian"),
                    }
                )

            if not pending:
                return []

            for entry in reversed(pending):
                created = self.process_result(
                    entry["phien"],
                    entry["d1"],
                    entry["d2"],
                    entry["d3"],
                    custom_tong=entry.get("tong"),
                    custom_kq=entry.get("ket_qua"),
                    thoi_gian=entry.get("thoi_gian"),
                    defer_persist=True,
                )
                if created is not None:
                    added.append(created)

        if added:
            self.save_to_disk()
        return added

    def get_latest(self) -> Dict[str, Any]:
        with self._lock:
            return dict(self._latest)

    def get_history(self, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        with self._lock:
            if limit is not None and limit > 0:
                return [dict(x) for x in self._history[:limit]]
            return [dict(x) for x in self._history]

    def get_stats(self, cau_len: int = 20) -> Dict[str, Any]:
        with self._lock:
            total = len(self._history)
            tai = sum(1 for item in self._history if item.get("ket_qua") == "Tài")
            xiu = total - tai
            recent = self._history[: max(1, cau_len)]
            cau_str = "".join("T" if item.get("ket_qua") == "Tài" else "X" for item in reversed(recent))
        return {
            "game": "SunWin_TX",
            "total": total,
            "tai": tai,
            "xiu": xiu,
            "taiRatio": round((tai / total) * 100.0, 2) if total else 0.0,
            "xiuRatio": round((xiu / total) * 100.0, 2) if total else 0.0,
            "cau_gan_nhat": cau_str,
        }

    def clear(self) -> None:
        with self._lock:
            self._history = []
            self._latest = self.make_empty_latest()
        self.save_to_disk()


# ===================== SUNWIN CLIENT =====================

def _extract_telemetry(msg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    if not isinstance(msg, dict):
        return None
    def _num(*keys: str) -> int:
        for k in keys:
            v = msg.get(k)
            if v is not None:
                try:
                    return int(float(v))
                except (TypeError, ValueError):
                    pass
        return 0

    bet_tai = _num("bT", "tB", "betTai", "tai")
    bet_xiu = _num("bX", "tS", "betXiu", "xiu")
    users_tai = _num("uT", "tUB", "usersTai")
    users_xiu = _num("uX", "tUS", "usersXiu")
    md5 = msg.get("md5") if isinstance(msg.get("md5"), str) and msg.get("md5") else None
    if bet_tai > 0 or bet_xiu > 0 or users_tai > 0 or users_xiu > 0 or md5:
        return {
            "betTai": bet_tai,
            "betXiu": bet_xiu,
            "usersTai": users_tai,
            "usersXiu": users_xiu,
            "md5": md5,
        }
    return None


class SunWinClient:
    def __init__(
        self,
        config: Optional[SunWinConfig] = None,
        *,
        http_request_fn: Callable[..., Dict[str, Any]] = http_request,
        login_fn: Optional[Callable[..., Dict[str, Any]]] = None,
        logger: Optional[Callable[[str], None]] = None,
        on_result: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_history: Optional[Callable[[List[Dict[str, Any]]], None]] = None,
        on_telemetry: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_login: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_error: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.config = config or SunWinConfig()
        self.config.api_url, self.config.mini_ws_json_url = normalize_proxy_endpoints(
            proxy_url=self.config.proxy_url,
            api_url=self.config.api_url,
            ws_url=self.config.mini_ws_json_url,
        )
        self._http_request = http_request_fn
        self._login_fn = login_fn
        self._log = logger if logger is not None else print
        self.on_result = on_result
        self.on_history = on_history
        self.on_telemetry = on_telemetry
        self.on_login = on_login
        self.on_error = on_error

        self.store = HistoryStore(
            history_file=self.config.history_file if self.config.persist_history else None,
            max_history=self.config.max_history,
            author_id=self.config.author_id,
        )

        self._state_lock = threading.RLock()
        self._login_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._wake_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

        self._ws: Optional[NativeWebSocket] = None
        self._session: Optional[Dict[str, Any]] = None
        self._auth_rejected = False
        self._had_successful_session = False
        self._login_failures = 0
        self._consecutive_pre_login_closes = 0
        self._last_login_success_at = 0
        self._next_login_allowed_at = 0
        self._reconnect_attempts = 0
        self._proactive_refresh_at = 0

        self._logged_in = False
        self._opened = False
        self._active_sid: Optional[str] = None
        self._telemetry: Optional[Dict[str, Any]] = None
        self._ping_id = 1
        self._last_ping_sent_at = 0
        self._last_pong_at = 0
        self._waiting_pong = False
        self._started_at = now_ms()

        self.metrics: Dict[str, Any] = {
            "status": "cached" if self.store.get_history() else "idle",
            "lastUpdateAt": self.store.get_latest().get("thoi_gian") or None,
            "lastRttMs": None,
            "errorCount": 0,
            "lastError": None,
            "reconnects": 0,
            "relogins": 0,
        }

    def _refresh_margin_ms(self) -> int:
        return max(1000, int(self.config.proactive_refresh_margin_ms))

    def _schedule_proactive_refresh(self, sess: Optional[Dict[str, Any]]) -> None:
        if not sess:
            self._proactive_refresh_at = 0
            return
        exp = sess.get("expireInMs")
        if isinstance(exp, (int, float)) and exp > 0:
            trigger_at = int(exp) - self._refresh_margin_ms()
            self._proactive_refresh_at = max(now_ms() + 500, trigger_at)
        else:
            self._proactive_refresh_at = 0

    def is_session_near_expiry(self, sess: Optional[Dict[str, Any]]) -> bool:
        if not sess or not sess.get("wsToken"):
            return True
        exp = sess.get("expireInMs")
        return isinstance(exp, (int, float)) and exp > 0 and now_ms() >= int(exp) - self._refresh_margin_ms()

    def _session_file_path(self) -> Optional[str]:
        if not self.config.persist_session:
            return None
        return self.config.session_file

    def load_persisted_session(self) -> Optional[Dict[str, Any]]:
        path = self._session_file_path()
        if not path or not os.path.exists(path):
            return None
        try:
            with open(path, "r", encoding="utf-8") as fh:
                saved = json.load(fh)
            norm_user = normalize_username(self.config.username)
            sess = saved.get("session") if isinstance(saved, dict) else None
            if (
                not isinstance(saved, dict)
                or saved.get("username") != norm_user
                or saved.get("apiUrl") != str(self.config.api_url or "")
                or saved.get("miniWsJsonUrl") != str(self.config.mini_ws_json_url or "")
                or not isinstance(sess, dict)
                or not sess.get("wsToken")
                or not isinstance(sess.get("expireInMs"), (int, float))
                or self.is_session_near_expiry(sess)
            ):
                return None
            return sess
        except Exception:
            return None

    def save_persisted_session(self, sess: Dict[str, Any]) -> None:
        path = self._session_file_path()
        if not path or not sess or not sess.get("wsToken"):
            return
        try:
            parent = os.path.dirname(os.path.abspath(path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            tmp_path = f"{path}.tmp"
            payload = {
                "username": normalize_username(self.config.username),
                "apiUrl": str(self.config.api_url or ""),
                "miniWsJsonUrl": str(self.config.mini_ws_json_url or ""),
                "savedAt": now_ms(),
                "session": sess,
            }
            with open(tmp_path, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False)
            os.replace(tmp_path, path)
        except Exception:
            pass

    def clear_persisted_session(self) -> None:
        path = self._session_file_path()
        if not path:
            return
        try:
            if os.path.exists(path):
                os.unlink(path)
        except OSError:
            pass

    def invalidate_session(self) -> None:
        with self._state_lock:
            self._auth_rejected = True
            self._session = None
            self._proactive_refresh_at = 0
        self.clear_persisted_session()

    def ensure_session(self, force_fresh: bool = False) -> Dict[str, Any]:
        with self._state_lock:
            if (
                not force_fresh
                and self._session is not None
                and not self._auth_rejected
                and not self.is_session_near_expiry(self._session)
            ):
                return dict(self._session)

            if not force_fresh and self._session is None and not self._auth_rejected:
                restored = self.load_persisted_session()
                if restored is not None:
                    self._session = restored
                    self._had_successful_session = True
                    self._schedule_proactive_refresh(restored)
                    self._log(
                        f"[SunWin] Dùng lại phiên đăng nhập đã lưu "
                        f"(hết hạn: {format_epoch_ms(restored.get('expireInMs'))}) -> không cần gọi lại /id."
                    )
                    return dict(restored)

        with self._login_lock:
            with self._state_lock:
                if (
                    not force_fresh
                    and self._session is not None
                    and not self._auth_rejected
                    and not self.is_session_near_expiry(self._session)
                ):
                    return dict(self._session)

                current_ms = now_ms()
                if not force_fresh and current_ms < self._next_login_allowed_at:
                    wait_ms = self._next_login_allowed_at - current_ms
                    raise SunWinAuthError(
                        f"Đang trong thời gian chờ chống chặn /id (còn {(wait_ms + 999) // 1000}s).",
                        cooldown_ms=wait_ms,
                        is_cooldown=True,
                    )

                if (
                    not force_fresh
                    and self._last_login_success_at > 0
                    and self.config.min_relogin_interval_ms > 0
                    and (current_ms - self._last_login_success_at) < self.config.min_relogin_interval_ms
                ):
                    wait_ms = self.config.min_relogin_interval_ms - (current_ms - self._last_login_success_at)
                    self._next_login_allowed_at = current_ms + wait_ms
                    raise SunWinAuthError(
                        f"Vừa đăng nhập /id cách đây chưa lâu -> chờ {(wait_ms + 999) // 1000}s trước khi login lại.",
                        cooldown_ms=wait_ms,
                        is_cooldown=True,
                    )

                is_relogin = self._had_successful_session and (self._auth_rejected or self._session is not None)
                if is_relogin:
                    self.metrics["relogins"] += 1
                    self._log("[SunWin] Token hết hạn/bị từ chối -> đang tự đăng nhập lại...")
                elif self._login_failures > 0:
                    self._log(f"[SunWin] Đang thử đăng nhập /id lại (lần {self._login_failures + 1})...")
                else:
                    self._log(f"[SunWin] Đang đăng nhập thẳng qua proxy ({self.config.api_url})...")

            try:
                if self._login_fn is not None:
                    session = self._login_fn(self.config)
                else:
                    session = perform_http_login(self.config, http_request_fn=self._http_request)
            except SunWinAuthError as exc:
                with self._state_lock:
                    self._login_failures += 1
                    is_waf = exc.http_status in (403, 429)
                    base = self.config.waf_cooldown_base_ms if is_waf else self.config.login_backoff_base_ms
                    cooldown = min(
                        int(base * (2 ** (self._login_failures - 1))),
                        self.config.login_backoff_max_ms,
                    )
                    self._next_login_allowed_at = now_ms() + cooldown
                    exc.cooldown_ms = cooldown
                raise
            except Exception as exc:
                with self._state_lock:
                    self._login_failures += 1
                    cooldown = min(
                        int(self.config.login_backoff_base_ms * (2 ** (self._login_failures - 1))),
                        self.config.login_backoff_max_ms,
                    )
                    self._next_login_allowed_at = now_ms() + cooldown
                raise SunWinAuthError(str(exc), cooldown_ms=cooldown) from exc

            with self._state_lock:
                self._session = session
                self._auth_rejected = False
                self._had_successful_session = True
                self._login_failures = 0
                self._consecutive_pre_login_closes = 0
                self._last_login_success_at = now_ms()
                self._next_login_allowed_at = 0
                self._schedule_proactive_refresh(session)

            self.save_persisted_session(session)
            uname = session.get("username") or normalize_username(self.config.username)
            disp = f" ({session['displayName']})" if session.get("displayName") else ""
            cid = f" | CustomerID: {session['customerId']}" if session.get("customerId") is not None else ""
            exp = f" | Hết hạn: {format_epoch_ms(session.get('expireInMs'))}" if session.get("expireInMs") else ""
            self._log(f"[SunWin] Đăng nhập thành công: {uname}{disp}{cid}{exp}")
            if self.on_login:
                try:
                    self.on_login(dict(session))
                except Exception:
                    pass
            return dict(session)

    def login(self, force: bool = False) -> Dict[str, Any]:
        if force:
            self.invalidate_session()
        return self.ensure_session(force_fresh=force)

    def _encode_packet(self, packet: Any) -> Union[str, bytes]:
        if self.config.binary:
            return encode_msgpack(packet)
        return json.dumps(packet, separators=(",", ":"), ensure_ascii=False)

    def _decode_packet(self, raw_data: bytes, is_binary: bool) -> Any:
        if self.config.binary or is_binary or (len(raw_data) > 0 and raw_data[0] not in (0x5B, 0x7B)):
            if len(raw_data) > 0 and raw_data[0] in (0x5B, 0x7B):
                return json.loads(raw_data.decode("utf-8"))
            return decode_msgpack(raw_data)
        return json.loads(raw_data.decode("utf-8"))

    def _handle_htr_list(self, htr: List[Any]) -> List[Dict[str, Any]]:
        if not isinstance(htr, list) or not htr:
            return []
        valid: List[Dict[str, Any]] = []
        for idx, item in enumerate(htr):
            if not isinstance(item, dict) or item.get("sid") is None:
                continue
            d1 = to_finite_dice(item.get("d1"))
            d2 = to_finite_dice(item.get("d2"))
            d3 = to_finite_dice(item.get("d3"))
            if d1 is not None and d2 is not None and d3 is not None:
                valid.append({"phien": item["sid"], "d1": d1, "d2": d2, "d3": d3, "order": idx})

        if not valid:
            return []

        def _sort_key(rec: Dict[str, Any]) -> Tuple[int, float, int]:
            try:
                return (1, float(rec["phien"]), rec["order"])
            except (TypeError, ValueError):
                return (0, 0.0, rec["order"])

        valid.sort(key=_sort_key, reverse=True)
        imported = self.store.ingest_snapshot_newest_first(valid)
        if imported:
            self.metrics["status"] = "live"
            self.metrics["lastUpdateAt"] = self.store.get_latest().get("thoi_gian")
            self._log(f"[SunWin] Đã đồng bộ {len(imported)} phiên lịch sử từ cmd 1005 (htr).")
            latest = self.store.get_latest()
            self._log(
                f"[SunWin] Phiên mới nhất #{latest['phien']}: "
                f"{latest['ket_qua']} ({latest['xuc_xac_1']}-{latest['xuc_xac_2']}-{latest['xuc_xac_3']}) = {latest['tong']}"
            )
            if self.on_history:
                try:
                    self.on_history(self.store.get_history())
                except Exception:
                    pass
        return imported

    def _record_result(self, phien: Any, d1: Any, d2: Any, d3: Any) -> Optional[Dict[str, Any]]:
        entry = self.store.process_result(phien, d1, d2, d3)
        if entry is not None:
            self.metrics["status"] = "live"
            self.metrics["lastUpdateAt"] = entry["thoi_gian"]
            self._log(
                f"[SunWin] Phiên {entry['phien']}: {entry['ket_qua']} "
                f"({entry['xuc_xac_1']}-{entry['xuc_xac_2']}-{entry['xuc_xac_3']}) = {entry['tong']}"
            )
            if self.on_result:
                try:
                    self.on_result(dict(entry))
                except Exception:
                    pass
        return entry

    def _handle_extension_response(
        self,
        msg: Any,
        ws: NativeWebSocket,
        *,
        snapshot_event: Optional[threading.Event] = None,
    ) -> None:
        if not isinstance(msg, dict):
            return
        cmd = msg.get("cmd")
        tel = _extract_telemetry(msg)
        if tel:
            with self._state_lock:
                self._telemetry = tel
            if self.on_telemetry:
                try:
                    self.on_telemetry(dict(tel))
                except Exception:
                    pass

        if cmd == TAIXIU_CMD_SUBSCRIBE_INFO:
            if msg.get("sid") is not None:
                with self._state_lock:
                    self._active_sid = str(msg["sid"])
            if isinstance(msg.get("htr"), list):
                self._handle_htr_list(msg["htr"])
            if (
                msg.get("gS") == 3
                and msg.get("sid") is not None
                and msg.get("d1") is not None
                and msg.get("d2") is not None
                and msg.get("d3") is not None
            ):
                self._record_result(msg["sid"], msg["d1"], msg["d2"], msg["d3"])
            if snapshot_event is not None:
                snapshot_event.set()
            return

        if cmd == TAIXIU_CMD_START_GAME:
            if msg.get("sid") is not None:
                with self._state_lock:
                    self._active_sid = str(msg["sid"])
            return

        if cmd == TAIXIU_CMD_SHOW_RESULT:
            sid = str(msg["sid"]) if msg.get("sid") is not None else self._active_sid
            if sid and msg.get("d1") is not None and msg.get("d2") is not None and msg.get("d3") is not None:
                self._record_result(sid, msg["d1"], msg["d2"], msg["d3"])
            return

        if cmd == TAIXIU_CMD_SESSION_ANALYTIC:
            if (
                msg.get("ended")
                and msg.get("sid") is not None
                and msg.get("d1") is not None
                and msg.get("d2") is not None
                and msg.get("d3") is not None
            ):
                self._record_result(msg["sid"], msg["d1"], msg["d2"], msg["d3"])
            return

        if cmd == GLOBAL_CMD_ERROR_MESSAGE and msg.get("mgs"):
            notice = str(msg["mgs"])
            self._log(f"[SunWin] Server notice: {notice}")
            if AUTH_NOTICE_RE.search(notice):
                self.invalidate_session()
                ws.request_close(1000, "auth notice")
            return

        if cmd == 1956 and isinstance(msg.get("resultRaw"), str):
            digits = re.sub(r"\D", "", msg["resultRaw"])
            if len(digits) >= 3 and msg.get("sessionId"):
                self._record_result(msg["sessionId"], int(digits[0]), int(digits[1]), int(digits[2]))

    def _handle_ws_packet(
        self,
        packet: Any,
        ws: NativeWebSocket,
        *,
        snapshot_event: Optional[threading.Event] = None,
    ) -> Optional[str]:
        if not isinstance(packet, list) or not packet:
            return None
        msg_type = packet[0]

        if msg_type == MSG_RES_LOGIN:
            if len(packet) > 1 and packet[1]:
                with self._state_lock:
                    self._logged_in = True
                    self._reconnect_attempts = 0
                    self._consecutive_pre_login_closes = 0
                    self._login_failures = 0
                    self._ping_id = 1
                    self._last_pong_at = now_ms()
                    self._last_ping_sent_at = now_ms()
                    self._waiting_pong = False
                self.metrics["lastError"] = None
                if self.metrics["status"] != "live":
                    self.metrics["status"] = "connected"
                self._log("[SunWin] MiniGame login OK -> gửi cmd 1005 (taixiuPlugin) lấy lịch sử phiên...")
                ws.send_now(
                    self._encode_packet(
                        [MSG_REQ_ZONE_PLUGIN, "MiniGame", "taixiuPlugin", {"cmd": TAIXIU_CMD_SUBSCRIBE_INFO}]
                    )
                )
                return None

            with self._state_lock:
                self._logged_in = False
            self.invalidate_session()
            self.metrics["status"] = "reauth"
            self._log("[SunWin] MiniGame LogIn_Response = false (token hết hạn) -> sẽ đăng nhập lại.")
            ws.request_close(1000, "reauth")
            return "auth_rejected"

        if msg_type == MSG_RES_PING:
            with self._state_lock:
                self._last_pong_at = now_ms()
                self._waiting_pong = False
                if len(packet) > 1 and isinstance(packet[1], int) and not isinstance(packet[1], bool):
                    self._ping_id = packet[1]
            return None

        if msg_type == MSG_RES_EXTENSION and len(packet) > 1:
            self._handle_extension_response(packet[1], ws, snapshot_event=snapshot_event)
        return None

    def _build_ws_target(self, session: Dict[str, Any]) -> Tuple[str, Dict[str, str]]:
        if self.config.ws_url_override:
            base_ws = self.config.ws_url_override
        elif self.config.binary:
            base_ws = session.get("miniWsBinaryUrl") or DEFAULT_MINI_WS_BIN
        else:
            base_ws = session.get("miniWsJsonUrl") or self.config.mini_ws_json_url or DEFAULT_PROXY_WS_JSON

        sep = "&" if "?" in base_ws else "?"
        full_url = f"{base_ws}{sep}token={urllib.parse.quote(str(session['wsToken']), safe='')}"
        headers = {
            "User-Agent": DEFAULT_USER_AGENT,
            "Origin": DEFAULT_ORIGIN,
        }
        if self.config.proxy_key:
            headers["x-proxy-key"] = str(self.config.proxy_key)
        return full_url, headers

    def fetch_history_once(
        self,
        *,
        timeout_s: float = 15.0,
        limit: Optional[int] = None,
        force_login: bool = False,
    ) -> Dict[str, Any]:
        if force_login:
            self.invalidate_session()

        max_attempts = 2
        last_error: Optional[Exception] = None

        for attempt in range(max_attempts):
            session = self.ensure_session(force_fresh=(attempt > 0))
            full_url, headers = self._build_ws_target(session)
            ws = NativeWebSocket(
                full_url,
                headers=headers,
                handshake_timeout_s=min(timeout_s, self.config.handshake_timeout_ms / 1000.0),
                verify_ssl=self.config.verify_ssl,
            )
            snapshot_event = threading.Event()
            try:
                rtt = ws.connect()
                self.metrics["lastRttMs"] = rtt
                self._log(
                    f"[SunWin] WS connected ({'MessagePack' if self.config.binary else 'JSON'}, {rtt}ms)"
                )
                ws.send_now(
                    self._encode_packet(
                        [
                            MSG_REQ_LOGIN,
                            "MiniGame",
                            "",
                            "",
                            {
                                "info": session.get("loginInfoStr") or "",
                                "signature": session.get("signature") or "",
                            },
                        ]
                    )
                )

                deadline = time.monotonic() + timeout_s
                auth_rejected = False
                while time.monotonic() < deadline and not snapshot_event.is_set():
                    remaining = max(0.01, min(0.1, deadline - time.monotonic()))
                    msgs = ws.poll_messages(wait_s=remaining)
                    for raw_data, is_bin in msgs:
                        packet = self._decode_packet(raw_data, is_bin)
                        outcome = self._handle_ws_packet(packet, ws, snapshot_event=snapshot_event)
                        if outcome == "auth_rejected":
                            auth_rejected = True
                            break
                    if auth_rejected:
                        break

                if auth_rejected:
                    last_error = SunWinAuthError("MiniGame từ chối token ([1, false])")
                    if attempt == 0:
                        continue
                    raise last_error

                if not snapshot_event.is_set():
                    raise TimeoutError(f"Quá thời gian chờ lịch sử phiên cmd 1005 ({timeout_s:.1f}s)")

                history = self.store.get_history(limit=limit)
                return {
                    "ok": True,
                    "username": session.get("username") or normalize_username(self.config.username),
                    "displayName": session.get("displayName") or "",
                    "customerId": session.get("customerId"),
                    "expireInMs": session.get("expireInMs"),
                    "expireAt": format_epoch_ms(session.get("expireInMs")),
                    "activeSid": self._active_sid,
                    "telemetry": self._telemetry,
                    "latest": self.store.get_latest(),
                    "stats": self.store.get_stats(),
                    "total": len(history),
                    "history": history,
                }
            except WebSocketHandshakeError as exc:
                last_error = exc
                if exc.status_code == 401 and attempt == 0:
                    self._log("[SunWin] WS handshake HTTP 401 -> tự đăng nhập lại lấy token mới...")
                    self.invalidate_session()
                    continue
                raise
            finally:
                ws.force_close()

        raise last_error or SunWinError("Không lấy được lịch sử SunWin")

    def _compute_reconnect_delay_s(self) -> float:
        exp_ms = min(
            int(self.config.reconnect_base_ms * (2 ** self._reconnect_attempts)),
            self.config.reconnect_max_ms,
        )
        self._reconnect_attempts += 1
        delay_ms = exp_ms
        current_ms = now_ms()
        if (
            self._auth_rejected
            and self._login_failures == 0
            and self._session is None
            and current_ms >= self._next_login_allowed_at
        ):
            delay_ms = min(exp_ms, 250)
        if self._session is None:
            cooldown_wait = max(0, self._next_login_allowed_at - current_ms)
            if cooldown_wait > delay_ms:
                delay_ms = cooldown_wait
        return max(0.05, delay_ms / 1000.0)

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            self._wake_event.clear()
            with self._state_lock:
                self._logged_in = False
                self._opened = False
            self.metrics["status"] = "connecting"

            try:
                session = self.ensure_session(force_fresh=False)
            except SunWinAuthError as exc:
                self.metrics["errorCount"] += 1
                self.metrics["lastError"] = str(exc)
                self.metrics["status"] = "degraded"
                if exc.is_cooldown:
                    self._log(f"[SunWin] {exc}")
                else:
                    extra = (
                        f" -> tạm chờ {round(exc.cooldown_ms / 1000.0)}s trước lần login /id tiếp theo."
                        if exc.cooldown_ms
                        else ""
                    )
                    self._log(f"[SunWin] Auth error: {exc}{extra}")
                if self.on_error:
                    try:
                        self.on_error(str(exc))
                    except Exception:
                        pass
                if exc.otp_required:
                    self._log("[SunWin] Tài khoản yêu cầu OTP (status=110) -> dừng tự động login.")
                    break
                self.metrics["reconnects"] += 1
                self._sleep_interruptible(self._compute_reconnect_delay_s())
                continue
            except Exception as exc:
                self.metrics["errorCount"] += 1
                self.metrics["lastError"] = str(exc)
                self.metrics["status"] = "degraded"
                self._log(f"[SunWin] Auth error: {exc}")
                self.metrics["reconnects"] += 1
                self._sleep_interruptible(self._compute_reconnect_delay_s())
                continue

            if self._stop_event.is_set():
                break

            full_url, headers = self._build_ws_target(session)
            ws = NativeWebSocket(
                full_url,
                headers=headers,
                handshake_timeout_s=self.config.handshake_timeout_ms / 1000.0,
                verify_ssl=self.config.verify_ssl,
            )
            with self._state_lock:
                self._ws = ws

            try:
                rtt = ws.connect()
                with self._state_lock:
                    self._opened = True
                self.metrics["lastRttMs"] = rtt
                self._log(
                    f"[SunWin] WS connected ({'MessagePack' if self.config.binary else 'JSON'}, {rtt}ms)"
                )
                ws.send_now(
                    self._encode_packet(
                        [
                            MSG_REQ_LOGIN,
                            "MiniGame",
                            "",
                            "",
                            {
                                "info": session.get("loginInfoStr") or "",
                                "signature": session.get("signature") or "",
                            },
                        ]
                    )
                )

                while not self._stop_event.is_set() and not ws.closed:
                    if (
                        self._logged_in
                        and self._proactive_refresh_at > 0
                        and now_ms() >= self._proactive_refresh_at
                    ):
                        self._log("[SunWin] Token sắp hết hạn (proactive refresh) -> làm mới phiên & kết nối lại...")
                        self.invalidate_session()
                        ws.request_close(1000, "proactive refresh")
                        ws.flush_outbox()
                        break

                    if self._logged_in:
                        cur = now_ms()
                        if cur - self._last_ping_sent_at >= self.config.heartbeat_interval_ms:
                            self._ping_id += 1
                            self._last_ping_sent_at = cur
                            self._waiting_pong = True
                            ws.send_now(self._encode_packet([MSG_REQ_PING, "Simms", self._ping_id, 0]))
                        if self._waiting_pong and (cur - self._last_pong_at) > (
                            self.config.heartbeat_interval_ms + self.config.pong_timeout_ms
                        ):
                            self._log("[SunWin] Ping timeout -> đóng WS để kết nối lại...")
                            ws.force_close()
                            break

                    msgs = ws.poll_messages(wait_s=0.05)
                    for raw_data, is_bin in msgs:
                        try:
                            packet = self._decode_packet(raw_data, is_bin)
                            self._handle_ws_packet(packet, ws)
                        except Exception as parse_err:
                            self._log(f"[SunWin] WS parse warning: {parse_err}")

            except WebSocketHandshakeError as exc:
                self.metrics["errorCount"] += 1
                self.metrics["lastError"] = str(exc)
                self.metrics["status"] = "degraded"
                if exc.status_code == 401:
                    self.invalidate_session()
                    self._log("[SunWin] WS handshake HTTP 401 (token không hợp lệ) -> sẽ tự đăng nhập lại.")
                elif exc.status_code == 403:
                    self._log("[SunWin] WS handshake HTTP 403 -> giữ nguyên token hiện tại, chờ kết nối lại WS...")
                else:
                    self._log(f"[SunWin] WS handshake error: {exc}")
            except ConnectionError as exc:
                if not self._stop_event.is_set():
                    self._log(f"[SunWin] WS closed ({exc}) -> đang kết nối lại...")
            except Exception as exc:
                self.metrics["errorCount"] += 1
                self.metrics["lastError"] = str(exc)
                self.metrics["status"] = "degraded"
                if not self._stop_event.is_set():
                    self._log(f"[SunWin] WS error: {exc}")
            finally:
                ws.force_close()
                with self._state_lock:
                    if self._ws is ws:
                        self._ws = None
                    failed_before_login = self._opened and not self._logged_in
                    self._logged_in = False
                    self._opened = False
                    if failed_before_login:
                        self._consecutive_pre_login_closes += 1
                        if self._consecutive_pre_login_closes >= 3:
                            self.invalidate_session()

            if self._stop_event.is_set():
                break

            self.metrics["reconnects"] += 1
            self._sleep_interruptible(self._compute_reconnect_delay_s())

    def _sleep_interruptible(self, seconds: float) -> None:
        end = time.monotonic() + max(0.0, seconds)
        while not self._stop_event.is_set() and not self._wake_event.is_set():
            rem = end - time.monotonic()
            if rem <= 0:
                break
            self._stop_event.wait(min(0.1, rem))

    def start(self) -> None:
        with self._state_lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._wake_event.clear()
            self._thread = threading.Thread(target=self._run_loop, name="SunWinClient", daemon=True)
            self._thread.start()

    def stop(self, timeout_s: float = 5.0) -> None:
        self._stop_event.set()
        self._wake_event.set()
        with self._state_lock:
            ws = self._ws
            th = self._thread
        if ws is not None:
            ws.request_close(1000, "shutdown")
            ws.force_close()
        if th is not None and th.is_alive():
            th.join(timeout=timeout_s)
        self.store.save_to_disk()

    def trigger_relogin(self, reason: str = "Manual relogin") -> None:
        self._log(f"[SunWin] {reason} -> làm mới phiên đăng nhập & kết nối lại WS...")
        self.invalidate_session()
        with self._state_lock:
            self._next_login_allowed_at = 0
            self._last_login_success_at = 0
            ws = self._ws
        if ws is not None:
            ws.request_close(1000, "relogin")
        self._wake_event.set()

    def request_resubscribe(self) -> bool:
        with self._state_lock:
            ws = self._ws
            logged_in = self._logged_in
        if ws is None or ws.closed or not logged_in:
            return False
        ws.enqueue_send(
            self._encode_packet(
                [MSG_REQ_ZONE_PLUGIN, "MiniGame", "taixiuPlugin", {"cmd": TAIXIU_CMD_SUBSCRIBE_INFO}]
            )
        )
        return True

    def get_latest(self) -> Dict[str, Any]:
        return self.store.get_latest()

    def get_history(self, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        return self.store.get_history(limit=limit)

    def get_stats(self) -> Dict[str, Any]:
        return self.store.get_stats()

    def clear_history(self) -> None:
        self.store.clear()

    def get_status(self) -> Dict[str, Any]:
        with self._state_lock:
            sess = dict(self._session) if self._session else None
            logged_in = self._logged_in
            active_sid = self._active_sid
            telemetry = dict(self._telemetry) if self._telemetry else None
            metrics = dict(self.metrics)
        latest = self.store.get_latest()
        return {
            "status": "ok",
            "game": "SunWin_TX",
            "connectionStatus": metrics["status"],
            "wsLoggedIn": logged_in,
            "protocol": "WS-MessagePack" if self.config.binary else "WS-JSON",
            "uptimeSec": max(0, (now_ms() - self._started_at) // 1000),
            "account": {
                "username": (sess.get("username") if sess else normalize_username(self.config.username)),
                "displayName": sess.get("displayName", "") if sess else "",
                "customerId": sess.get("customerId") if sess else None,
                "expireInMs": sess.get("expireInMs") if sess else None,
                "expireAt": format_epoch_ms(sess.get("expireInMs")) if sess else "",
            },
            "activeSid": active_sid,
            "telemetry": telemetry,
            "latestPhien": latest.get("phien", 0),
            "historyCount": len(self.store.get_history()),
            "metrics": metrics,
        }


# ===================== BUILT-IN HTTP JSON API SERVER =====================

class SunWinHttpServer:
    def __init__(self, client: SunWinClient, host: str = "0.0.0.0", port: int = 3002) -> None:
        self.client = client
        self.host = host
        self.port = port
        self._httpd: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    def _make_handler(self):
        client = self.client

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def _send_json(self, status: int, payload: Any) -> None:
                raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                for k, v in CORS_HEADERS.items():
                    self.send_header(k, v)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(raw)

            def do_OPTIONS(self) -> None:
                self.send_response(204)
                for k, v in CORS_HEADERS.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_GET(self) -> None:
                parsed = urllib.parse.urlsplit(self.path)
                pathname = parsed.path.rstrip("/") or "/"
                qs = urllib.parse.parse_qs(parsed.query)

                limit: Optional[int] = None
                if "limit" in qs and qs["limit"]:
                    try:
                        val = int(qs["limit"][0])
                        if val > 0:
                            limit = val
                    except ValueError:
                        pass

                if pathname == "/":
                    self._send_json(
                        200,
                        {
                            "service": "SunWin Tài Xỉu Standalone API (Login + History)",
                            "endpoints": [
                                "GET /api/health",
                                "GET /api/latest  (alias: /api/sunwin/latest, /api/SunWin_TX/latest)",
                                "GET /api/history?limit=20  (alias: /api/sunwin/history, /api/SunWin_TX/history)",
                                "GET /api/stats  (alias: /api/sunwin/stats, /api/SunWin_TX/stats)",
                                "POST /api/relogin",
                                "POST /api/resubscribe",
                                "DELETE /api/history",
                            ],
                            "status": client.get_status(),
                            "latest": client.get_latest(),
                        },
                    )
                    return

                if pathname in ("/api/health", "/api/status", "/api/sunwin/status", "/api/SunWin_TX/status"):
                    self._send_json(200, client.get_status())
                    return

                if pathname in ("/api/latest", "/api/sunwin/latest", "/api/SunWin_TX/latest", "/api/sunwin_tx/latest"):
                    self._send_json(200, client.get_latest())
                    return

                if pathname in ("/api/history", "/api/sunwin/history", "/api/SunWin_TX/history", "/api/sunwin_tx/history"):
                    history = client.get_history(limit=limit)
                    self._send_json(200, {"total": len(history), "history": history})
                    return

                if pathname in ("/api/stats", "/api/sunwin/stats", "/api/SunWin_TX/stats", "/api/sunwin_tx/stats"):
                    self._send_json(200, client.get_stats())
                    return

                self._send_json(404, {"error": "Not Found", "path": pathname})

            def do_POST(self) -> None:
                parsed = urllib.parse.urlsplit(self.path)
                pathname = parsed.path.rstrip("/") or "/"

                if pathname in ("/api/relogin", "/api/sunwin/relogin", "/api/SunWin_TX/relogin"):
                    client.trigger_relogin("API /api/relogin")
                    self._send_json(200, {"ok": True, "message": "Đang đăng nhập lại và kết nối lại WS SunWin"})
                    return

                if pathname in ("/api/resubscribe", "/api/sunwin/resubscribe", "/api/SunWin_TX/resubscribe"):
                    ok = client.request_resubscribe()
                    if not ok:
                        self._send_json(503, {"ok": False, "error": "WebSocket SunWin chưa kết nối hoặc chưa đăng nhập"})
                        return
                    self._send_json(200, {"ok": True, "message": "Đã gửi lại lệnh cmd 1005 lấy lịch sử phiên"})
                    return

                self._send_json(404, {"error": "Not Found", "path": pathname})

            def do_DELETE(self) -> None:
                parsed = urllib.parse.urlsplit(self.path)
                pathname = parsed.path.rstrip("/") or "/"

                if pathname in ("/api/history", "/api/sunwin/history", "/api/SunWin_TX/history", "/api/sunwin_tx/history"):
                    client.clear_history()
                    self._send_json(200, {"ok": True, "game": "SunWin_TX"})
                    return

                self._send_json(404, {"error": "Not Found", "path": pathname})

        return Handler

    def start(self) -> int:
        if self._httpd is not None:
            return int(self._httpd.server_address[1])
        self._httpd = ThreadingHTTPServer((self.host, self.port), self._make_handler())
        self._httpd.daemon_threads = True
        actual_port = int(self._httpd.server_address[1])
        self._thread = threading.Thread(target=self._httpd.serve_forever, name="SunWinHttpServer", daemon=True)
        self._thread.start()
        return actual_port

    def stop(self) -> None:
        httpd = self._httpd
        self._httpd = None
        if httpd is not None:
            try:
                httpd.shutdown()
                httpd.server_close()
            except Exception:
                pass


# ===================== CLI DISPLAY & ENTRYPOINT =====================

def format_history_table(history: List[Dict[str, Any]], limit: int = 20) -> str:
    rows = history[:limit] if limit > 0 else history
    if not rows:
        return "(Chưa có lịch sử phiên nào)"
    lines = [
        f"{'STT':<4} {'Phiên':<12} {'Xúc Xắc':<11} {'Tổng':<6} {'Kết Quả':<8} {'Thời Gian'}",
        "-" * 68,
    ]
    for idx, item in enumerate(rows, start=1):
        dice = f"{item.get('xuc_xac_1', 0)}-{item.get('xuc_xac_2', 0)}-{item.get('xuc_xac_3', 0)}"
        lines.append(
            f"{idx:<4} {str(item.get('phien', '')):<12} {dice:<11} "
            f"{str(item.get('tong', 0)):<6} {str(item.get('ket_qua', '')):<8} {item.get('thoi_gian', '')}"
        )
    return "\n".join(lines)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sunwin.py",
        description="SunWin Tài Xỉu Standalone - Đăng nhập & Lấy lịch sử phiên (không dự đoán).",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--once",
        action="store_true",
        help="Đăng nhập, lấy lịch sử phiên trước (cmd 1005 htr) một lần rồi thoát.",
    )
    mode.add_argument(
        "--login-only",
        action="store_true",
        help="Chỉ đăng nhập /id, hiển thị thông tin token/session rồi thoát.",
    )
    mode.add_argument(
        "--no-server",
        action="store_true",
        help="Chạy realtime trên terminal (không mở HTTP API server).",
    )

    parser.add_argument("-u", "--username", default=None, help="Tài khoản SunWin (env: SUNWIN_USERNAME)")
    parser.add_argument("-p", "--password", default=None, help="Mật khẩu SunWin (env: SUNWIN_PASSWORD)")
    parser.add_argument("--proxy-url", default=None, help="Link proxy chính (env: SUNWIN_PROXY_URL)")
    parser.add_argument("--api-url", default=None, help="Custom URL /id (env: SUNWIN_API_URL)")
    parser.add_argument("--ws-url", default=None, help="Custom WS JSON URL (env: SUNWIN_WS_URL)")
    parser.add_argument("--ws-bin-url", default=None, help="Custom WS Binary URL (env: SUNWIN_WS_BIN_URL)")
    parser.add_argument(
        "--direct",
        action="store_true",
        help="Bỏ qua proxy mặc định, kết nối trực tiếp SunWin qua ACS discovery.",
    )
    parser.add_argument("--proxy-key", default=None, help="Header x-proxy-key nếu proxy yêu cầu")
    parser.add_argument("--binary", action="store_true", help="Dùng WebSocket MessagePack (/wsbinary)")
    parser.add_argument("--platform-id", type=int, default=None, help="Platform ID (mặc định: 4)")
    parser.add_argument("--device-id", default=None, help="Device ID")
    parser.add_argument("--brand", default=None, help="Brand (mặc định: sun.win)")
    parser.add_argument("--hw", default=None, help="Override Base64 hw (bỏ qua tải Cocos bundle)")
    parser.add_argument("--hsk", default=None, help="Override HSK trực tiếp")
    parser.add_argument("--force-login", action="store_true", help="Bỏ qua session cache, đăng nhập /id mới")
    parser.add_argument("--insecure", action="store_true", help="Bỏ kiểm tra chứng chỉ SSL/TLS")

    parser.add_argument("--data-dir", default=None, help="Thư mục lưu sunwin_session.json & sunwin_history.json")
    parser.add_argument("--session-file", default=None, help="Đường dẫn file lưu phiên đăng nhập")
    parser.add_argument("--history-file", default=None, help="Đường dẫn file lưu lịch sử phiên JSON")
    parser.add_argument("--no-persist", action="store_true", help="Không đọc/ghi file session & history trên đĩa")
    parser.add_argument("--max-history", type=int, default=100, help="Số phiên tối đa lưu trong lịch sử (mặc định: 100)")
    parser.add_argument("--limit", type=int, default=20, help="Số phiên hiển thị ở chế độ --once (mặc định: 20)")
    parser.add_argument("--timeout", type=float, default=15.0, help="Timeout chờ phản hồi (giây, mặc định: 15)")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Xuất kết quả dạng JSON (--once / --login-only)")
    parser.add_argument("-o", "--output", default=None, help="Ghi kết quả JSON ra file (--once / --login-only)")

    parser.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"), help="HTTP server host (mặc định: 0.0.0.0)")
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("PORT", "3002") or "3002"),
        help="HTTP server port (mặc định: 3002)",
    )
    return parser


def build_config_from_args(args: argparse.Namespace) -> SunWinConfig:
    cfg = SunWinConfig()
    if args.username is not None:
        cfg.username = args.username
    if args.password is not None:
        cfg.password = args.password
    if args.direct:
        cfg.proxy_url = ""
        cfg.api_url = ""
        cfg.mini_ws_json_url = ""
        cfg.mini_ws_binary_url = ""
    if args.proxy_url is not None:
        cfg.proxy_url = args.proxy_url
        cfg.api_url, cfg.mini_ws_json_url = normalize_proxy_endpoints(
            proxy_url=args.proxy_url,
            api_url=args.api_url,
            ws_url=args.ws_url,
        )
    else:
        if args.api_url is not None:
            cfg.api_url = args.api_url
        if args.ws_url is not None:
            cfg.mini_ws_json_url = args.ws_url
    if args.ws_bin_url is not None:
        cfg.mini_ws_binary_url = args.ws_bin_url
    if args.proxy_key is not None:
        cfg.proxy_key = args.proxy_key
    if args.binary:
        cfg.binary = True
    if args.platform_id is not None:
        cfg.platform_id = args.platform_id
    if args.device_id is not None:
        cfg.device_id = args.device_id
    if args.brand is not None:
        cfg.brand = args.brand
    if args.hw is not None:
        cfg.hw = args.hw
    if args.hsk is not None:
        cfg.hsk = args.hsk
    if args.insecure:
        cfg.verify_ssl = False
    if args.max_history > 0:
        cfg.max_history = args.max_history

    if args.no_persist:
        cfg.persist_session = False
        cfg.persist_history = False
        cfg.session_file = None
        cfg.history_file = None
    else:
        base_dir = args.data_dir or os.path.dirname(os.path.abspath(__file__))
        cfg.session_file = args.session_file or os.path.join(base_dir, "sunwin_session.json")
        cfg.history_file = args.history_file or os.path.join(base_dir, "sunwin_history.json")
    return cfg


def main(argv: Optional[List[str]] = None) -> int:
    _configure_stdio_utf8()
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    cfg = build_config_from_args(args)

    log_fn = (lambda msg: print(msg, file=sys.stderr, flush=True)) if args.as_json else (lambda msg: print(msg, flush=True))
    client = SunWinClient(cfg, logger=log_fn)

    if args.login_only:
        try:
            sess = client.login(force=args.force_login)
        except Exception as exc:
            if args.as_json:
                print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False))
            else:
                print(f"[LỖI] {exc}", file=sys.stderr)
            return 1

        if args.output:
            with open(args.output, "w", encoding="utf-8") as fh:
                json.dump(sess, fh, ensure_ascii=False, indent=2)

        if args.as_json:
            print(json.dumps(sess, ensure_ascii=False, indent=2))
        else:
            print("=" * 60)
            print("                 SUNWIN LOGIN THÀNH CÔNG")
            print("=" * 60)
            print(f"Username    : {sess.get('username')}")
            print(f"DisplayName : {sess.get('displayName')}")
            print(f"CustomerID  : {sess.get('customerId')}")
            print(f"Expire At   : {format_epoch_ms(sess.get('expireInMs'))}")
            print(f"API URL     : {sess.get('apiUrl')}")
            print(f"WS JSON URL : {sess.get('miniWsJsonUrl')}")
            print(f"WS BIN URL  : {sess.get('miniWsBinaryUrl')}")
            print(f"wsToken     : {str(sess.get('wsToken', ''))[:40]}...")
            print(f"signature   : {str(sess.get('signature', ''))[:40]}...")
            if cfg.session_file:
                print(f"Session File: {cfg.session_file}")
            print("=" * 60)
        return 0

    if args.once:
        try:
            result = client.fetch_history_once(
                timeout_s=args.timeout,
                limit=args.limit if args.limit > 0 else None,
                force_login=args.force_login,
            )
        except Exception as exc:
            if args.as_json:
                print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False))
            else:
                print(f"[LỖI] {exc}", file=sys.stderr)
            return 1

        if args.output:
            with open(args.output, "w", encoding="utf-8") as fh:
                json.dump(result, fh, ensure_ascii=False, indent=2)

        if args.as_json:
            print(json.dumps(result, ensure_ascii=False, indent=2))
        else:
            stats = result["stats"]
            print()
            print("=" * 68)
            print(
                f"  SUNWIN TÀI XỈU - LỊCH SỬ {result['total']} PHIÊN GẦN NHẤT "
                f"(Tài: {stats['tai']} / {stats['taiRatio']}% | Xỉu: {stats['xiu']} / {stats['xiuRatio']}%)"
            )
            print("=" * 68)
            print(format_history_table(result["history"], limit=args.limit))
            print("-" * 68)
            print(f"Cầu gần nhất (cũ -> mới): {stats['cau_gan_nhat']}")
            if result.get("activeSid"):
                print(f"Phiên đang chạy         : #{result['activeSid']}")
            if cfg.history_file:
                print(f"Đã lưu lịch sử tại      : {cfg.history_file}")
            print("=" * 68)
        return 0

    if args.force_login:
        client.invalidate_session()

    printed_once = {"done": False}

    def _history_cb(hist: List[Dict[str, Any]]) -> None:
        if hist and not printed_once["done"]:
            printed_once["done"] = True
            print()
            print(format_history_table(hist, limit=min(args.limit, 15)))
            print()

    client.on_history = _history_cb

    http_server: Optional[SunWinHttpServer] = None
    actual_port: Optional[int] = None
    if not args.no_server:
        http_server = SunWinHttpServer(client, host=args.host, port=args.port)
        actual_port = http_server.start()

    stop_flag = threading.Event()

    def _handle_sig(signum: int, _frame: Any) -> None:
        if not stop_flag.is_set():
            print(f"\n[SunWin] Nhận tín hiệu dừng ({signum}), đang lưu dữ liệu & đóng kết nối...")
            stop_flag.set()

    signal.signal(signal.SIGINT, _handle_sig)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_sig)

    print("=" * 64)
    print("        SUNWIN TÀI XỈU STANDALONE (LOGIN + HISTORY)")
    print("=" * 64)
    print(f"Tài khoản     : {cfg.username}")
    print(f"Giao thức WS  : {'MessagePack (/wsbinary)' if cfg.binary else 'JSON (/websocket)'}")
    print(f"Proxy chính   : {cfg.proxy_url or 'Tắt (dùng endpoint riêng)'}")
    print(f"Endpoint /id  : {cfg.api_url or 'ACS Dynamic Discovery'}")
    print(f"Endpoint WS   : {cfg.mini_ws_json_url or 'ACS Dynamic Discovery'}")
    if cfg.history_file:
        print(f"File lịch sử  : {cfg.history_file}")
    if cfg.session_file:
        print(f"File session  : {cfg.session_file}")
    if actual_port is not None:
        print(f"API Health    : http://localhost:{actual_port}/api/health")
        print(f"API Latest    : http://localhost:{actual_port}/api/sunwin/latest")
        print(f"API History   : http://localhost:{actual_port}/api/sunwin/history")
        print(f"API Stats     : http://localhost:{actual_port}/api/sunwin/stats")
        print(f"API Relogin   : POST http://localhost:{actual_port}/api/relogin")
    print("=" * 64)

    client.start()

    try:
        while not stop_flag.is_set():
            stop_flag.wait(0.5)
    finally:
        client.stop()
        if http_server is not None:
            http_server.stop()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())