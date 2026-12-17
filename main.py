# main.py
"""
main.py -> gộp proxy (chạy local HTTP/WS relay hoặc dùng proxy URL của sunwin.py)
và SunWin (login thẳng + lấy lịch sử/realtime WebSocket), giữ tương thích lc79 & betvip,
đồng thời mở HTTP port theo biến môi trường PORT (Render) và tự auto-ping chính mình.

Định dạng chuẩn hoá mặc định:
    {"phien":7205009,"xuc_xac":"6 + 2 + 5 = 13","ket_qua":"Tài"}

Cách dùng:
    python main.py                                   # mặc định lc79 + mở HTTP PORT + auto-ping
    python main.py --source sunwin --loop 5 -u ... -p ...
    python main.py --source proxy --proxy-port 8787
    python main.py --no-http --no-ping               # tắt HTTP port và auto-ping nếu không cần
"""

import argparse
import importlib
import json
import os
import re
import signal
import socket
import ssl
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional

import sunwin as sw

SOURCES = {
    "lc79": "lc79",
    "betvip": "betvip",
    "sunwin": "sunwin",
    "proxy": "proxy",
}

DEFAULT_HOST = os.environ.get("HOST", "0.0.0.0")
DEFAULT_PORT = int(os.environ.get("PORT", "10000") or "10000")
DEFAULT_PING_INTERVAL_S = float(os.environ.get("SELF_PING_INTERVAL", "240") or "240")
DEFAULT_SELF_URL = (
    os.environ.get("SELF_PING_URL")
    or os.environ.get("RENDER_EXTERNAL_URL")
    or ""
).strip()

DEFAULT_PROXY_HOST = os.environ.get("PROXY_HOST", DEFAULT_HOST)
DEFAULT_PROXY_PORT = int(os.environ.get("PROXY_PORT", str(DEFAULT_PORT)) or str(DEFAULT_PORT))
DEFAULT_PROXY_KEY = os.environ.get("SUNWIN_PROXY_KEY", "")

HTTP_CORS_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Accept, Accept-Language, Authorization, x-proxy-key",
}


def emit(payload: Dict[str, Any]) -> None:
    """In 1 bản ghi dưới dạng JSON 1 dòng."""
    print(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), flush=True)


def normalize_sunwin_entry(entry: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Đổi entry từ SunWin HistoryStore sang dạng {"phien": ..., "xuc_xac": "a + b + c = tong", "ket_qua": ...}."""
    if not isinstance(entry, dict):
        return None
    phien_raw = entry.get("phien")
    if phien_raw is None or phien_raw == "" or str(phien_raw) == "0":
        return None

    d1 = sw.to_finite_dice(entry.get("xuc_xac_1"))
    d2 = sw.to_finite_dice(entry.get("xuc_xac_2"))
    d3 = sw.to_finite_dice(entry.get("xuc_xac_3"))
    if d1 is None or d2 is None or d3 is None:
        return None

    tong_raw = entry.get("tong")
    tong = int(tong_raw) if isinstance(tong_raw, (int, float)) and int(tong_raw) > 0 else (d1 + d2 + d3)
    ket_qua = entry.get("ket_qua") or sw.get_tai_xiu(d1, d2, d3)

    phien_val: Any = phien_raw
    if isinstance(phien_raw, str) and re.fullmatch(r"\d{1,15}", phien_raw):
        phien_val = int(phien_raw)

    return {
        "phien": phien_val,
        "xuc_xac": f"{d1} + {d2} + {d3} = {tong}",
        "ket_qua": ket_qua,
    }


class SharedState:
    """Lưu trạng thái phiên mới nhất, lịch sử gần đây và thông tin port/ping cho HTTP server."""

    def __init__(self, max_items: int = 100) -> None:
        self.max_items = max_items
        self._lock = threading.Lock()
        self.source: str = "lc79"
        self.port: Optional[int] = None
        self.ping_url: Optional[str] = None
        self.last_ping_at: Optional[str] = None
        self.last_ping_status: Optional[int] = None
        self.latest: Optional[Dict[str, Any]] = None
        self.history: List[Dict[str, Any]] = []

    def set_meta(
        self,
        *,
        source: Optional[str] = None,
        port: Optional[int] = None,
        ping_url: Optional[str] = None,
    ) -> None:
        with self._lock:
            if source is not None:
                self.source = source
            if port is not None:
                self.port = port
            if ping_url is not None:
                self.ping_url = ping_url

    def record_ping(self, status_code: int) -> None:
        with self._lock:
            self.last_ping_at = sw.iso_now_utc()
            self.last_ping_status = status_code

    def add_session(self, item: Dict[str, Any]) -> None:
        if not isinstance(item, dict) or "phien" not in item:
            return
        pid_str = str(item["phien"])
        with self._lock:
            self.latest = dict(item)
            self.history = [x for x in self.history if str(x.get("phien")) != pid_str]
            self.history.insert(0, dict(item))
            if len(self.history) > self.max_items:
                del self.history[self.max_items :]

    def snapshot(self, limit: Optional[int] = None) -> Dict[str, Any]:
        with self._lock:
            hist = [dict(x) for x in (self.history[:limit] if limit else self.history)]
            return {
                "ok": True,
                "source": self.source,
                "port": self.port,
                "pingUrl": self.ping_url,
                "lastPingAt": self.last_ping_at,
                "lastPingStatus": self.last_ping_status,
                "latest": dict(self.latest) if self.latest else None,
                "total": len(hist),
                "history": hist,
            }


# ===================== HTTP PORT SERVER + AUTO PING =====================

def _build_proxy_upstream_headers(incoming_headers: Any, is_ws: bool = False) -> Dict[str, str]:
    out: Dict[str, str] = {
        "Accept": incoming_headers.get("Accept") or "*/*",
        "Accept-Language": incoming_headers.get("Accept-Language") or "en-US,en;q=0.5",
        "Origin": incoming_headers.get("Origin") or sw.DEFAULT_ORIGIN,
        "User-Agent": incoming_headers.get("User-Agent") or sw.DEFAULT_USER_AGENT,
        "Connection": "close",
    }
    if is_ws:
        out["Upgrade"] = "websocket"
        proto = incoming_headers.get("Sec-WebSocket-Protocol")
        if proto:
            out["Sec-WebSocket-Protocol"] = proto
    else:
        out["Referer"] = incoming_headers.get("Referer") or sw.DEFAULT_REFERER
        out["Content-Type"] = incoming_headers.get("Content-Type") or "application/json; charset=UTF-8"
    return out


def _to_http_upgrade_url(ws_url: str, raw_query: str) -> str:
    http_base = re.sub(
        r"^wss:",
        "https:",
        re.sub(r"^ws:", "http:", (ws_url or sw.DEFAULT_MINI_WS_JSON).strip()),
        flags=re.I,
    )
    clean_q = raw_query.lstrip("?")
    if not clean_q:
        return http_base
    sep = "&" if "?" in http_base else "?"
    return f"{http_base}{sep}{clean_q}"


def _relay_tcp_bidirectional(sock_a: socket.socket, sock_b: socket.socket) -> None:
    stop = threading.Event()

    def _pump(src: socket.socket, dst: socket.socket) -> None:
        try:
            while not stop.is_set():
                try:
                    data = src.recv(65536)
                except socket.timeout:
                    continue
                except ssl.SSLWantReadError:
                    continue
                if not data:
                    break
                dst.sendall(data)
        except Exception:
            pass
        finally:
            stop.set()
            try:
                dst.shutdown(socket.SHUT_WR)
            except Exception:
                pass

    t1 = threading.Thread(target=_pump, args=(sock_a, sock_b), daemon=True)
    t2 = threading.Thread(target=_pump, args=(sock_b, sock_a), daemon=True)
    t1.start()
    t2.start()
    while not stop.is_set():
        stop.wait(0.1)
    for s in (sock_a, sock_b):
        try:
            s.close()
        except Exception:
            pass


class ServiceHttpServer:
    """
    HTTP server lắng nghe $PORT (mặc định 10000 cho Render):
      - GET / hoặc /health hoặc /ping -> 200 OK (phục vụ cả health check & auto-ping)
      - GET /latest -> phiên mới nhất
      - GET /history?limit=20 -> danh sách phiên đã nhận
      - POST /id (hoặc POST /) & GET /websocket -> proxy relay khi bật proxy mode
    """

    def __init__(
        self,
        state: SharedState,
        *,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        enable_proxy: bool = False,
        upstream_id_url: str = sw.DEFAULT_API_URL,
        upstream_ws_url: str = sw.DEFAULT_MINI_WS_JSON,
        proxy_key: str = DEFAULT_PROXY_KEY,
        verify_ssl: bool = True,
    ) -> None:
        self.state = state
        self.host = host
        self.port = port
        self.enable_proxy = enable_proxy
        self.upstream_id_url = upstream_id_url
        self.upstream_ws_url = upstream_ws_url
        self.proxy_key = proxy_key
        self.verify_ssl = verify_ssl
        self._httpd: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    def _is_authorized(self, headers: Any, parsed_qs: Dict[str, List[str]]) -> bool:
        secret = (self.proxy_key or "").strip()
        if not secret:
            return True
        h_key = headers.get("x-proxy-key") or ""
        auth_h = headers.get("Authorization") or ""
        bearer = re.sub(r"^Bearer\s+", "", auth_h, flags=re.I).strip()
        q_key = (parsed_qs.get("key") or [""])[0]
        return secret in (h_key, bearer, q_key)

    def _make_handler(self):
        srv = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, _fmt: str, *_args: Any) -> None:
                return

            def _send_json(self, status: int, obj: Any) -> None:
                raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                for k, v in HTTP_CORS_HEADERS.items():
                    self.send_header(k, v)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(raw)

            def do_OPTIONS(self) -> None:
                self.send_response(204)
                for k, v in HTTP_CORS_HEADERS.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def _try_upgrade_ws(self, parsed: urllib.parse.SplitResult, pathname: str) -> bool:
                if not srv.enable_proxy:
                    return False
                upgrade_val = (self.headers.get("Upgrade") or "").lower()
                is_ws_path = pathname in ("/websocket", "/ws") or (pathname == "/" and upgrade_val == "websocket")
                if not is_ws_path:
                    return False

                qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
                if not srv._is_authorized(self.headers, qs):
                    self._send_json(401, {"error": "Unauthorized proxy key"})
                    return True

                if upgrade_val != "websocket":
                    self._send_json(426, {"error": "Expected Upgrade: websocket"})
                    return True

                ws_key = self.headers.get("Sec-WebSocket-Key") or ""
                if not ws_key:
                    self._send_json(400, {"error": "Missing Sec-WebSocket-Key"})
                    return True

                fwd_pairs = [
                    (k, v)
                    for k, v in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
                    if k != "key"
                ]
                fwd_query = urllib.parse.urlencode(fwd_pairs)
                target_http_url = _to_http_upgrade_url(srv.upstream_ws_url, fwd_query)
                up = urllib.parse.urlsplit(target_http_url)
                up_host = up.hostname or ""
                up_is_tls = up.scheme == "https"
                up_port = up.port or (443 if up_is_tls else 80)
                up_path = up.path or "/"
                if up.query:
                    up_path += "?" + up.query

                up_sock: Optional[socket.socket] = None
                try:
                    up_sock = sw.connect_ipv4_first(
                        up_host,
                        up_port,
                        timeout=15.0,
                        use_tls=up_is_tls,
                        verify_ssl=srv.verify_ssl,
                    )
                    host_hdr = f"{up_host}:{up.port}" if up.port else up_host
                    req_lines = [
                        f"GET {up_path} HTTP/1.1",
                        f"Host: {host_hdr}",
                        "Upgrade: websocket",
                        "Connection: Upgrade",
                        f"Sec-WebSocket-Key: {ws_key}",
                        f"Sec-WebSocket-Version: {self.headers.get('Sec-WebSocket-Version') or '13'}",
                        f"Origin: {self.headers.get('Origin') or sw.DEFAULT_ORIGIN}",
                        f"User-Agent: {self.headers.get('User-Agent') or sw.DEFAULT_USER_AGENT}",
                    ]
                    proto = self.headers.get("Sec-WebSocket-Protocol")
                    if proto:
                        req_lines.append(f"Sec-WebSocket-Protocol: {proto}")
                    up_sock.sendall(("\r\n".join(req_lines) + "\r\n\r\n").encode("utf-8"))

                    buf = bytearray()
                    deadline = time.monotonic() + 15.0
                    hdr_end = -1
                    while hdr_end == -1:
                        rem = deadline - time.monotonic()
                        if rem <= 0:
                            raise TimeoutError("Upstream WS handshake timeout")
                        up_sock.settimeout(rem)
                        chunk = up_sock.recv(4096)
                        if not chunk:
                            raise ConnectionError("Upstream closed during WS handshake")
                        buf.extend(chunk)
                        hdr_end = buf.find(b"\r\n\r\n")

                    raw_head = buf[:hdr_end].decode("utf-8", errors="replace")
                    leftover = bytes(buf[hdr_end + 4 :])
                    head_lines = raw_head.split("\r\n")
                    m = re.match(r"^HTTP/\S+\s+(\d+)", head_lines[0] if head_lines else "")
                    up_status = int(m.group(1)) if m else 502

                    if up_status != 101:
                        self.send_response(up_status)
                        self.send_header("Content-Type", "text/plain; charset=utf-8")
                        self.send_header("Content-Length", str(len(leftover)))
                        self.end_headers()
                        if leftover:
                            self.wfile.write(leftover)
                        up_sock.close()
                        return True

                    out_101 = ["HTTP/1.1 101 Switching Protocols", "Upgrade: websocket", "Connection: Upgrade"]
                    for line in head_lines[1:]:
                        if ":" in line:
                            k, v = line.split(":", 1)
                            kl = k.strip().lower()
                            if kl in ("sec-websocket-accept", "sec-websocket-protocol"):
                                out_101.append(f"{k.strip()}: {v.strip()}")
                    self.connection.sendall(("\r\n".join(out_101) + "\r\n\r\n").encode("utf-8"))
                    if leftover:
                        self.connection.sendall(leftover)

                    up_sock.settimeout(5.0)
                    self.connection.settimeout(5.0)
                    _relay_tcp_bidirectional(self.connection, up_sock)
                    self.close_connection = True
                    return True
                except Exception as exc:
                    if up_sock is not None:
                        try:
                            up_sock.close()
                        except Exception:
                            pass
                    self._send_json(502, {"error": f"WS proxy failed: {exc}"})
                    return True

            def do_GET(self) -> None:
                parsed = urllib.parse.urlsplit(self.path)
                pathname = parsed.path.rstrip("/") or "/"
                if self._try_upgrade_ws(parsed, pathname):
                    return

                qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
                if srv.enable_proxy and pathname not in ("/", "/health", "/ping", "/status", "/latest", "/history"):
                    if not srv._is_authorized(self.headers, qs):
                        self._send_json(401, {"error": "Unauthorized proxy key"})
                        return

                if pathname in ("/", "/health", "/ping", "/status"):
                    snap = srv.state.snapshot(limit=5)
                    self._send_json(
                        200,
                        {
                            "ok": True,
                            "service": "Main Data + Proxy Service",
                            "source": snap["source"],
                            "port": snap["port"],
                            "pingUrl": snap["pingUrl"],
                            "lastPingAt": snap["lastPingAt"],
                            "lastPingStatus": snap["lastPingStatus"],
                            "latest": snap["latest"],
                        },
                    )
                    return

                if pathname == "/latest":
                    snap = srv.state.snapshot(limit=1)
                    self._send_json(200, snap["latest"] or {})
                    return

                if pathname == "/history":
                    limit: Optional[int] = None
                    if "limit" in qs and qs["limit"]:
                        try:
                            val = int(qs["limit"][0])
                            if val > 0:
                                limit = val
                        except ValueError:
                            pass
                    self._send_json(200, srv.state.snapshot(limit=limit))
                    return

                self._send_json(404, {"error": "Not Found"})

            def do_POST(self) -> None:
                parsed = urllib.parse.urlsplit(self.path)
                pathname = parsed.path.rstrip("/") or "/"
                qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)

                if not srv.enable_proxy or pathname not in ("/id", "/"):
                    self._send_json(404, {"error": "Not Found"})
                    return

                if not srv._is_authorized(self.headers, qs):
                    self._send_json(401, {"error": "Unauthorized proxy key"})
                    return

                try:
                    content_len = int(self.headers.get("Content-Length") or "0")
                except ValueError:
                    content_len = 0
                body_bytes = self.rfile.read(content_len) if content_len > 0 else b""

                try:
                    up_res = sw.http_request(
                        srv.upstream_id_url,
                        method="POST",
                        headers=_build_proxy_upstream_headers(self.headers, is_ws=False),
                        body=body_bytes,
                        timeout_ms=15000,
                        verify_ssl=srv.verify_ssl,
                    )
                    resp_body = up_res["body"].encode("utf-8")
                    status_code = int(up_res["status_code"])
                    ct = up_res["headers"].get("content-type") or "application/json; charset=utf-8"

                    self.send_response(status_code)
                    for k, v in HTTP_CORS_HEADERS.items():
                        self.send_header(k, v)
                    self.send_header("Content-Type", ct)
                    self.send_header("Content-Length", str(len(resp_body)))
                    self.send_header("Cache-Control", "no-store")
                    ray = up_res["headers"].get("cf-ray")
                    if ray:
                        self.send_header("x-upstream-cf-ray", ray)
                    self.end_headers()
                    self.wfile.write(resp_body)
                except Exception as exc:
                    self._send_json(502, {"error": f"ID proxy failed: {exc}"})

        return Handler

    def start(self) -> int:
        if self._httpd is not None:
            return int(self._httpd.server_address[1])
        self._httpd = ThreadingHTTPServer((self.host, self.port), self._make_handler())
        self._httpd.daemon_threads = True
        actual_port = int(self._httpd.server_address[1])
        self._thread = threading.Thread(target=self._httpd.serve_forever, name="ServiceHttpServer", daemon=True)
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


class AutoPinger:
    """Tự động gửi HTTP GET định kỳ tới chính dịch vụ để giữ port và instance luôn hoạt động."""

    def __init__(
        self,
        url: str,
        state: SharedState,
        *,
        interval_s: float = DEFAULT_PING_INTERVAL_S,
        verify_ssl: bool = True,
    ) -> None:
        self.url = url
        self.state = state
        self.interval_s = max(10.0, float(interval_s))
        self.verify_ssl = verify_ssl
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def ping_once(self) -> None:
        try:
            res = sw.http_request(
                self.url,
                method="GET",
                timeout_ms=8000,
                verify_ssl=self.verify_ssl,
            )
            code = int(res.get("status_code", 0))
            self.state.record_ping(code)
            print(f"# [auto-ping] {self.url} -> HTTP {code}", file=sys.stderr, flush=True)
        except Exception as exc:
            print(f"# [auto-ping] lỗi {self.url}: {exc}", file=sys.stderr, flush=True)

    def start(self) -> None:
        if not self.url or (self._thread is not None and self._thread.is_alive()):
            return
        self._stop.clear()

        def _loop() -> None:
            # Ping ngay lần đầu sau vài giây để server kịp listen
            if not self._stop.wait(3.0):
                self.ping_once()
            while not self._stop.wait(self.interval_s):
                self.ping_once()

        self._thread = threading.Thread(target=_loop, name="AutoPinger", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=2.0)


def _resolve_self_ping_url(args: argparse.Namespace, actual_port: int) -> str:
    if args.no_ping:
        return ""
    if args.ping_url:
        return args.ping_url.strip()
    if DEFAULT_SELF_URL:
        base = DEFAULT_SELF_URL.rstrip("/")
        return base if base.endswith("/health") or base.endswith("/ping") else f"{base}/health"
    host_for_ping = "127.0.0.1" if args.host in ("0.0.0.0", "", "::") else args.host
    return f"http://{host_for_ping}:{actual_port}/health"


# ===================== SUNWIN / PROXY / LC79 / BETVIP RUNNERS =====================

def _build_sunwin_config(args: argparse.Namespace) -> sw.SunWinConfig:
    cfg = sw.SunWinConfig()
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
        cfg.api_url, cfg.mini_ws_json_url = sw.normalize_proxy_endpoints(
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


def run_sunwin(args: argparse.Namespace, state: SharedState, pinger: Optional[AutoPinger]) -> int:
    cfg = _build_sunwin_config(args)
    client = sw.SunWinClient(cfg, logger=lambda msg: print(msg, file=sys.stderr, flush=True))

    if args.login_only:
        try:
            sess = client.login(force=args.force_login)
        except Exception as exc:
            print(f"Lỗi (sunwin): {exc}", file=sys.stderr)
            return 1

        emit(
            {
                "source": "sunwin",
                "username": sess.get("username"),
                "displayName": sess.get("displayName"),
                "customerId": sess.get("customerId"),
                "expireInMs": sess.get("expireInMs"),
                "apiUrl": sess.get("apiUrl"),
                "miniWsJsonUrl": sess.get("miniWsJsonUrl"),
                "wsToken": sess.get("wsToken"),
                "signature": sess.get("signature"),
            }
        )
        return 0

    seen = set()
    emit_lock = threading.Lock()

    def _emit_entry(entry: Dict[str, Any]) -> None:
        norm = normalize_sunwin_entry(entry)
        if not norm:
            return
        pid_key = str(norm["phien"])
        with emit_lock:
            if pid_key in seen:
                return
            seen.add(pid_key)
            state.add_session(norm)
            emit(norm)

    if args.once:
        try:
            res = client.fetch_history_once(
                timeout_s=args.timeout if args.timeout > 0 else 15.0,
                limit=args.limit if args.limit > 0 else None,
                force_login=args.force_login,
            )
        except Exception as exc:
            print(f"Lỗi (sunwin): {exc}", file=sys.stderr)
            return 1

        count = 0
        for item in res.get("history", []):
            norm = normalize_sunwin_entry(item)
            if norm is not None:
                state.add_session(norm)
                emit(norm)
                count += 1
        print(f"# Nguồn: sunwin | Tổng: {count} phiên", file=sys.stderr, flush=True)
        return 0

    poll_interval = args.loop if args.loop > 0 else 5.0
    if args.force_login:
        client.invalidate_session()

    client.on_history = lambda hist: [_emit_entry(x) for x in reversed(hist)]
    client.on_result = _emit_entry

    stop_flag = threading.Event()

    def _handle_sig(_signum: int, _frame: Any) -> None:
        stop_flag.set()

    signal.signal(signal.SIGINT, _handle_sig)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_sig)

    if pinger is not None:
        pinger.start()

    print(
        f"# Đang kết nối 'sunwin' (poll/realtime mỗi {poll_interval}s)... (Ctrl+C để dừng)",
        file=sys.stderr,
        flush=True,
    )
    client.start()

    try:
        while not stop_flag.is_set():
            stop_flag.wait(poll_interval)
            if not stop_flag.is_set():
                client.request_resubscribe()
    finally:
        client.stop()

    print("\n# Đã dừng.", file=sys.stderr, flush=True)
    return 0


def run_proxy_only(args: argparse.Namespace, state: SharedState, pinger: Optional[AutoPinger]) -> int:
    stop_flag = threading.Event()

    def _handle_sig(_signum: int, _frame: Any) -> None:
        stop_flag.set()

    signal.signal(signal.SIGINT, _handle_sig)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_sig)

    if pinger is not None:
        pinger.start()

    print(
        f"# Proxy + HTTP server đang chạy tại http://{args.host}:{state.port} ... (Ctrl+C để dừng)",
        file=sys.stderr,
        flush=True,
    )
    try:
        while not stop_flag.is_set():
            stop_flag.wait(0.5)
    finally:
        pass
    print("\n# Đã dừng proxy.", file=sys.stderr, flush=True)
    return 0


def load_source(name: str):
    module = importlib.import_module(SOURCES[name])
    return module, list(module.URLS)


def run_api_source(args: argparse.Namespace, state: SharedState, pinger: Optional[AutoPinger]) -> int:
    module, urls = load_source(args.source)

    if args.url and args.url not in urls:
        print(
            f"[!] URL không nằm trong danh sách của '{args.source}':\n"
            f"    {args.url}\n"
            f"    Hợp lệ: {urls}",
            file=sys.stderr,
        )
        return 2

    if args.once:
        try:
            sessions = module.get_sessions_normalized(url=args.url)
        except Exception as e:
            print(f"Lỗi ({args.source}): {e}", file=sys.stderr)
            return 1

        for s in sessions:
            state.add_session(s)
            emit(s)
        print(f"# Nguồn: {args.source} | Tổng: {len(sessions)} phiên", file=sys.stderr, flush=True)
        return 0

    poll_interval = args.loop if args.loop > 0 else 5.0
    seen = set()
    stop_flag = threading.Event()

    def _handle_sig(_signum: int, _frame: Any) -> None:
        stop_flag.set()

    signal.signal(signal.SIGINT, _handle_sig)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_sig)

    if pinger is not None:
        pinger.start()

    print(f"# Đang poll '{args.source}' mỗi {poll_interval}s... (Ctrl+C để dừng)", file=sys.stderr, flush=True)
    try:
        while not stop_flag.is_set():
            try:
                sessions = module.get_sessions_normalized(url=args.url)
                for s in sessions:
                    pid = s["phien"]
                    if pid in seen:
                        continue
                    seen.add(pid)
                    state.add_session(s)
                    emit(s)
            except Exception as e:
                print(f"Lỗi ({args.source}): {e}", file=sys.stderr, flush=True)
            stop_flag.wait(poll_interval)
    finally:
        pass

    print("\n# Đã dừng.", file=sys.stderr, flush=True)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Lấy phiên tài xỉu hũ (lc79 / betvip / sunwin) + HTTP port + auto-ping"
    )
    parser.add_argument(
        "--source",
        choices=list(SOURCES.keys()),
        default="lc79",
        help="Nguồn dữ liệu hoặc chế độ: lc79, betvip, sunwin, proxy (mặc định: lc79).",
    )
    parser.add_argument(
        "--url",
        help="Ép dùng 1 URL cụ thể cho lc79/betvip.",
    )
    parser.add_argument(
        "--loop",
        type=float,
        default=5.0,
        metavar="GIÂY",
        help="Chu kỳ lặp/poll mỗi GIÂY giây (mặc định: 5.0s).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Chạy 1 lần rồi thoát (không giữ tiến trình chạy lâu dài).",
    )
    parser.add_argument(
        "--login-only",
        action="store_true",
        help="Với --source sunwin: chỉ đăng nhập /id và xuất thông tin session/token.",
    )

    # Tham số Port & Auto-Ping
    parser.add_argument("--host", default=DEFAULT_HOST, help="Host mở HTTP port (mặc định: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Port HTTP lắng nghe (mặc định: env PORT hoặc 10000)")
    parser.add_argument("--no-http", action="store_true", help="Không mở HTTP port server")
    parser.add_argument("--ping-url", default=None, help="URL tự ping (mặc định tự suy từ RENDER_EXTERNAL_URL/SELF_PING_URL/localhost)")
    parser.add_argument("--ping-interval", type=float, default=DEFAULT_PING_INTERVAL_S, help="Chu kỳ tự ping (giây, mặc định: 240)")
    parser.add_argument("--no-ping", action="store_true", help="Tắt auto-ping chính mình")

    # Tham số SunWin login & endpoint
    parser.add_argument("-u", "--username", default=None, help="Tài khoản SunWin (env: SUNWIN_USERNAME)")
    parser.add_argument("-p", "--password", default=None, help="Mật khẩu SunWin (env: SUNWIN_PASSWORD)")
    parser.add_argument("--proxy-url", default=None, help="Link proxy chính (env: SUNWIN_PROXY_URL)")
    parser.add_argument("--api-url", default=None, help="Endpoint /id (mặc định dùng proxy trong sunwin.py)")
    parser.add_argument("--ws-url", default=None, help="Endpoint WS JSON (mặc định dùng proxy trong sunwin.py)")
    parser.add_argument("--ws-bin-url", default=None, help="Endpoint WS Binary")
    parser.add_argument("--direct", action="store_true", help="Bỏ qua proxy mặc định, gọi thẳng SunWin/ACS")
    parser.add_argument("--proxy-key", default=None, help="Header x-proxy-key nếu proxy có bật xác thực")
    parser.add_argument("--binary", action="store_true", help="Dùng WebSocket MessagePack (/wsbinary)")
    parser.add_argument("--platform-id", type=int, default=None, help="Platform ID (mặc định: 4)")
    parser.add_argument("--device-id", default=None, help="Device ID")
    parser.add_argument("--brand", default=None, help="Brand (mặc định: sun.win)")
    parser.add_argument("--hw", default=None, help="Override Base64 hw")
    parser.add_argument("--hsk", default=None, help="Override HSK trực tiếp")
    parser.add_argument("--force-login", action="store_true", help="Bỏ qua session cache, đăng nhập /id mới")
    parser.add_argument("--insecure", action="store_true", help="Bỏ kiểm tra chứng chỉ SSL/TLS")
    parser.add_argument("--data-dir", default=None, help="Thư mục lưu sunwin_session.json & sunwin_history.json")
    parser.add_argument("--session-file", default=None, help="Đường dẫn file lưu session")
    parser.add_argument("--history-file", default=None, help="Đường dẫn file lưu lịch sử")
    parser.add_argument("--no-persist", action="store_true", help="Không lưu file session & history")
    parser.add_argument("--max-history", type=int, default=100, help="Số phiên tối đa lưu (mặc định: 100)")
    parser.add_argument("--limit", type=int, default=20, help="Số phiên tối đa in ra ở chế độ --once")
    parser.add_argument("--timeout", type=float, default=15.0, help="Timeout chờ phản hồi (giây)")

    # Tham số chạy proxy local
    parser.add_argument("--proxy-host", default=DEFAULT_PROXY_HOST, help="Host chạy proxy local")
    parser.add_argument("--proxy-port", type=int, default=DEFAULT_PROXY_PORT, help="Port chạy proxy local")
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    state = SharedState(max_items=max(10, args.max_history))
    state.set_meta(source=args.source)

    http_server: Optional[ServiceHttpServer] = None
    pinger: Optional[AutoPinger] = None
    listen_port = args.proxy_port if args.source == "proxy" else args.port

    if not args.no_http and not args.login_only:
        http_server = ServiceHttpServer(
            state,
            host=args.host,
            port=listen_port,
            enable_proxy=(args.source == "proxy"),
            upstream_id_url=args.api_url or sw.DEFAULT_API_URL,
            upstream_ws_url=args.ws_url or sw.DEFAULT_MINI_WS_JSON,
            proxy_key=args.proxy_key if args.proxy_key is not None else DEFAULT_PROXY_KEY,
            verify_ssl=not args.insecure,
        )
        actual_port = http_server.start()
        ping_url = _resolve_self_ping_url(args, actual_port)
        state.set_meta(port=actual_port, ping_url=ping_url or None)
        print(f"# HTTP server đang lắng nghe cổng {actual_port} (GET /health, /latest, /history)", file=sys.stderr, flush=True)

        if ping_url and not args.once:
            pinger = AutoPinger(
                ping_url,
                state,
                interval_s=args.ping_interval,
                verify_ssl=not args.insecure,
            )

    try:
        if args.source == "proxy":
            return run_proxy_only(args, state, pinger)
        if args.source == "sunwin":
            return run_sunwin(args, state, pinger)
        return run_api_source(args, state, pinger)
    finally:
        if pinger is not None:
            pinger.stop()
        if http_server is not None:
            http_server.stop()


if __name__ == "__main__":
    raise SystemExit(main())