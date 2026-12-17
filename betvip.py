# betvip.py
"""
Module kết nối API tài xỉu hũ BETVIP.
- Thử lần lượt 2 URL endpoint (fallback nếu 1 URL chết).
- Có retry + timeout.
- JSON trả về cùng cấu trúc với lc79:
    {"list":[{"id":...,"dices":[a,b,c],"point":n,"resultTruyenThong":"TAI"|"XIU",...}],
     "typeStat":{"TAI":n,"XIU":m}}
"""

import time
import requests

URLS = (
    "https://wtx.macminim6.online/v1/tx/sessions",
    "https://wtxmd52.macminim6.online/v1/txmd5/sessions",
)

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://macminim6.online/",
    "Origin": "https://macminim6.online",
}


def fetch_sessions(url=None, timeout=10, retries=3):
    """Lấy JSON gốc từ API betvip. Thử lần lượt các URL nếu lỗi."""
    urls = (url,) if url else URLS
    last_exc = None

    for attempt in range(retries):
        for u in urls:
            try:
                resp = requests.get(u, headers=DEFAULT_HEADERS, timeout=timeout)
                resp.raise_for_status()
                return resp.json()
            except Exception as exc:      # timeout, 4xx/5xx, JSON lỗi...
                last_exc = exc
                continue
        if attempt < retries - 1:
            time.sleep(1.5)

    raise RuntimeError(f"Không lấy được dữ liệu từ betvip: {last_exc}")


def normalize(session):
    """
    Đổi 1 phiên gốc -> dict dạng mong muốn:
        {"phien": <id>, "xuc_xac": "a + b + c = point", "ket_qua": "Tài"|"Xỉu"}
    """
    dices = session.get("dices") or []
    point = session.get("point")
    if point is None:
        point = sum(dices)

    if dices:
        xuc_xac = " + ".join(str(d) for d in dices) + f" = {point}"
    else:
        xuc_xac = str(point)

    raw = (session.get("resultTruyenThong") or "").upper()
    if raw == "TAI":
        ket_qua = "Tài"
    elif raw == "XIU":
        ket_qua = "Xỉu"
    else:
        ket_qua = raw   # để nguyên nếu có giá trị lạ

    return {
        "phien":   session.get("id"),
        "xuc_xac": xuc_xac,
        "ket_qua": ket_qua,
    }


def get_sessions_normalized(url=None, timeout=10, retries=3):
    """Gọi API và trả về list các phiên đã chuẩn hoá."""
    data = fetch_sessions(url=url, timeout=timeout, retries=retries)
    items = data.get("list") if isinstance(data, dict) else None
    if not items:
        return []
    return [normalize(s) for s in items]


def get_type_stat(url=None, timeout=10, retries=3):
    """Thống kê {TAI: n, XIU: m} nếu bạn cần."""
    data = fetch_sessions(url=url, timeout=timeout, retries=retries)
    if isinstance(data, dict):
        return data.get("typeStat") or {}
    return {}