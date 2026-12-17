import asyncio
import html
import json
import logging
import os
import random
import sqlite3
import string
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import quote

import httpx
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import Conflict
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# ================== CẤU HÌNH ==================
BOT_TOKEN     = os.getenv("BOT_TOKEN", "9282620871:AAHHNc4nVBVgkOGYKS__T4hSlc0Qw-wUkqY")
BOT_USERNAME  = os.getenv("BOT_USERNAME", "@HuyDaiXuVn_Bot")
BOT_LINK      = f"https://t.me/{BOT_USERNAME.lstrip('@')}"
WEBSITE       = "https://HuyDaiXuVn.Site"
CHANNEL_LINK  = "https://t.me/HuyDaiXuVn_Channel"
GROUP_LINK    = "https://t.me/HuyDaiXuVn_Channel"
GROUP_ID      = int(os.getenv("GROUP_ID", "-1005823097948"))
ADMIN_ID      = int(os.getenv("ADMIN_ID", "8363711905"))
SUPPORT_USER  = "@HuyDaiXuVn_Support"

# MB Bank
MB_BANK_CODE  = "MB"
MB_STK        = "101072011"
MB_NAME       = "NGUYEN VAN GIA HUY"

PACKAGES = {
    "1d": {"name": "Key VIP 1 Ngày",    "price": 25000,  "label": "25.000đ"},
    "3d": {"name": "Key VIP 3 Ngày",    "price": 50000,  "label": "50.000đ"},
    "1m": {"name": "Key VIP 30 Ngày",   "price": 100000, "label": "100.000đ"},
    "vv": {"name": "Key VIP Vĩnh Viễn", "price": 250000, "label": "250.000đ"},
}

JSON_STORAGE_FILE = "keys_storage.json"
PORT          = int(os.getenv("PORT", 8080))
SELF_URL      = os.getenv("SELF_URL", "").strip()
PING_INTERVAL = int(os.getenv("PING_INTERVAL", 240))

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logging.getLogger("httpx").setLevel(logging.WARNING)

# ================== DATABASE ==================
conn = sqlite3.connect("huyDaixu.db", check_same_thread=False)
cur = conn.cursor()
cur.execute("""
CREATE TABLE IF NOT EXISTS users (
    user_id    INTEGER PRIMARY KEY,
    username   TEXT,
    full_name  TEXT,
    joined_at  TEXT
)
""")
cur.execute("""
CREATE TABLE IF NOT EXISTS keys (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id      INTEGER,
    key_code     TEXT,
    product      TEXT,
    price        TEXT,
    status       TEXT DEFAULT 'active',
    purchased_at TEXT
)
""")
cur.execute("""
CREATE TABLE IF NOT EXISTS key_pool (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    key_code   TEXT UNIQUE,
    plan       TEXT,
    product    TEXT,
    expires    TEXT,
    status     TEXT DEFAULT 'available',
    added_at   TEXT,
    sold_to    INTEGER,
    sold_at    TEXT
)
""")
cur.execute("""
CREATE TABLE IF NOT EXISTS orders (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    order_code TEXT,
    user_id    INTEGER,
    username   TEXT,
    full_name  TEXT,
    package    TEXT,
    price      TEXT,
    status     TEXT DEFAULT 'pending',
    created_at TEXT
)
""")
conn.commit()

# ================== CACHE USER ==================
_last_saved_cache: dict[int, float] = {}
CACHE_TTL = 300

def save_user(user):
    now = time.time()
    if user.id in _last_saved_cache and now - _last_saved_cache[user.id] < CACHE_TTL:
        return
    try:
        cur.execute(
            "INSERT OR IGNORE INTO users (user_id, username, full_name, joined_at) VALUES (?,?,?,?)",
            (user.id, user.username or "", user.full_name, datetime.now().strftime("%d/%m/%Y %H:%M")),
        )
        cur.execute(
            "UPDATE users SET username=?, full_name=? WHERE user_id=?",
            (user.username or "", user.full_name, user.id),
        )
        conn.commit()
        _last_saved_cache[user.id] = now
    except Exception as e:
        logging.warning(f"save_user error: {e}")

def get_user_keys(user_id, limit=20):
    cur.execute(
        "SELECT key_code, product, price, status, purchased_at FROM keys WHERE user_id=? ORDER BY id DESC LIMIT ?",
        (user_id, limit),
    )
    return cur.fetchall()

def count_user_keys(user_id):
    cur.execute("SELECT COUNT(*) FROM keys WHERE user_id=?", (user_id,))
    return cur.fetchone()[0]

def gen_order_code():
    return "HDX" + "".join(random.choices(string.digits, k=6))

# ================== LẤY KEY TỪ POOL (XOÁ LUÔN, KHÔNG LẶP) ==================
def pop_key_from_pool(plan_code):
    """
    Lấy 1 key available trong pool và XOÁ HẲN khỏi pool.
    Trả về (key_code, expires) hoặc (None, None) nếu hết key.
    """
    cur.execute(
        "SELECT id, key_code, expires FROM key_pool WHERE plan=? AND status='available' ORDER BY id ASC LIMIT 1",
        (plan_code,),
    )
    row = cur.fetchone()
    if not row:
        return None, None
    cur.execute("DELETE FROM key_pool WHERE id=?", (row[0],))
    conn.commit()
    return row[1], row[2]

def count_pool(plan_code=None):
    if plan_code:
        cur.execute("SELECT COUNT(*) FROM key_pool WHERE plan=? AND status='available'", (plan_code,))
    else:
        cur.execute("SELECT COUNT(*) FROM key_pool WHERE status='available'")
    return cur.fetchone()[0]

def backup_keys_to_json():
    try:
        cur.execute(
            "SELECT key_code, plan, product, expires, status, added_at FROM key_pool"
        )
        rows = cur.fetchall()
        data = {
            "exported_at": datetime.now().isoformat(),
            "count": len(rows),
            "keys": [
                {
                    "key": r[0], "plan": r[1], "product": r[2],
                    "expires": r[3], "status": r[4], "added_at": r[5],
                }
                for r in rows
            ],
        }
        with open(JSON_STORAGE_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logging.warning(f"backup_keys_to_json error: {e}")

# ================== GIAO DIỆN ==================
def welcome_text(first_name: str) -> str:
    safe_name = html.escape(first_name)
    return (
        f"👑 <a href='{WEBSITE}'><b>HUYDAIXU.VN — VIP BOT</b></a> 👑\n"
        "✨ <i>Hệ thống mua key tự động 100%</i> ✨\n\n"
        f"✨ Xin chào <b>{safe_name}</b>!\n\n"
        "🎉 Chào mừng đến với <b>HỆ THỐNG BOT MUA KEY VIP</b>\n"
        f"🔥 <b>HuyDaiXuVn.Site</b> 🔥\n\n"
        "⚡ <b>HƯỚNG DẪN NHANH</b>\n"
        "<blockquote>"
        f"1️⃣ Truy cập {BOT_USERNAME}\n"
        "2️⃣ Gõ /muakey 3d (hoặc bấm Mua Key)\n"
        "3️⃣ Quét QR MB Bank thanh toán\n"
        "4️⃣ Bấm \"TÔI ĐÃ CHUYỂN KHOẢN\"\n"
        "5️⃣ Admin duyệt → nhận Key VIP 💎"
        "</blockquote>\n\n"
        "⚠️ <i>Tối đa 2 thiết bị / key</i>\n"
        "📢 <b>Kênh VIP:</b> @HuyDaiXuVn_Channel\n\n"
        "👇 <b>Chọn mục bên dưới để bắt đầu:</b>"
    )

def main_menu(user_id: int = 0):
    keyboard = [
        [InlineKeyboardButton("🛒 MUA KEY NGAY 💎", callback_data="buy_key")],
        [InlineKeyboardButton("👑 KHO KEY CỦA TÔI", callback_data="my_keys")],
        [
            InlineKeyboardButton("💬 LIÊN HỆ", callback_data="contact"),
            InlineKeyboardButton("👥 NHÓM TELEGRAM", callback_data="group"),
        ],
        [InlineKeyboardButton("📢 KÊNH THÔNG BÁO VIP", url=CHANNEL_LINK)],
        [InlineKeyboardButton("🌐 TRUY CẬP WEBSITE", url=WEBSITE)],
    ]
    if user_id == ADMIN_ID:
        keyboard.append([InlineKeyboardButton("🛠 QUẢN TRỊ ADMIN", callback_data="admin_panel")])
    return InlineKeyboardMarkup(keyboard)

def user_keyboard():
    """Keyboard gửi cho user sau khi duyệt đơn (dưới tin nhắn key)"""
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🌐 Website", url=WEBSITE),
            InlineKeyboardButton("👥 Nhóm TG", url=GROUP_LINK),
        ],
        [
            InlineKeyboardButton("📢 Kênh VIP", url=CHANNEL_LINK),
            InlineKeyboardButton("👑 Kho Key", callback_data="my_keys"),
        ],
    ])

def group_broadcast_keyboard():
    """Keyboard gửi lên GROUP — chỉ 2 nút: Vào Bot + Join Group"""
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🤖 VÀO BOT NGAY", url=BOT_LINK),
            InlineKeyboardButton("👥 JOIN GROUP", url=GROUP_LINK),
        ],
    ])

# ================== /start ==================
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    save_user(user)
    await update.message.reply_text(
        welcome_text(user.first_name),
        parse_mode=ParseMode.HTML,
        reply_markup=main_menu(user.id),
        disable_web_page_preview=True,
    )

# ================== /muakey ==================
async def muakey_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    save_user(user)
    args = context.args
    if not args or args[0].lower() not in PACKAGES:
        text = (
            "🛒 <b>CHỌN GÓI KEY VIP</b>\n\n"
            "<blockquote>"
            "🔥 Key VIP 1 Ngày — 25.000đ\n"
            "💎 Key VIP 3 Ngày — 50.000đ\n"
            "👑 Key VIP 30 Ngày — 100.000đ\n"
            "♾️ Key VIP Vĩnh Viễn — 250.000đ"
            "</blockquote>\n\n"
            "💡 <b>Cách dùng:</b> Gõ <code>/muakey 3d</code> hoặc chọn gói:"
        )
        kb = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🔥 1 Ngày — 25k", callback_data="pkg_1d"),
                InlineKeyboardButton("💎 3 Ngày — 50k", callback_data="pkg_3d"),
            ],
            [
                InlineKeyboardButton("👑 30 Ngày — 100k", callback_data="pkg_1m"),
                InlineKeyboardButton("♾️ Vĩnh Viễn — 250k", callback_data="pkg_vv"),
            ],
            [InlineKeyboardButton("⬅️ QUAY LẠI MENU", callback_data="back")],
        ])
        await update.message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)
        return
    await send_payment_info(update.effective_chat.id, user, args[0].lower(), context)

async def send_payment_info(chat_id: int, user, pkg_code: str, context: ContextTypes.DEFAULT_TYPE) -> bool:
    if pkg_code not in PACKAGES:
        return False
    pkg = PACKAGES[pkg_code]
    memo = f"MUKEY {user.id} {pkg_code.upper()}"
    qr_url = (
        f"https://img.vietqr.io/image/{MB_BANK_CODE}-{MB_STK}-compact2.png"
        f"?amount={pkg['price']}&addInfo={quote(memo)}&accountName={quote(MB_NAME)}"
    )
    caption = (
        f"💳 <b>THANH TOÁN — {pkg['name'].upper()}</b>\n\n"
        "<blockquote>"
        "🏦 Ngân hàng: <b>MB Bank</b>\n"
        f"🔢 STK: <code>{MB_STK}</code>\n"
        f"👤 Chủ TK: <b>{MB_NAME}</b>\n"
        f"💰 Số tiền: <b>{pkg['label']}</b>\n"
        f"📝 Nội dung: <code>{memo}</code>"
        "</blockquote>\n\n"
        "⚠️ <i>Chuyển đúng số tiền & nội dung để duyệt nhanh!</i>\n"
        "👇 Sau khi chuyển khoản, bấm nút bên dưới:"
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ TÔI ĐÃ CHUYỂN KHOẢN", callback_data=f"paid_{pkg_code}")],
        [InlineKeyboardButton("⬅️ QUAY LẠI MENU", callback_data="back")],
    ])

    try:
        await context.bot.send_photo(
            chat_id=chat_id,
            photo=qr_url,
            caption=caption,
            parse_mode=ParseMode.HTML,
            reply_markup=kb,
        )
        return True
    except Exception as e:
        logging.warning(f"send_photo failed: {e}")

    try:
        await context.bot.send_message(
            chat_id=chat_id,
            text=caption + f"\n\n🔗 <b>Link QR:</b> <a href='{qr_url}'>Bấm vào đây để xem QR</a>",
            parse_mode=ParseMode.HTML,
            reply_markup=kb,
            disable_web_page_preview=False,
        )
        return True
    except Exception as e:
        logging.error(f"send_message fallback failed: {e}")
        return False

# ================== CALLBACK HANDLER ==================
async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    try:
        await query.answer()
    except Exception:
        pass
    data = query.data
    user = query.from_user
    save_user(user)

    if data == "buy_key":
        text = (
            "🛒 <b>MUA KEY VIP TỰ ĐỘNG</b>\n\n"
            "<blockquote>"
            "🔥 Key VIP 1 Ngày — 25.000đ\n"
            "💎 Key VIP 3 Ngày — 50.000đ\n"
            "👑 Key VIP 30 Ngày — 100.000đ\n"
            "♾️ Key VIP Vĩnh Viễn — 250.000đ"
            "</blockquote>\n\n"
            "👇 <b>Chọn gói bạn muốn mua:</b>"
        )
        kb = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🔥 1 Ngày — 25k", callback_data="pkg_1d"),
                InlineKeyboardButton("💎 3 Ngày — 50k", callback_data="pkg_3d"),
            ],
            [
                InlineKeyboardButton("👑 30 Ngày — 100k", callback_data="pkg_1m"),
                InlineKeyboardButton("♾️ Vĩnh Viễn — 250k", callback_data="pkg_vv"),
            ],
            [InlineKeyboardButton("⬅️ QUAY LẠI MENU", callback_data="back")],
        ])
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)

    elif data.startswith("pkg_"):
        pkg_code = data.replace("pkg_", "")
        if pkg_code not in PACKAGES:
            await query.answer("Gói không hợp lệ!", show_alert=True)
            return
        ok = await send_payment_info(user.id, user, pkg_code, context)
        if ok:
            try:
                await query.message.delete()
            except Exception:
                pass
        else:
            try:
                await query.edit_message_text(
                    "⚠️ <b>Không thể tạo QR lúc này!</b>\n\n"
                    "<blockquote>Vui lòng thử lại sau ít giây, hoặc liên hệ Admin.</blockquote>",
                    parse_mode=ParseMode.HTML,
                    reply_markup=InlineKeyboardMarkup([
                        [InlineKeyboardButton("🔄 THỬ LẠI", callback_data=f"pkg_{pkg_code}")],
                        [InlineKeyboardButton("⬅️ QUAY LẠI MENU", callback_data="back")],
                    ]),
                )
            except Exception:
                pass

    elif data.startswith("paid_"):
        pkg_code = data.replace("paid_", "")
        if pkg_code not in PACKAGES:
            await query.answer("Gói không hợp lệ!", show_alert=True)
            return
        context.user_data["pending_pkg"] = pkg_code
        pkg = PACKAGES[pkg_code]
        try:
            await query.edit_message_caption(
                caption=(
                    "📸 <b>GỬI ẢNH BILL CHUYỂN KHOẢN</b>\n\n"
                    "<blockquote>"
                    f"📦 Gói: <b>{pkg['name']}</b>\n"
                    f"💰 Giá: <b>{pkg['label']}</b>"
                    "</blockquote>\n\n"
                    "👇 Hãy gửi <b>ảnh chụp màn hình chuyển khoản</b> vào chat này để Admin duyệt!"
                ),
                parse_mode=ParseMode.HTML,
            )
        except Exception:
            await query.edit_message_text(
                "📸 <b>GỬI ẢNH BILL CHUYỂN KHOẢN</b>\n\n"
                "<blockquote>"
                f"📦 Gói: <b>{pkg['name']}</b>\n"
                f"💰 Giá: <b>{pkg['label']}</b>"
                "</blockquote>\n\n"
                "👇 Gửi ảnh bill vào chat này để Admin duyệt!",
                parse_mode=ParseMode.HTML,
            )

    elif data == "my_keys":
        total = count_user_keys(user.id)
        keys = get_user_keys(user.id, limit=20)
        if not keys:
            text = (
                "👑 <b>KHO KEY CỦA TÔI</b>\n\n"
                "😢 <b>Bạn chưa có Key VIP nào!</b>\n\n"
                "<blockquote>"
                "💡 Hãy mua Key VIP đầu tiên để trải nghiệm ngay hôm nay.\n"
                "⚡ Giao key tức thì — Hỗ trợ 24/7"
                "</blockquote>"
            )
        else:
            lines = [f"👑 <b>KHO KEY CỦA TÔI</b> ({total} key)\n"]
            for i, (code, product, price, status, date) in enumerate(keys, 1):
                icon = "🟢" if status == "active" else "🔴"
                lines.append(
                    f"🔑 <b>{product}</b>\n"
                    "<blockquote>"
                    f"Mã Key: <code>{code}</code>\n"
                    f"Giá: {price} • Ngày mua: {date}\n"
                    f"Trạng thái: {icon} <b>{status.upper()}</b>"
                    "</blockquote>"
                )
            if total > 20:
                lines.append(f"<i>... và {total - 20} key khác</i>")
            text = "\n".join(lines)

        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("🛒 MUA THÊM KEY", callback_data="buy_key")],
            [InlineKeyboardButton("⬅️ QUAY LẠI MENU", callback_data="back")],
        ])
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)

    elif data == "contact":
        text = (
            "💬 <b>LIÊN HỆ HỖ TRỢ</b>\n\n"
            "<blockquote>"
            f"👨‍💼 Admin: {SUPPORT_USER}\n"
            f"🌐 Website: {WEBSITE}\n"
            "📧 Email: support@huyDaixuVn.site\n"
            "⏰ Thời gian hỗ trợ: 24/7"
            "</blockquote>\n\n"
            "💡 <i>Mô tả rõ vấn đề + gửi ảnh lỗi để được hỗ trợ nhanh nhất!</i>"
        )
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("📩 CHAT ADMIN", url=f"tg://user?id={ADMIN_ID}")],
            [InlineKeyboardButton("🌐 WEBSITE", url=WEBSITE)],
            [InlineKeyboardButton("⬅️ QUAY LẠI MENU", callback_data="back")],
        ])
        await query.edit_message_text(
            text, parse_mode=ParseMode.HTML, reply_markup=kb, disable_web_page_preview=True
        )

    elif data == "group":
        text = (
            "👥 <b>NHÓM TELEGRAM CỘNG ĐỒNG</b>\n\n"
            "<blockquote>"
            "💬 Giao lưu — Học hỏi — Chia sẻ kinh nghiệm\n"
            "🎁 Nhận ưu đãi độc quyền hàng tuần\n"
            "📢 Cập nhật tính năng mới sớm nhất\n"
            "🤝 Kết nối hàng ngàn thành viên VIP"
            "</blockquote>\n\n"
            "👇 <b>Bấm nút bên dưới để tham gia ngay:</b>"
        )
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("👥 THAM GIA NHÓM NGAY", url=GROUP_LINK)],
            [InlineKeyboardButton("⬅️ QUAY LẠI MENU", callback_data="back")],
        ])
        await query.edit_message_text(
            text, parse_mode=ParseMode.HTML, reply_markup=kb, disable_web_page_preview=True
        )

    elif data == "admin_panel":
        if user.id != ADMIN_ID:
            return
        cur.execute("SELECT COUNT(*) FROM users"); u = cur.fetchone()[0]
        avail = count_pool()
        cur.execute("SELECT COUNT(*) FROM orders WHERE status='pending'"); pend = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM keys"); sold = cur.fetchone()[0]
        text = (
            "🛠 <b>BẢNG ĐIỀU KHIỂN ADMIN</b>\n\n"
            "<blockquote>"
            f"👥 Tổng users: <b>{u}</b>\n"
            f"📦 Key còn trong kho: <b>{avail}</b>\n"
            f"🔑 Key đã bán: <b>{sold}</b>\n"
            f"⏳ Đơn chờ duyệt: <b>{pend}</b>"
            "</blockquote>\n\n"
            "📤 <b>NẠP KEY HÀNG LOẠT:</b>\n"
            "Gửi file <code>.json</code> vào chat → <b>Reply</b> file đó với lệnh:\n"
            "<blockquote>"
            "/up 1d — Key 1 ngày\n"
            "/up 3d — Key 3 ngày\n"
            "/up 1m — Key 30 ngày\n"
            "/up vv — Key vĩnh viễn"
            "</blockquote>"
        )
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("🔄 XEM KHO KEY", callback_data="admin_view_pool")],
            [InlineKeyboardButton("⬅️ QUAY LẠI MENU", callback_data="back")],
        ])
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)

    elif data == "admin_view_pool":
        if user.id != ADMIN_ID:
            return
        cur.execute("SELECT plan, COUNT(*) FROM key_pool WHERE status='available' GROUP BY plan")
        rows = cur.fetchall()
        if not rows:
            text = "📦 <b>KHO KEY TRỐNG!</b>\n\nHãy upload file JSON và reply /up để nạp key."
        else:
            lines = ["📦 <b>KHO KEY HIỆN CÓ</b>\n"]
            for plan, cnt in rows:
                pname = PACKAGES.get(plan, {}).get("name", plan)
                lines.append(f"<blockquote>• <b>{pname}</b>: {cnt} key</blockquote>")
            text = "\n".join(lines)
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ QUAY LẠI", callback_data="admin_panel")]])
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)

    # ============ ✅ ADMIN DUYỆT ĐƠN ============
    elif data.startswith("approve_"):
        if user.id != ADMIN_ID:
            await query.answer("Bạn không có quyền!", show_alert=True)
            return
        try:
            order_id = int(data.replace("approve_", ""))
        except ValueError:
            return

        cur.execute(
            "SELECT user_id, username, full_name, package, price, created_at, order_code, status "
            "FROM orders WHERE id=?",
            (order_id,),
        )
        row = cur.fetchone()
        if not row:
            await query.answer("Đơn không tồn tại!", show_alert=True)
            return
        uid, uname, fullname, pkg_name, price, created_at, order_code, ostatus = row

        # ⚠️ Chống duyệt trùng
        if ostatus != "pending":
            await query.answer(f"Đơn này đã được xử lý rồi ({ostatus})!", show_alert=True)
            return

        # Xác định plan_code
        plan_code = None
        for code, p in PACKAGES.items():
            if p["name"] == pkg_name:
                plan_code = code
                break
        if not plan_code:
            await query.answer("Không xác định được gói!", show_alert=True)
            return

        # ⚠️ Lấy key từ pool (XOÁ HẲN sau khi lấy)
        key_code, expires = pop_key_from_pool(plan_code)
        if not key_code:
            # 🚨 HẾT KEY — báo admin rõ ràng, KHÔNG cập nhật đơn
            await query.answer("❌ HẾT KEY GÓI NÀY TRONG KHO!", show_alert=True)
            try:
                await context.bot.send_message(
                    ADMIN_ID,
                    f"⚠️ <b>HẾT KEY GÓI {pkg_name}!</b>\n\n"
                    "<blockquote>"
                    f"Đơn #<b>{order_id}</b> ({order_code}) chưa được duyệt.\n"
                    f"Vui lòng nạp thêm key bằng lệnh <code>/up {plan_code}</code> "
                    "rồi bấm duyệt lại."
                    "</blockquote>",
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                pass
            return

        # ✅ Có key → ghi nhận & cập nhật DB
        now = datetime.now().strftime("%d/%m/%Y %H:%M")
        cur.execute(
            "INSERT INTO keys (user_id, key_code, product, price, purchased_at) VALUES (?,?,?,?,?)",
            (uid, key_code, pkg_name, price, now),
        )
        cur.execute("UPDATE orders SET status='approved' WHERE id=?", (order_id,))
        conn.commit()
        backup_keys_to_json()

        # Gửi key cho user
        try:
            await context.bot.send_message(
                uid,
                "🎉 <b>THANH TOÁN ĐƯỢC DUYỆT!</b>\n\n"
                "<blockquote>"
                f"📦 Sản phẩm: <b>{pkg_name}</b>\n"
                f"💰 Giá: <b>{price}</b>\n"
                f"🔐 Key VIP: <code>{key_code}</code>\n"
                f"📅 Hạn sử dụng: {expires}\n"
                f"🕒 Ngày cấp: {now}"
                "</blockquote>\n\n"
                "⚠️ <i>Tối đa 2 thiết bị / key. Không chia sẻ key cho người khác!</i>\n\n"
                "Cảm ơn bạn đã tin tưởng <b>HuyDaiXuVn.Site</b> 💎",
                parse_mode=ParseMode.HTML,
                reply_markup=user_keyboard(),
            )
        except Exception as e:
            logging.warning(f"Gửi key cho user {uid} lỗi: {e}")

        # Broadcast lên Group — CHỈ 2 nút: Vào Bot + Join Group
        if GROUP_ID:
            user_display = f"@{uname}" if uname else html.escape(fullname or str(uid))
            broadcast_text = (
                "🔥 <b>HuyDaiXuVn.Site • Mua Key Thành Công</b>\n"
                "━━━━━━━━━━━━━━━━\n"
                f"👤 <b>Tài khoản:</b> {user_display}\n"
                f"💵 <b>Số tiền:</b> +{price}\n"
                f"🔑 <b>Mã đơn:</b> {order_code or f'HDX{order_id:06d}'}\n"
                "📊 <b>Hình thức:</b> Bank\n"
                f"⏳ <b>Thời gian:</b> {now}\n"
                "✅ <b>Trạng thái:</b> Đã xử lí\n"
                "🌐 <b>Web:</b> HuyDaiXuVn.site"
            )
            try:
                await context.bot.send_message(
                    GROUP_ID,
                    broadcast_text,
                    parse_mode=ParseMode.HTML,
                    reply_markup=group_broadcast_keyboard(),
                    disable_web_page_preview=True,
                )
            except Exception as e:
                logging.warning(f"Group broadcast failed: {e}")

        # Cập nhật tin nhắn bill của admin
        try:
            await query.edit_message_caption(
                caption=f"✅ <b>ĐÃ DUYỆT ĐƠN #{order_id}</b>\n\n🔐 Key: <code>{key_code}</code>",
                parse_mode=ParseMode.HTML,
            )
        except Exception:
            try:
                await query.edit_message_text(
                    f"✅ <b>ĐÃ DUYỆT ĐƠN #{order_id}</b>\n\n🔐 Key: <code>{key_code}</code>",
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                pass

    # ============ ❌ ADMIN TỪ CHỐI ============
    elif data.startswith("reject_"):
        if user.id != ADMIN_ID:
            await query.answer("Bạn không có quyền!", show_alert=True)
            return
        try:
            order_id = int(data.replace("reject_", ""))
        except ValueError:
            return

        cur.execute("SELECT user_id, status FROM orders WHERE id=?", (order_id,))
        row = cur.fetchone()
        if not row:
            await query.answer("Đơn không tồn tại!", show_alert=True)
            return
        uid_r, ostatus = row
        if ostatus != "pending":
            await query.answer(f"Đơn này đã được xử lý rồi ({ostatus})!", show_alert=True)
            return

        cur.execute("UPDATE orders SET status='rejected' WHERE id=?", (order_id,))
        conn.commit()

        try:
            await context.bot.send_message(
                uid_r,
                "❌ <b>Đơn hàng bị từ chối!</b>\n\n"
                "<blockquote>Vui lòng kiểm tra lại chuyển khoản hoặc liên hệ Admin để được hỗ trợ.</blockquote>",
                parse_mode=ParseMode.HTML,
            )
        except Exception:
            pass

        try:
            await query.edit_message_caption(
                caption=f"❌ <b>ĐÃ TỪ CHỐI ĐƠN #{order_id}</b>", parse_mode=ParseMode.HTML
            )
        except Exception:
            try:
                await query.edit_message_text(
                    f"❌ <b>ĐÃ TỪ CHỐI ĐƠN #{order_id}</b>", parse_mode=ParseMode.HTML
                )
            except Exception:
                pass

    elif data == "back":
        await query.edit_message_text(
            welcome_text(user.first_name),
            parse_mode=ParseMode.HTML,
            reply_markup=main_menu(user.id),
            disable_web_page_preview=True,
        )

# ================== NHẬN ẢNH BILL ==================
async def receive_bill(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    pkg_code = context.user_data.get("pending_pkg")
    if not pkg_code or pkg_code not in PACKAGES:
        return
    pkg = PACKAGES[pkg_code]
    now = datetime.now().strftime("%d/%m/%Y %H:%M")
    order_code = gen_order_code()
    cur.execute(
        "INSERT INTO orders (order_code, user_id, username, full_name, package, price, created_at) VALUES (?,?,?,?,?,?,?)",
        (order_code, user.id, user.username or "", user.full_name, pkg["name"], pkg["label"], now),
    )
    order_id = cur.lastrowid
    conn.commit()
    context.user_data.pop("pending_pkg", None)

    await update.message.reply_text(
        "⏳ <b>ĐÃ GỬI BILL ĐẾN ADMIN!</b>\n\n"
        "<blockquote>Vui lòng chờ trong giây lát, Admin sẽ duyệt và cấp Key VIP cho bạn ngay.</blockquote>",
        parse_mode=ParseMode.HTML,
    )

    admin_text = (
        f"🔔 <b>ĐƠN HÀNG MỚI #{order_id} ({order_code})</b>\n\n"
        "<blockquote>"
        f"👤 User: <a href='tg://user?id={user.id}'>{html.escape(user.full_name)}</a>\n"
        f"🆔 ID: <code>{user.id}</code>\n"
        f"📦 Gói: <b>{pkg['name']}</b>\n"
        f"💰 Giá: <b>{pkg['label']}</b>\n"
        f"🕒 Thời gian: {now}"
        "</blockquote>"
    )
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("✅ DUYỆT & CẤP KEY", callback_data=f"approve_{order_id}"),
            InlineKeyboardButton("❌ TỪ CHỐI", callback_data=f"reject_{order_id}"),
        ],
    ])

    try:
        if update.message.photo:
            await context.bot.send_photo(
                ADMIN_ID,
                update.message.photo[-1].file_id,
                caption=admin_text,
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
            )
        elif update.message.document:
            await context.bot.send_document(
                ADMIN_ID,
                update.message.document.file_id,
                caption=admin_text,
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
            )
        else:
            await context.bot.send_message(ADMIN_ID, admin_text, parse_mode=ParseMode.HTML, reply_markup=kb)
    except Exception as e:
        logging.warning(f"Gửi bill cho admin lỗi: {e}")
        try:
            await context.bot.send_message(ADMIN_ID, admin_text, parse_mode=ParseMode.HTML, reply_markup=kb)
        except Exception:
            pass

# ================== ADMIN /up ==================
async def up_keys_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID:
        return
    msg = update.message
    if not msg.reply_to_message or not msg.reply_to_message.document:
        await msg.reply_text(
            "⚠️ <b>HƯỚNG DẪN DÙNG /up</b>\n\n"
            "<blockquote>"
            "1️⃣ Gửi file .json chứa keys vào chat\n"
            "2️⃣ Reply (trả lời) vào file đó\n"
            "3️⃣ Gõ: /up 1d | /up 3d | /up 1m | /up vv"
            "</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    args = context.args
    if not args or args[0].lower() not in PACKAGES:
        await msg.reply_text(
            "❌ <b>Thiếu loại gói!</b>\n\n"
            "<blockquote>Dùng: /up 1d | /up 3d | /up 1m | /up vv</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    plan_code = args[0].lower()
    product_name = PACKAGES[plan_code]["name"]
    doc = msg.reply_to_message.document
    if not doc.file_name.lower().endswith(".json"):
        await msg.reply_text("❌ File phải có định dạng <code>.json</code>", parse_mode=ParseMode.HTML)
        return

    status_msg = await msg.reply_text("⏳ Đang đọc file JSON & nạp key vào kho...")
    try:
        tg_file = await context.bot.get_file(doc.file_id)
        local_path = f"upload_{doc.file_id}.json"
        await tg_file.download_to_drive(local_path)

        with open(local_path, "r", encoding="utf-8") as f:
            data = json.load(f)

        items = []
        if isinstance(data, dict):
            if "keys" in data and isinstance(data["keys"], list):
                items = data["keys"]
            elif "key" in data:
                items = [data]
        elif isinstance(data, list):
            items = data

        if not items:
            await status_msg.edit_text("❌ Không tìm thấy danh sách key trong file JSON!")
            os.remove(local_path)
            return

        added = 0
        skipped = 0
        now = datetime.now().strftime("%d/%m/%Y %H:%M")
        for it in items:
            key_code = None
            expires = "Không giới hạn"
            if isinstance(it, dict):
                key_code = it.get("key") or it.get("key_code") or it.get("code")
                expires = it.get("expires") or "Không giới hạn"
            elif isinstance(it, str):
                key_code = it.strip()
            if not key_code:
                skipped += 1
                continue
            try:
                cur.execute(
                    "INSERT INTO key_pool (key_code, plan, product, expires, status, added_at) VALUES (?,?,?,?,?,?)",
                    (key_code, plan_code, product_name, expires, "available", now),
                )
                added += 1
            except sqlite3.IntegrityError:
                skipped += 1
        conn.commit()
        backup_keys_to_json()
        try:
            os.remove(local_path)
        except Exception:
            pass

        await status_msg.edit_text(
            "✅ <b>NẠP KEY THÀNH CÔNG!</b>\n\n"
            "<blockquote>"
            f"📦 Gói: <b>{product_name}</b>\n"
            f"➕ Đã thêm: <b>{added}</b> key\n"
            f"⏭ Bỏ qua (trùng/lỗi): <b>{skipped}</b>\n"
            f"💾 Đã backup ra: <code>{JSON_STORAGE_FILE}</code>"
            "</blockquote>",
            parse_mode=ParseMode.HTML,
        )
    except Exception as e:
        await status_msg.edit_text(f"❌ Lỗi xử lý JSON: {e}")

# ================== ADMIN /addkey, /stats, /help ==================
async def addkey_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID:
        return
    try:
        text = update.message.text.replace("/addkey", "").strip()
        parts = [p.strip() for p in text.split("|")]
        if len(parts) < 4:
            raise ValueError("Thiếu tham số")
        uid = int(parts[0])
        product = parts[1]
        price = parts[2]
        key_code = parts[3]
        now = datetime.now().strftime("%d/%m/%Y %H:%M")
        cur.execute(
            "INSERT INTO keys (user_id, key_code, product, price, purchased_at) VALUES (?,?,?,?,?)",
            (uid, key_code, product, price, now),
        )
        conn.commit()
        await update.message.reply_text(
            "✅ <b>Đã cấp key!</b>\n\n"
            f"<blockquote>👤 User: <code>{uid}</code>\n"
            f"📦 {product} | 💰 {price}\n"
            f"🔐 <code>{key_code}</code></blockquote>",
            parse_mode=ParseMode.HTML,
        )
        try:
            await context.bot.send_message(
                uid,
                "🎁 <b>BẠN ĐÃ NHẬN KEY VIP!</b>\n\n"
                f"<blockquote>📦 {product}\n💰 {price}\n🔐 <code>{key_code}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
        except Exception:
            pass
    except Exception as e:
        await update.message.reply_text(
            f"❌ Lỗi: {e}\n<i>Dùng: /addkey uid|Tên gói|Giá|Mã key</i>",
            parse_mode=ParseMode.HTML,
        )

async def stats_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID:
        return
    cur.execute("SELECT COUNT(*) FROM users"); u = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM keys"); k = cur.fetchone()[0]
    avail = count_pool()
    cur.execute("SELECT COUNT(*) FROM orders WHERE status='pending'"); o = cur.fetchone()[0]
    await update.message.reply_text(
        "📊 <b>THỐNG KÊ HỆ THỐNG</b>\n\n"
        f"<blockquote>👥 Users: <b>{u}</b>\n"
        f"🔑 Keys đã bán: <b>{k}</b>\n"
        f"📦 Key còn trong kho: <b>{avail}</b>\n"
        f"⏳ Đơn chờ duyệt: <b>{o}</b></blockquote>",
        parse_mode=ParseMode.HTML,
    )

async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "📖 <b>HƯỚNG DẪN SỬ DỤNG</b>\n\n"
        "<blockquote>"
        "/start — Mở menu bot\n"
        "/muakey 3d — Mua key 3 ngày\n"
        "Hỗ trợ gói: 1d, 3d, 1m, vv"
        "</blockquote>",
        parse_mode=ParseMode.HTML,
    )

# ================== ERROR HANDLER ==================
async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    err = context.error
    if isinstance(err, Conflict):
        logging.warning("⚠️ Conflict detected - bỏ qua (instance cũ đang tắt dần)")
        return
    logging.error(f"Unhandled error: {err}", exc_info=err)

# ================== WEB SERVER & AUTO PING ==================
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path in ("/", "/health", "/ping"):
            body = (
                "<!DOCTYPE html><html lang='vi'><head>"
                "<meta charset='utf-8'>"
                "<meta name='viewport' content='width=device-width,initial-scale=1'>"
                "<title>HuyDaiXuVn.Site Bot</title>"
                "</head>"
                "<body style='margin:0;font-family:Arial,sans-serif;text-align:center;"
                "padding:60px 20px;background:linear-gradient(135deg,#667eea 0%,#764ba2 100%);"
                "color:#fff;min-height:100vh;'>"
                "<h1 style='font-size:2.5em;margin-bottom:10px;'>🚀 HuyDaiXuVn.Site Bot</h1>"
                "<h2 style='color:#ffe066;font-weight:400;'>✅ Bot đang hoạt động 24/7</h2>"
                "<p style='margin-top:30px;font-size:1.1em;'>"
                f"🕒 <b>{datetime.now().strftime('%d/%m/%Y %H:%M:%S')}</b></p>"
                f"<p>🌐 <a href='{WEBSITE}' style='color:#ffe066;text-decoration:none;font-weight:bold;'>{WEBSITE}</a></p>"
                "<p style='margin-top:40px;opacity:0.8;font-size:0.9em;'>"
                "💎 Hệ thống mua key tự động 100%</p>"
                "</body></html>"
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error":"not found"}')

    def log_message(self, *args):
        pass

def start_http_server():
    try:
        server = HTTPServer(("0.0.0.0", PORT), HealthHandler)
        print(f"🌐 HTTP Health Server: http://0.0.0.0:{PORT}/")
        server.serve_forever()
    except OSError as e:
        print(f"⚠️ Không thể mở cổng {PORT}: {e}")

async def auto_ping_task():
    await asyncio.sleep(15)
    target = SELF_URL or f"http://127.0.0.1:{PORT}/"
    print(f"🔄 Auto-ping → {target} (mỗi {PING_INTERVAL}s)")
    async with httpx.AsyncClient(timeout=10) as client:
        while True:
            try:
                r = await client.get(target)
                print(f"✅ [{datetime.now().strftime('%H:%M:%S')}] Ping → {r.status_code}")
            except Exception as e:
                print(f"⚠️ Ping lỗi: {e}")
            await asyncio.sleep(PING_INTERVAL)

# ================== MAIN ==================
def main():
    threading.Thread(target=start_http_server, daemon=True).start()

    async def post_init(application):
        try:
            await application.bot.delete_webhook(drop_pending_updates=False)
            print("✅ Đã xoá webhook cũ (nếu có)")
        except Exception as e:
            print(f"⚠️ Không xoá được webhook: {e}")
        asyncio.create_task(auto_ping_task())

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .concurrent_updates(True)
        .read_timeout(30)
        .connect_timeout(10)
        .write_timeout(30)
        .pool_timeout(10)
        .build()
    )

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("muakey", muakey_cmd))
    app.add_handler(CommandHandler("addkey", addkey_cmd))
    app.add_handler(CommandHandler("stats", stats_cmd))
    app.add_handler(CommandHandler("up", up_keys_cmd))
    app.add_handler(CallbackQueryHandler(button_handler))
    app.add_handler(MessageHandler(filters.PHOTO | filters.Document.ALL, receive_bill))
    app.add_error_handler(error_handler)

    print("✅ Bot HuyDaiXuVn.Site đã sẵn sàng!")
    print(f"🌐 Health check: http://localhost:{PORT}/")
    app.run_polling(
        allowed_updates=["message", "callback_query"],
        drop_pending_updates=False,
        poll_interval=0.0,
        timeout=10,
    )

if __name__ == "__main__":
    main()