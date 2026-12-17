"""HDX VIP Bot — Clean & Fast version"""
import asyncio
import json
import logging
import os
import secrets
import sqlite3
import threading
from datetime import datetime, timedelta
from urllib.parse import quote

import httpx
from flask import Flask

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, CallbackQueryHandler,
    MessageHandler, ContextTypes, filters,
)

# Giảm spam log của Flask
logging.getLogger("werkzeug").setLevel(logging.WARNING)

# ══════════════════════ CẤU HÌNH ══════════════════════
BOT_TOKEN       = "9282620871:AAHHNc4nVBVgkOGYKS__T4hSlc0Qw-wUkqY"
ADMIN_ID        = 8363711905
ADMIN_USERNAME  = "HuyDaiXuVn"
SUPPORT_CHANNEL = "HuyDaiXuVn_Channel"
CHANNEL_ID      = -1005823097948

BANK_ID      = "970422"                    # MB Bank
BANK_ACCOUNT = "101072011"
ACCOUNT_NAME = "NGUYEN VAN GIA HUY"
WEBSITE      = "HuyDaiXuVn.Site"
MAX_DEVICES  = 2
DB_FILE      = "keys.db"

KEEP_ALIVE_INTERVAL = 600

PLANS = {
    "1d":      {"name": "1 Ngày",     "days": 1,    "price": 20_000},
    "3d":      {"name": "3 Ngày",     "days": 3,    "price": 50_000},
    "7d":      {"name": "7 Ngày",     "days": 7,    "price": 100_000},
    "1m":      {"name": "1 Tháng",    "days": 30,   "price": 300_000},
    "1y":      {"name": "1 Năm",      "days": 365,  "price": 1_000_000},
    "forever": {"name": "Vĩnh Viễn",  "days": -1,   "price": 3_000_000},
}

logging.basicConfig(format="%(asctime)s | %(levelname)s | %(message)s", level=logging.INFO)
logger = logging.getLogger(__name__)


# ══════════════ DATABASE ══════════════
def db():
    c = sqlite3.connect(DB_FILE)
    c.row_factory = sqlite3.Row
    return c


def init_db():
    c = db()
    c.executescript("""
        CREATE TABLE IF NOT EXISTS key_pool (
            key         TEXT PRIMARY KEY,
            plan        TEXT NOT NULL,
            hash        TEXT DEFAULT '',
            label       TEXT DEFAULT '',
            used        INTEGER DEFAULT 0,
            used_by     INTEGER,
            used_at     TEXT,
            expires_at  TEXT,
            created_at  TEXT
        );
        CREATE TABLE IF NOT EXISTS orders (
            order_id    TEXT PRIMARY KEY,
            user_id     INTEGER,
            username    TEXT,
            first_name  TEXT,
            plan        TEXT,
            amount      INTEGER,
            status      TEXT DEFAULT 'pending_payment',
            key         TEXT,
            created_at  TEXT,
            updated_at  TEXT
        );
    """)
    c.commit(); c.close()


def pool_count(plan):
    c = db()
    n = c.execute("SELECT COUNT(*) FROM key_pool WHERE used=0 AND plan=?", (plan,)).fetchone()[0]
    c.close()
    return n


def pool_stats_dict():
    c = db()
    rows = c.execute(
        "SELECT plan, COUNT(*) FROM key_pool WHERE used=0 GROUP BY plan"
    ).fetchall()
    c.close()
    return {r[0]: r[1] for r in rows}


def pool_stats():
    c = db()
    rows = c.execute(
        "SELECT plan, SUM(used=0) AS available, SUM(used=1) AS sold FROM key_pool GROUP BY plan"
    ).fetchall()
    c.close()
    return rows


# ══════════════ FLASK WEB SERVER ══════════════
flask_app = Flask(__name__)


@flask_app.route("/")
@flask_app.route("/health")
@flask_app.route("/ping")
def health():
    return f"🤖 HDX VIP Bot ONLINE — {datetime.now().strftime('%H:%M:%S %d/%m/%Y')}", 200


def start_flask():
    def _run():
        try:
            port = int(os.getenv("PORT", 8080))
            logger.info(f"🌐 Flask on port {port}")
            flask_app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False, threaded=True)
        except Exception as e:
            logger.error(f"Flask error: {e}")

    threading.Thread(target=_run, daemon=True, name="Flask").start()


# ══════════════ AUTO PING ══════════════
async def keep_alive_loop():
    url = os.getenv("RENDER_EXTERNAL_URL") or os.getenv("SELF_URL")
    if not url:
        logger.info("💡 No RENDER_EXTERNAL_URL → skip self-ping")
        return
    logger.info(f"🔁 Self-ping {url} every {KEEP_ALIVE_INTERVAL}s")
    async with httpx.AsyncClient() as client:
        while True:
            try:
                await asyncio.sleep(KEEP_ALIVE_INTERVAL)
                r = await client.get(url.rstrip("/") + "/health", timeout=30)
                logger.info(f"🔁 Ping OK: {r.status_code}")
            except Exception as e:
                logger.warning(f"Ping error: {e}")


async def post_init(application):
    asyncio.create_task(keep_alive_loop())


# ══════════════ UI HELPERS ══════════════
def start_text(user):
    return (
        f"👋 Xin chào <b>{user.first_name}</b>!\n\n"
        f"🎉 Chào mừng đến với <b>{WEBSITE}</b>\n\n"
        f"💎 Bot bán key tự động 24/7\n"
        f"⚡ Giao key ngay sau thanh toán\n"
        f"📱 Tối đa <b>{MAX_DEVICES}</b> thiết bị / key\n\n"
        f"👇 <b>Chọn mục bên dưới:</b>"
    )


def main_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🛒 Mua Key", callback_data="show_plans")],
        [InlineKeyboardButton("👑 Key của tôi", callback_data="mykeys_btn")],
        [InlineKeyboardButton("📖 Hướng dẫn", callback_data="guide")],
        [InlineKeyboardButton("📞 Hỗ trợ", callback_data="support")],
        [InlineKeyboardButton("📢 Kênh VIP", url=f"https://t.me/{SUPPORT_CHANNEL}")],
    ])


def plans_text(stats: dict):
    lines = ["💎 <b>BẢNG GIÁ KEY</b>", ""]
    for code, info in PLANS.items():
        count = stats.get(code, 0)
        status = "✅" if count > 0 else "❌ Hết"
        lines.append(f"• <b>{info['name']}</b> — {info['price']:,}đ  {status}")
    lines.append("")
    lines.append("👇 <b>Chọn gói để mua:</b>")
    return "\n".join(lines)


def plans_menu(stats: dict):
    kb = []
    for code, info in PLANS.items():
        count = stats.get(code, 0)
        icon = "✅" if count > 0 else "❌"
        kb.append([InlineKeyboardButton(
            f"{icon} {info['name']} — {info['price']:,}đ",
            callback_data=f"buy_{code}"
        )])
    kb.append([InlineKeyboardButton("⬅️ Quay lại", callback_data="back")])
    return InlineKeyboardMarkup(kb)


async def safe_edit_or_send(q, text, kb=None):
    """Edit text message; nếu message là photo → gửi tin mới."""
    try:
        await q.edit_message_text(text, parse_mode="HTML", reply_markup=kb)
        return True
    except Exception as e:
        logger.warning(f"Edit failed (fallback to send): {e}")
    try:
        await q.message.chat.send_message(text, parse_mode="HTML", reply_markup=kb)
        return True
    except Exception as e:
        logger.error(f"Send also failed: {e}")
        return False


# ══════════════ /start ══════════════
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        start_text(update.effective_user),
        parse_mode="HTML",
        reply_markup=main_menu()
    )


# ══════════════ /muakey ══════════════
async def muakey(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        stats = pool_stats_dict()
        await update.message.reply_text(
            plans_text(stats), parse_mode="HTML", reply_markup=plans_menu(stats)
        )
        return

    plan_code = context.args[0].lower()
    if plan_code not in PLANS:
        await update.message.reply_text(
            "❌ Gói không hợp lệ.\nCác gói: " + ", ".join(f"<code>{c}</code>" for c in PLANS),
            parse_mode="HTML"
        )
        return

    if pool_count(plan_code) == 0:
        await update.message.reply_text(
            f"⚠️ <b>Gói {PLANS[plan_code]['name']} tạm hết key!</b>\n\n"
            f"👉 Chọn gói khác: /muakey\n"
            f"📞 Hỗ trợ: @{ADMIN_USERNAME}",
            parse_mode="HTML"
        )
        return

    await create_order(update.message.chat, update.effective_user, plan_code)


# ══════════════ TẠO ĐƠN ══════════════
async def create_order(chat, user, plan_code):
    plan = PLANS[plan_code]
    order_code = "HDX" + secrets.token_hex(4).upper()
    amount = plan["price"]

    c = db()
    c.execute(
        "INSERT INTO orders (order_id,user_id,username,first_name,plan,amount,status,created_at) "
        "VALUES (?,?,?,?,?,?,'pending_payment',?)",
        (order_code, user.id, user.username or "", user.first_name,
         plan_code, amount, datetime.now().isoformat())
    )
    c.commit(); c.close()

    qr_url = (
        f"https://img.vietqr.io/image/{BANK_ID}-{BANK_ACCOUNT}-compact2.png"
        f"?amount={amount}&addInfo={quote(order_code)}&accountName={quote(ACCOUNT_NAME)}"
    )

    caption = (
        f"🧾 <b>Đơn #{order_code}</b>\n"
        f"📦 Gói: <b>{plan['name']}</b>\n"
        f"💰 Số tiền: <b>{amount:,}đ</b>\n\n"
        f"🏦 <b>MB Bank</b>\n"
        f"💳 STK: <code>{BANK_ACCOUNT}</code>\n"
        f"👤 <b>{ACCOUNT_NAME}</b>\n"
        f"📝 Nội dung CK: <code>{order_code}</code>\n\n"
        f"⚠️ Nhập <b>ĐÚNG</b> nội dung CK.\n"
        f"Chuyển khoản xong → bấm nút bên dưới 👇"
    )

    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ TÔI ĐÃ CHUYỂN KHOẢN", callback_data=f"paid_{order_code}")],
        [InlineKeyboardButton("❌ Hủy đơn", callback_data=f"cancel_{order_code}")],
    ])

    await chat.send_photo(photo=qr_url, caption=caption, parse_mode="HTML", reply_markup=kb)


# ══════════════ CALLBACK: ĐÃ CK ══════════════
async def handle_paid(q, user, order_code):
    c = db()
    order = c.execute("SELECT * FROM orders WHERE order_id=?", (order_code,)).fetchone()
    if not order:
        c.close(); await q.message.reply_text("❌ Không tìm thấy đơn."); return
    if order["user_id"] != user.id:
        c.close(); await q.message.reply_text("❌ Đây không phải đơn của bạn."); return
    if order["status"] != "pending_payment":
        c.close(); await q.message.reply_text("⚠️ Đơn đã xử lý."); return

    c.execute("UPDATE orders SET status='waiting_admin', updated_at=? WHERE order_id=?",
              (datetime.now().isoformat(), order_code))
    c.commit(); c.close()

    try:
        await q.edit_message_caption(
            f"⏳ <b>Đang chờ admin duyệt...</b>\n\n"
            f"🧾 Đơn: <code>#{order_code}</code>\n"
            f"📦 Gói: <b>{PLANS[order['plan']]['name']}</b>\n"
            f"💰 Số tiền: <b>{order['amount']:,}đ</b>\n\n"
            f"✅ Admin đã nhận thông báo.\n"
            f"⏱️ Vui lòng chờ trong giây lát...\n"
            f"📢 Kênh: @{SUPPORT_CHANNEL}",
            parse_mode="HTML"
        )
    except Exception as e:
        logger.warning(f"Edit caption failed: {e}")

    if ADMIN_ID:
        plan = PLANS[order["plan"]]
        admin_text = (
            f"🔔 <b>ĐƠN HÀNG MỚI</b>\n\n"
            f"🧾 Mã đơn: <code>{order_code}</code>\n"
            f"👤 User: <a href='tg://user?id={user.id}'>{user.first_name}</a>\n"
            f"🆔 ID: <code>{user.id}</code>\n"
            f"📦 Gói: <b>{plan['name']}</b>\n"
            f"💰 Số tiền: <b>{order['amount']:,}đ</b>\n"
            f"⏰ {datetime.now().strftime('%H:%M:%S %d/%m/%Y')}\n"
            f"📊 Kho gói này: <b>{pool_count(order['plan'])}</b>"
        )
        kb = InlineKeyboardMarkup([[
            InlineKeyboardButton("✅ DUYỆT", callback_data=f"approve_{order_code}"),
            InlineKeyboardButton("❌ TỪ CHỐI", callback_data=f"reject_{order_code}"),
        ]])
        try:
            await q.bot.send_message(ADMIN_ID, admin_text, parse_mode="HTML", reply_markup=kb)
        except Exception as e:
            logger.warning(f"Admin notify failed: {e}")


async def handle_cancel(q, user, order_code):
    c = db()
    order = c.execute("SELECT * FROM orders WHERE order_id=?", (order_code,)).fetchone()
    if not order or order["user_id"] != user.id:
        c.close(); await q.message.reply_text("❌ Không tìm thấy đơn."); return
    if order["status"] != "pending_payment":
        c.close(); await q.message.reply_text("⚠️ Đơn đã xử lý."); return

    c.execute("UPDATE orders SET status='cancelled', updated_at=? WHERE order_id=?",
              (datetime.now().isoformat(), order_code))
    c.commit(); c.close()

    try:
        await q.edit_message_caption(
            f"❌ <b>Đã hủy đơn #{order_code}</b>\n\n"
            f"Tạo đơn mới: /muakey",
            parse_mode="HTML"
        )
    except Exception as e:
        logger.warning(f"Cancel edit failed: {e}")


# ══════════════ THÔNG BÁO KÊNH ══════════════
async def notify_channel_purchase(bot, order, key_row):
    try:
        plan = PLANS[order["plan"]]
        exp_str = "Vĩnh viễn ♾️"
        if key_row["expires_at"]:
            exp_str = datetime.fromisoformat(key_row["expires_at"]).strftime("%d/%m/%Y %H:%M")

        key_str = key_row["key"]
        masked = key_str[:12] + "••••" + key_str[-4:] if len(key_str) > 16 else key_str

        text = (
            f"🎉 <b>CẢM ƠN QUÝ KHÁCH ĐÃ MUA KEY!</b>\n\n"
            f"👤 Khách hàng: {order['first_name']}\n"
            f"🆔 ID: <code>{order['user_id']}</code>\n"
            f"🧾 Mã đơn: <code>#{order['order_id']}</code>\n"
            f"📦 Gói: <b>{plan['name']}</b>\n"
            f"💰 Số tiền: <b>{order['amount']:,}đ</b>\n"
            f"⏰ Hết hạn: {exp_str}\n"
            f"🔑 Key: <code>{masked}</code>\n"
            f"🕐 {datetime.now().strftime('%H:%M:%S %d/%m/%Y')}\n\n"
            f"🌐 <b>{WEBSITE}</b>\n"
            f"✨ Cảm ơn bạn đã tin tưởng hệ thống!"
        )
        await bot.send_message(CHANNEL_ID, text, parse_mode="HTML")
        logger.info(f"📢 Notified channel {CHANNEL_ID}")
    except Exception as e:
        logger.warning(f"Channel notify failed: {e}")


# ══════════════ ADMIN DUYỆT ══════════════
async def handle_approve(q, order_code):
    if q.from_user.id != ADMIN_ID:
        await q.message.reply_text("❌ Chỉ admin."); return

    c = db()
    order = c.execute("SELECT * FROM orders WHERE order_id=?", (order_code,)).fetchone()
    if not order:
        c.close(); await q.message.reply_text("❌ Đơn không tồn tại."); return
    if order["status"] != "waiting_admin":
        c.close(); await q.message.reply_text("⚠️ Đơn đã xử lý."); return

    key_row = c.execute(
        "SELECT * FROM key_pool WHERE plan=? AND used=0 ORDER BY created_at ASC LIMIT 1",
        (order["plan"],)
    ).fetchone()

    if not key_row:
        c.close()
        await q.message.reply_text(
            f"❌ Kho key gói <b>{PLANS[order['plan']]['name']}</b> đã hết!\n"
            f"Dùng /up {order['plan']} để thêm key.",
            parse_mode="HTML"
        )
        return

    now_iso = datetime.now().isoformat()
    c.execute("UPDATE key_pool SET used=1, used_by=?, used_at=? WHERE key=?",
              (order["user_id"], now_iso, key_row["key"]))
    c.execute("UPDATE orders SET status='approved', key=?, updated_at=? WHERE order_id=?",
              (key_row["key"], now_iso, order_code))
    c.commit(); c.close()

    plan = PLANS[order["plan"]]
    exp_str = "Vĩnh viễn ♾️"
    if key_row["expires_at"]:
        exp_str = datetime.fromisoformat(key_row["expires_at"]).strftime("%d/%m/%Y %H:%M")

    try:
        await q.bot.send_message(
            order["user_id"],
            f"🎉 <b>CẢM ƠN BẠN ĐÃ MUA KEY!</b>\n\n"
            f"🧾 Đơn: <code>#{order_code}</code>\n"
            f"📦 Gói: <b>{plan['name']}</b>\n\n"
            f"🔑 <b>KEY CỦA BẠN:</b>\n"
            f"<blockquote><code>{key_row['key']}</code></blockquote>\n\n"
            f"⏰ Hết hạn: <b>{exp_str}</b>\n"
            f"📱 Tối đa: <b>{MAX_DEVICES} thiết bị</b>\n\n"
            f"👉 Dán key vào: <b>https://{WEBSITE}</b>\n"
            f"💾 Lưu key ngay — không thể khôi phục!\n"
            f"📢 Kênh VIP: @{SUPPORT_CHANNEL}",
            parse_mode="HTML"
        )
    except Exception as e:
        await q.message.reply_text(f"⚠️ Không gửi được key cho user {order['user_id']}: {e}")

    await notify_channel_purchase(q.bot, order, key_row)

    await q.edit_message_text(
        f"✅ <b>ĐÃ DUYỆT ĐƠN</b>\n\n"
        f"🧾 <code>{order_code}</code>\n"
        f"👤 User: <code>{order['user_id']}</code>\n"
        f"🔑 Key: <code>{key_row['key']}</code>\n"
        f"📢 Đã báo kênh\n"
        f"⏰ {datetime.now().strftime('%H:%M:%S %d/%m/%Y')}",
        parse_mode="HTML"
    )


async def handle_reject(q, order_code):
    if q.from_user.id != ADMIN_ID:
        await q.message.reply_text("❌ Chỉ admin."); return

    c = db()
    order = c.execute("SELECT * FROM orders WHERE order_id=?", (order_code,)).fetchone()
    if not order:
        c.close(); await q.message.reply_text("❌ Đơn không tồn tại."); return

    c.execute("UPDATE orders SET status='rejected', updated_at=? WHERE order_id=?",
              (datetime.now().isoformat(), order_code))
    c.commit(); c.close()

    try:
        await q.bot.send_message(
            order["user_id"],
            f"❌ <b>Đơn #{order_code} bị từ chối</b>\n\n"
            f"Liên hệ admin: @{ADMIN_USERNAME}\n"
            f"📢 @{SUPPORT_CHANNEL}",
            parse_mode="HTML"
        )
    except Exception as e:
        logger.warning(f"User notify failed: {e}")

    await q.edit_message_text(
        f"❌ <b>ĐÃ TỪ CHỐI</b>\n🧾 <code>{order_code}</code>\n"
        f"⏰ {datetime.now().strftime('%H:%M:%S %d/%m/%Y')}",
        parse_mode="HTML"
    )


# ══════════════ /up — ADMIN NHẬP KHO ══════════════
UP_HELP = (
    "📤 <b>NHẬP KHO KEY</b>\n\n"
    "Cú pháp: <code>/up &lt;gói&gt;</code>\n\n"
    "Gói hợp lệ:\n"
    + "\n".join(f"• <code>{k}</code> — {v['name']}" for k, v in PLANS.items())
    + "\n\n<b>Cách dùng:</b>\n"
    "1. Gửi file JSON vào chat\n"
    "2. Reply file bằng <code>/up 7d</code>\n\n"
    "Hoặc:\n"
    "1. Gõ <code>/up 7d</code>\n"
    "2. Gửi file JSON tiếp theo"
)


async def up_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID:
        await update.message.reply_text("❌ Chỉ admin.")
        return

    if not context.args:
        await update.message.reply_text(UP_HELP, parse_mode="HTML")
        return

    plan = context.args[0].lower()
    if plan not in PLANS:
        await update.message.reply_text(
            f"❌ Gói không hợp lệ. Chọn: {', '.join(PLANS)}", parse_mode="HTML"
        )
        return

    reply = update.message.reply_to_message
    if reply and reply.document:
        await import_document(update, context, plan, reply.document)
        return

    context.user_data["pending_up"] = {"plan": plan, "at": datetime.now()}
    await update.message.reply_text(
        f"📤 Đã chọn gói <b>{PLANS[plan]['name']}</b>.\n"
        f"👉 Gửi file JSON tiếp theo (5 phút).",
        parse_mode="HTML"
    )


async def handle_document(update: Update, context: ContextTypes.DEFAULT_TYPE):
    doc = update.message.document
    if not doc or update.effective_user.id != ADMIN_ID:
        return

    caption = (update.message.caption or "").strip()
    if caption.startswith("/up"):
        parts = caption.split()
        if len(parts) >= 2 and parts[1].lower() in PLANS:
            await import_document(update, context, parts[1].lower(), doc)
            return

    pend = context.user_data.get("pending_up")
    if pend and (datetime.now() - pend["at"]).total_seconds() < 300:
        context.user_data.pop("pending_up")
        await import_document(update, context, pend["plan"], doc)
        return

    await update.message.reply_text("⚠️ Chưa chọn gói. Dùng /up 7d trước rồi gửi file.")


async def import_document(update, context, plan, document):
    plan_info = PLANS[plan]
    try:
        tg_file = await context.bot.get_file(document.file_id)
        raw = await tg_file.download_as_bytearray()
        data = json.loads(bytes(raw).decode("utf-8"))
    except Exception as e:
        await update.message.reply_text(f"❌ Không đọc được file JSON: {e}")
        return

    keys_data = data.get("keys", [])
    if not keys_data:
        await update.message.reply_text("⚠️ File không có mục 'keys'.")
        return

    now = datetime.now()
    expires_at = None if plan_info["days"] < 0 else (now + timedelta(days=plan_info["days"])).isoformat()

    c = db()
    added = skipped = 0
    for k in keys_data:
        key_str = str(k.get("key", "")).strip().upper()
        if not key_str:
            continue
        try:
            c.execute(
                "INSERT INTO key_pool (key,plan,hash,label,expires_at,created_at) VALUES (?,?,?,?,?,?)",
                (key_str, plan, k.get("hash", ""), k.get("label", ""), expires_at, now.isoformat())
            )
            added += 1
        except sqlite3.IntegrityError:
            skipped += 1
    c.commit(); c.close()

    await update.message.reply_text(
        f"✅ <b>NHẬP KHO XONG</b>\n\n"
        f"📦 Gói: <b>{plan_info['name']}</b>\n"
        f"➕ Đã thêm: <b>{added}</b>\n"
        f"⏭️ Trùng (bỏ qua): <b>{skipped}</b>\n"
        f"📊 Tồn kho: <b>{pool_count(plan)}</b> key",
        parse_mode="HTML"
    )


# ══════════════ /mykeys ══════════════
async def mykeys(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    c = db()
    rows = c.execute(
        "SELECT k.*, o.order_id FROM key_pool k "
        "LEFT JOIN orders o ON o.key = k.key "
        "WHERE k.used_by=? ORDER BY k.used_at DESC LIMIT 10",
        (user.id,)
    ).fetchall()
    c.close()

    if not rows:
        await update.message.reply_text("📭 Bạn chưa có key nào.\n👉 Mua ngay: /muakey")
        return

    lines = ["👑 <b>KEY CỦA BẠN</b>", ""]
    for r in rows:
        if r["expires_at"]:
            exp = datetime.fromisoformat(r["expires_at"])
            stt = "✅" if exp > datetime.now() else "❌ Hết hạn"
            exp_str = exp.strftime("%d/%m/%Y %H:%M")
        else:
            stt = "✅ Vĩnh viễn"; exp_str = "∞"
        lines.append(f"💎 <code>{r['key']}</code>")
        lines.append(f"   📦 {PLANS[r['plan']]['name']} — {stt}")
        lines.append(f"   ⏰ {exp_str}")
        lines.append("")
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")


# ══════════════ /stats ══════════════
async def stats_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID:
        await update.message.reply_text("❌ Chỉ admin.")
        return

    rows = pool_stats()
    c = db()
    total = c.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    approved = c.execute("SELECT COUNT(*) FROM orders WHERE status='approved'").fetchone()[0]
    waiting = c.execute("SELECT COUNT(*) FROM orders WHERE status='waiting_admin'").fetchone()[0]
    revenue = c.execute("SELECT COALESCE(SUM(amount),0) FROM orders WHERE status='approved'").fetchone()[0]
    c.close()

    lines = ["📊 <b>THỐNG KÊ HỆ THỐNG</b>", "", "💎 <b>KHO KEY</b>"]
    if not rows:
        lines.append("• Chưa có key nào")
    for r in rows:
        lines.append(f"• {PLANS[r['plan']]['name']}: còn <b>{r['available']}</b> / bán <b>{r['sold']}</b>")
    lines.append("")
    lines.append("🧾 <b>ĐƠN HÀNG</b>")
    lines.append(f"• Tổng: <b>{total}</b>")
    lines.append(f"• Đã duyệt: <b>{approved}</b>")
    lines.append(f"• Chờ duyệt: <b>{waiting}</b>")
    lines.append(f"• 💰 Doanh thu: <b>{revenue:,}đ</b>")

    await update.message.reply_text("\n".join(lines), parse_mode="HTML")


# ══════════════ /testchannel ══════════════
async def testchannel_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID:
        await update.message.reply_text("❌ Chỉ admin.")
        return
    try:
        await context.bot.send_message(
            CHANNEL_ID,
            f"🧪 <b>TEST KÊNH</b>\n\nBot kết nối OK!\n⏰ {datetime.now().strftime('%H:%M:%S %d/%m/%Y')}",
            parse_mode="HTML"
        )
        await update.message.reply_text(f"✅ Đã gửi test tới `{CHANNEL_ID}`", parse_mode="Markdown")
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi: {e}")


# ══════════════ /help ══════════════
async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "📌 <b>DANH SÁCH LỆNH</b>\n\n"
        "👤 <b>USER</b>\n"
        "/start — Bắt đầu\n"
        "/muakey — Bảng giá\n"
        "/muakey &lt;gói&gt; — Mua key (VD: /muakey 7d)\n"
        "/mykeys — Key đã mua\n"
        "/website — Website\n"
        "/support — Hỗ trợ\n"
        "/help — Trợ giúp\n\n"
        "👑 <b>ADMIN</b>\n"
        "/up &lt;gói&gt; — Nhập kho\n"
        "/stats — Thống kê\n"
        "/testchannel — Test kênh\n\n"
        f"📢 Kênh VIP: @{SUPPORT_CHANNEL}",
        parse_mode="HTML"
    )


async def website_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        f"🌐 https://{WEBSITE}\n📢 @{SUPPORT_CHANNEL}\n👤 @{ADMIN_USERNAME}",
        parse_mode="HTML"
    )


async def support_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        f"📞 <b>HỖ TRỢ</b>\n\n"
        f"👤 Admin: @{ADMIN_USERNAME}\n"
        f"📢 Kênh: @{SUPPORT_CHANNEL}\n"
        f"🌐 https://{WEBSITE}",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("💬 Chat Admin", url=f"https://t.me/{ADMIN_USERNAME}")],
            [InlineKeyboardButton("📢 Kênh VIP", url=f"https://t.me/{SUPPORT_CHANNEL}")],
        ])
    )


# ══════════════ CALLBACK ROUTER ══════════════
async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    data = q.data
    user = update.effective_user

    # Dismiss spinner FIRST — luôn phải chạy trước
    try:
        await q.answer()
    except Exception as e:
        logger.warning(f"q.answer: {e}")

    logger.info(f"[CB] uid={user.id} data={data}")

    try:
        await handle_callback(q, user, data)
    except Exception as e:
        logger.exception(f"CB error: {e}")
        try:
            await q.message.reply_text("❌ Có lỗi xảy ra. Vui lòng thử lại hoặc /start")
        except:
            pass


async def handle_callback(q, user, data):
    if data == "show_plans":
        stats = pool_stats_dict()
        await safe_edit_or_send(q, plans_text(stats), plans_menu(stats))

    elif data.startswith("buy_"):
        plan = data.replace("buy_", "")
        if plan not in PLANS:
            await q.message.reply_text("❌ Gói không hợp lệ.")
            return

        if pool_count(plan) == 0:
            await q.message.reply_text(
                f"⚠️ <b>Gói {PLANS[plan]['name']} tạm hết key!</b>\n\n"
                f"👉 Chọn gói khác: /muakey\n"
                f"📞 Hỗ trợ: @{ADMIN_USERNAME}",
                parse_mode="HTML"
            )
            return

        # Xoá bảng giá để chat gọn
        try:
            await q.message.delete()
        except:
            pass

        await create_order(q.message.chat, user, plan)

    elif data == "guide":
        text = (
            "📖 <b>HƯỚNG DẪN MUA KEY</b>\n\n"
            "1️⃣ Gõ <code>/muakey 7d</code>\n"
            "2️⃣ Bot trả mã QR MB Bank\n"
            "3️⃣ Quét QR, nhập đúng nội dung CK\n"
            "4️⃣ Bấm <b>TÔI ĐÃ CHUYỂN KHOẢN</b>\n"
            "5️⃣ Admin duyệt → nhận Key\n"
            "6️⃣ Dán key vào website\n\n"
            f"⚠️ Tối đa <b>{MAX_DEVICES} thiết bị/key</b>\n"
            f"📢 Kênh VIP: @{SUPPORT_CHANNEL}"
        )
        await safe_edit_or_send(q, text, main_menu())

    elif data == "support":
        text = (
            "📞 <b>HỖ TRỢ KHÁCH HÀNG</b>\n\n"
            f"👤 Admin: @{ADMIN_USERNAME}\n"
            f"📢 Kênh: @{SUPPORT_CHANNEL}\n"
            f"🌐 https://{WEBSITE}"
        )
        await safe_edit_or_send(q, text, main_menu())

    elif data == "mykeys_btn":
        text = "👉 Dùng lệnh <code>/mykeys</code> để xem key của bạn."
        await safe_edit_or_send(q, text, main_menu())

    elif data == "back":
        # Trở về đúng trang /start — gọn đẹp
        await safe_edit_or_send(q, start_text(user), main_menu())

    elif data.startswith("paid_"):
        await handle_paid(q, user, data.replace("paid_", ""))

    elif data.startswith("cancel_"):
        await handle_cancel(q, user, data.replace("cancel_", ""))

    elif data.startswith("approve_"):
        await handle_approve(q, data.replace("approve_", ""))

    elif data.startswith("reject_"):
        await handle_reject(q, data.replace("reject_", ""))


# ══════════════ MAIN ══════════════
def main():
    init_db()
    start_flask()

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .build()
    )

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("muakey", muakey))
    app.add_handler(CommandHandler("mykeys", mykeys))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("website", website_cmd))
    app.add_handler(CommandHandler("support", support_cmd))
    app.add_handler(CommandHandler("up", up_cmd))
    app.add_handler(CommandHandler("stats", stats_cmd))
    app.add_handler(CommandHandler("testchannel", testchannel_cmd))
    app.add_handler(CallbackQueryHandler(button_handler))
    app.add_handler(MessageHandler(filters.Document.ALL, handle_document))

    logger.info("✅ HDX VIP BOT đang chạy...")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()