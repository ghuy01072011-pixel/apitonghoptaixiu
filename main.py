import asyncio
import json
import logging
import os
import secrets
import sqlite3
from datetime import datetime, timedelta
from urllib.parse import quote

import httpx
from aiohttp import web

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, CallbackQueryHandler,
    MessageHandler, ContextTypes, filters,
)

# ══════════════════════ CẤU HÌNH ══════════════════════
BOT_TOKEN       = "9282620871:AAHHNc4nVBVgkOGYKS__T4hSlc0Qw-wUkqY"
ADMIN_ID        = 8363711905
ADMIN_USERNAME  = "HuyDaiXuVn"
SUPPORT_CHANNEL = "HuyDaiXuVn_Channel"
CHANNEL_ID      = -1005823097948          # Group thông báo

BANK_ID      = "970422"                    # MB Bank
BANK_ACCOUNT = "101072011"
ACCOUNT_NAME = "NGUYEN VAN GIA HUY"
WEBSITE      = "HuyDaiXuVn.Site"
MAX_DEVICES  = 2
DB_FILE      = "keys.db"

KEEP_ALIVE_INTERVAL = 600                  # 10 phút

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

# ══════════════ STYLE VIP ══════════════
LINE  = "▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰"
STAR  = "✨"
CROWN = "👑"
GEM   = "💎"
FIRE  = "🔥"
BOLT  = "⚡"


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


def pool_count(plan=None):
    c = db()
    if plan:
        n = c.execute("SELECT COUNT(*) FROM key_pool WHERE used=0 AND plan=?", (plan,)).fetchone()[0]
    else:
        n = c.execute("SELECT COUNT(*) FROM key_pool WHERE used=0").fetchone()[0]
    c.close()
    return n


def pool_stats():
    c = db()
    rows = c.execute(
        "SELECT plan, SUM(used=0) AS available, SUM(used=1) AS sold FROM key_pool GROUP BY plan"
    ).fetchall()
    c.close()
    return rows


# ══════════════ WEB SERVER + SELF-PING (CHO RENDER) ══════════════
async def health_handler(request):
    uptime = datetime.now().strftime("%H:%M:%S %d/%m/%Y")
    return web.Response(
        text=f"🤖 HDX VIP Bot — ONLINE\n⏰ {uptime}",
        content_type="text/plain"
    )


async def start_web_server():
    web_app = web.Application()
    web_app.router.add_get("/", health_handler)
    web_app.router.add_get("/health", health_handler)
    web_app.router.add_get("/ping", health_handler)

    runner = web.AppRunner(web_app)
    await runner.setup()
    port = int(os.getenv("PORT", 8080))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    logger.info(f"🌐 Web server đang chạy trên cổng {port}")


async def keep_alive_task():
    """Tự ping chính mình để Render không cho ngủ."""
    url = os.getenv("RENDER_EXTERNAL_URL") or os.getenv("SELF_URL")
    if not url:
        logger.info("💡 Không có RENDER_EXTERNAL_URL → bỏ qua self-ping")
        return

    logger.info(f"🔁 Keep-alive bật — ping {url} mỗi {KEEP_ALIVE_INTERVAL}s")
    async with httpx.AsyncClient() as client:
        while True:
            try:
                await asyncio.sleep(KEEP_ALIVE_INTERVAL)
                r = await client.get(url.rstrip("/") + "/health", timeout=30)
                logger.info(f"🔁 Self-ping → HTTP {r.status_code}")
            except Exception as e:
                logger.warning(f"⚠️ Self-ping lỗi: {e}")


async def post_init(application):
    """Chạy sau khi bot khởi động."""
    if os.getenv("PORT"):
        asyncio.create_task(start_web_server())
        asyncio.create_task(keep_alive_task())
    else:
        logger.info("💡 Worker mode — không cần web server")


# ══════════════ MENU VIP ══════════════
def main_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🛒  MUA KEY NGAY  💎", callback_data="show_plans")],
        [InlineKeyboardButton("👑  KHO KEY CỦA TÔI",  callback_data="mykeys_btn")],
        [
            InlineKeyboardButton("📖 Hướng dẫn", callback_data="guide"),
            InlineKeyboardButton("📞 Hỗ trợ",    callback_data="support"),
        ],
        [InlineKeyboardButton("📢 Kênh thông báo VIP", url=f"https://t.me/{SUPPORT_CHANNEL}")],
        [InlineKeyboardButton(f"🌐 {WEBSITE}", url=f"https://{WEBSITE}")],
    ])


def plans_menu():
    kb = [[InlineKeyboardButton(
        f"💎  {info['name']}   ▸   {info['price']:,}đ",
        callback_data=f"buy_{code}"
    )] for code, info in PLANS.items()]
    kb.append([InlineKeyboardButton("⬅️  Quay lại", callback_data="back")])
    return InlineKeyboardMarkup(kb)


# ══════════════ /start ══════════════
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    text = (
        f"╭───────────── {GEM} ─────────────╮\n"
        f"   {CROWN} <b>HUYDAIXU.VN — VIP BOT</b> {CROWN}\n"
        f"   {STAR} <i>Hệ thống mua key tự động</i> {STAR}\n"
        f"╰───────────── {GEM} ─────────────╯\n\n"
        f"{STAR} Xin chào <b>{u.first_name}</b>!\n\n"
        f"🎉 Chào mừng đến với <b>HỆ THỐNG BOT MUA KEY VIP</b>\n"
        f"{FIRE} <b>{WEBSITE}</b> {FIRE}\n\n"
        f"{LINE}\n"
        f"{BOLT} <b>HƯỚNG DẪN NHANH</b>\n"
        f"<blockquote>"
        f"1️⃣  Truy cập <b>@HuyDaiXuVn_Bot</b>\n"
        f"2️⃣  Gõ <code>/muakey 7d</code>\n"
        f"3️⃣  Quét QR <b>MB Bank</b> thanh toán\n"
        f"4️⃣  Bấm <b>\"TÔI ĐÃ CHUYỂN KHOẢN\"</b>\n"
        f"5️⃣  Admin duyệt → nhận <b>Key VIP</b> {GEM}\n"
        f"</blockquote>\n"
        f"{LINE}\n"
        f"⚠️  Tối đa <b>{MAX_DEVICES} thiết bị / key</b>\n"
        f"📢  Kênh VIP: <b>@{SUPPORT_CHANNEL}</b>\n\n"
        f"👇 <b>Chọn mục bên dưới để bắt đầu:</b>"
    )
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=main_menu())


# ══════════════ /muakey ══════════════
async def muakey(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        txt = (
            f"╭──────── {GEM} <b>BẢNG GIÁ VIP</b> {GEM} ────────╮\n\n"
            + "\n".join(
                f"{CROWN}  <b>{info['name']}</b>\n"
                f"      💰 <b>{info['price']:,}đ</b>\n"
                f"      👉 <code>/muakey {code}</code>\n"
                for code, info in PLANS.items()
            )
            + f"\n{LINE}\n"
            f"{STAR} Chọn gói bên dưới để mua ngay:"
        )
        await update.message.reply_text(txt, parse_mode="HTML", reply_markup=plans_menu())
        return

    plan_code = context.args[0].lower()
    if plan_code not in PLANS:
        await update.message.reply_text(
            f"❌ <b>Gói không hợp lệ!</b>\n\n"
            f"Các gói hiện có:\n"
            + "\n".join(f"• <code>{c}</code> — {i['name']}" for c, i in PLANS.items()),
            parse_mode="HTML"
        )
        return

    if pool_count(plan_code) == 0:
        await update.message.reply_text(
            f"⚠️ <b>Gói {PLANS[plan_code]['name']} tạm hết key!</b>\n\n"
            f"Vui lòng chọn gói khác hoặc liên hệ admin.\n"
            f"📢 @{SUPPORT_CHANNEL}",
            parse_mode="HTML"
        )
        return

    await create_order(update.message, update.effective_user, plan_code)


# ══════════════ TẠO ĐƠN + QR ══════════════
async def create_order(target, user, plan_code):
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
        f"╭──────── {GEM} <b>ĐƠN HÀNG VIP</b> {GEM} ────────╮\n"
        f"🧾 Mã đơn: <code>{order_code}</code>\n"
        f"{LINE}\n"
        f"{CROWN} Gói: <b>{plan['name']}</b>\n"
        f"💰 Số tiền: <b>{amount:,}đ</b>\n"
        f"{LINE}\n"
        f"🏦 <b>THÔNG TIN THANH TOÁN</b>\n"
        f"<blockquote>"
        f"🏛️ Ngân hàng: <b>MB Bank</b>\n"
        f"💳 Số TK: <code>{BANK_ACCOUNT}</code>\n"
        f"👤 Chủ TK: <b>{ACCOUNT_NAME}</b>\n"
        f"📝 Nội dung CK: <code>{order_code}</code>\n"
        f"</blockquote>\n"
        f"⚠️ <b>Nhập ĐÚNG nội dung CK</b> để xác nhận!\n\n"
        f"{STAR} Sau khi chuyển khoản → bấm nút bên dưới 👇"
    )

    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("✅  TÔI ĐÃ CHUYỂN KHOẢN", callback_data=f"paid_{order_code}")],
        [InlineKeyboardButton("❌  Hủy đơn", callback_data=f"cancel_{order_code}")],
    ])

    await target.reply_photo(photo=qr_url, caption=caption, parse_mode="HTML", reply_markup=kb)


# ══════════════ XỬ LÝ "ĐÃ CK" ══════════════
async def handle_paid(q, user, order_code):
    c = db()
    order = c.execute("SELECT * FROM orders WHERE order_id=?", (order_code,)).fetchone()
    if not order:
        await q.answer("❌ Không tìm thấy đơn.", show_alert=True); c.close(); return
    if order["user_id"] != user.id:
        await q.answer("❌ Đây không phải đơn của bạn.", show_alert=True); c.close(); return
    if order["status"] != "pending_payment":
        await q.answer("⚠️ Đơn đã được xử lý.", show_alert=True); c.close(); return

    c.execute("UPDATE orders SET status='waiting_admin', updated_at=? WHERE order_id=?",
              (datetime.now().isoformat(), order_code))
    c.commit(); c.close()

    await q.edit_message_caption(
        f"⏳ <b>ĐANG CHỜ ADMIN DUYỆT...</b>\n"
        f"{LINE}\n"
        f"🧾 Đơn: <code>#{order_code}</code>\n"
        f"📦 Gói: <b>{PLANS[order['plan']]['name']}</b>\n"
        f"💰 Số tiền: <b>{order['amount']:,}đ</b>\n"
        f"{LINE}\n"
        f"✅ Admin đã nhận thông báo.\n"
        f"⏱️ Vui lòng chờ trong giây lát...\n"
        f"📢 Kênh VIP: @{SUPPORT_CHANNEL}",
        parse_mode="HTML"
    )

    if ADMIN_ID:
        plan = PLANS[order["plan"]]
        admin_text = (
            f"🔔 <b>ĐƠN HÀNG MỚI CẦN DUYỆT</b> {FIRE}\n"
            f"{LINE}\n"
            f"🧾 Mã đơn: <code>{order_code}</code>\n"
            f"👤 User: <a href='tg://user?id={user.id}'>{user.first_name}</a>\n"
            f"🆔 ID: <code>{user.id}</code>\n"
            f"📦 Gói: <b>{plan['name']}</b>\n"
            f"💰 Số tiền: <b>{order['amount']:,}đ</b>\n"
            f"⏰ {datetime.now().strftime('%H:%M:%S %d/%m/%Y')}\n"
            f"{LINE}\n"
            f"📊 Kho key gói này: <b>{pool_count(order['plan'])}</b>"
        )
        kb = InlineKeyboardMarkup([[
            InlineKeyboardButton("✅ DUYỆT", callback_data=f"approve_{order_code}"),
            InlineKeyboardButton("❌ TỪ CHỐI", callback_data=f"reject_{order_code}"),
        ]])
        try:
            await q.bot.send_message(ADMIN_ID, admin_text, parse_mode="HTML", reply_markup=kb)
        except Exception as e:
            logger.warning(f"Không gửi được admin: {e}")


async def handle_cancel(q, user, order_code):
    c = db()
    order = c.execute("SELECT * FROM orders WHERE order_id=?", (order_code,)).fetchone()
    if not order or order["user_id"] != user.id:
        await q.answer("❌ Không tìm thấy đơn.", show_alert=True); c.close(); return
    if order["status"] != "pending_payment":
        await q.answer("⚠️ Đơn đã xử lý.", show_alert=True); c.close(); return

    c.execute("UPDATE orders SET status='cancelled', updated_at=? WHERE order_id=?",
              (datetime.now().isoformat(), order_code))
    c.commit(); c.close()

    await q.edit_message_caption(
        f"❌ <b>Đã hủy đơn #{order_code}</b>\n\n"
        f"Tạo đơn mới bằng /muakey",
        parse_mode="HTML"
    )


# ══════════════ THÔNG BÁO KÊNH ══════════════
async def notify_channel_purchase(bot, order, key_row):
    """Gửi thông báo CẢM ƠN + thông tin đơn hàng lên group kênh."""
    try:
        plan = PLANS[order["plan"]]
        now = datetime.now()

        exp_str = "Vĩnh viễn ♾️"
        if key_row["expires_at"]:
            exp_str = datetime.fromisoformat(key_row["expires_at"]).strftime("%d/%m/%Y %H:%M")

        # Ẩn một phần key để bảo mật
        key_str = key_row["key"]
        masked_key = key_str[:12] + "••••••" + key_str[-4:] if len(key_str) > 18 else key_str

        text = (
            f"╭──────── {GEM} <b>ĐƠN HÀNG MỚI</b> {GEM} ────────╮\n"
            f"{FIRE} <b>CẢM ƠN QUÝ KHÁCH ĐÃ MUA KEY!</b> {FIRE}\n"
            f"╰────────────────────────────╯\n"
            f"{LINE}\n"
            f"👤 <b>Khách hàng:</b> {order['first_name']}\n"
            f"🆔 <b>ID:</b> <code>{order['user_id']}</code>\n"
            f"🧾 <b>Mã đơn:</b> <code>#{order['order_id']}</code>\n"
            f"📦 <b>Gói:</b> {plan['name']}\n"
            f"💰 <b>Số tiền:</b> <b>{order['amount']:,}đ</b>\n"
            f"⏰ <b>Hết hạn:</b> {exp_str}\n"
            f"🔑 <b>Key:</b> <code>{masked_key}</code>\n"
            f"🕐 <b>Thời gian:</b> {now.strftime('%H:%M:%S %d/%m/%Y')}\n"
            f"{LINE}\n"
            f"🌐 Website: <b>{WEBSITE}</b>\n"
            f"{STAR} Cảm ơn bạn đã tin tưởng hệ thống! {STAR}"
        )
        await bot.send_message(CHANNEL_ID, text, parse_mode="HTML")
        logger.info(f"📢 Đã thông báo mua hàng lên kênh {CHANNEL_ID}")

    except Exception as e:
        logger.warning(f"⚠️ Không gửi được thông báo kênh: {e}")


# ══════════════ ADMIN DUYỆT ══════════════
async def handle_approve(q, order_code):
    if q.from_user.id != ADMIN_ID:
        await q.answer("❌ Chỉ admin.", show_alert=True); return

    c = db()
    order = c.execute("SELECT * FROM orders WHERE order_id=?", (order_code,)).fetchone()
    if not order:
        await q.answer("❌ Không tồn tại.", show_alert=True); c.close(); return
    if order["status"] != "waiting_admin":
        await q.answer("⚠️ Đơn đã xử lý.", show_alert=True); c.close(); return

    key_row = c.execute(
        "SELECT * FROM key_pool WHERE plan=? AND used=0 ORDER BY created_at ASC LIMIT 1",
        (order["plan"],)
    ).fetchone()

    if not key_row:
        await q.answer(
            f"❌ Kho key gói {PLANS[order['plan']]['name']} đã hết!\n"
            f"Dùng /up {order['plan']} để thêm key.",
            show_alert=True
        )
        c.close(); return

    now_iso = datetime.now().isoformat()
    c.execute("UPDATE key_pool SET used=1, used_by=?, used_at=? WHERE key=?",
              (order["user_id"], now_iso, key_row["key"]))
    c.execute("UPDATE orders SET status='approved', key=?, updated_at=? WHERE order_id=?",
              (key_row["key"], now_iso, order_code))
    c.commit(); c.close()

    # Gửi key VIP cho user
    plan = PLANS[order["plan"]]
    exp_str = "Vĩnh viễn ♾️"
    if key_row["expires_at"]:
        exp_str = datetime.fromisoformat(key_row["expires_at"]).strftime("%d/%m/%Y %H:%M")

    try:
        await q.bot.send_message(
            order["user_id"],
            f"╭────── {GEM} <b>KEY VIP ĐÃ SẴN SÀNG</b> {GEM} ──────╮\n\n"
            f"🎉 <b>CẢM ƠN BẠN ĐÃ MUA KEY!</b>\n"
            f"{LINE}\n"
            f"🧾 Đơn: <code>#{order_code}</code>\n"
            f"📦 Gói: <b>{plan['name']}</b>\n"
            f"{LINE}\n"
            f"{CROWN} <b>KEY CỦA BẠN</b> {CROWN}\n"
            f"<blockquote><code>{key_row['key']}</code></blockquote>\n"
            f"{LINE}\n"
            f"⏰ Hết hạn: <b>{exp_str}</b>\n"
            f"📱 Tối đa: <b>{MAX_DEVICES} thiết bị</b>\n\n"
            f"👉 Dán key vào: <b>https://{WEBSITE}</b>\n"
            f"💾 <b>LƯU KEY NGAY</b> — không thể khôi phục!\n"
            f"📢 Kênh VIP: @{SUPPORT_CHANNEL}",
            parse_mode="HTML"
        )
    except Exception as e:
        await q.message.reply_text(f"⚠️ Không gửi được key cho user {order['user_id']}: {e}")

    # 📢 Thông báo lên group kênh
    await notify_channel_purchase(q.bot, order, key_row)

    await q.edit_message_text(
        f"✅ <b>ĐÃ DUYỆT ĐƠN</b>\n"
        f"🧾 <code>{order_code}</code>\n"
        f"👤 User: <code>{order['user_id']}</code>\n"
        f"🔑 Key: <code>{key_row['key']}</code>\n"
        f"📢 Đã báo kênh: <b>@{SUPPORT_CHANNEL}</b>\n"
        f"⏰ {datetime.now().strftime('%H:%M:%S %d/%m/%Y')}",
        parse_mode="HTML"
    )


async def handle_reject(q, order_code):
    if q.from_user.id != ADMIN_ID:
        await q.answer("❌ Chỉ admin.", show_alert=True); return

    c = db()
    order = c.execute("SELECT * FROM orders WHERE order_id=?", (order_code,)).fetchone()
    if not order:
        await q.answer("❌ Không tồn tại.", show_alert=True); c.close(); return

    c.execute("UPDATE orders SET status='rejected', updated_at=? WHERE order_id=?",
              (datetime.now().isoformat(), order_code))
    c.commit(); c.close()

    try:
        await q.bot.send_message(
            order["user_id"],
            f"❌ <b>Đơn #{order_code} bị từ chối</b>\n\n"
            f"Vui lòng liên hệ admin để được hỗ trợ.\n"
            f"🌐 https://{WEBSITE}\n"
            f"📢 @{SUPPORT_CHANNEL}",
            parse_mode="HTML"
        )
    except Exception as e:
        logger.warning(f"Không báo được user: {e}")

    await q.edit_message_text(
        f"❌ <b>ĐÃ TỪ CHỐI</b>\n🧾 <code>{order_code}</code>\n"
        f"⏰ {datetime.now().strftime('%H:%M:%S %d/%m/%Y')}",
        parse_mode="HTML"
    )


# ══════════════ /up — ADMIN NHẬP KHO ══════════════
UP_HELP = (
    f"📤 <b>NHẬP KHO KEY VIP</b>\n{LINE}\n"
    "Cú pháp: <code>/up &lt;gói&gt;</code>\n\n"
    f"<b>Gói hợp lệ:</b>\n"
    + "\n".join(f"• <code>{k}</code> — {v['name']}" for k, v in PLANS.items())
    + "\n\n<b>Cách dùng:</b>\n"
    "1️⃣ Gửi file JSON vào chat\n"
    "2️⃣ Reply file bằng <code>/up 7d</code>\n\n"
    "Hoặc:\n"
    "1️⃣ Gõ <code>/up 7d</code>\n"
    "2️⃣ Gửi file JSON tiếp theo\n\n"
    f"<b>Ví dụ:</b> <code>/up 7d</code> → toàn bộ key là gói <b>7 Ngày</b>"
)


async def up_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID:
        await update.message.reply_text("❌ Chỉ admin mới dùng được lệnh này.")
        return

    if not context.args:
        await update.message.reply_text(UP_HELP, parse_mode="HTML")
        return

    plan = context.args[0].lower()
    if plan not in PLANS:
        await update.message.reply_text(
            f"❌ Gói không hợp lệ.\nChọn: {', '.join(f'<code>{k}</code>' for k in PLANS)}",
            parse_mode="HTML"
        )
        return

    reply = update.message.reply_to_message
    if reply and reply.document:
        await import_document(update, context, plan, reply.document)
        return

    context.user_data["pending_up"] = {"plan": plan, "at": datetime.now()}
    await update.message.reply_text(
        f"📤 Đã chọn gói <b>{PLANS[plan]['name']}</b>.\n"
        f"👉 Gửi file JSON key tiếp theo (hiệu lực 5 phút).",
        parse_mode="HTML"
    )


async def handle_document(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    doc = update.message.document
    if not doc:
        return

    if user.id == ADMIN_ID:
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

        await update.message.reply_text(
            "⚠️ Chưa chọn gói. Dùng <code>/up 7d</code> trước rồi gửi file.",
            parse_mode="HTML"
        )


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
        await update.message.reply_text("⚠️ File không có mục 'keys' nào.")
        return

    now = datetime.now()
    if plan_info["days"] < 0:
        expires_at = None
    else:
        expires_at = (now + timedelta(days=plan_info["days"])).isoformat()

    c = db()
    added = skipped = 0
    for k in keys_data:
        key_str = str(k.get("key", "")).strip().upper()
        if not key_str:
            continue
        try:
            c.execute(
                "INSERT INTO key_pool (key,plan,hash,label,expires_at,created_at) "
                "VALUES (?,?,?,?,?,?)",
                (key_str, plan, k.get("hash", ""), k.get("label", ""),
                 expires_at, now.isoformat())
            )
            added += 1
        except sqlite3.IntegrityError:
            skipped += 1
    c.commit(); c.close()

    await update.message.reply_text(
        f"✅ <b>NHẬP KHO THÀNH CÔNG</b>\n"
        f"{LINE}\n"
        f"📦 Gói: <b>{plan_info['name']}</b>\n"
        f"➕ Đã thêm: <b>{added}</b> key\n"
        f"⏭️ Bỏ qua (trùng): <b>{skipped}</b> key\n"
        f"{LINE}\n"
        f"📊 Tồn kho gói này: <b>{pool_count(plan)}</b> key",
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
        await update.message.reply_text(
            f"📭 <b>Bạn chưa có key nào!</b>\n\n"
            f"👉 Mua ngay: /muakey\n"
            f"📢 Hỗ trợ: @{SUPPORT_CHANNEL}",
            parse_mode="HTML"
        )
        return

    lines = [f"{CROWN} <b>KHO KEY VIP CỦA BẠN</b> {CROWN}\n{LINE}"]
    for r in rows:
        if r["expires_at"]:
            exp = datetime.fromisoformat(r["expires_at"])
            stt = "✅ Còn hạn" if exp > datetime.now() else "❌ Hết hạn"
            exp_str = exp.strftime("%d/%m/%Y %H:%M")
        else:
            stt = "✅ Vĩnh viễn"; exp_str = "∞"
        lines.append(
            f"\n{GEM} <code>{r['key']}</code>\n"
            f"   📦 {PLANS[r['plan']]['name']} — {stt}\n"
            f"   ⏰ {exp_str}"
        )
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")


# ══════════════ /stats ══════════════
async def stats_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID:
        await update.message.reply_text("❌ Chỉ admin.")
        return

    rows = pool_stats()
    c = db()
    total_orders = c.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    approved = c.execute("SELECT COUNT(*) FROM orders WHERE status='approved'").fetchone()[0]
    waiting = c.execute("SELECT COUNT(*) FROM orders WHERE status='waiting_admin'").fetchone()[0]
    revenue = c.execute("SELECT COALESCE(SUM(amount),0) FROM orders WHERE status='approved'").fetchone()[0]
    c.close()

    lines = [f"📊 <b>THỐNG KÊ HỆ THỐNG VIP</b>\n{LINE}\n"]
    lines.append(f"{GEM} <b>KHO KEY</b>")
    if not rows:
        lines.append("• <i>Chưa có key nào</i>")
    for r in rows:
        lines.append(
            f"• {PLANS[r['plan']]['name']}: còn <b>{r['available']}</b> / bán <b>{r['sold']}</b>"
        )
    lines.append(f"\n{LINE}\n🧾 <b>ĐƠN HÀNG</b>")
    lines.append(f"• Tổng: <b>{total_orders}</b>")
    lines.append(f"• Đã duyệt: <b>{approved}</b>")
    lines.append(f"• Chờ duyệt: <b>{waiting}</b>")
    lines.append(f"• 💰 Doanh thu: <b>{revenue:,}đ</b>")

    await update.message.reply_text("\n".join(lines), parse_mode="HTML")


# ══════════════ /testchannel (admin) ══════════════
async def testchannel_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID:
        await update.message.reply_text("❌ Chỉ admin.")
        return
    try:
        await context.bot.send_message(
            CHANNEL_ID,
            f"🧪 <b>TEST THÔNG BÁO KÊNH</b>\n{LINE}\n"
            f"Bot đã kết nối thành công với kênh!\n"
            f"⏰ {datetime.now().strftime('%H:%M:%S %d/%m/%Y')}",
            parse_mode="HTML"
        )
        await update.message.reply_text(f"✅ Đã gửi test tới kênh `{CHANNEL_ID}`", parse_mode="Markdown")
    except Exception as e:
        await update.message.reply_text(f"❌ Lỗi gửi kênh: {e}")


# ══════════════ /help ══════════════
async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        f"📌 <b>DANH SÁCH LỆNH VIP</b>\n{LINE}\n\n"
        f"{GEM} <b>USER</b>\n"
        "/start — Bắt đầu\n"
        "/muakey — Xem bảng giá\n"
        "/muakey &lt;gói&gt; — Mua key (VD: <code>/muakey 7d</code>)\n"
        "/mykeys — Key đã mua\n"
        "/help — Trợ giúp\n"
        "/website — Website\n"
        "/support — Liên hệ admin\n\n"
        f"{CROWN} <b>ADMIN</b>\n"
        "/up &lt;gói&gt; — Nhập kho key\n"
        "/stats — Thống kê hệ thống\n"
        "/testchannel — Test thông báo kênh\n\n"
        f"📢 Kênh VIP: <b>@{SUPPORT_CHANNEL}</b>",
        parse_mode="HTML"
    )


async def website_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        f"🌐 <b>Website:</b> https://{WEBSITE}\n"
        f"📢 <b>Kênh VIP:</b> @{SUPPORT_CHANNEL}\n"
        f"👤 <b>Admin:</b> @{ADMIN_USERNAME}",
        parse_mode="HTML"
    )


async def support_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        f"📞 <b>LIÊN HỆ HỖ TRỢ VIP</b>\n{LINE}\n\n"
        f"👤 Admin: @{ADMIN_USERNAME}\n"
        f"📢 Kênh: @{SUPPORT_CHANNEL}\n"
        f"🌐 Website: https://{WEBSITE}",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("💬 Chat Admin", url=f"https://t.me/{ADMIN_USERNAME}")],
            [InlineKeyboardButton("📢 Vào kênh VIP", url=f"https://t.me/{SUPPORT_CHANNEL}")],
        ])
    )


# ══════════════ CALLBACK ROUTER ══════════════
async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    data = q.data
    user = update.effective_user

    if data == "show_plans":
        await q.edit_message_text(
            f"{GEM} <b>BẢNG GIÁ KEY VIP</b> {GEM}\n{LINE}\n\n"
            + "\n".join(
                f"{CROWN} <b>{i['name']}</b> — <b>{i['price']:,}đ</b>"
                for i in PLANS.values()
            )
            + f"\n{LINE}\n\n👇 <b>Chọn gói để mua:</b>",
            parse_mode="HTML", reply_markup=plans_menu()
        )
    elif data.startswith("buy_"):
        plan = data.replace("buy_", "")
        if plan in PLANS:
            if pool_count(plan) == 0:
                await q.answer("⚠️ Gói này tạm hết key.", show_alert=True)
                return
            await create_order(q.message, user, plan)
    elif data == "guide":
        await q.edit_message_text(
            f"📖 <b>HƯỚNG DẪN MUA KEY VIP</b>\n{LINE}\n"
            f"<blockquote>"
            f"1️⃣  Gõ <code>/muakey 7d</code>\n"
            f"2️⃣  Bot trả QR <b>MB Bank</b>\n"
            f"3️⃣  Quét QR, nhập đúng nội dung CK\n"
            f"4️⃣  Bấm <b>\"TÔI ĐÃ CHUYỂN KHOẢN\"</b>\n"
            f"5️⃣  Admin duyệt → nhận <b>Key VIP</b>\n"
            f"6️⃣  Dán key vào <b>{WEBSITE}</b>\n"
            f"</blockquote>\n"
            f"{LINE}\n"
            f"⚠️ Tối đa <b>{MAX_DEVICES} thiết bị/key</b>\n"
            f"📢 Kênh VIP: @{SUPPORT_CHANNEL}",
            parse_mode="HTML", reply_markup=main_menu()
        )
    elif data == "support":
        await q.edit_message_text(
            f"📞 <b>HỖ TRỢ KHÁCH HÀNG VIP</b>\n{LINE}\n\n"
            f"👤 Admin: @{ADMIN_USERNAME}\n"
            f"📢 Kênh: @{SUPPORT_CHANNEL}\n"
            f"🌐 Website: https://{WEBSITE}",
            parse_mode="HTML", reply_markup=main_menu()
        )
    elif data == "mykeys_btn":
        await q.edit_message_text(
            "👉 Dùng lệnh <code>/mykeys</code> để xem key của bạn.",
            parse_mode="HTML", reply_markup=main_menu()
        )
    elif data == "back":
        await q.edit_message_text(
            f"╭───────── {GEM} ─────────╮\n"
            f"  🏠 <b>MENU CHÍNH VIP</b>\n"
            f"  <b>{WEBSITE}</b>\n"
            f"╰───────── {GEM} ─────────╯",
            parse_mode="HTML", reply_markup=main_menu()
        )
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
    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .build()
    )

    app.add_handler(CommandHandler("start",   start))
    app.add_handler(CommandHandler("muakey",  muakey))
    app.add_handler(CommandHandler("mykeys",  mykeys))
    app.add_handler(CommandHandler("help",    help_cmd))
    app.add_handler(CommandHandler("website", website_cmd))
    app.add_handler(CommandHandler("support", support_cmd))
    app.add_handler(CommandHandler("up",      up_cmd))
    app.add_handler(CommandHandler("stats",   stats_cmd))
    app.add_handler(CommandHandler("testchannel", testchannel_cmd))
    app.add_handler(CallbackQueryHandler(button_handler))
    app.add_handler(MessageHandler(filters.Document.ALL, handle_document))

    logger.info("✅ HDX VIP BOT đang chạy...")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()