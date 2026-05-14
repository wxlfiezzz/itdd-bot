"""
TrendCross — кросспостинг в Telegram + тренд-детектор
Версия для Render.com
"""

import asyncio
import json
import os
import sqlite3
import re
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Optional

import httpx
from pyrogram import Client

# ============================================================
# КОНФИГУРАЦИЯ (Render задаёт переменные окружения)
# ============================================================
BASE_URL = "https://xn--d1ah4a.com"
API_BASE = f"{BASE_URL}/api"
DB_PATH = "/data/itd_posts.db"  # Render даёт папку /data для хранения

# Переменные окружения
ITD_TOKEN = os.environ.get("ITD_TOKEN", "")
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "8982337896:AAEMTKr9NeY83BM5mew1GHvYJzpxLmcIEH4")
TELEGRAM_CHANNEL_ID = os.environ.get("TELEGRAM_CHANNEL_ID", "@itditdpost")

# Сбор
COLLECT_INTERVAL = int(os.environ.get("COLLECT_INTERVAL", "60"))
POSTS_PER_REQUEST = 20
MAX_PAGES_PER_RUN = 2

# Кросспостинг
MIN_LIKES_FOR_POST = int(os.environ.get("MIN_LIKES_FOR_POST", "5"))
MIN_LIKES_HOT = int(os.environ.get("MIN_LIKES_HOT", "30"))
MAX_POSTS_PER_HOUR = int(os.environ.get("MAX_POSTS_PER_HOUR", "5"))

# Тренды
TREND_WINDOW_MINUTES = 60
TREND_THRESHOLD = 3.0
TREND_TOP_N = 10

# Стоп-слова
STOP_WORDS = {
    "это", "как", "что", "нет", "или", "уже", "ещё", "все", "был", "была",
    "были", "быть", "есть", "для", "под", "над", "при", "без", "про",
    "через", "очень", "там", "тут", "так", "где", "кто", "когда", "почему",
    "зачем", "да", "но", "а", "и", "в", "на", "с", "по", "к", "из", "от",
    "о", "то", "не", "он", "она", "они", "мы", "вы", "ты", "я", "же", "бы",
    "ли", "ну", "вот", "весь", "этот", "эта", "эти", "мой", "твой", "свой",
    "наш", "ваш", "его", "её", "их", "который", "себя", "только", "просто",
    "вообще", "конечно", "наверно", "можно", "надо",
}

tg_app: Optional[Client] = None


# ============================================================
# БАЗА ДАННЫХ
# ============================================================

def init_db():
    os.makedirs("/data", exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS posts (
            id TEXT PRIMARY KEY,
            content TEXT,
            author_id TEXT,
            author_username TEXT,
            author_display_name TEXT,
            author_avatar TEXT,
            author_verified INTEGER DEFAULT 0,
            author_has_nuksta INTEGER DEFAULT 0,
            likes_count INTEGER DEFAULT 0,
            comments_count INTEGER DEFAULT 0,
            reposts_count INTEGER DEFAULT 0,
            views_count INTEGER DEFAULT 0,
            is_repost INTEGER DEFAULT 0,
            original_post_id TEXT,
            original_post_json TEXT,
            has_attachments INTEGER DEFAULT 0,
            has_poll INTEGER DEFAULT 0,
            dominant_emoji TEXT,
            created_at TEXT,
            edited_at TEXT,
            raw_json TEXT,
            collected_at TEXT DEFAULT (datetime('now')),
            posted_to_tg INTEGER DEFAULT 0
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS attachments (
            id TEXT PRIMARY KEY,
            post_id TEXT NOT NULL,
            type TEXT,
            url TEXT,
            width INTEGER,
            height INTEGER,
            mime_type TEXT,
            filename TEXT,
            size INTEGER,
            FOREIGN KEY (post_id) REFERENCES posts(id)
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS hashtags (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            post_id TEXT NOT NULL,
            tag TEXT NOT NULL,
            FOREIGN KEY (post_id) REFERENCES posts(id)
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS trend_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            detected_at TEXT,
            word TEXT,
            count INTEGER,
            baseline REAL,
            ratio REAL
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS tg_post_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            post_id TEXT,
            posted_at TEXT,
            reason TEXT,
            FOREIGN KEY (post_id) REFERENCES posts(id)
        )
    """)

    cur.execute("PRAGMA table_info(posts)")
    existing = {row[1] for row in cur.fetchall()}
    for col_name, col_type in [
        ("posted_to_tg", "INTEGER DEFAULT 0"),
        ("author_avatar", "TEXT"),
        ("author_verified", "INTEGER DEFAULT 0"),
        ("author_has_nuksta", "INTEGER DEFAULT 0"),
        ("original_post_json", "TEXT"),
        ("has_poll", "INTEGER DEFAULT 0"),
        ("dominant_emoji", "TEXT"),
    ]:
        if col_name not in existing:
            cur.execute(f"ALTER TABLE posts ADD COLUMN {col_name} {col_type}")

    conn.commit()
    conn.close()
    print("[DB] База готова")


def save_posts(posts: list[dict]) -> int:
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    new_count = 0

    for post in posts:
        post_id = post["id"]
        author = post.get("author", {})
        original = post.get("originalPost")
        original_id = original["id"] if original else None
        original_json = json.dumps(original, ensure_ascii=False) if original else None

        cur.execute(
            """INSERT OR IGNORE INTO posts
               (id, content, author_id, author_username, author_display_name,
                author_avatar, author_verified, author_has_nuksta,
                likes_count, comments_count, reposts_count, views_count,
                is_repost, original_post_id, original_post_json,
                has_attachments, has_poll, dominant_emoji,
                created_at, edited_at, raw_json)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                post_id, post.get("content", ""), author.get("id"),
                author.get("username"), author.get("displayName"),
                author.get("avatar"), 1 if author.get("verified") else 0,
                1 if author.get("hasNuksta") else 0,
                post.get("likesCount", 0), post.get("commentsCount", 0),
                post.get("repostsCount", 0), post.get("viewsCount", 0),
                1 if original else 0, original_id, original_json,
                1 if post.get("attachments") else 0,
                1 if post.get("poll") else 0,
                post.get("dominantEmoji"),
                post.get("createdAt"), post.get("editedAt"),
                json.dumps(post, ensure_ascii=False),
            ),
        )

        if cur.rowcount > 0:
            new_count += 1
            for att in post.get("attachments", []):
                cur.execute(
                    """INSERT OR IGNORE INTO attachments
                       (id, post_id, type, url, width, height, mime_type, filename, size)
                       VALUES (?,?,?,?,?,?,?,?,?)""",
                    (att["id"], post_id, att.get("type"), att.get("url"),
                     att.get("width"), att.get("height"), att.get("mimeType"),
                     att.get("filename"), att.get("size")),
                )
            for span in post.get("spans", []):
                if span.get("type") == "hashtag":
                    cur.execute(
                        "INSERT OR IGNORE INTO hashtags (post_id, tag) VALUES (?,?)",
                        (post_id, span["tag"]),
                    )

    conn.commit()
    conn.close()
    return new_count


# ============================================================
# СБОР ПОСТОВ
# ============================================================

async def fetch_posts(client, cursor=None, limit=POSTS_PER_REQUEST):
    params = {"limit": limit}
    if cursor:
        params["cursor"] = cursor
    response = await client.get(f"{API_BASE}/posts", params=params)
    if response.status_code == 401:
        print("[API] 401 — токен истёк")
        return {"data": {"posts": [], "pagination": {"hasMore": False}}}
    if response.status_code == 429:
        print("[API] 429 — жду 10 сек...")
        await asyncio.sleep(10)
        return await fetch_posts(client, cursor, limit)
    response.raise_for_status()
    return response.json()


async def collect_new_posts(client, max_pages=MAX_PAGES_PER_RUN):
    all_posts = []
    cursor = None
    for _ in range(max_pages):
        data = await fetch_posts(client, cursor)
        posts = data.get("data", {}).get("posts", [])
        if not posts:
            break
        all_posts.extend(posts)
        if not data.get("data", {}).get("pagination", {}).get("hasMore"):
            break
        cursor = data["data"]["pagination"]["nextCursor"]
        await asyncio.sleep(0.3)
    return all_posts


# ============================================================
# ОТБОР
# ============================================================

def is_already_posted(post_id):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("SELECT id FROM tg_post_log WHERE post_id = ?", (post_id,))
    result = cur.fetchone()
    conn.close()
    return result is not None


def posts_posted_last_hour():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    one_hour_ago = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    cur.execute("SELECT COUNT(*) FROM tg_post_log WHERE posted_at > ?", (one_hour_ago,))
    count = cur.fetchone()[0]
    conn.close()
    return count


def mark_as_posted(post_id, reason):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO tg_post_log (post_id, posted_at, reason) VALUES (?, ?, ?)",
        (post_id, datetime.now(timezone.utc).isoformat(), reason),
    )
    cur.execute("UPDATE posts SET posted_to_tg = 1 WHERE id = ?", (post_id,))
    conn.commit()
    conn.close()


def select_hot_posts(posts):
    hot = []
    remaining = MAX_POSTS_PER_HOUR - posts_posted_last_hour()
    if remaining <= 0:
        return []

    for post in sorted(posts, key=lambda p: p.get("likesCount", 0), reverse=True):
        if len(hot) >= remaining:
            break
        if is_already_posted(post["id"]):
            continue
        likes = post.get("likesCount", 0)
        if likes < MIN_LIKES_FOR_POST:
            continue
        reason = f"hot ({likes} лайков)" if likes >= MIN_LIKES_HOT else f"rising ({likes} лайков)"
        hot.append({"post": post, "reason": reason})
    return hot


# ============================================================
# ТРЕНДЫ
# ============================================================

def extract_words(text):
    words = re.findall(r"[а-яёa-z]{3,}", text.lower())
    return [w for w in words if w not in STOP_WORDS]


def detect_trends():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    now = datetime.now(timezone.utc)
    window_start = (now - timedelta(minutes=TREND_WINDOW_MINUTES)).isoformat()
    baseline_start = (now - timedelta(hours=24)).isoformat()

    cur.execute("SELECT content FROM posts WHERE collected_at > ? AND content != ''", (window_start,))
    recent_words = [w for (content,) in cur.fetchall() for w in extract_words(content)]

    cur.execute("SELECT content FROM posts WHERE collected_at > ? AND content != ''", (baseline_start,))
    baseline_words = [w for (content,) in cur.fetchall() for w in extract_words(content)]
    conn.close()

    if not baseline_words:
        return []

    recent_counter = Counter(recent_words)
    baseline_counter = Counter(baseline_words)
    trends = []

    for word, count in recent_counter.most_common(50):
        baseline_per_hour = max(baseline_counter.get(word, 0) / 24, 1)
        ratio = count / baseline_per_hour
        if ratio >= TREND_THRESHOLD and count >= 3:
            trends.append({"word": word, "count": count, "baseline": round(baseline_per_hour, 1), "ratio": round(ratio, 1)})

    return sorted(trends, key=lambda t: t["ratio"], reverse=True)[:TREND_TOP_N]


# ============================================================
# TELEGRAM (без прокси — Render в США!)
# ============================================================

def format_post_for_tg(post):
    author = post.get("author", {})
    username = author.get("username", "unknown")
    display_name = author.get("displayName", username)
    content = post.get("content", "") or "🖼 [изображение]"
    likes = post.get("likesCount", 0)
    comments = post.get("commentsCount", 0)
    reposts = post.get("repostsCount", 0)
    views = post.get("viewsCount", 0)
    emoji = post.get("dominantEmoji", "")

    if len(content) > 900:
        content = content[:897] + "..."

    text = f"{emoji} <b>{display_name}</b> (@{username})\n\n"
    text += f"{content}\n\n"
    text += f"👍 {likes}  💬 {comments}  🔁 {reposts}  👁 {views}\n"
    text += f'<a href="{BASE_URL}/@{username}/post/{post["id"]}">Открыть в ИТД</a>'
    
    return text


async def send_to_telegram(post, reason):
    global tg_app
    
    if not tg_app:
        print("  [TG] ❌ Клиент не инициализирован")
        return
        
    text = format_post_for_tg(post)
    attachments = post.get("attachments", [])
    image_url = next((att["url"] for att in attachments if att.get("type") == "image"), None)
    
    try:
        if image_url:
            async with httpx.AsyncClient(timeout=30) as http_client:
                img_response = await http_client.get(image_url)
                if img_response.status_code == 200:
                    await tg_app.send_photo(
                        chat_id=TELEGRAM_CHANNEL_ID,
                        photo=img_response.content,
                        caption=text,
                        parse_mode="html"
                    )
                else:
                    await tg_app.send_message(
                        chat_id=TELEGRAM_CHANNEL_ID,
                        text=text,
                        parse_mode="html",
                        disable_web_page_preview=True
                    )
        else:
            await tg_app.send_message(
                chat_id=TELEGRAM_CHANNEL_ID,
                text=text,
                parse_mode="html",
                disable_web_page_preview=True
            )
        
        print(f"  [TG] ✅ Отправлено: @{post['author']['username']} ({reason})")
        mark_as_posted(post["id"], reason)
        
    except Exception as e:
        print(f"  [TG] ❌ Ошибка отправки: {e}")


async def send_trend_report(trends):
    global tg_app
    if not tg_app or not trends:
        return
        
    lines = ["🔥 <b>Тренды за час:</b>\n"]
    for i, t in enumerate(trends[:5], 1):
        lines.append(f"{i}. «{t['word']}» — ×{t['ratio']} ({t['count']} упоминаний)")
    
    try:
        await tg_app.send_message(
            chat_id=TELEGRAM_CHANNEL_ID,
            text="\n".join(lines),
            parse_mode="html"
        )
        print("  [TG] ✅ Тренд-отчёт отправлен")
    except Exception as e:
        print(f"  [TG] ❌ Ошибка отчёта: {e}")


async def init_telegram():
    global tg_app
    
    print("[TG] Инициализация pyrogram...")
    
    tg_app = Client(
        name="itd_bot_render",
        bot_token=TELEGRAM_BOT_TOKEN,
        api_id=12345,
        api_hash="abc123",
        in_memory=True,
    )
    
    try:
        await tg_app.start()
        me = await tg_app.get_me()
        print(f"[TG] ✅ Бот @{me.username} подключён!")
        return True
    except Exception as e:
        print(f"[TG] ❌ Ошибка: {e}")
        return False


# ============================================================
# ГЛАВНЫЙ ЦИКЛ
# ============================================================

async def main_loop(token):
    global tg_app
    
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/147.0.0.0 Safari/537.36",
        "X-Requested-With": "XMLHttpRequest",
        "Referer": BASE_URL,
        "Origin": BASE_URL,
    }
    
    print("\n🔄 Запуск цикла\n")
    
    async with httpx.AsyncClient(
        base_url=BASE_URL, headers=headers, timeout=30, follow_redirects=True
    ) as client:
        last_trend_time = datetime.now(timezone.utc) - timedelta(hours=1)
        
        while True:
            try:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] Проверка...")
                
                posts = await collect_new_posts(client)
                if posts:
                    new = save_posts(posts)
                    print(f"  [DB] +{new} новых (собрано {len(posts)})")
                    
                    for item in select_hot_posts(posts):
                        print(f"  🔥 TG: {item['reason']}")
                        await send_to_telegram(item["post"], item["reason"])
                        await asyncio.sleep(2)
                
                now = datetime.now(timezone.utc)
                if (now - last_trend_time).total_seconds() > 900:
                    print("  📊 Тренды...")
                    trends = detect_trends()
                    if trends:
                        for t in trends[:5]:
                            print(f"     • {t['word']} (×{t['ratio']})")
                        await send_trend_report(trends)
                    last_trend_time = now
                
                print(f"  ⏳ Ожидание {COLLECT_INTERVAL} сек...\n")
                await asyncio.sleep(COLLECT_INTERVAL)
                
            except KeyboardInterrupt:
                raise
            except Exception as e:
                print(f"  ❌ Ошибка: {e}")
                await asyncio.sleep(10)


async def main():
    print("=" * 50)
    print("  📡 TrendCross on Render")
    print("=" * 50)
    
    init_db()
    
    token = ITD_TOKEN
    if not token:
        token = os.environ.get("ITD_TOKEN", "")
        if not token:
            print("❌ ITD_TOKEN не задан!")
            sys.exit(1)
    
    print(f"[TG] Канал: {TELEGRAM_CHANNEL_ID}")
    
    if not await init_telegram():
        print("❌ Telegram не подключён")
        sys.exit(1)
    
    await main_loop(token)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 Остановлено.")
    finally:
        if tg_app:
            asyncio.run(tg_app.stop())