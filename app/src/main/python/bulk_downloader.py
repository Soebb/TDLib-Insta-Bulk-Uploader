"""Instagram bulk downloader with one SQLite database per imported link batch."""
import hashlib
import json
import re
import sqlite3
import time
import uuid
from pathlib import Path

import yt_dlp

URL_PATTERN = re.compile(r"https?://(?:www\.)?(?:instagram\.com|instagr\.am)/[^\s<>]+", re.IGNORECASE)


def extract_links(text):
    urls, seen = [], set()
    for match in URL_PATTERN.findall(text or ""):
        url = match.rstrip(".,;)]}\\\"'")
        if url and url not in seen:
            urls.append(url)
            seen.add(url)
    return urls


def _connect(database_path):
    conn = sqlite3.connect(str(database_path), timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS batch_info (
            id INTEGER PRIMARY KEY CHECK(id=1),
            name TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS posts (
            url TEXT PRIMARY KEY,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS chunks (
            url TEXT NOT NULL,
            chunk_no INTEGER NOT NULL,
            signature TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (url, chunk_no),
            FOREIGN KEY (url) REFERENCES posts(url) ON DELETE CASCADE
        )
    """)
    return conn


def create_batch(database_directory, text, display_name=None):
    urls = extract_links(text)
    if not urls:
        return {"created": False, "reason": "no_links", "received": 0}
    root = Path(database_directory)
    root.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y%m%d_%H%M%S")
    batch_id = uuid.uuid4().hex[:8]
    safe_name = (display_name or "Links batch").strip() or "Links batch"
    filename = f"batch_{stamp}_{batch_id}.sqlite3"
    path = root / filename
    conn = _connect(path)
    try:
        conn.execute("INSERT INTO batch_info(id, name) VALUES(1, ?)", (safe_name,))
        conn.executemany(
            "INSERT INTO posts(url, status) VALUES(?, 'pending')",
            [(url,) for url in urls],
        )
        conn.commit()
    finally:
        conn.close()
    return {
        "created": True, "database": str(path), "filename": filename,
        "name": safe_name, "received": len(urls), "inserted": len(urls),
    }


def _counts(database_path):
    conn = _connect(database_path)
    try:
        result = {name: 0 for name in ("pending", "processing", "done", "failed", "review")}
        for status, amount in conn.execute("SELECT status, COUNT(*) FROM posts GROUP BY status"):
            result[status] = amount
        result["total"] = sum(result.values())
        row = conn.execute("SELECT name FROM batch_info WHERE id=1").fetchone()
        result["name"] = row[0] if row else Path(database_path).stem
        result["processed"] = result["total"] > 0 and result["pending"] == 0 and result["processing"] == 0 and result["review"] == 0
        result["complete"] = result["total"] > 0 and result["done"] == result["total"]
        return result
    finally:
        conn.close()


def list_batches_json(database_directory):
    root = Path(database_directory)
    batches = []
    if root.exists():
        for path in sorted(root.glob("batch_*.sqlite3"), key=lambda p: p.stat().st_mtime, reverse=True):
            try:
                info = _counts(path)
                info["path"] = str(path)
                info["filename"] = path.name
                batches.append(info)
            except sqlite3.Error:
                continue
    return json.dumps(batches, ensure_ascii=False)


def counts_json(database_path):
    return json.dumps(_counts(database_path), ensure_ascii=False)


def delete_batch(database_path):
    path = Path(database_path)
    if not path.is_file():
        return False
    info = _counts(path)
    if not info["processed"]:
        return False
    for suffix in ("", "-wal", "-shm"):
        try:
            Path(str(path) + suffix).unlink(missing_ok=True)
        except OSError:
            return False
    return True


def initialize(database_path):
    conn = _connect(database_path)
    try:
        conn.execute("UPDATE posts SET status='pending', updated_at=CURRENT_TIMESTAMP WHERE status='processing'")
        conn.execute("UPDATE posts SET status='pending', attempts=0, last_error=NULL, updated_at=CURRENT_TIMESTAMP WHERE status='failed'")
        conn.commit()
        return _counts(database_path)
    finally:
        conn.close()


def next_pending(database_path):
    conn = _connect(database_path)
    try:
        row = conn.execute(
            "SELECT url FROM posts WHERE status='pending' ORDER BY rowid LIMIT 1"
        ).fetchone()
        return row[0] if row else None
    finally:
        conn.close()


def mark_processing(database_path, url):
    conn = _connect(database_path)
    try:
        conn.execute("""
            UPDATE posts SET status='processing', attempts=attempts+1,
                last_error=NULL, updated_at=CURRENT_TIMESTAMP WHERE url=?
        """, (url,))
        conn.commit()
        row = conn.execute("SELECT attempts FROM posts WHERE url=?", (url,)).fetchone()
        return int(row[0]) if row else 0
    finally:
        conn.close()


def attempts_for(database_path, url):
    conn = _connect(database_path)
    try:
        row = conn.execute("SELECT attempts FROM posts WHERE url=?", (url,)).fetchone()
        return int(row[0]) if row else 0
    finally:
        conn.close()


def release_processing(database_path, url):
    """Return a manually stopped in-progress link to pending without consuming an attempt."""
    conn = _connect(database_path)
    try:
        conn.execute("""
            UPDATE posts
            SET status='pending',
                attempts=MAX(0, attempts-1),
                updated_at=CURRENT_TIMESTAMP
            WHERE url=? AND status='processing'
        """, (url,))
        conn.commit()
    finally:
        conn.close()


def retry_or_fail(database_path, url, error, max_attempts=4):
    conn = _connect(database_path)
    try:
        row = conn.execute("SELECT attempts FROM posts WHERE url=?", (url,)).fetchone()
        attempts = int(row[0]) if row else max_attempts
        status = "pending" if attempts < max_attempts else "failed"
        conn.execute(
            "UPDATE posts SET status=?, last_error=?, updated_at=CURRENT_TIMESTAMP WHERE url=?",
            (status, str(error)[:2000], url),
        )
        conn.commit()
        return {"status": status, "attempts": attempts, "remaining": max(0, max_attempts-attempts)}
    finally:
        conn.close()



def mark_review(database_path, url, error):
    """Hold an upload with an ambiguous Telegram result for explicit user review."""
    conn = _connect(database_path)
    try:
        conn.execute("""
            UPDATE posts SET status='review', last_error=?, updated_at=CURRENT_TIMESTAMP
            WHERE url=? AND status='processing'
        """, (str(error)[:2000], url))
        conn.commit()
    finally:
        conn.close()


def review_posts(database_path):
    conn = _connect(database_path)
    try:
        return [
            {"url": url, "error": error or "Telegram upload result is uncertain."}
            for url, error in conn.execute(
                "SELECT url, last_error FROM posts WHERE status='review' ORDER BY rowid"
            )
        ]
    finally:
        conn.close()


def review_posts_json(database_path):
    return json.dumps(review_posts(database_path), ensure_ascii=False)


def resolve_review(database_path, url, uploaded):
    conn = _connect(database_path)
    try:
        if uploaded:
            conn.execute(
                "UPDATE posts SET status='done', last_error=NULL, updated_at=CURRENT_TIMESTAMP WHERE url=? AND status='review'",
                (url,),
            )
        else:
            conn.execute(
                "UPDATE posts SET status='pending', attempts=0, last_error=NULL, updated_at=CURRENT_TIMESTAMP WHERE url=? AND status='review'",
                (url,),
            )
        conn.commit()
    finally:
        conn.close()


def mark_done(database_path, url):
    conn = _connect(database_path)
    try:
        conn.execute(
            "UPDATE posts SET status='done', last_error=NULL, updated_at=CURRENT_TIMESTAMP WHERE url=?",
            (url,),
        )
        conn.commit()
    finally:
        conn.close()


def mark_chunk_sent(database_path, url, chunk_no, signature):
    conn = _connect(database_path)
    try:
        conn.execute("""
            INSERT INTO chunks(url, chunk_no, signature, status)
            VALUES(?, ?, ?, 'sent')
            ON CONFLICT(url, chunk_no) DO UPDATE SET
                signature=excluded.signature, status='sent',
                updated_at=CURRENT_TIMESTAMP
        """, (url, int(chunk_no), signature))
        conn.commit()
    finally:
        conn.close()


def get_sent_chunks(database_path, url):
    conn = _connect(database_path)
    try:
        return {
            int(number): signature
            for number, signature in conn.execute(
                "SELECT chunk_no, signature FROM chunks WHERE url=? AND status='sent'",
                (url,),
            )
        }
    finally:
        conn.close()


def _flatten(info):
    entries = info.get("entries")
    if not entries:
        return [info]
    result = []
    for entry in entries:
        if entry:
            result.extend(_flatten(entry) if entry.get("entries") else [entry])
    return result


def _is_video(item):
    codec = item.get("vcodec")
    ext = (item.get("ext") or "").lower()
    return (codec and codec != "none") or ext in {
        "mp4", "m4v", "mov", "webm", "mkv", "avi", "3gp"
    }


def _best_format(entry):
    formats = [item for item in entry.get("formats", []) if item.get("url")]
    if not formats:
        return entry
    videos = [item for item in formats if _is_video(item)]
    candidates = videos or formats
    if not videos:
        return max(candidates, key=lambda item: (item.get("width") or 0) * (item.get("height") or 0))
    for height in (360, 480, 720):
        exact = [item for item in candidates if item.get("height") == height]
        if exact:
            return max(exact, key=lambda item: item.get("tbr") or 0)
    for limit in (360, 480, 720):
        lower = [item for item in candidates if (item.get("height") or 0) <= limit]
        if lower:
            return max(lower, key=lambda item: (item.get("height") or 0, item.get("tbr") or 0))
    return max(candidates, key=lambda item: (item.get("height") or 0, item.get("tbr") or 0))


def _media_items(info):
    result = []
    for entry in _flatten(info):
        selected = _best_format(entry)
        media_url = selected.get("url") or entry.get("url")
        if not media_url:
            continue
        media_id = str(entry.get("id") or hashlib.sha1(media_url.encode()).hexdigest()[:12])
        result.append({
            "id": media_id,
            "is_video": bool(_is_video(selected) or _is_video(entry)),
            "width": int(selected.get("width") or entry.get("width") or 0),
            "height": int(selected.get("height") or entry.get("height") or 0),
            "duration": int(entry.get("duration") or 0),
            "ext": selected.get("ext") or entry.get("ext") or "",
            "url": media_url,
            "filesize": int(selected.get("filesize") or selected.get("filesize_approx") or entry.get("filesize") or entry.get("filesize_approx") or 0),
            "mime_type": selected.get("mime_type") or entry.get("mime_type") or "",
        })
    return result


def inspect_post(url):
    options = {
        "quiet": True, "no_warnings": True, "skip_download": True,
        "noplaylist": False, "retries": 2, "extract_flat": False,
    }
    with yt_dlp.YoutubeDL(options) as ydl:
        info = ydl.extract_info(url, download=False)
    if not info:
        raise RuntimeError("yt-dlp returned no post information")
    entries = _flatten(info)
    media = _media_items(info)
    if not media:
        raise RuntimeError("No supported photo/video media was found")
    description = info.get("description") or next(
        (entry.get("description") for entry in entries if entry.get("description")), ""
    )
    return {
        "title": info.get("title") or "", "description": description or "",
        "uploader": info.get("uploader") or "", "media": media,
        "caption": (description or "").strip(),
    }


def _chunk_signature(items):
    return hashlib.sha256("|".join(item["id"] for item in items).encode()).hexdigest()


def chunk_plan(media_items, sent_chunks_json="{}"):
    sent = {int(key): value for key, value in json.loads(sent_chunks_json or "{}").items()}
    plan = []
    for start in range(0, len(media_items), 10):
        number = start // 10
        part = media_items[start:start + 10]
        signature = _chunk_signature(part)
        if sent.get(number) != signature:
            plan.append({"number": number, "signature": signature, "media": part})
    return plan


def inspect_post_json(url):
    return json.dumps(inspect_post(url), ensure_ascii=False)


def create_batch_json(database_directory, text, display_name=None):
    return json.dumps(create_batch(database_directory, text, display_name), ensure_ascii=False)


def list_batches(database_directory):
    return list_batches_json(database_directory)


def delete_batch_json(database_path):
    return json.dumps({"deleted": delete_batch(database_path)})


def sent_chunks_json(database_path, url):
    return json.dumps({str(k): v for k, v in get_sent_chunks(database_path, url).items()})


def chunk_plan_json(media_json, sent_chunks_json_value="{}"):
    return json.dumps(chunk_plan(json.loads(media_json), sent_chunks_json_value), ensure_ascii=False)
