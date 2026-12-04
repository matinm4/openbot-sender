#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Send due posts from queue/ to Telegram via Telethon (GitHub Actions).

Each post is one JSON file in queue/:

    {
      "id": "post-0001",
      "scheduled_at": "2026-12-05T18:00:00+03:30",
      "source": "https://t.me/SomeChannel/123",
      "target": "@Matin_Work",
      "text": "rewritten post text"
    }

Media (photo/video/file) is copied from the source post at send time; the
repository stores only text and the source link. After a successful send the
post file is removed from the working tree and the workflow commits it.

Environment: TG_API_ID, TG_API_HASH, TG_SESSION, SENDER_DRY_RUN=1
"""

import asyncio
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from telethon import TelegramClient, errors
from telethon.sessions import StringSession

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

QUEUE_DIR = Path(__file__).resolve().parent / "queue"
LINK_RE = re.compile(
    r"^(?:https?://)?(?:t\.me|telegram\.me)/"
    r"(?:c/(?P<internal>\d+)|(?P<username>[A-Za-z0-9_]+))/(?P<msg_id>\d+)"
    r"(?:\?\S*)?$"
)
MAX_CAPTION_UNITS = 1024
MAX_TEXT_CHARS = 4096


def parse_source(link):
    match = LINK_RE.match((link or "").strip())
    if not match:
        raise ValueError("unsupported source link: %r" % link)
    if match.group("internal"):
        return int("-100" + match.group("internal")), int(match.group("msg_id"))
    return match.group("username"), int(match.group("msg_id"))


def text_units(text):
    return len(text.encode("utf-16-le")) // 2


def is_due(item, now=None):
    now = now or datetime.now(timezone.utc)
    when = datetime.fromisoformat(item["scheduled_at"].replace("Z", "+00:00"))
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return when.astimezone(timezone.utc) <= now


def load_queue():
    items = []
    for path in sorted(QUEUE_DIR.glob("*.json")):
        try:
            item = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise RuntimeError("bad queue file %s: %s" % (path.name, exc))
        item["_path"] = path
        items.append(item)
    return items


async def fetch_message(client, link):
    entity, msg_id = parse_source(link)
    msg = await client.get_messages(entity, ids=msg_id)
    if msg is None:
        raise RuntimeError("source post not found: %s" % link)
    return msg


def has_media(msg):
    return bool(msg.photo or msg.document)


async def album_files(client, msg, link):
    entity, msg_id = parse_source(link)
    around = await client.get_messages(
        entity, limit=50, min_id=max(1, msg_id - 25), max_id=msg_id + 25
    )
    members = [m for m in around if m.grouped_id == msg.grouped_id and has_media(m)]
    members.sort(key=lambda m: m.id)
    return [m.media for m in members]


async def process(client, item, dry_run=False):
    label = item.get("id") or item["_path"].name
    text = (item.get("text") or "").strip()
    if not text:
        raise RuntimeError("empty text")
    msg = await fetch_message(client, item["source"])

    files = []
    if getattr(msg, "grouped_id", None):
        files = await album_files(client, msg, item["source"])
    if not files and has_media(msg):
        files = [msg.media]

    if files and text_units(text) > MAX_CAPTION_UNITS:
        raise RuntimeError(
            "caption too long for media post: %d utf-16 units" % text_units(text)
        )
    if not files and len(text) > MAX_TEXT_CHARS:
        raise RuntimeError("text too long: %d chars" % len(text))

    kind = "album(%d)" % len(files) if len(files) > 1 else ("media" if files else "text")
    if dry_run:
        print("[dry-run] %s -> %s | %s | %r" % (label, item.get("target"), kind, text[:60]))
        return

    if len(files) > 1:
        await client.send_file(item["target"], files, caption=text)
    elif files:
        await client.send_file(item["target"], files[0], caption=text)
    else:
        await client.send_message(item["target"], text)
    print("sent %s -> %s | %s" % (label, item.get("target"), kind))


async def main():
    missing = [n for n in ("TG_API_ID", "TG_API_HASH", "TG_SESSION") if not os.environ.get(n)]
    if missing:
        print("missing environment variables: %s" % ", ".join(missing))
        return 1

    dry_run = os.environ.get("SENDER_DRY_RUN") == "1"
    items = load_queue()
    due = [item for item in items if is_due(item)]
    print("queue: %d total, %d due" % (len(items), len(due)))
    if not due:
        return 0

    failures = []
    async with TelegramClient(
        StringSession(os.environ["TG_SESSION"]),
        int(os.environ["TG_API_ID"]),
        os.environ["TG_API_HASH"],
    ) as client:
        for item in due:
            label = item.get("id") or item["_path"].name
            ok = False
            for attempt in range(1, 4):
                try:
                    await process(client, item, dry_run=dry_run)
                    ok = True
                    break
                except errors.FloodWaitError as exc:
                    wait = int(getattr(exc, "seconds", 60)) + 5
                    print("flood wait %ss for %s" % (wait, label))
                    await asyncio.sleep(wait)
                except Exception as exc:
                    print("attempt %d failed for %s: %s: %s" % (attempt, label, type(exc).__name__, exc))
                    if attempt < 3:
                        await asyncio.sleep(15)
            if not ok:
                failures.append(label)
                break
            if not dry_run:
                item["_path"].unlink()
            await asyncio.sleep(2)

    if failures:
        print("FAILED: %s (left in queue)" % ", ".join(failures))
        return 1
    print("done")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
