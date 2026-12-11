#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Arm queued posts as Telegram-native scheduled messages (GitHub Actions).

Each post is one JSON file in queue/:

    {
      "id": "post-0001",
      "scheduled_at": "2026-12-05T18:00:00+03:30",
      "source": "https://t.me/SomeChannel/123",
      "target": "@Matin_Work",
      "text": "rewritten post text"
    }

How it works now (scheduling lives inside Telegram):

1. GitHub Actions runs on push (and as a periodic retry safety net).
2. For every item in queue/ this script hands the post to Telegram with a
   native schedule date (the `schedule` argument of Telethon). Telegram then
   holds the message in the channel's "Scheduled Messages" and publishes it
   itself at that exact time - no waiting on GitHub's cron accuracy.
3. Media (photo/video/file) is copied from the source post when Telegram
   publishes; the repository stores only text and the source link.
4. After Telegram accepts the scheduled message the file is removed from the
   working tree and the workflow commits the removal.

An item whose time is already in the past (or < 60s away) is sent immediately
instead. Before arming, already-scheduled messages in the target chat are read
so a re-run never arms the same text twice.

Environment: TG_API_ID, TG_API_HASH, TG_SESSION, SENDER_DRY_RUN=1
"""

import asyncio
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from telethon import TelegramClient, errors
from telethon.sessions import StringSession
from telethon.tl import types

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
MIN_SCHEDULE_LEAD = timedelta(seconds=60)


def parse_source(link):
    match = LINK_RE.match((link or "").strip())
    if not match:
        raise ValueError("unsupported source link: %r" % link)
    if match.group("internal"):
        return int("-100" + match.group("internal")), int(match.group("msg_id"))
    return match.group("username"), int(match.group("msg_id"))


def text_units(text):
    return len(text.encode("utf-16-le")) // 2


def scheduled_utc(item):
    when = datetime.fromisoformat(item["scheduled_at"].replace("Z", "+00:00"))
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return when.astimezone(timezone.utc)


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
    # A text post with a link carries MessageMediaWebPage, which is NOT a file;
    # Telethon still exposes the preview as msg.photo/msg.document, so check the
    # media type itself instead of trusting those shortcuts.
    return isinstance(
        getattr(msg, "media", None),
        (types.MessageMediaPhoto, types.MessageMediaDocument),
    )


async def album_files(client, msg, link):
    entity, msg_id = parse_source(link)
    around = await client.get_messages(
        entity, limit=50, min_id=max(1, msg_id - 25), max_id=msg_id + 25
    )
    members = [m for m in around if m.grouped_id == msg.grouped_id and has_media(m)]
    members.sort(key=lambda m: m.id)
    return [m.media for m in members]


def norm_text(text):
    return re.sub(r"\s+", " ", (text or "").strip())


async def already_scheduled(client, target):
    """Texts of messages already sitting in the target chat's schedule."""
    seen = set()
    try:
        async for msg in client.iter_messages(target, limit=100, scheduled=True):
            if msg and msg.message:
                seen.add(norm_text(msg.message))
    except Exception as exc:
        print("warning: could not read scheduled messages for %s: %s" % (target, exc))
    return seen


async def process(client, item, when, seen, dry_run=False):
    label = item.get("id") or item["_path"].name
    target = item["target"]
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

    if norm_text(text) in seen:
        print("skip %s -> %s | already scheduled with same text" % (label, target))
        return

    kind = "album(%d)" % len(files) if len(files) > 1 else ("media" if files else "text")
    now = datetime.now(timezone.utc)
    schedule = when if when - now >= MIN_SCHEDULE_LEAD else None
    mode = "immediate" if schedule is None else "scheduled %s UTC" % schedule.isoformat()

    if dry_run:
        print("[dry-run] %s -> %s | %s | %s | %r" % (label, target, kind, mode, text[:60]))
        return

    sent = None
    if len(files) > 1:
        sent = await client.send_file(target, files, caption=text, schedule=schedule)
    elif files:
        sent = await client.send_file(target, files[0], caption=text, schedule=schedule)
    else:
        sent = await client.send_message(target, text, schedule=schedule)
    seen.add(norm_text(text))
    msg_id = getattr(sent, "id", None)
    print("armed %s -> %s | %s | %s | tg_msg=%s" % (label, target, kind, mode, msg_id))


async def main():
    missing = [n for n in ("TG_API_ID", "TG_API_HASH", "TG_SESSION") if not os.environ.get(n)]
    if missing:
        print("missing environment variables: %s" % ", ".join(missing))
        return 1

    dry_run = os.environ.get("SENDER_DRY_RUN") == "1"
    items = load_queue()
    print("queue: %d item(s) to arm" % len(items))
    if not items:
        return 0

    armed = []
    failures = []
    async with TelegramClient(
        StringSession(os.environ["TG_SESSION"]),
        int(os.environ["TG_API_ID"]),
        os.environ["TG_API_HASH"],
    ) as client:
        seen_cache = {}
        for item in items:
            label = item.get("id") or item["_path"].name
            target = item["target"]
            when = scheduled_utc(item)
            if target not in seen_cache:
                seen_cache[target] = await already_scheduled(client, target)
            seen = seen_cache[target]
            ok = False
            for attempt in range(1, 4):
                try:
                    await process(client, item, when, seen, dry_run=dry_run)
                    ok = True
                    break
                except errors.FloodWaitError as exc:
                    wait = int(getattr(exc, "seconds", 60)) + 5
                    print("flood wait %ss for %s" % (wait, label))
                    await asyncio.sleep(min(wait, 120))
                except errors.ScheduleDateInvalidError as exc:
                    print("schedule date rejected for %s (%s); sending immediately" % (label, exc))
                    item = dict(item)
                    item["scheduled_at"] = (
                        datetime.now(timezone.utc) - timedelta(minutes=1)
                    ).isoformat()
                    try:
                        await process(client, item, scheduled_utc(item), seen, dry_run=dry_run)
                        ok = True
                        break
                    except Exception as exc2:
                        print("immediate send failed for %s: %s: %s" % (label, type(exc2).__name__, exc2))
                except errors.ScheduleTooMuchError as exc:
                    print("too many scheduled messages in %s: %s" % (target, exc))
                    failures.append(label)
                    break
                except Exception as exc:
                    print("attempt %d failed for %s: %s: %s" % (attempt, label, type(exc).__name__, exc))
                    if attempt < 3:
                        await asyncio.sleep(15)
            if ok:
                armed.append(label)
                if not dry_run:
                    item["_path"].unlink()
            else:
                failures.append(label)
            await asyncio.sleep(2)

    print("armed %d of %d" % (len(armed), len(items)))
    if failures:
        print("FAILED (left in queue): %s" % ", ".join(failures))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
