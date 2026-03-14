from __future__ import annotations

import re
import sys
from datetime import datetime, timezone

MAX_TELEGRAM_MESSAGE = 3500
THREAD_ID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
KNOWN_COMMANDS = {
    "start",
    "help",
    "new",
    "switch",
    "list",
    "current",
    "status",
    "cancel",
    "steer",
    "rename",
    "reset",
    "close",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def eprint(message: str) -> None:
    timestamp = datetime.now().strftime("%F %T")
    print(f"[{timestamp}] {message}", file=sys.stderr, flush=True)


def slugify(value: str) -> str:
    slug = re.sub(r"[^a-zA-Z0-9_-]+", "-", value.strip())
    slug = re.sub(r"-{2,}", "-", slug).strip("-_")
    return slug[:48] or "session"


def split_text(text: str, limit: int = MAX_TELEGRAM_MESSAGE) -> list[str]:
    if len(text) <= limit:
        return [text]

    parts: list[str] = []
    remaining = text
    while len(remaining) > limit:
        cut = remaining.rfind("\n", 0, limit)
        if cut <= 0:
            cut = remaining.rfind(" ", 0, limit)
        if cut <= 0:
            cut = limit
        parts.append(remaining[:cut].rstrip())
        remaining = remaining[cut:].lstrip()
    if remaining:
        parts.append(remaining)
    return parts


def is_thread_id(value: str) -> bool:
    return bool(THREAD_ID_RE.match(value.strip()))
