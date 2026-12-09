#!/usr/bin/env python3
"""
vipergirls.to forum photo-set watcher.

Flow (plain HTTP, no browser):
  forum   : /forums/303-Artistic-Photo-Sets            -> thread ids + titles
  thread  : /showthread.php?t=<id>                     -> image.imx.to thumbnails
  full    : image.imx.to/u/t/YYYY/MM/DD/<hash>.jpg     -> 250px thumbnail
            image.imx.to/u/i/YYYY/MM/DD/<hash>.jpg     -> the original (often 8000px)

Every photo is delivered as a DOCUMENT so Telegram never recompresses it: the
point here is the largest available pixel count, and a "photo" message always
gets resized. Documents batch 10 per sendMediaGroup, so a 300-photo set still
costs ~30 calls.

One thread per run: these sets are huge (hundreds of multi-MB files), and mixing
them with the other bots would saturate the chat rate limit.

Delivery is resumable: progress is checkpointed every 10 photos, so a killed run
continues at the exact next photo instead of restarting or skipping.
"""
import json
import os
import re
import sys
import time
from datetime import datetime, timezone

import requests

from _gh_state import h as hid, load_state, save_state, acquire_lock, release_lock
from _gh_state import load_state as _load, save_state as _save
import _tg
from _tg import tg

FORUM = "https://vipergirls.to/forums/303-Artistic-Photo-Sets"
BASE = "https://vipergirls.to"
# A second workflow can run in parallel by setting VIPER_LANE=2. Each lane gets
# its own lock and its own progress files, so the two never fight over state -
# but they share the same seen-set, so a thread is never delivered twice.
LANE = os.environ.get("VIPER_LANE", "1").strip() or "1"
_SUF = "" if LANE == "1" else f"_l{LANE}"
STATE_NAME = "threads.json"          # shared: dedupe across lanes
PROG_PREFIX = f"thread{_SUF}_"       # per lane: progress files
CHAT = os.environ.get("VIPER_CHAT_ID", "") or os.environ.get("TORR_OWNER_ID", "")
API = _tg.API

# one thread per run by default; its photos may span several runs
MAX_THREADS = int(os.environ.get("VIPER_MAX_THREADS", "1"))
RUN_BUDGET = float(os.environ.get("VIPER_RUN_BUDGET", "1200"))
HARD_STOP = float(os.environ.get("VIPER_HARD_STOP", "1650"))
GROUP = 10

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
H = {"User-Agent": UA,
     "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
     "Accept-Language": "en-US,en;q=0.9"}

try:
    from html import escape as esc
except ImportError:
    import html as _h
    esc = _h.escape

# forum thread listings hide titles in id="thread_title_<id>"
THREAD_RE = re.compile(r'id="thread_title_(\d+)"[^>]*>\s*(?:<[^>]+>)*\s*([^<]{2,200})')
# thumbnails, and we can rebuild the original from the same hash
PHOTO_RE = re.compile(r'image\.imx\.to/u/t/(\d{4}/\d{2}/\d{2})/([A-Za-z0-9_\-]+)\.jpg')


def _get(s, url, headers=None, tries=3, timeout=60, **kw):
    last = None
    for attempt in range(tries):
        try:
            r = s.get(url, headers=headers or H, timeout=timeout, **kw)
            if r.status_code == 200:
                return r
            last = f"HTTP {r.status_code}"
        except Exception as e:
            last = type(e).__name__
        if attempt < tries - 1:
            time.sleep(2 * (attempt + 1))
    print(f"  GET failed after {tries} tries ({last}): {url[:70]}", file=sys.stderr)
    return None


# ------------------------------------------------------------------ scraping
def forum_threads(s):
    """Forum page -> [(thread_id, title), ...] newest first."""
    r = _get(s, FORUM, timeout=60)
    if r is None:
        return []
    out, seen = [], set()
    for m in THREAD_RE.finditer(r.text):
        tid, title = m.group(1), re.sub(r"<[^>]+>", "", m.group(2)).strip()
        if not title or tid in seen:
            continue
        # the forum pins announcement threads at the top; they hold no photos
        if re.search(r"guidelines|rules|announcement|please read", title, re.I):
            continue
        seen.add(tid)
        out.append((tid, esc(title)))
    return out


def thread_photos(s, tid):
    """Thread -> (title, [(datepath, hash), ...]) preserving page order."""
    r = _get(s, f"{BASE}/showthread.php?t={tid}", timeout=90)
    if r is None:
        return "", []
    title = ""
    m = re.search(r"<title>(.*?)</title>", r.text, re.S)
    if m:
        title = re.sub(r"\s+-\s+.*$", "", m.group(1)).strip()
    keys, seen = [], set()
    for datepath, hsh in PHOTO_RE.findall(r.text):
        k = (datepath, hsh)
        if k not in seen:
            seen.add(k)
            keys.append(k)
    return esc(title), keys


def original_url(datepath, hsh):
    """The thumbnail lives under /u/t/, the untouched original under /u/i/."""
    return f"https://image.imx.to/u/i/{datepath}/{hsh}.jpg"


# ------------------------------------------------------- resumable progress
def prog_name(tid):
    return f"{PROG_PREFIX}{tid}.json"


def get_progress(tid, prefix=None):
    try:
        d = _load(f"{prefix or PROG_PREFIX}{tid}.json")
        return d if d.get("keys") else None
    except Exception:
        return None


def busy_elsewhere(tid):
    """True if the OTHER lane holds progress for this thread."""
    for other in ("", "_l2", "_l3"):
        if other == _SUF:
            continue
        if get_progress(tid, prefix=f"thread{other}_"):
            return True
    return False


def put_progress(tid, keys, sent, head_sent=False):
    _save(prog_name(tid), {"keys": keys, "sent": sent, "total": len(keys),
                           "head_sent": bool(head_sent)})


def drop_progress(tid):
    from _gh_state import _rq, _gh_headers
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    api = _tg.API.split("/bot")[0]
    url = f"{api}/repos/{repo}/contents/state/{prog_name(tid)}"
    r = _rq.get(url, headers=_gh_headers(), timeout=30)
    if r.status_code == 200:
        _rq.delete(url, headers=_gh_headers(),
                   json={"message": "thread complete", "sha": r.json()["sha"],
                         "branch": os.environ.get("GITHUB_REF_NAME", "main") or "main"},
                   timeout=30)


# ------------------------------------------------------------------ delivery
def deliver_thread(s, tid, list_title, now, seen):
    prog = get_progress(tid)
    if prog:
        keys = [tuple(k) for k in prog["keys"]]
        sent_count = int(prog.get("sent", 0))
        title = list_title
        head_sent = bool(prog.get("head_sent", sent_count > 0))
        print(f"  resuming at {sent_count}/{len(keys)}", file=sys.stderr)
    else:
        title2, keys = thread_photos(s, tid)
        title = title2 or list_title
        sent_count = 0
        head_sent = False
        if not keys:
            print("  no photos in this thread, marking seen", file=sys.stderr)
            seen[hid(tid)] = now
            save_state(STATE_NAME, seen)
            return True
        put_progress(tid, keys, 0, False)
        print(f"  {len(keys)} photos", file=sys.stderr)

    page = f"{BASE}/showthread.php?t={tid}"
    if not head_sent:
        cap = (f'📚 <b><a href="{page}">{title}</a></b>\n'
               f'{len(keys)} عکس — به‌صورت فایل، بدون افت کیفیت')
        if tg("sendMessage", chat_id=CHAT, text=cap, parse_mode="HTML",
              disable_web_page_preview="true"):
            head_sent = True
            put_progress(tid, keys, sent_count, True)
            time.sleep(2)

    t0 = time.time()
    while sent_count < len(keys):
        if time.time() - t0 > HARD_STOP:
            print(f"  hard stop at {sent_count}/{len(keys)}, resuming next run",
                  file=sys.stderr)
            return False

        chunk = keys[sent_count:sent_count + GROUP]
        urls = [original_url(d, h) for d, h in chunk]
        blobs = _tg.prepare_photos(urls, log=False)

        if not blobs:
            print(f"  group at {sent_count} unusable, skipping", file=sys.stderr)
            sent_count += len(chunk)
            put_progress(tid, keys, sent_count, head_sent)
            continue

        caption = f'<a href="{page}">{title}</a>' if sent_count == 0 else None
        ok = _tg.send_album_count(blobs, caption)

        if ok == len(blobs):
            sent_count += len(chunk)
        elif ok > 0:
            sent_count += ok
            put_progress(tid, keys, sent_count, head_sent)
            print(f"  partial {ok}/{len(blobs)}, stopping", file=sys.stderr)
            return False
        else:
            print(f"  group at {sent_count} failed, retrying next run", file=sys.stderr)
            return False

        put_progress(tid, keys, sent_count, head_sent)
        time.sleep(1.5)

    print(f"  complete: {len(keys)} photos", file=sys.stderr)
    seen[hid(tid)] = now
    save_state(STATE_NAME, seen)
    drop_progress(tid)
    return True


# ------------------------------------------------------------------ main
def main():
    lock = acquire_lock(f"viper{_SUF}.lock")
    if lock is None:
        print("another run holds the lock, skipping", file=sys.stderr)
        return 0
    try:
        return _run()
    finally:
        release_lock(f"viper{_SUF}.lock")


def _run():
    s = requests.Session()
    s.headers.update(H)

    seen = load_state(STATE_NAME)
    threads = forum_threads(s)
    if not threads:
        return 0

    pending = [(t, n) for t, n in threads if hid(t) not in seen]
    if not pending:
        return 0

    # an unfinished thread always goes first
    resumable = [p for p in pending if get_progress(p[0])]
    fresh = [p for p in pending
             if not get_progress(p[0]) and not busy_elsewhere(p[0])]
    # lane 1 takes the head of the queue, lane 2 the next one, and so on
    skip = int(LANE) - 1
    queue = (resumable + fresh)[skip:skip + MAX_THREADS]
    if not queue and fresh:
        queue = fresh[:MAX_THREADS]

    if len(pending) > len(queue):
        print(f"{len(pending) - len(queue)} threads deferred to the next run",
              file=sys.stderr)

    now = datetime.now(timezone.utc).date().isoformat()
    done = 0
    started = time.time()

    for tid, title in queue:
        if time.time() - started > RUN_BUDGET:
            print("run budget hit, leaving the rest for next run", file=sys.stderr)
            break
        print(f"thread {tid}", file=sys.stderr)
        for attempt in range(3):
            try:
                if deliver_thread(s, tid, title, now, seen):
                    done += 1
                break
            except Exception as e:
                print(f"thread {tid} failed (try {attempt+1}/3): {e}", file=sys.stderr)
                time.sleep(5 * (attempt + 1))

    print(f"delivered {done}/{len(queue)} threads", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
