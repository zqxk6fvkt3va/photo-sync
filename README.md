# photo-sync

Scheduled watcher for a photo-set forum. One thread per run, every image sent
as a **document** so Telegram never recompresses it (the point is maximum
resolution, not a thumbnail).

- `scripts/viper_monitor.py` - forum -> thread -> image host -> originals
- `scripts/_tg.py` - paced delivery, 10 per media group, resumable checkpoints
- `scripts/_gh_state.py` - seen-set in `state/`, hashed ids only

Secrets: `BOT_TOKEN`, `OWNER_ID`, `STATE_TOKEN` (Contents: read & write).

<!-- 2026-12-08T11:59:49Z -->
