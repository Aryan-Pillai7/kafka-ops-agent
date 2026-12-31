# RB-22 Retention is set but old data stays

A topic has a retention limit, yet its old messages are not deleted.

## Steps

1. Check `segment.bytes` and `segment.ms`. Only closed segments can be deleted, and a quiet topic may keep one open for days.
2. Look for messages with a time in the future, which delay `retention.ms`.
3. Lower `segment.ms` for topics with little traffic.
