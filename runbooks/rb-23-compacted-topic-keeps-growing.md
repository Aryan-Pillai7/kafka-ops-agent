# RB-23 Compacted topic keeps growing

A topic with `cleanup.policy=compact` grows although it has few keys.

## Steps

1. Check in the broker's log that the log cleaner thread is still running.
2. Look for messages without a key. They cannot be compacted.
3. Lower `min.cleanable.dirty.ratio` to compact more often.
