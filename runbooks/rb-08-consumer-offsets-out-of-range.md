# RB-08 Consumer offsets out of range

A consumer was away for longer than the retention time, and the messages at its committed offset have been deleted.

## Steps

1. Compare the committed offset with the oldest offset of the partition. A lower one is out of range.
2. Decide whether to continue from the oldest or the newest message. Messages already deleted cannot be read again.
3. Set `auto.offset.reset` on purpose for this group, and keep retention longer than its longest outage.
