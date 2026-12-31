# RB-05 Stuck partition and poison messages

The committed offset of one partition does not move while new messages arrive, and the other partitions are fine. The consumer keeps failing on the same message.

## Steps

1. Compare the committed offsets of the partitions twice. One that does not move, although its member is alive, is stuck.
2. Read the message at the committed offset and look for the error it causes in the consumer's log.
3. Copy the message to a dead letter topic, so that it is not lost.
4. Move the group past that one message, then start the consumer. A restart alone fails again on the same message.
5. Make the consumer send messages it cannot handle to the dead letter topic by itself.
