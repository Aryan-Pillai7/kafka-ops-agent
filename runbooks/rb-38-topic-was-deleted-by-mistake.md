# RB-38 Topic was deleted by mistake

A topic is gone, and producers and consumers fail.

## Steps

1. Stop the consumers, so that they do not commit new offsets.
2. Create the topic again with the same partitions and settings.
3. Restore the messages from a mirror cluster or another copy. Kafka cannot undo a deletion.
