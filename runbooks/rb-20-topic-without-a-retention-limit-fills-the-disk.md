# RB-20 Topic without a retention limit fills the disk

The disk of one or more brokers fills steadily. A topic keeps its messages forever because `retention.ms` and `retention.bytes` are both -1.

## Steps

1. Check which brokers are filling up and which topics have partitions on them.
2. Look for a topic with `retention.ms` and `retention.bytes` set to -1 that is not compacted.
3. Ask the owner how much history is needed. Lowering retention deletes old messages for good.
4. Set `retention.bytes` for each partition, so that the topic has a fixed largest size.
5. Check that disk use falls after the next retention run. The newest segment is never deleted.
