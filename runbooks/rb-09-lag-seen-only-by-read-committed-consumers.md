# RB-09 Lag seen only by read committed consumers

Consumers with `isolation.level=read_committed` stop at the last stable offset because a transaction was left open.

## Steps

1. Compare the last stable offset with the end of the partition. A gap that stays means a transaction is open.
2. Find the producer with the open transaction, using `kafka-transactions.sh find-hanging`.
3. Abort the hanging transaction, then check that the consumers move again.
