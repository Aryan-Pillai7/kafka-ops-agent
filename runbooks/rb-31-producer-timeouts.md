# RB-31 Producer timeouts

Producers report that messages expired before they were delivered.

## Steps

1. Check that the partition has a leader and that all brokers are up.
2. Compare `delivery.timeout.ms` with the time that requests take.
3. Raise `batch.size` and `linger.ms` if the queue is full of small batches.
