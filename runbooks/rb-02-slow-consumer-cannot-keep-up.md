# RB-02 Slow consumer cannot keep up

Every partition is being read and every member has work, but messages arrive faster than they are handled. Lag grows evenly across the partitions.

## Steps

1. Compare messages produced per second with messages consumed per second. A lasting gap means the consumer is too slow.
2. Measure the time spent on one message. Slow database calls and calls to other services are the usual cause.
3. Handle messages in batches, or make slow calls in parallel while keeping the order inside a partition.
4. If the code cannot be made faster, add consumers up to the number of partitions.
