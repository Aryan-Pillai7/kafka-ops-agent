# RB-24 Disk use differs between brokers

One broker's disk is much fuller than the others although the brokers are the same size.

## Steps

1. Compare the number of partitions on each broker, and then their sizes.
2. Look for one very large partition, which is often the result of a skewed key.
3. Move some large partitions to the emptiest broker with a throttle.
