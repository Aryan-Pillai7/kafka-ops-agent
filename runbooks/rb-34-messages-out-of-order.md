# RB-34 Messages out of order

Messages with the same key arrive in the wrong order.

## Steps

1. Check whether partitions were added, which moves keys to other partitions.
2. Allow several requests in flight only with idempotence on.
3. Look for a consumer that handles one partition in several threads.
