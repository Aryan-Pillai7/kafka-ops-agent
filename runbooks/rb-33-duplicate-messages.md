# RB-33 Duplicate messages

Consumers see the same message more than once.

## Steps

1. Turn on idempotence in the producer, so that retries do not write twice.
2. Commit offsets after the work is done, and make the work safe to repeat.
3. Use transactions if reading and writing must happen together.
