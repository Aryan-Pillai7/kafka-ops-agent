# RB-19 Moving partitions between brokers

Partitions have to move because a broker was added, removed or is too full.

## Steps

1. Create the plan with `kafka-reassign-partitions.sh --generate` and save the current layout.
2. Apply it with a throttle, so that the move does not crowd out normal traffic.
3. Run it with `--verify` at the end. This step removes the throttle, and is often forgotten.
