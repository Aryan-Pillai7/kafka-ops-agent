# RB-30 Clock differs between hosts

Hosts disagree about the time, which confuses retention and logs.

## Steps

1. Compare the offset of each host with `chronyc tracking`.
2. Repair the time service on the host that differs.
3. Check topics that use the producer's time for messages with a wrong date.
