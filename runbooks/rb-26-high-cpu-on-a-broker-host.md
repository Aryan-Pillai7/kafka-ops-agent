# RB-26 High CPU on a broker host

The Linux host is busy, requests are slow and clients see timeouts.

## Steps

1. Separate user, system and wait time. High wait time points to the disk, not the CPU.
2. Check for clients that make very many small requests, and raise their `linger.ms` or `fetch.min.bytes`.
3. Look for a mismatch in message format or compression that makes the broker convert messages.
