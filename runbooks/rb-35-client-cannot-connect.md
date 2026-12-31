# RB-35 Client cannot connect

A client reaches the first broker but then fails with a timeout or an unknown host.

## Steps

1. Read the addresses in the metadata. The client must be able to reach every advertised listener.
2. Correct `advertised.listeners` on the brokers.
3. Check the firewall for each broker, not only the first.
