# RB-37 Certificate is about to expire

TLS certificates of brokers or clients end soon. After that, connections fail.

## Steps

1. List the end dates of all broker certificates.
2. Load the new keystore with a dynamic setting, which needs no restart.
3. Test a new connection to each broker.
