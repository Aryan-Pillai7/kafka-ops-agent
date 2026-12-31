# RB-36 Login or permission errors

Clients get `SaslAuthenticationException` or `TopicAuthorizationException`.

## Steps

1. Check whether a password or certificate expired.
2. List the rules for the principal with `kafka-acls.sh --list`.
3. Give only the operation that is missing, on that topic or group.
