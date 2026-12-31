# RB-32 Message is too large

A producer gets `RecordTooLargeException`, or a consumer cannot read a message.

## Steps

1. Compare the message with `max.message.bytes` of the topic and `max.request.size` of the producer.
2. Store large content elsewhere and send a link to it.
3. If the limit must go up, also raise `replica.fetch.max.bytes`, so that replicas can copy the message.
