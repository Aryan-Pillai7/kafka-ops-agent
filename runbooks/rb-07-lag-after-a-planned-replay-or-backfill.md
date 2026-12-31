# RB-07 Lag after a planned replay or backfill

Lag jumps at once because offsets were reset or a large load was sent on purpose, and then falls steadily.

## Steps

1. Ask whether somebody reset the offsets or started a backfill.
2. Estimate the time to finish from the lag and the difference between the consume and produce rates.
3. Leave the group alone if that time is acceptable, and silence the alert until then.
