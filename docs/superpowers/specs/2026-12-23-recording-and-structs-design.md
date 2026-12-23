# Recording and NT4 structured values (#7, #8)

Human-paced robot tests need predictable disk use, visible early stops, and
replayable telemetry. Preserve the same JSON values across reads, streams and
recordings. Keep Python 3.10+, pinned dependencies and existing response limits.

## Approaches

Row counts alone vary in disk cost and cut short busy tests. Use a 100 MiB
default byte ceiling with an optional row guard. Stop before a complete UTF-8
line would overflow, or when either limit is reached. Log immediately, warn
once on the next tool response and keep the reason in the receipt. A log alone
can be invisible to clients. Remove idle stopping; background telemetry makes
it unreliable.

Tag immediate snapshots to retain initial state. Default queries and activity
to capture time when available, otherwise event time. Omit snapshots only
from capture activity. Allow explicit clock selection.

Decode published schemas dynamically so custom structs work too. Store decoded
objects and arrays directly, avoiding duplicate payloads. Use explicit type,
byte length and reason markers for undecodable buffers. Preserve legacy nulls.
Exclude struct writes, historical recovery and long-term idle monitoring.
