# Leftover references cleanup

The December 28 audit identified code kept alive by tests for retired interfaces.
Preserve all 17 MCP tools, their response budgets, the on-disk format, and robot
behavior. Keep the audit as a separate historical input.

## Approaches

Maintaining the earlier Python entry points would preserve external scripts at
the cost of duplicate time filtering and summary paths. The user confirmed
there are no offline API consumers. Narrow these internal interfaces and move
their useful tests to the code that now owns the behavior.

## Design

- Capture always has an ID and a positive byte cap. Stop through the existing
  event or a limit. Test timers belong in tests.
- MCP resolves the file and checks active recordings. Resolve the window once.
  Both readers return topics with counts and window metadata. Generate summaries
  only after applying MCP limits.
- Remove unused client configuration, obsolete debug fields, redundant loop
  bookkeeping and the unused poll override. Keep robot-side output control,
  nested exception trimming, and diagnostic sidecar fields.
- Exercise the stdio client against a real loopback publisher. Refresh current
  guidance, label historical material, and remove only identified generated
  artifacts. Leave recordings and user-authored files intact.
