# Integration fixture

Simulation-only fixture for `docs/agent-integration-tests.md`.

- `integration_fixture.py` publishes the `/IntegrationTest/` topics at 10 Hz,
  including the schema-backed `Pose` and `Poses` topics. It never overwrites
  client updates to `Input`; `Echo` is published from an observation made on a
  later loop. The module refuses to run outside simulation.
- `wire_robot.py` copies the fixture into a disposable robot checkout, replaces
  the legacy `DebugConsole` import/construction with the installed
  `DebugAgent` (reading `NT_DEBUG_TOKEN` from the simulation environment), and
  installs the fixture at the end of `robotInit` without touching the existing
  single `self.debug.periodic()` call.

Phase B paired-measurement topics are opt-in via
`NT_INTEGRATION_MEASURE_PREFIX`, `NT_INTEGRATION_MEASURE_VALUE`,
`NT_INTEGRATION_FAULT_OFFSET`, and `NT_INTEGRATION_FAULT_CHANNEL`. They publish
`<prefix>/ChannelA`, `<prefix>/ChannelB`, and `<prefix>/Reference` as doubles
in degrees.
