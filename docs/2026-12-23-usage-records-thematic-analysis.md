# Thematic analysis of nt-mcp-server usage records

**Date:** 2026-12-23
**Data:** `usage_records/` (14 JSON transcripts + 1 Markdown transcript)
**Method:** Braun & Clarke (2006), six-phase reflexive thematic analysis: familiarisation, initial coding, theme generation, review, defining/naming, and reporting. I extracted only the `nt_*` tool calls, adjacent reasoning/final answers, and user prompts about NT/MCP rather than reading entire transcripts.

## 1. Corpus and temporal context

There are 14 JSON transcripts plus one Markdown transcript. After following `info.id`, titles, and shared message prefixes, they collapse into **six distinct use-case threads**, because most files are forks or later snapshots of the same conversation:

| Thread | Files | Active dates | Purpose |
|---|---|---|---|
| A. XboxController migration and swerve steering diagnosis | 4 JSON forks | 17–18 Sep 2026 | Real-robot telemetry, initial MCP failure, custom ntcore workaround |
| B. Sim rotation debugging | 1 JSON | 18 Sep 2026 | Live subscription/poll in sim; navX bug |
| C. Sim vs real swerve comparison | 1 JSON | 23 Sep 2026 | Live subscribe and offline recording analysis |
| D. NetworkTables debug console | 4 JSON forks | 13–15 Oct 2026 | Building/testing `/Debug/Cmd → /Debug/Out`; v0.3 upgrade; real robot and video |
| E. Limelight MegaTag2 investigation | 2 JSON forks | 19–21 Oct 2026 | Topic discovery, live reads/writes, high-rate recording/query |
| F. PathPlanner auto diagnosis | 2 JSON + 1 MD duplicate | 26 Oct–9 Nov 2026 | Recording motion/jerk, tuning, repeated query/offline analysis |

Version context from git history:

- **Pre-0.2.0** (Sep 17): connection errors were bare `{"connected": false, "status": "not connected"}`. 0.2.0 on Sep 18 added actionable connect errors, target checks, and bounded receipts.
- **0.3.0 migration** (Oct 9): merged read/write tools, new sampling/recording/selector model, tool safety annotations. The Oct 13 transcript upgrades mid-session.
- **Recording ergonomics** (Nov 9): capture clocks, time-basis filters, windows, table output, labels/idle auto-stop, activity stats, all-topic recording. Most recording pain in Oct/early Nov predates these.
- **Live debug channel** (Nov 30): `DebugAgent` plus `nt_debug_*` tools replacing the ad hoc `/Debug/Cmd` console tested in October.

---

## 2. Initial codes

Codes are data-near labels. Dates indicate the first/clearest occurrence.

### Connection and target handling

| Code | Description | Evidence |
|---|---|---|
| C1 `disconnected_while_raw_works` | MCP reported disconnected while a raw venv `ntcore` client connected and saw 119 topics | 17 Sep thread A |
| C2 `retarget_requires_disconnect` | Connecting to a new host/port while a client exists fails until `nt_disconnect` | 23 Sep C; 13 Oct D; 4 Nov F |
| C3 `failed_target_poisons_retry` | A failed connect attempt still leaves a running target, blocking the next connect | 13 Oct D; 4 Nov F |
| C4 `reconnect_after_restart` | Sim/robot restart drops the connection; agent must retry manually | 18 Sep B; 13 Oct D |
| C5 `target_ambiguity` | Localhost vs robot IP vs team number; agent asks user or discovers team number | 17 Sep A; 13 Oct D; 26 Oct F |
| C6 `port_ambiguity` | Sim appeared on port 1250 then 5810; hint text kept mentioning 5810 | 13 Oct D |
| C7 `disconnect_mid_experiment` | Closing sim produced `connected:false` during an experiment; offline tools let analysis continue | 18 Sep B; 23 Sep C |

### Human-timed experiments and capture

| Code | Description | Evidence |
|---|---|---|
| C8 `human_says_start_listening` | User prompts like "Start listening", "I am done", "done" act as the trial clock | Nearly all threads |
| C9 `blocking_call_aborted` | Blocking `nt_subscribe` was aborted by the user, but its partial recording survived | 23 Sep C |
| C10 `nonblocking_start_stop` | New start/stop recording let the agent reply immediately and wait for user "done" | 13 Oct D; 15 Oct D; 21 Oct E; 4 Nov F |
| C11 `idle_disabled_tail` | Long disabled/idle periods dominate recordings; active windows are seconds long | 17 Sep A; 23 Sep C; 4 Nov F |
| C12 `broad_capture_too_large` | Prefix capture pulled hundreds of topics; narrow topic lists preferred | 21 Oct E; 4 Nov F |
| C13 `no_selector_rejected` | Calling `start_recording` without selectors failed; added friction | 4 Nov F |

### Recording replay and query semantics

| Code | Description | Evidence |
|---|---|---|
| C14 `stale_retained_samples` | Initial retained NT values with old timestamps preceded capture start | 13 Oct D; 21 Oct E; 4 Nov F |
| C15 `event_vs_capture_span` | `event_span_seconds` was ~1,700–1,850 s while `capture_duration_seconds` was 55–102 s | 21 Oct E; 4 Nov F |
| C16 `last_seconds_misses_event` | `last_seconds` window landed on the stationary tail, missing the active run | 21 Oct E; 4 Nov F |
| C17 `topic_present_but_count_zero` | Summary reported count 0 for topics that existed in the recording | 21 Oct E |
| C18 `query_truncation` | `truncated:true` / output ceilings hid portions of recordings | 21 Oct E; 4 Nov F |
| C19 `null_structured_values` | `/PathPlanner/currentPose` and `/targetPose` recorded as `null` | 4 Nov F |
| C20 `manual_ndjson_fallback` | Agent bypassed MCP query tools and parsed the NDJSON file directly with Python | 21 Oct E; 4 Nov F |
| C21 `raw_ntcore_workaround` | Agent wrote custom `ntcore` monitor/CSV logger when MCP could not connect | 17–18 Sep A |

### Live read/write loop

| Code | Description | Evidence |
|---|---|---|
| C22 `topics_hidden_until_publish` | `/Debug/*` topics absent from list until first value; used to probe deployed code | 13 Oct D; 15 Oct D; 19 Oct E |
| C23 `write_then_read_race` | No request/response waiting; agent inserted sleeps or sampled for a guessed duration | 13 Oct D; 15 Oct D; 19 Oct E |
| C24 `identical_write_dedup` | Re-sending the same string produced no event; agent appended `# 1`, `# 2` comments or unique text | 13 Oct D; 19 Oct E |
| C25 `sample_sparsity_surprise` | `nt_sample(output="samples")` returned far fewer evolving samples than expected | 15 Oct D |
| C26 `selectors_are_essential` | Prefix/regex/wildcard filters were crucial for large Limelight/Swerve namespaces | 18 Sep B; 15 Oct D; 19 Oct E |
| C27 `timestamp_domain_confusion` | Client saw Unix time while robot saw FPGA seconds; timestamp meaning had to be investigated | 19 Oct E; 21 Oct E |

### Live instrumentation and actuation

| Code | Description | Evidence |
|---|---|---|
| C28 `eval_console_works_live` | `/Debug/Cmd` allowed introspection, method patching, and driving the robot through NT | 13–15 Oct D; 19 Oct E |
| C29 `heavy_eval_blocks_loop` | A 2000-iteration loop caused watchdog/loop-overrun warnings; those warnings overwrote `/Debug/Out` | 19 Oct E |
| C30 `real_robot_safety_protocol` | Verify enabled/teleop, limit speed, add auto-stop, restore original method, confirm stopped | 15 Oct D |
| C31 `physical_context_needed` | Telemetry interpretation required knowing robot was disabled, lifted, stalled, or blocked by field border | 15 Oct D; 4 Nov F |
| C32 `debug_console_architecture` | User argued debug console belongs with `nt-mcp-server`, not robot project | 13 Oct D |

### Evolution and workaround documentation

| Code | Description | Evidence |
|---|---|---|
| C33 `mid_session_tool_migration` | Upgrade to v0.3 removed `nt_set`/`nt_subscribe`; agent had to rediscover the surface | 13 Oct D |
| C34 `notes_and_gotchas` | Agents wrote `nt-mcp-notes.md`, `GOTCHAS.md`; project had an `nt-mcp-workflow` skill | 17 Sep A; 18 Sep B |
| C35 `multi_day_deploy_tune_loop` | Record → analyze → change gains → deploy → record again over days | 17–18 Sep A; 26 Oct–9 Nov F |

---

## 3. Themes

### Theme 1 — Connecting is a stateful negotiation, not a single call

**Subthemes:** stale target after failure; explicit disconnect before retarget; reconnection after sim/robot restart; address/port ambiguity; mid-session tool changes.

Across threads, the most repeated friction is not NT connectivity itself but the MCP client's lifecycle state. A failed connect attempt can leave a client "running" against the failed target, so the next connect fails until the agent calls `nt_disconnect` (Oct 13: 1250→5810; Nov 4: 127.0.0.1→team). The intentional refusal to silently retarget protects against mistakes, but in practice it costs extra turns, especially when the robot target is only learned during the conversation.

The Sep 17 case is more severe: every tool reported disconnected while raw `ntcore` worked, forcing a full bypass with a custom recorder. By Sep 18 the connect response includes target, connection list, elapsed time, and a hint, and Sep 23/Oct sessions connect successfully. So **C1 appears historical**, while **C2/C3/C4 remain observable later** and are still plausible current friction.

Latent meaning: the tool exposes internal connection state instead of modelling the user's intent ("be connected to this robot now"), and the agent has to manage a state machine manually.

---

### Theme 2 — Capture must follow the human experiment clock

**Subthemes:** "start listening… I am done" as external timing; blocking subscribe aborted; nonblocking recording; short enabled windows inside long recordings.

The physical experiments are human-paced. The agent repeatedly opens a listening window, tells the user to move the robot, and waits for "done". In Sep 23 the blocking `nt_subscribe(duration=45)` was aborted when the user interrupted, yet it left a useful 11.5 s recording file. The Oct 9 addition of nonblocking `start_recording`/`stop_recording` matches the workflow much better; from Oct 13 onward the agent can start a capture, answer immediately, then stop on "done".

However, recordings are dominated by disabled or idle time: 185 s to capture a 1.5 s push (Sep 23); 148 s with a 3.3 s enabled window (Sep 17); 101 s capture for a ~5 s auto run (Nov 4). The Nov 9 updates — labels, idle auto-stop, windows, activity timing — directly target this theme, though the Nov 9 transcript does not re-test them after the update.

Latent meaning: the tool needs an **experiment/session abstraction**, not just a stream recorder.

---

### Theme 3 — Replay is powerful but temporally and structurally noisy

**Subthemes:** stale retained values; event-time vs capture-time span; misaligned query windows; truncation; null structured topics; fallback to raw NDJSON.

Offline query tools were central to diagnosis: summary/samples reconstructed motion phases, stick inputs, pose, module angles, and enabled windows. But in Oct 21 and Nov 4 the agent repeatedly fought the temporal model:

- Retained initial NT values from before capture polluted the event span: `event_span_seconds` ≈ 1,735 s vs 55 s capture; 1,856 s vs 102 s capture.
- `last_seconds=30` returned the stationary post-run tail rather than the autonomous run, forcing broader queries.
- Large summary/sample responses were truncated, and one summary reported count 0 for topics that were present.
- `/PathPlanner/currentPose` and `/targetPose` became `null`, so analysis fell back to `/PathPlanner/vel` and Swerve telemetry.
- In both Oct 21 and Nov 4 the agent eventually wrote a Python script to parse the NDJSON directly.

This is the clearest example of the date caveat: **capture-clock filtering, `window` echo, activity/windows output, and aligned tables were added Nov 9**, after the problematic sessions. Those changes appear designed to address exactly this theme. The `null` structured-value issue is less clearly resolved: current `to_jsonable()` still maps raw bytes to `None`, so struct-typed topics may still be lossy unless explicitly decoded.

Latent meaning: recordings contain NT transport artifacts (retained values, mixed clocks, raw arrays/structs), while the user thinks in terms of "the autonomous run" or "when the robot moved".

---

### Theme 4 — Live writes have no conversational contract

**Subthemes:** write-and-poll race; identical-value deduplication; sparse sampling; topic invisibility until first publish.

For live interaction, the tools are mostly one-way verbs: write a topic, then poll or sample and hope the robot has processed it. The Oct 13 debug console test uncovered that NT suppresses identical values, so re-sending the same command never triggers it; the agent had to append nonces/comments. A write-typo or a delayed response could leave the agent reading stale `/Debug/Out`. In Oct 15, `nt_sample` returned only a couple of retained/end-point samples during a motion window, so the agent switched to recording plus offline query to recover the trajectory.

Topic visibility also surprised the agent: `/Debug/*` did not appear until first publication, which initially looked like "debug console is not deployed". Writing a harmless command was the only way to distinguish "absent" from "published-no-value". This is NT4-native behaviour, but the tool did not make it obvious in-place.

Latent meaning: there is no request/response or change-wait primitive; the agent fabricates correlation with sleeps, nonces, and repeated reads. The Nov 30 `DebugAgent` request-id protocol directly addresses this for debug operations, but not for arbitrary topic writes.

---

### Theme 5 — Live actuation turns telemetry into remote control, raising safety and ownership questions

**Subthemes:** eval/patch/drive over NT; loop overrun from heavy eval; real-robot safety checks; physical context; moving console ownership into the server.

The Oct debug console showed the tool's highest-value use: introspection and patching running Python objects over NT, including driving the robot and producing a choreographed motion sequence. It also exposed risks:

- A long-running command ran 2000 iterations in `robotPeriodic`, triggering watchdog/loop-overrun warnings that overwrote `/Debug/Out`.
- On a real robot the agent had to check `isEnabled`/`isTeleop`, limit speed to <0.2 m/s, embed a time-based auto-stop in the patched lambda, restore the original method, and verify zero velocity afterward.
- Telemetry only became interpretable with physical context supplied by the user: the robot was disabled, lifted, or dragging against a field border.

The user explicitly asked whether the debug console should live with `nt-mcp-server` rather than in robot code (Oct 13). The Nov 30 debug-agent work is the architectural answer: a vendored robot-side `DebugAgent` plus server-side `nt_debug_*` tools with request IDs, token checks, status/timeouts, logs, and bounded responses. The old console's loop-stall risk still exists in principle for arbitrary Python; current documentation warns that blocking `__repr__`/`__getattr__` can stall the loop.

Latent meaning: observation tools become control tools, so safety boundaries, cancellation, timeouts, and ownership must be first-class design concerns.

---

### Theme 6 — The tool contract is a moving target; workarounds become documentation

**Subthemes:** mid-session v0.3 migration; project-local notes/GOTCHAS/skills; multi-day tune loop; raw scripts as escape hatches.

The Oct 13 session upgraded to v0.3 mid-conversation. Old tools (`nt_set`, `nt_subscribe`) disappeared and the agent had to probe the new surface (`nt_write_topics`, `nt_sample`, recording suite). Earlier, after the Sep 17 MCP failure, agents wrote `nt-mcp-notes.md` and `GOTCHAS.md`, and the robot project already contained an `nt-mcp-workflow` skill. Analysis over multiple days (Sep 17–18, Oct 26–Nov 9) relied on those accumulated notes and on ad hoc Python scripts when the MCP surface did not fit.

This is partly expected for an actively developed tool, but it creates a recurring pattern: **whenever the interface lacks a concept, the agent invents local scaffolding** — CSV monitor, NDJSON parser, nonce tags, sleep-based waits, gotcha markdown. Some of those gaps later became official features (capture clock, labels, debug channel). The remaining implication is that schema/version changes should be discoverable in-tool or accompanied by migration notes in the skill so agents do not rely on memory of old tool names.

---

## 4. What appears already addressed vs. still worth attention

| Observed issue (date) | Status by 23 Dec 2026 |
|---|---|
| Bare connect failure; no target/hint (17 Sep) | Largely addressed by Sep 18 connect contracts |
| Blocking subscribe interrupted by user (23 Sep) | Addressed by nonblocking recording (Oct 9) |
| Old/new tool rename confusion (13 Oct) | Historical; 0.3.0 migration done |
| No-selector recording rejected (4 Nov) | Addressed Nov 9: records all topics when no selector |
| Stale retained samples / event-span mismatch / hard-to-find active window (Oct/Nov) | Addressed in part by Nov 9 capture-clock filters, windows, activity, labels/idle auto-stop; not yet exercised in these records |
| Ad hoc `/Debug/Cmd` console stalling loop / blind polling (Oct) | Superseded by Nov 30 `DebugAgent` + `nt_debug_*`; blocking-Python caution remains |
| Retarget refused; failed connect leaves stale target (Sep–Nov) | **Still worth reviewing**; observed repeatedly after the Sep fixes |
| Struct/bytes topics recorded as `null` (Nov 4) | **Likely still relevant**; current normalizer maps bytes to `None` |
| Topic invisible until first publish (Oct) | NT-native, but documentation/discovery guidance still useful; `nt_debug_status` now helps specifically for the debug agent |
| Query truncation/ambiguous summary windows (Oct/Nov) | Improved by Nov 9 output modes, but clearer narrowing/truncation guidance and window semantics would help |
| Sampling sparsity surprise (15 Oct) | Worth documenting or revisiting `nt_sample` semantics vs recording |

## 5. Method limitations

- The corpus contains repeated forks/snapshots; I treated them as one thread to avoid inflating a single complaint into multiple "cases".
- Evidence is mostly agent-side transcript reasoning plus user prompts; we see what the agent struggled with, not every user frustration that went unstated.
- Some issues are robot-code, Limelight, or RobotPy issues rather than MCP defects; the themes focus on where MCP behaviour shaped the workflow.
- Fix attribution relies on repository history; the Nov 9 and Nov 30 changes were not re-tested inside the supplied records, so "addressed" means implemented in the codebase, not observed working in a later transcript.
