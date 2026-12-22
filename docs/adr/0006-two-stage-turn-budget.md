# Two-stage turn budget for subagents

Subagents (children run `pi --mode rpc --no-session`) can idle or spiral indefinitely, burning tokens with no user watching. We decided to give subagents a turn budget (default 50, configurable via orchestrator.json `maxTurns`, overridable per agent in frontmatter) enforced in two stages: at the budget the agent receives a soft-grace wrap-up instruction telling it to finish; at budget + 5 turns it is hard-killed and the run is reported as failed with a "turn budget exhausted" reason plus any output produced so far. A single-stage hard kill was rejected because it discards legitimate near-done work; the soft grace lets an agent that is almost finished land the result.

## Considered options

- pi-native limit: none exists, so the orchestrator must enforce it itself — rejected as unavailable.
- Hard-kill only (kill immediately at the budget): no wrap-up chance, loses near-done work — rejected.

The budget counts turns, but a child stalled mid-turn emits no events — a hung tool call or dead model stream idles forever without spending a turn, so the budget alone cannot reap it. A wall-clock stall watchdog complements the budget (orchestrator.json `stallTimeoutMs`, default 600000 ms): any line on the child's stdout resets it, and a child that stays silent for the timeout is hard-killed through the same path as budget exhaustion and reported as failed (`stall-timeout`) with partial output preserved. This extends ADR-0006's own motivation — a run that hangs is as much a runaway as one that spirals — so the watchdog lives in the same decision record rather than a new one.

## Amendment 2026-12-16 — Herdr parity, lifespan cap, tool-aware stall, repetition guard

The two-stage turn budget, the stall watchdog, and the failure stop reasons now apply to both delegate backends (RPC and the Herdr pane runner) with identical semantics:

- **Herdr parity for the turn budget**: the Herdr runner steers once at `maxTurns` and hard-kills at `maxTurns + 5` with `turn-budget-exhausted`, reading turn counts from the child's progress file (`PI_ORCHESTRATOR_PROGRESS_FILE`).
- **Lifespan cap**: `maxDurationMs` (default 3600000 ms) is a hard wall-clock cap on the whole run. Reaching it kills the child and reports `lifespan-exceeded`, naming an open tool in the message when one is in flight.
- **Tool-aware stall**: a stall is now "no progress while no tool call is open". While a tool call is open, the run is bounded by `toolTimeoutMs` (default 1800000 ms) instead, and an open tool older than that is killed with `tool-timeout`; a long-open tool is never mislabeled as a stall. The Herdr runner's legacy `timeout` stop reason for a child without a progress file is removed: a stall is always `stall-timeout` with the "no progress" wording, including for a child that writes no progress file.
- **Repetition guard**: the child's progress file reports consecutive identical tool calls; the runner steers once at 3 and hard-kills at 5 with `repetition-loop`.
- **Output-based tool timeout**: `tool-timeout` is output-based, not open-time-based: an open tool that keeps producing output survives past `toolTimeoutMs`, and only an open tool silent for that long fires `tool-timeout`.

Original wording above is kept as history; where it says any stdout line resets the stall, the RPC backend still behaves that way, while the Herdr backend uses the child's progress file and treats an open tool as in-flight rather than stalled.

## Amendment 2026-12-22 — pause at guards instead of hard-killing

The `turn-budget-exhausted` and `repetition-loop` guards can now pause the child and ask the parent instead of hard-killing it. `orchestrator.json` `pauseOnGuards` (default `["repetition-loop", "turn-budget-exhausted"]`) names the guards that pause; any guard not listed keeps the hard kill. At a listed guard the run enters `paused`: the concurrency slot is released, an expiry timer runs for `pauseExpiryMs` (default 900000 ms), and the parent receives a pause notice with `paused: {guard, turns, elapsedMs, runId}` telling it to `resume` (with `extraTurns`/`extraMs`), `steer` then `resume`, or `cancel`. `resume` raises the turn budget by `extraTurns` and the lifespan deadline by `extraMs`, and re-arms the guard's warning flag; expiry, cancel or abort ends the pause through the normal kill path and reports `paused-expired`. In async mode the notice rides the existing idle-gated delivery; in blocking mode the delegate call resolves with the paused result so the parent can act, and the final result is pushed after resume.
