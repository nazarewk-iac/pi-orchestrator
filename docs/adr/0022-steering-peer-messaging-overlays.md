# ADR-0022: steering, follow-up, per-dispatch overlays and peer messaging

Status: accepted (2026-11-27)

## Context

The orchestrator was strictly dispatch-and-wait: `delegate` spawns a child with a fixed agent
definition, the parent cannot change the child's direction while it runs, and every dispatch starts
a fresh context. A finished child's transcript can be opened by the human
(`/orchestrator-runs`), but the parent model cannot continue it.

OpenCode's `subagent` tool has two properties this design lacked:

- **Follow-up on a live or finished subagent** (`sessionID`), so a parent and one child can hold a
  short back-and-forth.
- **Per-call model selection**, so a cheap model can be pinned for one dispatch without a new agent
  file.

The user asked for three capabilities: steering, peer-to-peer subagents, and arbitrary specialists
(overlays) without editing a file for every role.

The existing decisions this ADR builds on:

- ADR-0002: flat orchestration — a child never orchestrates, so a worker cannot be gate-reduced.
- ADR-0011: persistent sub-sessions — every child already has a pi session file and id.
- ADR-0014: async-by-default dispatch — the parent stays available and results are pushed.
- ADR-0020: one live-session lifecycle owner.

## Decision

### 1. Steering is an RPC `steer` on the live child

`RunWatcherStartInput.start` gains `registerSteer`. `runSingleAgent` registers a handle right after
spawn; the handle writes `{type:"steer", message}` to the child's held-open stdin and returns false
once the child is settling or killed. `delegate` gains:

```js
{ action: "steer", runId, message }
```

The watcher owns the liveness check: a queued run has no child, a settled run refuses with a hint to
use `follow-up`, a live run accepts. Steering does not reset the turn budget; it is a user message
in the child's next turn.

### 2. Follow-up resumes the child's own session

A finished child keeps its pi session (ADR-0011). `delegate` gains:

```js
{ action: "follow-up", runId, task }          // or { sessionId, agent, task }
```

- A **live** target is steered (same as `steer`; no second run).
- A **finished** target is respawned with `--session <id|path>` and **without** `new_session`, so
  the prompt lands in the same transcript. The resumed run is a new run id with the normal async or
  blocking delivery.
- Session identity survives delivery confirmation: the watcher keeps a bounded
  `runId -> {agent, sessionId, sessionFile}` map after the live record is deleted.

This is the parent-mediated multi-turn primitive. It is deliberately one level: the resumed child is
still a child, not an orchestrator.

### 3. Per-dispatch overlays

`delegate` accepts `model`, `thinking`, `tools`, `blockTools`, `maxTurns`, `systemPrompt` at the top
level and on each `tasks[]`/`chain[]` entry. They overlay the base agent for that dispatch only; the
fleet name and description stay. `systemPrompt` **replaces** the agent body.

A prompt alone changes behaviour. These are the **capability** axes: model and served context,
toolset, thinking level, turn budget, and the system prompt itself. The overlay exists so a one-off
specialist does not need a markdown file, while the fleet stays enumerable and auditable.

### 4. Peer messaging is a parent-hosted router, not nested orchestration

A child cannot spawn or reach another child by itself. The parent owns every child process and its
stdin, so it is the only component that can route a message. With `p2p: true`:

- The parent starts a session-scoped **Unix-socket router** (0700 temp directory, per-session token,
  one JSON line per request).
- Each child gets `PI_ORCHESTRATOR_P2P_SOCKET`, `PI_ORCHESTRATOR_P2P_TOKEN` and
  `PI_ORCHESTRATOR_RUN_ID`, plus the extension loaded through `-e` **without** `--no-extensions` so
  normal child discovery is preserved.
- The child's `talk` tool has `{action:"list"}` and `{action:"send", to, message}`. `send` forwards
  the message to the target child as RPC `steer`, prefixed `[p2p from <runId>]`.
- Delivery is **asynchronous**: `send` returns accepted, and the reply arrives later as a steering
  message in the sender's context. There is no request/response correlation and therefore no
  deadlock. A per-sender budget (default 20) bounds the loop; turn budgets still bound the run.

This preserves ADR-0002's flat shape: the router is transport, not a second orchestrator. A child
still cannot create work; it can only message a run that already exists.

### 5. Rooms and provenance (added 2026-11-27)

A **room** is a named member set with a bounded transcript. The parent can place runs in a room at
spawn (`room` on a dispatch, `tasks[]` or `chain[]` entry), and a child can join or leave at runtime.
A room send broadcasts to every running member; `history` lets a late joiner catch up. Rooms are
in-memory and session-scoped. The parent exposes `delegate({action:"rooms"})` for inspection.

Every non-user steer is tagged with its provenance: `[parent agent steer]` or
`[peer suggestion from <agent> (run N)]`. The child's prompt adds a steering block: a tagged message
is another agent's proposal, not the user's instruction; restate its intent, check it against the
task and the repository, refuse it with a reason when wrong, and report which steers were accepted.
This addresses a measured failure mode of small local models, which follow a confident steer
literally without evaluating it.

There is no blocking `wait` action. pi delivers steering at the child's next turn boundary, so a
tool that blocked inside a turn would wait for a message pi has not delivered. The push model is the
event delivery; polling would be worse, and a wait would deadlock against the host's own queue.

## Consequences

- Steering and p2p share one delivery path (`watcher.steer`), so liveness, cancellation and session
  teardown apply to both.
- Follow-up needs a persistent child session; with `childSessions: false` a finished run has no
  session and `follow-up` asks for an explicit `sessionId` or fails.
- P2P is off by default. Enabling it adds one extension load per child and a socket per session.
- Overlays widen the tool schema; validation rejects invalid `thinking`, empty `tools`, zero
  `maxTurns` and blank prompts before any admission.
- The fork still vendors cleanly: the feature is a patch on the pinned baseline until it lands
  upstream.

## Alternatives rejected

- **Blocking `talk` (wait for the peer's next answer)**: needs reply correlation and introduces
  A-waits-B / B-waits-A deadlock. Asynchronous steering matches how the parent already steers.
- **Nested `delegate` inside children**: re-enables orchestration in workers, which ADR-0002 exists
  to prevent, and multiplies capacity and gate complexity.
- **Overlays as ephemeral agent files**: writes to the config or agent directory mid-session, races
  concurrent sessions, and leaves files behind. Pure in-memory overlays are auditable in the run
  record.
