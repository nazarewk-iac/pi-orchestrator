// Deterministic stand-in for the `herdr` CLI used by tests/herdr-runner.test.ts.
// It implements only the handful of commands the pane runner calls and keeps its
// state in $HERDR_STUB_STATE; every invocation is appended to $HERDR_STUB_LOG.
import * as fs from "node:fs";

const args = process.argv.slice(2);
const logFile = process.env.HERDR_STUB_LOG;
const stateFile = process.env.HERDR_STUB_STATE;
const scenario = process.env.HERDR_STUB_SCENARIO || "success";

function readState() {
	try {
		return JSON.parse(fs.readFileSync(stateFile, "utf8"));
	} catch {
		return { status: "idle", revision: 1, prompts: 0, closed: false };
	}
}
function writeState(state) {
	fs.writeFileSync(stateFile, JSON.stringify(state));
}
function log(entry) {
	if (!logFile) return;
	fs.appendFileSync(logFile, `${JSON.stringify(entry)}\n`);
}
function emit(result) {
	process.stdout.write(`${JSON.stringify({ id: "cli:test", result })}\n`);
}
function fail(code, message) {
	process.stderr.write(`${JSON.stringify({ id: "cli:test", error: { code, message } })}\n`);
	process.exit(1);
}
function agentInfo(state) {
	return {
		agent: "pi",
		agent_status: state.status,
		name: state.name || "orch-test",
		pane_id: state.paneId || "w9:p2",
		interactive_ready: true,
		revision: state.revision,
		agent_session: { agent: "pi", kind: "id", source: "herdr:pi", value: "herdr-session-1" },
		workspace_id: "w9",
		tab_id: "w9:t1",
	};
}
function writeResult(state, text, extra = {}) {
	if (!state.resultFile) return;
	fs.mkdirSync(state.resultFile.replace(/\/[^/]+$/, ""), { recursive: true });
	const payload = {
		version: 1,
		agent: state.agent || "worker",
		text,
		aborted: false,
		stopReason: "stop",
		errorMessage: undefined,
		sessionId: "herdr-session-1",
		sessionFile: "/tmp/herdr-child-session.jsonl",
		model: "test/model",
		usage: { input: 100, output: 20, cacheRead: 3, cacheWrite: 1, cost: 0.01, contextTokens: 140 },
		turns: 2,
		toolTurns: 1,
		finishedAt: Date.now(),
		...extra,
	};
	fs.writeFileSync(state.resultFile, JSON.stringify(payload, null, 2));
	fs.writeFileSync(state.resultFile.replace(/\.json$/, ".md"), text);
}
function writeProgress(state, payload) {
	if (!state.progressFile) return;
	fs.mkdirSync(state.progressFile.replace(/\/[^/]+$/, ""), { recursive: true });
	const data = {
		turns: 0,
		toolTurns: 0,
		currentTool: null,
		currentToolStartedAt: null,
		lastEventAt: Date.now(),
		repeatCount: 0,
		updatedAt: Date.now(),
		...payload,
	};
	fs.writeFileSync(state.progressFile, JSON.stringify(data, null, 2));
}

log({ args, scenario });
const [group, command, ...rest] = args;

if (group === "pane" && command === "split") {
	const state = readState();
	state.paneId = "w9:p2";
	const env = {};
	for (let i = 0; i < rest.length; i++) {
		if (rest[i] === "--env" && rest[i + 1]) {
			const raw = rest[++i];
			const idx = raw.indexOf("=");
			env[raw.slice(0, idx)] = raw.slice(idx + 1);
		}
	}
	state.resultFile = env.PI_ORCHESTRATOR_RESULT_FILE;
	state.progressFile = env.PI_ORCHESTRATOR_PROGRESS_FILE;
	state.agent = env.PI_ORCHESTRATOR_AGENT;
	state.paneEnv = env;
	writeState(state);
	emit({ type: "pane_info", pane: { pane_id: "w9:p2", cwd: "/tmp", workspace_id: "w9", tab_id: "w9:t1", revision: 1 } });
	process.exit(0);
}
if (group === "pane" && command === "close") {
	const state = readState();
	state.closed = true;
	writeState(state);
	emit({ type: "ok" });
	process.exit(0);
}
if (group === "agent" && command === "start") {
	if (scenario === "start-fail") fail("agent_not_ready", "simulated start failure");
	const state = readState();
	if (scenario === "start-busy-once") {
		state.startAttempts = (state.startAttempts || 0) + 1;
		writeState(state);
		if (state.startAttempts < 3) {
			fail("agent_pane_busy", `agent target pane ${state.paneId || "w9:p2"} is not an available shell`);
		}
	}
	state.name = rest[0];
	state.status = "idle";
	state.revision = 1;
	state.started = true;
	writeState(state);
	emit({ type: "agent_started", agent: agentInfo(state), argv: ["pi", ...rest.slice(rest.indexOf("--") + 1)] });
	process.exit(0);
}
if (group === "agent" && command === "prompt") {
	const state = readState();
	if (scenario.startsWith("progress-")) {
		const first = (state.prompts || 0) === 0;
		state.prompts = (state.prompts || 0) + 1;
		if (first) {
			state.status = "working";
			state.revision = (state.revision || 1) + 1;
			writeState(state);
		}
		emit({ type: "prompt_submitted", agent: agentInfo(state) });
		process.exit(0);
	}
	state.prompts = (state.prompts || 0) + 1;
	state.revision = (state.revision || 1) + 1;
	if (scenario === "success" || scenario === "start-busy-once") {
		state.status = "idle";
		writeResult(state, "worker done");
	} else if (scenario === "empty-result") {
		state.status = "idle";
		writeResult(state, "");
	} else if (scenario === "length-result") {
		state.status = "idle";
		writeResult(state, "First internal/bundle:", { stopReason: "length" });
	} else if (scenario === "blocked") {
		state.status = "blocked";
	} else if (scenario === "no_result") {
		state.status = "working";
	} else if (scenario === "working-then-result") {
		state.status = "working";
	} else if (scenario === "cancel") {
		state.status = "working";
	} else if (scenario === "timeout") {
		// Not working: an unknown/stuck pane with no result must still time out.
		state.status = "unknown";
	} else {
		state.status = "idle";
	}
	writeState(state);
	emit({ type: "prompt_submitted", agent: agentInfo(state) });
	process.exit(0);
}
if (group === "agent" && command === "get") {
	emit({ type: "agent_info", agent: agentInfo(readState()) });
	process.exit(0);
}
if (group === "agent" && command === "wait") {
	const state = readState();
	if (scenario.startsWith("progress-")) {
		state.waitCount = (state.waitCount || 0) + 1;
		const n = state.waitCount;
		writeState(state);
		const failTimeout = () => setTimeout(() => fail("timeout", "timed out waiting for agent status"), 50);
		if (scenario === "progress-budget") {
			const maxTurns = Number(process.env.HERDR_STUB_MAX_TURNS || 20);
			writeProgress(state, { turns: n >= 2 ? maxTurns + 5 : maxTurns, lastEventAt: Date.now() });
			failTimeout();
		} else if (scenario === "progress-budget-pause") {
			// Reaches the budget guard (maxTurns + grace) on the second wait, then
			// settles once the parent has paused and resumed the run.
			const maxTurns = Number(process.env.HERDR_STUB_MAX_TURNS || 20);
			if (n >= 4) {
				writeProgress(state, { turns: maxTurns + 5, lastEventAt: Date.now() });
				writeResult(state, "worker done after pause");
				state.status = "idle";
				writeState(state);
				emit({ type: "agent_info", agent: agentInfo(state) });
				process.exit(0);
			}
			// n=3 keeps the stale turn count so the guard is re-evaluated after
			// the resume: a resume must not re-pause on that same count.
			writeProgress(state, { turns: n >= 2 ? maxTurns + 5 : maxTurns, lastEventAt: Date.now() });
			failTimeout();
		} else if (scenario === "progress-tool-open") {
			if (n >= 2) {
				writeProgress(state, { turns: 2, currentTool: null, currentToolStartedAt: null, lastEventAt: Date.now() });
				writeResult(state, "worker done after tool");
				state.status = "idle";
				writeState(state);
				emit({ type: "agent_info", agent: agentInfo(state) });
				process.exit(0);
			}
			const offset = Number(process.env.HERDR_STUB_TOOL_STARTED_OFFSET_MS || 0);
			writeProgress(state, {
				turns: 1,
				currentTool: "bash",
				currentToolStartedAt: Date.now() - offset,
				lastEventAt: Date.now() - 10_000,
			});
			failTimeout();
		} else if (scenario === "progress-tool-producing") {
			if (n >= 2) {
				writeProgress(state, { turns: 2, currentTool: null, currentToolStartedAt: null, lastToolOutputAt: null, lastEventAt: Date.now() });
				writeResult(state, "worker done after tool output");
				state.status = "idle";
				writeState(state);
				emit({ type: "agent_info", agent: agentInfo(state) });
				process.exit(0);
			}
			const outputOffset = Number(process.env.HERDR_STUB_TOOL_OUTPUT_OFFSET_MS || 0);
			writeProgress(state, {
				turns: 1,
				currentTool: "bash",
				currentToolStartedAt: Date.now() - 60_000,
				lastToolOutputAt: Date.now() - outputOffset,
				lastEventAt: Date.now() - 10_000,
			});
			failTimeout();
		} else if (scenario === "progress-repeat") {
			writeProgress(state, { turns: 2, repeatCount: n >= 2 ? 5 : 3, lastEventAt: Date.now() });
			failTimeout();
		} else if (scenario === "progress-long-running") {
			writeProgress(state, { turns: n, lastEventAt: Date.now() });
			failTimeout();
		} else {
			fail("unsupported", `unsupported progress scenario: ${scenario}`);
		}
	} else if (scenario === "timeout" || scenario === "cancel") {
		setTimeout(() => fail("timeout", "timed out waiting for agent status"), 50);
	} else if (scenario === "working-then-result") {
		state.waitCount = (state.waitCount || 0) + 1;
		if (state.waitCount < 4) {
			writeState(state);
			setTimeout(() => fail("timeout", "timed out waiting for agent status"), 50);
		} else {
			writeResult(state, "worker done after long work");
			state.status = "idle";
			writeState(state);
			emit({ type: "agent_info", agent: agentInfo(state) });
			process.exit(0);
		}
	} else {
		if (scenario === "no_result") {
			state.status = "idle";
			writeState(state);
		}
		emit({ type: "agent_info", agent: agentInfo(state) });
		process.exit(0);
	}
} else if (group === "agent" && command === "read") {
	process.stdout.write("pane diagnostic output\n");
	process.exit(0);
} else if (group === "agent" && command === "list") {
	emit({ type: "agent_list", agents: [agentInfo(readState())] });
	process.exit(0);
} else {
	fail("unsupported", `unsupported stub command: ${args.join(" ")}`);
}
