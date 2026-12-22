import { test } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

import {
	herdrAgentName,
	parseHerdrResultFile,
	resolveDelegateBackend,
	runSingleAgentHerdr,
	type RunSingleAgentOptions,
} from "../src/delegate.ts";
import { installChildResultWriter } from "../src/index.ts";

const fixture = path.resolve("tests/fixtures/herdr-stub.mjs");

function herdrHarness(
	t: { after: (fn: () => void) => void },
	scenario: string,
	overrides: Partial<RunSingleAgentOptions> = {},
	stubEnv: Record<string, string> = {},
) {
	const directory = fs.mkdtempSync(path.join(os.tmpdir(), "herdr-runner-test-"));
	t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
	const bin = path.join(directory, "herdr");
	fs.writeFileSync(bin, `#!/bin/sh\nexec ${process.execPath} ${JSON.stringify(fixture)} "$@"\n`);
	fs.chmodSync(bin, 0o755);
	const logFile = path.join(directory, "herdr.jsonl");
	const stateFile = path.join(directory, "herdr-state.json");
	const previous = {
		HERDR_ENV: process.env.HERDR_ENV,
		HERDR_PANE_ID: process.env.HERDR_PANE_ID,
		PI_ORCHESTRATOR_HERDR_BIN: process.env.PI_ORCHESTRATOR_HERDR_BIN,
		HERDR_STUB_LOG: process.env.HERDR_STUB_LOG,
		HERDR_STUB_STATE: process.env.HERDR_STUB_STATE,
		HERDR_STUB_SCENARIO: process.env.HERDR_STUB_SCENARIO,
	};
	process.env.HERDR_ENV = "1";
	process.env.HERDR_PANE_ID = "w9:p1";
	process.env.PI_ORCHESTRATOR_HERDR_BIN = bin;
	process.env.HERDR_STUB_LOG = logFile;
	process.env.HERDR_STUB_STATE = stateFile;
	process.env.HERDR_STUB_SCENARIO = scenario;
	const previousStub: Record<string, string | undefined> = {};
	for (const [key, value] of Object.entries(stubEnv)) {
		previousStub[key] = process.env[key];
		process.env[key] = value;
	}
	t.after(() => {
		for (const [key, value] of Object.entries(previous)) {
			if (value === undefined) delete process.env[key];
			else process.env[key] = value;
		}
		for (const [key, value] of Object.entries(previousStub)) {
			if (value === undefined) delete process.env[key];
			else process.env[key] = value;
		}
	});
	const options: RunSingleAgentOptions = {
		defaultCwd: directory,
		dispatchDefaults: { model: "test/model", thinkingLevel: "low" },
		agents: [
			{
				name: "worker",
				description: "test worker",
				source: "project",
				filePath: "worker.md",
				systemPrompt: "worker system",
				tools: ["read"],
			},
		],
		agentName: "worker",
		task: "test task",
		maxTurns: 20,
		stallTimeoutMs: 5000,
		maxDurationMs: 3600000,
		toolTimeoutMs: 1800000,
		blockedTools: [],
		extensions: [],
		parentPrompt: undefined,
		getAllTools: () => [],
		cwd: undefined,
		step: undefined,
		signal: undefined,
		onUpdate: undefined,
		makeDetails: (results) => ({ mode: "single", results }),
		sessionOpts: { persist: true, parentSessionFile: path.join(directory, "parent.jsonl") },
		runId: 7,
		...overrides,
	};
	const log = (): any[] => {
		try {
			return fs
				.readFileSync(logFile, "utf8")
				.trim()
				.split("\n")
				.filter(Boolean)
				.map((line) => JSON.parse(line));
		} catch {
			return [];
		}
	};
	const state = (): any => JSON.parse(fs.readFileSync(stateFile, "utf8"));
	return { options, directory, log, state };
}

test("herdr backend: auto selects herdr only inside a Herdr pane; rpc always wins", () => {
	assert.equal(resolveDelegateBackend("auto", {}), "rpc");
	assert.equal(resolveDelegateBackend("auto", { HERDR_ENV: "1", HERDR_PANE_ID: "w1:p1" }), "herdr");
	assert.equal(resolveDelegateBackend("rpc", { HERDR_ENV: "1", HERDR_PANE_ID: "w1:p1" }), "rpc");
	assert.equal(resolveDelegateBackend("herdr", {}), "rpc", "outside Herdr the RPC fallback is mandatory");
	assert.equal(
		resolveDelegateBackend("rpc", { HERDR_ENV: "1", HERDR_PANE_ID: "w1:p1", PI_ORCHESTRATOR_DELEGATE_BACKEND: "herdr" }),
		"herdr",
	);
	assert.equal(
		resolveDelegateBackend("herdr", { HERDR_ENV: "1", HERDR_PANE_ID: "w1:p1", PI_ORCHESTRATOR_DELEGATE_BACKEND: "rpc" }),
		"rpc",
	);
});

test("herdrAgentName: lowercase, bounded to 32 chars, starts with a letter", () => {
	assert.equal(herdrAgentName("Worker", 7), "orch-worker-7");
	assert.equal(herdrAgentName("a".repeat(60), 12), "orch-" + "a".repeat(24) + "-12");
	assert.equal(herdrAgentName("!!!", 3), "orch-worker-3");
	assert.ok(herdrAgentName("a b c", 1).length <= 32);
});

test("parseHerdrResultFile: JSON contract, markdown fallback, missing file", (t) => {
	const directory = fs.mkdtempSync(path.join(os.tmpdir(), "herdr-result-test-"));
	t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
	const json = path.join(directory, "result.json");
	fs.writeFileSync(json, JSON.stringify({
		version: 1, text: "done text", aborted: false, stopReason: "stop",
		sessionId: "s1", sessionFile: "/tmp/s1.jsonl", model: "test/model",
		usage: { input: 10, output: 5, cacheRead: 1, cacheWrite: 2, cost: 0.1, contextTokens: 20 },
		turns: 2, toolTurns: 1,
	}));
	const parsed = parseHerdrResultFile(json);
	assert.equal(parsed?.text, "done text");
	assert.equal(parsed?.usage.input, 10);
	assert.equal(parsed?.turns, 2);
	assert.equal(parsed?.toolTurns, 1);
	assert.equal(parsed?.sessionFile, "/tmp/s1.jsonl");

	const mdOnly = path.join(directory, "md", "result.json");
	fs.mkdirSync(path.dirname(mdOnly), { recursive: true });
	fs.writeFileSync(mdOnly.replace(/\.json$/, ".md"), "markdown result");
	assert.equal(parseHerdrResultFile(mdOnly)?.text, "markdown result");
	assert.equal(parseHerdrResultFile(path.join(directory, "missing.json")), undefined);
});

test("herdr runner: success starts a pane, prompts Pi, reads the report and closes the pane", async (t) => {
	const sessions: Array<{ sessionId?: string; sessionFile?: string }> = [];
	const h = herdrHarness(t, "success", { onSession: (info) => sessions.push(info) });
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, true, JSON.stringify(result));
	assert.equal(result.stopReason, "stop");
	assert.equal(result.exitCode, 0);
	const firstMessage: any = result.messages[0];
	assert.equal(firstMessage?.content?.[0]?.type === "text" ? firstMessage.content[0].text : "", "worker done");
	assert.equal(result.usage.input, 100);
	assert.equal(result.usage.output, 20);
	assert.equal(result.usage.turns, 2);
	assert.equal(result.usage.toolTurns, 1);
	assert.equal(result.sessionId, "herdr-session-1");
	assert.ok(sessions.some((s) => s.sessionId === "herdr-session-1"));

	const log = h.log();
	const split = log.find((e) => e.args[0] === "pane" && e.args[1] === "split");
	assert.ok(split, "pane split was called");
	assert.ok(split.args.includes("--pane"));
	assert.ok(split.args.includes("--env"));
	const envArgs = split.args.filter((arg: string, i: number, all: string[]) => i > 0 && all[i - 1] === "--env");
	assert.ok(envArgs.includes("PI_ORCHESTRATOR_CHILD=1"));
	assert.ok(envArgs.some((arg: string) => arg.startsWith("PI_ORCHESTRATOR_RESULT_FILE=")));
	assert.ok(envArgs.includes("PI_ORCHESTRATOR_AGENT=worker"));
	const start = log.find((e) => e.args[0] === "agent" && e.args[1] === "start");
	assert.ok(start.args.includes("--kind") && start.args.includes("pi"));
	assert.ok(start.args.includes("--pane") && start.args.includes("w9:p2"));
	assert.ok(start.args.includes("--model") && start.args.includes("test/model"));
	assert.ok(start.args.includes("--thinking") && start.args.includes("low"));
	assert.ok(start.args.includes("--append-system-prompt"));
	assert.ok(start.args.includes("--session-dir"));
	assert.ok(!start.args.includes("--mode"), "interactive pane children must not use RPC mode");
	const prompt = log.find((e) => e.args[0] === "agent" && e.args[1] === "prompt");
	assert.equal(prompt.args[2], "orch-worker-7");
	assert.match(prompt.args[3], /^Task: test task/);
	assert.ok(log.some((e) => e.args[0] === "pane" && e.args[1] === "close" && e.args[2] === "w9:p2"));
});

test("herdr runner: blocked keeps the pane open and surfaces the agent/pane", async (t) => {
	const h = herdrHarness(t, "blocked");
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	assert.equal(result.stopReason, "blocked");
	assert.match(result.errorMessage ?? "", /blocked in Herdr pane w9:p2/);
	assert.match(result.errorMessage ?? "", /herdr agent read orch-worker-7/);
	const log = h.log();
	assert.ok(!log.some((e) => e.args[0] === "pane" && e.args[1] === "close"), "blocked pane stays open for the human");
});

test("herdr runner: no result closes the pane and keeps pane diagnostics", async (t) => {
	const h = herdrHarness(t, "no_result");
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	assert.equal(result.stopReason, "no_result");
	assert.match(result.errorMessage ?? "", /without writing its result file/);
	assert.match(result.stderr, /pane diagnostic output/);
	assert.ok(h.log().some((e) => e.args[0] === "pane" && e.args[1] === "close"));
});

test("herdr runner: timeout fails with stall-timeout and closes the pane", async (t) => {
	const h = herdrHarness(t, "timeout", { stallTimeoutMs: 250 });
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	assert.equal(result.stopReason, "stall-timeout");
	assert.match(result.errorMessage ?? "", /no progress/);
	assert.ok(h.log().some((e) => e.args[0] === "pane" && e.args[1] === "close"));
});

test("herdr runner: a child with no progress file still stalls out", async (t) => {
	const h = herdrHarness(t, "timeout", { stallTimeoutMs: 150 });
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	assert.equal(result.stopReason, "stall-timeout");
	assert.match(result.errorMessage ?? "", /no progress/);
});

test("herdr runner: an empty settled result is a failure, not success", async (t) => {
	const h = herdrHarness(t, "empty-result");
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	assert.equal(result.exitCode, 1);
	assert.equal(result.stopReason, "no_result");
	assert.match(result.errorMessage ?? "", /empty result/);
	assert.match(result.stderr, /pane diagnostic output/);
	assert.ok(h.log().some((e) => e.args[0] === "pane" && e.args[1] === "close"));
});

test("herdr runner: a length-truncated settled result is a failure", async (t) => {
	const h = herdrHarness(t, "length-result");
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	assert.equal(result.exitCode, 1);
	assert.equal(result.stopReason, "length");
	assert.match(result.errorMessage ?? "", /length limit/i);
	assert.ok(h.log().some((e) => e.args[0] === "pane" && e.args[1] === "close"));
});

test("herdr runner: failed agent start is reported and cleans up the pane", async (t) => {
	const h = herdrHarness(t, "start-fail");
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	assert.equal(result.stopReason, "error");
	assert.match(result.errorMessage ?? "", /simulated start failure/);
	assert.ok(h.log().some((e) => e.args[0] === "pane" && e.args[1] === "close"));
});

test("herdr runner: retries agent start while the new pane shell initializes", async (t) => {
	const h = herdrHarness(t, "start-busy-once");
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, true, JSON.stringify(result));
	const starts = h.log().filter((e) => e.args[0] === "agent" && e.args[1] === "start");
	assert.ok(starts.length >= 3, `expected retries, got ${starts.length}`);
});

test("herdr runner: a working agent survives wait timeouts during long tool work", async (t) => {
	const h = herdrHarness(t, "working-then-result", { stallTimeoutMs: 100 });
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, true, JSON.stringify(result));
	assert.equal(result.stopReason, "stop");
	const waits = h.log().filter((e) => e.args[0] === "agent" && e.args[1] === "wait");
	assert.ok(waits.length >= 4, `expected repeated waits, got ${waits.length}`);
});

test("herdr steers once at maxTurns", async (t) => {
	const h = herdrHarness(
		t,
		"progress-budget",
		{ maxTurns: 20, stallTimeoutMs: 200 },
		{ HERDR_STUB_MAX_TURNS: "20" },
	);
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	const steerText = (entry: any): string => entry.args[3] ?? "";
	const isSteer = (entry: any) =>
		entry.args[0] === "agent" && entry.args[1] === "prompt" && /near your turn budget/.test(steerText(entry));
	const deadline = Date.now() + 2000;
	while (Date.now() < deadline && !h.log().some(isSteer)) {
		await new Promise((resolve) => setTimeout(resolve, 20));
	}
	assert.equal(h.log().filter(isSteer).length, 1, JSON.stringify(h.log()));
});

test("herdr kills at maxTurns + grace with turn-budget-exhausted", async (t) => {
	const h = herdrHarness(
		t,
		"progress-budget",
		{ maxTurns: 20, stallTimeoutMs: 200 },
		{ HERDR_STUB_MAX_TURNS: "20" },
	);
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	assert.equal(result.stopReason, "turn-budget-exhausted");
	assert.match(result.errorMessage ?? "", /hard-killed at turn 25/);
	assert.match(result.errorMessage ?? "", /soft grace steered at turn 20, hard limit 25/);
	assert.ok(h.log().some((e) => e.args[0] === "pane" && e.args[1] === "close"));
});

test("herdr pauses at turn-budget-exhausted instead of killing", async (t) => {
	const pauseCalls: any[] = [];
	const h = herdrHarness(
		t,
		"progress-budget-pause",
		{
			maxTurns: 20,
			stallTimeoutMs: 200,
			pauseOnGuards: ["turn-budget-exhausted"],
			pause: async (reason: any) => {
				pauseCalls.push(reason);
				return { extraTurns: 5 };
			},
		},
		{ HERDR_STUB_MAX_TURNS: "20" },
	);
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, true, JSON.stringify(result));
	assert.equal(result.stopReason, "stop");
	assert.equal(pauseCalls.length, 1, "the guard paused once instead of killing");
	assert.equal(pauseCalls[0].guard, "turn-budget-exhausted");
	assert.equal(pauseCalls[0].turns, 25, "the pause reports the turn count at maxTurns + grace");
	assert.equal(pauseCalls[0].frozen, false, "Herdr has no pause verb: the child keeps running");
});

test("herdr resume with extraMs only does not re-pause", async (t) => {
	const pauseCalls: any[] = [];
	const h = herdrHarness(
		t,
		"progress-budget-pause",
		{
			maxTurns: 20,
			stallTimeoutMs: 200,
			pauseOnGuards: ["turn-budget-exhausted"],
			pause: async (reason: any) => {
				pauseCalls.push(reason);
				return { extraMs: 1000 };
			},
		},
		{ HERDR_STUB_MAX_TURNS: "20" },
	);
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, true, JSON.stringify(result));
	assert.equal(pauseCalls.length, 1, "a resume granting only extraMs must not re-pause on the stale count");
});

test("herdr paused longer than stallTimeoutMs resumes without a stall or lifespan kill", async (t) => {
	const pauseCalls: any[] = [];
	const h = herdrHarness(
		t,
		"progress-budget-pause",
		{
			maxTurns: 20,
			stallTimeoutMs: 150,
			maxDurationMs: 600,
			pauseOnGuards: ["turn-budget-exhausted"],
			pause: async (reason: any) => {
				pauseCalls.push(reason);
				// Hold the pause far longer than the stall timeout and the lifespan cap.
				await new Promise((resolve) => setTimeout(resolve, 500));
				return { extraMs: 1000 };
			},
		},
		{ HERDR_STUB_MAX_TURNS: "20" },
	);
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, true, JSON.stringify(result));
	assert.equal(result.stopReason, "stop");
	assert.equal(pauseCalls.length, 1);
});

test("herdr abort while paused closes the pane and returns aborted", async (t) => {
	const controller = new AbortController();
	const pauseCalls: any[] = [];
	const h = herdrHarness(
		t,
		"progress-budget-pause",
		{
			maxTurns: 20,
			stallTimeoutMs: 200,
			pauseOnGuards: ["turn-budget-exhausted"],
			signal: controller.signal,
			pause: (reason: any) => {
				pauseCalls.push(reason);
				return new Promise((resolve) => {
					controller.signal.addEventListener("abort", () => resolve({ expired: true }), { once: true });
				});
			},
		},
		{ HERDR_STUB_MAX_TURNS: "20" },
	);
	const run = runSingleAgentHerdr(h.options);
	const deadline = Date.now() + 4000;
	while (!pauseCalls.length) {
		if (Date.now() > deadline) throw new Error("the run was never paused");
		await new Promise((resolve) => setTimeout(resolve, 20));
	}
	controller.abort();
	const result = await run;
	assert.equal(result.stopReason, "aborted");
	assert.equal(result.completedNormally, false);
	assert.ok(h.log().some((e) => e.args[0] === "pane" && e.args[1] === "close"));
});

test("herdr kills on maxDurationMs with lifespan-exceeded", async (t) => {
	const h = herdrHarness(t, "progress-long-running", { maxDurationMs: 200, stallTimeoutMs: 300 });
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	assert.equal(result.stopReason, "lifespan-exceeded");
	assert.match(result.errorMessage ?? "", /Lifespan exceeded/);
	assert.match(result.errorMessage ?? "", /preserved/);
	assert.ok(h.log().some((e) => e.args[0] === "pane" && e.args[1] === "close"));
});

test("herdr open tool is not a stall", async (t) => {
	const h = herdrHarness(
		t,
		"progress-tool-open",
		{ stallTimeoutMs: 30, toolTimeoutMs: 60_000 },
		{ HERDR_STUB_TOOL_STARTED_OFFSET_MS: "0" },
	);
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, true, JSON.stringify(result));
	assert.equal(result.stopReason, "stop");
});

test("herdr kills a long-open tool with tool-timeout", async (t) => {
	const h = herdrHarness(
		t,
		"progress-tool-open",
		{ toolTimeoutMs: 200, stallTimeoutMs: 1000 },
		{ HERDR_STUB_TOOL_STARTED_OFFSET_MS: "5000" },
	);
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	assert.equal(result.stopReason, "tool-timeout");
	assert.match(result.errorMessage ?? "", /Tool timeout: tool bash produced no output for/);
	assert.ok(h.log().some((e) => e.args[0] === "pane" && e.args[1] === "close"));
});

test("herdr open tool producing output is not killed", async (t) => {
	const h = herdrHarness(
		t,
		"progress-tool-producing",
		{ stallTimeoutMs: 30, toolTimeoutMs: 200 },
		{ HERDR_STUB_TOOL_OUTPUT_OFFSET_MS: "0" },
	);
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, true, JSON.stringify(result));
	assert.equal(result.stopReason, "stop");
});

test("herdr steers once then kills on repetition-loop", async (t) => {
	const h = herdrHarness(t, "progress-repeat", { stallTimeoutMs: 200 });
	const result = await runSingleAgentHerdr(h.options);
	assert.equal(result.completedNormally, false);
	assert.equal(result.stopReason, "repetition-loop");
	assert.match(result.errorMessage ?? "", /Repetition loop: killed after 5 identical tool calls/);
	const isSteer = (entry: any) =>
		entry.args[0] === "agent" &&
		entry.args[1] === "prompt" &&
		/3 times/.test(entry.args[3] ?? "");
	const deadline = Date.now() + 2000;
	while (Date.now() < deadline && !h.log().some(isSteer)) {
		await new Promise((resolve) => setTimeout(resolve, 20));
	}
	assert.equal(h.log().filter(isSteer).length, 1, JSON.stringify(h.log()));
	assert.ok(h.log().some((e) => e.args[0] === "pane" && e.args[1] === "close"));
});

test("herdr runner: abort closes the pane and returns an aborted result", async (t) => {
	const controller = new AbortController();
	const h = herdrHarness(t, "cancel", { signal: controller.signal });
	const run = runSingleAgentHerdr(h.options);
	const deadline = Date.now() + 4000;
	for (;;) {
		if (h.log().some((e) => e.args[0] === "agent" && e.args[1] === "prompt")) break;
		if (Date.now() > deadline) throw new Error("agent was never prompted");
		await new Promise((resolve) => setTimeout(resolve, 20));
	}
	controller.abort();
	const result = await run;
	assert.equal(result.stopReason, "aborted");
	assert.equal(result.completedNormally, false);
	assert.ok(h.log().some((e) => e.args[0] === "pane" && e.args[1] === "close"));
});

test("herdr runner: steering forwards a prompt to the live pane agent", async (t) => {
	let steer: ((message: string) => boolean) | undefined;
	const controller = new AbortController();
	const h = herdrHarness(t, "cancel", {
		signal: controller.signal,
		registerSteer: (handle) => {
			steer = handle;
		},
	});
	const run = runSingleAgentHerdr(h.options);
	const deadline = Date.now() + 4000;
	while (!steer) {
		if (Date.now() > deadline) throw new Error("steer handle was never registered");
		await new Promise((resolve) => setTimeout(resolve, 10));
	}
	assert.equal(steer!("focus on the parser"), true);
	await new Promise((resolve) => setTimeout(resolve, 100));
	const prompts = h.log().filter((e) => e.args[0] === "agent" && e.args[1] === "prompt");
	assert.ok(prompts.some((e) => e.args[3] === "focus on the parser"));
	controller.abort();
	await run;
});

test("child result writer: message_end + turn_end + agent_settled writes the report contract", async (t) => {
	const directory = fs.mkdtempSync(path.join(os.tmpdir(), "herdr-child-result-test-"));
	t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
	const resultFile = path.join(directory, "result.json");
	const previous = process.env.PI_ORCHESTRATOR_RESULT_FILE;
	const previousAgent = process.env.PI_ORCHESTRATOR_AGENT;
	process.env.PI_ORCHESTRATOR_RESULT_FILE = resultFile;
	process.env.PI_ORCHESTRATOR_AGENT = "worker";
	t.after(() => {
		if (previous === undefined) delete process.env.PI_ORCHESTRATOR_RESULT_FILE;
		else process.env.PI_ORCHESTRATOR_RESULT_FILE = previous;
		if (previousAgent === undefined) delete process.env.PI_ORCHESTRATOR_AGENT;
		else process.env.PI_ORCHESTRATOR_AGENT = previousAgent;
	});
	const handlers: Record<string, Array<(event: any, ctx: any) => any>> = {};
	const pi = {
		on(name: string, handler: (event: any, ctx: any) => any) {
			(handlers[name] ??= []).push(handler);
		},
	};
	installChildResultWriter(pi);
	const ctx = {
		model: { provider: "test", id: "model" },
		sessionManager: { getSessionId: () => "sess-1", getSessionFile: () => "/tmp/sess-1.jsonl" },
	};
	await handlers.message_end[0]({
		message: {
			role: "assistant",
			content: [{ type: "text", text: "final report" }],
			stopReason: "stop",
			usage: { input: 11, output: 7, cacheRead: 2, cacheWrite: 1, totalTokens: 21, cost: { total: 0.01 } },
		},
	}, ctx);
	await handlers.turn_end[0]({ message: { role: "assistant", content: [{ type: "toolCall", name: "read", id: "t", arguments: {} }] }, toolResults: [{}] }, ctx);
	await handlers.agent_settled[0]({ aborted: false }, ctx);
	const payload = JSON.parse(fs.readFileSync(resultFile, "utf8"));
	assert.equal(payload.text, "final report");
	assert.equal(payload.aborted, false);
	assert.equal(payload.stopReason, "stop");
	assert.equal(payload.agent, "worker");
	assert.equal(payload.sessionId, "sess-1");
	assert.equal(payload.sessionFile, "/tmp/sess-1.jsonl");
	assert.equal(payload.model, "test/model");
	assert.equal(payload.turns, 1);
	assert.equal(payload.toolTurns, 1);
	assert.equal(payload.usage.input, 11);
	assert.equal(payload.usage.output, 7);
	assert.equal(payload.usage.cost, 0.01);
	assert.equal(fs.readFileSync(resultFile.replace(/\.json$/, ".md"), "utf8"), "final report");
});

test("child result writer: a trailing tool-use message does not inherit earlier text", async (t) => {
	const directory = fs.mkdtempSync(path.join(os.tmpdir(), "herdr-child-result-test-"));
	t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
	const resultFile = path.join(directory, "result.json");
	const previous = process.env.PI_ORCHESTRATOR_RESULT_FILE;
	const previousAgent = process.env.PI_ORCHESTRATOR_AGENT;
	process.env.PI_ORCHESTRATOR_RESULT_FILE = resultFile;
	process.env.PI_ORCHESTRATOR_AGENT = "worker";
	t.after(() => {
		if (previous === undefined) delete process.env.PI_ORCHESTRATOR_RESULT_FILE;
		else process.env.PI_ORCHESTRATOR_RESULT_FILE = previous;
		if (previousAgent === undefined) delete process.env.PI_ORCHESTRATOR_AGENT;
		else process.env.PI_ORCHESTRATOR_AGENT = previousAgent;
	});
	const handlers: Record<string, Array<(event: any, ctx: any) => any>> = {};
	const pi = {
		on(name: string, handler: (event: any, ctx: any) => any) {
			(handlers[name] ??= []).push(handler);
		},
	};
	installChildResultWriter(pi);
	const ctx = { model: { provider: "test", id: "model" }, sessionManager: {} };
	await handlers.message_end[0]({
		message: {
			role: "assistant",
			content: [{ type: "text", text: "earlier text" }],
			stopReason: "toolUse",
			usage: { input: 1, output: 1, totalTokens: 2, cost: { total: 0 } },
		},
	}, ctx);
	await handlers.message_end[0]({
		message: {
			role: "assistant",
			content: [{ type: "thinking", thinking: "still deciding" }],
			stopReason: "toolUse",
			usage: { input: 1, output: 1, totalTokens: 2, cost: { total: 0 } },
		},
	}, ctx);
	await handlers.agent_settled[0]({ aborted: false }, ctx);
	const payload = JSON.parse(fs.readFileSync(resultFile, "utf8"));
	assert.equal(payload.text, "", "trailing tool-use message must not inherit earlier text");
	assert.equal(payload.stopReason, "toolUse");
});
