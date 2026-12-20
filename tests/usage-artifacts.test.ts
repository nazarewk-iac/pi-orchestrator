/**
 * Atelier F6 usage-artifact writer (src/usage-artifacts.ts).
 *
 * The assertions follow pi-atelier's reader contract (`src/subagent-usage.ts`
 * and `src/subagent-cost-history.ts`): run-id grammar, metadata file name,
 * required usage fields, session ownership in status.json, and the per-reply
 * cost event shape the curve reader accumulates.
 *
 * Runs on Node's built-in test runner with type stripping.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import * as os from "node:os";
import * as path from "node:path";
import * as fs from "node:fs";

import {
	createRunUsageArtifacts,
	SUBAGENT_COMPLETE_CHANNEL,
	SUBAGENT_METADATA_ENTRY,
	SUBAGENT_STARTED_CHANNEL,
	type UsageRunResult,
} from "../src/usage-artifacts.ts";

const ATELIER_RUN_ID = /^(?!\.{1,2}$)[A-Za-z0-9._-]{1,160}$/;
const META_SUFFIX = /^(_\d+)?_meta\.json$/;

function tempSession(): { dir: string; sessionFile: string; cleanup: () => void } {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), "orch-usage-"));
	return {
		dir,
		sessionFile: path.join(dir, "session.jsonl"),
		cleanup: () => fs.rmSync(dir, { recursive: true, force: true }),
	};
}

const readJson = (file: string) => JSON.parse(fs.readFileSync(file, "utf8"));

const settledResult = (overrides: Partial<UsageRunResult> = {}): UsageRunResult => ({
	usage: { input: 100, output: 20, cacheRead: 30, cacheWrite: 4, cost: 0.25 },
	model: "provider/model",
	completedNormally: true,
	stopReason: "end",
	messages: [
		{
			role: "assistant",
			timestamp: 1_700_000_000_100,
			usage: { output: 8, cost: { total: 0.1 } },
		},
		{
			role: "assistant",
			timestamp: 1_700_000_000_200,
			usage: { output: 12, cost: { total: 0.15 } },
		},
		{ role: "user" },
	] as UsageRunResult["messages"],
	...overrides,
});

test("writes status.json, metadata and events.jsonl in the layout Atelier scans", () => {
	const { dir, sessionFile, cleanup } = tempSession();
	try {
		const artifacts = createRunUsageArtifacts({
			numericRunId: 7,
			agent: "worker",
			mode: "single",
			model: "provider/model",
			sessionFile,
		});
		assert.ok(artifacts, "session file yields an artifact directory");
		assert.match(artifacts.runId, ATELIER_RUN_ID, "Atelier run-id grammar");
		assert.equal(artifacts.asyncDir, path.join(dir, "subagent-artifacts", artifacts.runId));
		assert.equal(
			artifacts.metadataPath,
			path.join(dir, "subagent-artifacts", `${artifacts.runId}_worker_meta.json`),
			"metadata is flat in the directory Atelier scans",
		);
		assert.equal(artifacts.statusPath, path.join(artifacts.asyncDir, "status.json"));

		artifacts.markQueued();
		const queued = readJson(artifacts.statusPath);
		assert.equal(queued.runId, artifacts.runId);
		assert.equal(queued.sessionId, sessionFile, "parent link is the session file Atelier matches");
		assert.equal(queued.mode, "single");
		assert.equal(queued.state, "queued");
		assert.equal(typeof queued.startedAt, "number");
		assert.deepEqual(queued.steps, [{ agent: "worker", status: "queued", startedAt: queued.startedAt }]);
		assert.equal(fs.readFileSync(path.join(artifacts.asyncDir, "events.jsonl"), "utf8"), "");
		const queuedMeta = readJson(artifacts.metadataPath);
		assert.equal(queuedMeta.runId, artifacts.runId);
		assert.equal(queuedMeta.agent, "worker");
		assert.deepEqual(queuedMeta.usage, { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 });

		artifacts.markRunning();
		assert.equal(readJson(artifacts.statusPath).state, "running");

		artifacts.settle(settledResult());
		const status = readJson(artifacts.statusPath);
		assert.equal(status.state, "completed");
		assert.deepEqual(status.steps, [{ agent: "worker", status: "completed", startedAt: status.startedAt }]);
		assert.equal("workflowChildren" in status, false);
		assert.notEqual(status.mode, "workflow");

		const meta = readJson(artifacts.metadataPath);
		assert.equal(meta.runId, artifacts.runId);
		assert.equal(meta.agent, "worker");
		assert.equal(meta.model, "provider/model");
		assert.deepEqual(meta.usage, { input: 100, output: 20, cacheRead: 30, cacheWrite: 4, cost: 0.25 });
		assert.equal(typeof meta.timestamp, "number");
		// Atelier derives the expected file name from runId + sanitized agent.
		const expected = `${meta.runId}_${meta.agent.replace(/[^\w.-]/g, "_")}`;
		assert.ok(path.basename(artifacts.metadataPath).startsWith(expected));
		assert.match(path.basename(artifacts.metadataPath).slice(expected.length), META_SUFFIX);

		const lines = fs
			.readFileSync(path.join(artifacts.asyncDir, "events.jsonl"), "utf8")
			.trim()
			.split("\n")
			.map((line) => JSON.parse(line));
		assert.equal(lines.length, 2, "one event per costed assistant reply");
		for (const event of lines) {
			assert.equal(event.type, "message_end");
			assert.equal(event.subagentSource, "child");
			assert.equal(event.subagentRunId, artifacts.runId);
			assert.equal(event.subagentStepIndex, 0);
			assert.equal(event.subagentAgent, "worker");
			assert.ok(event.observedAt >= status.startedAt);
			assert.equal(event.message.role, "assistant");
		}
		assert.equal(
			lines.reduce((total, event) => total + event.message.usage.cost.total, 0),
			meta.usage.cost,
			"the curve ends exactly at the reported cost, or Atelier drops it",
		);
		// Ordered observations: the reader rejects a decreasing timestamp as partial.
		assert.ok(lines[1].observedAt >= lines[0].observedAt);
	} finally {
		cleanup();
	}
});

test("reference and event payload carry only the fields Atelier projects", () => {
	const { sessionFile, cleanup } = tempSession();
	try {
		const artifacts = createRunUsageArtifacts({ numericRunId: 1, agent: "scout", mode: "parallel", sessionFile })!;
		assert.deepEqual(artifacts.reference(), {
			runIds: [artifacts.runId],
			paths: [artifacts.metadataPath],
			asyncDirs: [artifacts.asyncDir],
		});
		assert.deepEqual(artifacts.eventPayload(), {
			sessionId: sessionFile,
			runId: artifacts.runId,
			asyncDir: artifacts.asyncDir,
			artifactPaths: { metadataPath: artifacts.metadataPath },
		});
		assert.equal(SUBAGENT_METADATA_ENTRY, "pi-atelier:subagent-metadata");
		assert.equal(SUBAGENT_STARTED_CHANNEL, "subagent:async-started");
		assert.equal(SUBAGENT_COMPLETE_CHANNEL, "subagent:async-complete");
	} finally {
		cleanup();
	}
});

test("terminal states: cancelled, aborted, failed, and unpriced runs", () => {
	const { sessionFile, cleanup } = tempSession();
	try {
		const cancelled = createRunUsageArtifacts({ numericRunId: 2, agent: "worker", mode: "single", sessionFile })!;
		cancelled.markRunning();
		cancelled.settle(settledResult({ completedNormally: false }), { cancelled: true });
		assert.equal(readJson(cancelled.statusPath).state, "cancelled");

		const aborted = createRunUsageArtifacts({ numericRunId: 3, agent: "worker", mode: "single", sessionFile })!;
		aborted.markRunning();
		aborted.settle(settledResult({ completedNormally: false, stopReason: "aborted" }));
		assert.equal(readJson(aborted.statusPath).state, "aborted");

		const failed = createRunUsageArtifacts({ numericRunId: 4, agent: "worker", mode: "single", sessionFile })!;
		failed.markRunning();
		failed.settle(
			settledResult({
				completedNormally: false,
				stopReason: "error",
				usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 },
				messages: [],
			}),
		);
		assert.equal(readJson(failed.statusPath).state, "failed");
		const meta = readJson(failed.metadataPath);
		assert.equal("cost" in meta.usage, false, "no reply reported cost, so the run stays unpriced");
		assert.equal(fs.readFileSync(path.join(failed.asyncDir, "events.jsonl"), "utf8"), "");

		const thrown = createRunUsageArtifacts({ numericRunId: 5, agent: "worker", mode: "single", sessionFile })!;
		thrown.markRunning();
		thrown.fail(new Error("boom"));
		assert.equal(readJson(thrown.statusPath).state, "failed");
	} finally {
		cleanup();
	}
});

test("ephemeral sessions fall back to a temp root, and no session identity writes nothing", () => {
	try {
		const bySessionId = createRunUsageArtifacts({ numericRunId: 9, agent: "worker", mode: "single", sessionId: "uuid-9" });
		assert.ok(bySessionId, "a session id alone still correlates");
		try {
			bySessionId.markQueued();
			assert.equal(readJson(bySessionId.statusPath).sessionId, "uuid-9");
			assert.ok(fs.existsSync(bySessionId.metadataPath));
			assert.ok(bySessionId.asyncDir.startsWith(os.tmpdir()));
		} finally {
			fs.rmSync(path.dirname(bySessionId.asyncDir), { recursive: true, force: true });
		}

		assert.equal(createRunUsageArtifacts({ numericRunId: 10, agent: "worker", mode: "single" }), undefined);
		assert.equal(
			createRunUsageArtifacts({ numericRunId: 11, agent: "worker", mode: "single", sessionFile: "relative.jsonl" }),
			undefined,
			"a relative session path would write into the cwd, so it is refused",
		);
	} finally {
		/* nothing global to clean: each temp root is removed above */
	}
});

test("a write failure is swallowed and reported once", () => {
	const { dir, cleanup } = tempSession();
	try {
		// A plain file where the session directory must be makes every write fail.
		const blocker = path.join(dir, "blocked");
		fs.writeFileSync(blocker, "not a directory");
		let errors = 0;
		const artifacts = createRunUsageArtifacts({
			numericRunId: 12,
			agent: "worker",
			mode: "single",
			sessionFile: path.join(blocker, "session.jsonl"),
			onError: () => errors++,
		})!;
		assert.doesNotThrow(() => {
			artifacts.markQueued();
			artifacts.markRunning();
			artifacts.settle(settledResult());
			artifacts.fail(new Error("later"));
		});
		assert.equal(errors, 1, "reported once, not per write");
	} finally {
		cleanup();
	}
});
