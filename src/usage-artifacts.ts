/**
 * Atelier subagent-usage artifacts — the writer side of pi-atelier's F6 usage
 * view (its `src/subagent-usage.ts` and `src/subagent-cost-history.ts`).
 *
 * Atelier reconstructs subagent cost curves from files the run owner writes,
 * plus metadata references saved in the session. This module writes only the
 * subset Atelier reads, in the layout it scans:
 *
 *   <sessiondir>/subagent-artifacts/<runId>_<agent>_meta.json   final usage
 *   <sessiondir>/subagent-artifacts/<runId>/status.json          lifecycle state
 *   <sessiondir>/subagent-artifacts/<runId>/events.jsonl         cost points
 *
 * The run is correlated to the parent session by `status.sessionId` (equal to
 * the parent session file) and by the saved `pi-atelier:subagent-metadata`
 * entry carrying `{runIds, paths, asyncDirs}`.
 *
 * No pi-atelier import: the schema is followed by contract. Every write is
 * best-effort — a failure is reported once through `onError` and swallowed.
 */
import { randomUUID } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

/** Custom entry type pi-atelier reads from the session to discover run references. */
export const SUBAGENT_METADATA_ENTRY = "pi-atelier:subagent-metadata";
/** Event channels pi-atelier listens on to refresh the usage view live. */
export const SUBAGENT_STARTED_CHANNEL = "subagent:async-started";
export const SUBAGENT_COMPLETE_CHANNEL = "subagent:async-complete";

/** Atelier's run-id grammar: `[A-Za-z0-9._-]{1,160}`, never `.` or `..`. */
const AGENT_SAFE = /[^\w.-]/g;
const SESSION_SAFE = /[^A-Za-z0-9._-]+/g;

/** Lifecycle states Atelier reads from `status.json` (terminal ones end pending). */
export type UsageRunState = "queued" | "running" | "completed" | "failed" | "cancelled" | "aborted";

/** Token/cost totals pi-orchestrator reports for a settled run. */
export interface UsageRunUsage {
	input: number;
	output: number;
	cacheRead: number;
	cacheWrite: number;
	cost: number;
}

/** The subset of `SingleResult` the writer reads. */
export interface UsageRunResult {
	usage: UsageRunUsage;
	model?: string;
	stopReason?: string;
	completedNormally: boolean;
	messages: ReadonlyArray<UsageMessage>;
}

interface UsageMessage {
	role?: string;
	timestamp?: number;
	usage?: {
		output?: number;
		cost?: { total?: number };
	};
}

export interface UsageArtifactsOptions {
	/** Numeric Run id of the live-session owner. */
	numericRunId: number;
	agent: string;
	/** Dispatch mode; must not be `"workflow"` (Atelier treats that as a coordinator). */
	mode: string;
	model?: string;
	/** Parent session file (`ctx.sessionManager.getSessionFile()`). */
	sessionFile?: string;
	/** Parent session id, used when the session is ephemeral. */
	sessionId?: string;
	/** Called at most once, with the first write failure. */
	onError?: (error: unknown) => void;
}

/** One run's artifact paths and lifecycle writes. */
export interface RunUsageArtifacts {
	readonly runId: string;
	/** Directory holding `status.json` and `events.jsonl`. */
	readonly asyncDir: string;
	/** `status.json` path. */
	readonly statusPath: string;
	/** `<runId>_<agent>_meta.json` path. */
	readonly metadataPath: string;
	/** The reference in the shape pi-atelier saves into a metadata entry. */
	reference(): { runIds: string[]; paths: string[]; asyncDirs: string[] };
	/** Payload for pi-atelier's live refresh event channels. */
	eventPayload(): {
		sessionId: string;
		runId: string;
		asyncDir: string;
		artifactPaths: { metadataPath: string };
	};
	/** Accepted, no Worker yet. */
	markQueued(): void;
	/** Worker launched. */
	markRunning(): void;
	settle(result: UsageRunResult, options?: { cancelled?: boolean }): void;
	fail(error: unknown): void;
}

const numeric = (value: unknown): number | undefined =>
	typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : undefined;

/** Directory scanned by Atelier next to the session file, or a temp fallback. */
function artifactsRoot(
	sessionFile: string | undefined,
	sessionId: string | undefined,
): { root: string; owner: string } | undefined {
	if (typeof sessionFile === "string" && sessionFile.length > 0 && path.isAbsolute(sessionFile)) {
		return { root: path.join(path.dirname(sessionFile), "subagent-artifacts"), owner: sessionFile };
	}
	if (typeof sessionId === "string" && sessionId.length > 0) {
		const safe = sessionId.replace(SESSION_SAFE, "_").slice(0, 120) || "session";
		const user = typeof process.getuid === "function" ? String(process.getuid()) : process.env.USER || "user";
		return { root: path.join(os.tmpdir(), `pi-orchestrator-usage-${user}`, safe), owner: sessionId };
	}
	return undefined;
}

/** Atomic write: temp file in the same directory, then rename over the target. */
function writeAtomic(filePath: string, text: string): void {
	const tmp = `${filePath}.tmp-${process.pid}-${randomUUID().slice(0, 8)}`;
	try {
		fs.mkdirSync(path.dirname(filePath), { recursive: true });
		fs.writeFileSync(tmp, text, "utf8");
		fs.renameSync(tmp, filePath);
	} catch (error) {
		try { fs.rmSync(tmp, { force: true }); } catch { /* nothing left to clean */ }
		throw error;
	}
}

function terminalState(
	result: Pick<UsageRunResult, "stopReason" | "completedNormally">,
	cancelled: boolean,
): UsageRunState {
	if (cancelled) return "cancelled";
	if (result.stopReason === "aborted") return "aborted";
	return result.completedNormally ? "completed" : "failed";
}

/** Per-reply cost events, in the exact shape Atelier's cost reader parses. */
function costEvents(
	messages: ReadonlyArray<UsageMessage>,
	runId: string,
	agent: string,
	startedAt: number,
): { lines: string[]; cost: number | undefined } {
	const lines: string[] = [];
	let at = startedAt;
	let cost: number | undefined;
	for (const message of messages) {
		if (message?.role !== "assistant") continue;
		const total = numeric(message.usage?.cost?.total);
		if (total === undefined) continue;
		const timestamp = numeric(message.timestamp);
		const observedAt = Math.max(at, timestamp ?? startedAt);
		at = observedAt;
		const output = numeric(message.usage?.output);
		lines.push(
			JSON.stringify({
				type: "message_end",
				subagentSource: "child",
				subagentRunId: runId,
				subagentStepIndex: 0,
				subagentAgent: agent,
				observedAt,
				message: {
					role: "assistant",
					...(timestamp !== undefined ? { timestamp } : {}),
					usage: {
						...(output !== undefined ? { output } : {}),
						cost: { total },
					},
				},
			}),
		);
		cost = (cost ?? 0) + total;
	}
	return { lines, cost };
}

/** Create the artifact writer for one run, or undefined when nothing can own it. */
export function createRunUsageArtifacts(options: UsageArtifactsOptions): RunUsageArtifacts | undefined {
	const location = artifactsRoot(options.sessionFile, options.sessionId);
	if (!location) return undefined;
	const { root, owner } = location;
	const runId = `orchestrator-${options.numericRunId}-${randomUUID().slice(0, 8)}`;
	const asyncDir = path.join(root, runId);
	const statusPath = path.join(asyncDir, "status.json");
	const eventsPath = path.join(asyncDir, "events.jsonl");
	const metadataPath = path.join(root, `${runId}_${options.agent.replace(AGENT_SAFE, "_")}_meta.json`);
	const startedAt = Date.now();
	let state: UsageRunState = "queued";
	let model: string | undefined = options.model;
	let usage: UsageRunUsage = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 };
	let priced = false;
	let failed = false;

	const guard = (write: () => void): void => {
		if (failed) return;
		try {
			write();
		} catch (error) {
			// One report per writer; a broken directory must not break the run.
			failed = true;
			try { options.onError?.(error); } catch { /* reporting is best-effort too */ }
		}
	};

	// Fields Atelier reads: runId, sessionId, mode, state, startedAt, steps[].agent/status/startedAt.
	const writeStatus = (): void => {
		writeAtomic(
			statusPath,
			JSON.stringify({
				runId,
				sessionId: owner,
				mode: options.mode,
				state,
				startedAt,
				steps: [{ agent: options.agent, status: state, startedAt }],
			}),
		);
	};

	// Fields Atelier reads: runId, agent, usage.input/output/cacheRead/cacheWrite, usage.cost, timestamp.
	// `model` is carried for parity with the producer's file; Atelier ignores it.
	const writeMetadata = (): void => {
		writeAtomic(
			metadataPath,
			JSON.stringify({
				runId,
				agent: options.agent,
				...(model ? { model } : {}),
				usage: {
					input: usage.input,
					output: usage.output,
					cacheRead: usage.cacheRead,
					cacheWrite: usage.cacheWrite,
					...(priced ? { cost: usage.cost } : {}),
				},
				timestamp: Date.now(),
			}),
		);
	};

	return {
		runId,
		asyncDir,
		statusPath,
		metadataPath,
		reference: () => ({ runIds: [runId], paths: [metadataPath], asyncDirs: [asyncDir] }),
		eventPayload: () => ({ sessionId: owner, runId, asyncDir, artifactPaths: { metadataPath } }),
		markQueued() {
			guard(() => {
				state = "queued";
				writeStatus();
				writeMetadata();
				writeAtomic(eventsPath, "");
			});
		},
		markRunning() {
			guard(() => {
				state = "running";
				writeStatus();
			});
		},
		settle(result, settleOptions = {}) {
			guard(() => {
				model = result.model ?? model;
				usage = {
					input: numeric(result.usage?.input) ?? 0,
					output: numeric(result.usage?.output) ?? 0,
					cacheRead: numeric(result.usage?.cacheRead) ?? 0,
					cacheWrite: numeric(result.usage?.cacheWrite) ?? 0,
					cost: numeric(result.usage?.cost) ?? 0,
				};
				const events = costEvents(result.messages ?? [], runId, options.agent, startedAt);
				// The curve's last point must equal the reported cost, or Atelier drops the curve.
				if (events.cost !== undefined) {
					priced = true;
					usage.cost = events.cost;
				}
				state = terminalState(result, settleOptions.cancelled === true);
				writeAtomic(eventsPath, events.lines.length ? `${events.lines.join("\n")}\n` : "");
				writeStatus();
				writeMetadata();
			});
		},
		fail(_error?: unknown) {
			guard(() => {
				state = "failed";
				writeStatus();
			});
		},
	};
}
