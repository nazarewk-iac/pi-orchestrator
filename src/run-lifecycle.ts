/** One live-session owner for admission, execution, cancellation and retained Results. */
import { randomUUID } from "node:crypto";
import type { SingleResult } from "./delegate.ts";

export type RunMode = "single" | "parallel" | "chain";
export type RunState = "queued" | "running" | "paused" | "delivery-pending" | "delivery-failed";
/** Guards that can pause a child and ask the parent instead of hard-killing it. */
export type PauseGuard = "repetition-loop" | "turn-budget-exhausted";
/** Why a run was paused, captured at the guard that fired. */
export interface PauseReason {
	guard: PauseGuard;
	turns: number;
	elapsedMs: number;
	/** True when the runner actually stopped the child (RPC: SIGSTOP). False
	 *  when the backend has no pause verb and the child keeps running (Herdr). */
	frozen?: boolean;
}
/** Pause identity carried by the pause notice and the paused result details. */
export interface PauseInfo {
	guard: PauseGuard;
	turns: number;
	elapsedMs: number;
	runId: number;
	/** True when the child is frozen (RPC), false when it keeps running (Herdr). */
	frozen: boolean;
}
/** Resolution of a pause: the parent's extension on resume, or expired when
 *  the expiry timer, cancel or abort ended the pause. */
export interface PauseOutcome {
	extraTurns?: number;
	extraMs?: number;
	expired?: boolean;
}
/** Result of resuming a paused run. */
export interface ResumedRun {
	runId: number;
	agent: string;
	state: RunState;
	extraTurns: number;
	extraMs: number;
}
export interface RunProgress {
	turns: number;
	toolTurns: number;
	contextTokens: number;
	inputTokens: number;
	outputTokens: number;
}
export interface RunningTask extends RunProgress {
	id: string;
	agent: string;
	task: string;
	mode: RunMode;
	state?: RunState;
}
export interface AcceptedRun {
	runId: number;
	agent: string;
	task: string;
	mode: RunMode;
	state: RunState;
}
export interface RunHandle extends AcceptedRun {
	/** Both wait modes settle through this promise; failures are values, never rejections. */
	result: Promise<SingleResult>;
}
export interface RunDelivery {
	runId: number;
	deliveryId: string;
	agent: string;
	task: string;
	mode: RunMode;
	result: SingleResult;
	cancelled: boolean;
	/** Set on a pause notice: the guard that fired and the decision the parent owes. */
	paused?: PauseInfo;
}
export interface RunWatcherDeps {
	deliver(delivery: RunDelivery): void | Promise<void>;
	canDeliver?(): boolean;
	onIdle(): void;
	now(): number;
	onChange?(): void;
	/** Exactly once per run, after the outcome is final (for session accounting). */
	onSettled?(result: SingleResult, durationMs?: number): void;
	limits?(): { maxConcurrency: number; maxQueuedRuns: number };
	/** How long a paused child is held before the expiry kill fires (ms). */
	pauseExpiryMs?(): number;
}
export interface RunWatcherStartInput {
	runId: number;
	agent: string;
	/** Real agent source of the dispatched agent, carried into a paused result. */
	agentSource?: SingleResult["agentSource"];
	task: string;
	mode: RunMode;
	widgetKey: string;
	/** Blocking runs return through the handle rather than also pushing a Result. */
	pushResult?: boolean;
	start(opts: {
		signal: AbortSignal;
		registerKill(kill: () => void): void;
		/** Delivers a steering message to the live child. Returns false when the
		 *  child is no longer accepting input (settling, killed). */
		registerSteer?(steer: (message: string) => boolean): void;
		/** Pause the run for the parent: state becomes "paused", the concurrency
		 *  slot is released, and the returned promise resolves with the parent's
		 *  extension on resume or `{expired: true}` when the expiry timer, cancel
		 *  or abort ends the pause. */
		pause?(reason: PauseReason): Promise<PauseOutcome>;
		onProgress(progress: RunProgress): void;
	}): Promise<SingleResult>;
}
export interface RunLease {
	result: Promise<RunDelivery[]>;
	commit(): void;
	release(): void;
}
export interface RunWatcher {
	claim(ids: number[], owner: string): RunLease;
	flush(): void;
	/** Offers are retained until a positive branch receipt; finalized missing drafts may be offered again. */
	offer(): RunDelivery[];
	finishBoundary(): void;
	start(input: RunWatcherStartInput): RunHandle;
	/** Reserve the entire batch before any member's start function is called. */
	startMany(inputs: RunWatcherStartInput[]): RunHandle[];
	/** Re-evaluate admission against the current limits: after a mid-session
	 *  maxConcurrency raise, this starts queued runs without accepting new work. */
	pump(): void;
	entries(): Array<AcceptedRun & { elapsedMs: number; deliveryError?: string }>;
	snapshot(): RunningTask[];
	cancel(runId: number): { ok: true } | { ok: false; error: string };
	/** Resume a paused run with the parent's extension; clears the expiry timer
	 *  and resolves the runner's pause promise. Throws when the run is not paused. */
	resume(runId: number, extension?: { extraTurns?: number; extraMs?: number }): ResumedRun;
	/** Deliver a steering message to a running child (ADR-0022). */
	steer(runId: number, message: string): { ok: true; agent: string } | { ok: false; error: string };
	/** Agent and persistent session of a run, live or retained (ADR-0011/0022). */
	sessionInfo(runId: number): { agent: string; state: RunState; settled: boolean; sessionId?: string; sessionFile?: string } | undefined;
	abortAll(): void;
	confirmDeliveries(deliveryIds: ReadonlySet<string>): void;
	retryDelivery(runId: number): { ok: true } | { ok: false; error: string };
}

const emptyProgress = (): RunProgress => ({ turns: 0, toolTurns: 0, contextTokens: 0, inputTokens: 0, outputTokens: 0 });

function failedResult(input: RunWatcherStartInput, error: unknown): SingleResult {
	const message = error instanceof Error ? error.message : String(error);
	return {
		agent: input.agent, agentSource: "unknown", task: input.task,
		exitCode: 1, completedNormally: false, messages: [], stderr: message,
		stopReason: "error", errorMessage: message,
		usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0, contextTokens: 0, turns: 0, toolTurns: 0 },
	};
}

export function createRunWatcher(deps: RunWatcherDeps): RunWatcher {
	interface Record {
		input: RunWatcherStartInput;
		state: RunState;
		acceptedAt: number;
		controller: AbortController;
		kill?: () => void;
		steer?: (message: string) => boolean;
		killIssued: boolean;
		cancelled: boolean;
		aborted: boolean;
		started: boolean;
		/** True while this record occupies one of the maxConcurrency slots. */
		holdsSlot: boolean;
		/** Pause bookkeeping: reason, expiry timer, and the promise/resolver the
		 *  runner awaits. Cleared on resume, expiry, cancel, abort or finish. */
		paused?: {
			reason: PauseReason;
			timer: ReturnType<typeof setTimeout>;
			promise: Promise<PauseOutcome>;
			resolve(outcome: PauseOutcome): void;
		};
		/** Set when the expiry timer fired: the outcome becomes paused-expired. */
		pauseExpired: boolean;
		/** Pause notice awaiting an idle-gated delivery to the parent (async runs). */
		pauseNotice?: RunDelivery;
		/** Whether the final outcome is pushed to the parent (async dispatch). A
		 *  blocking run flips this on pause so its final result is still delivered
		 *  after the parent resumes it. */
		pushResult: boolean;
		/** Cumulative extensions granted by the parent (turns and ms). */
		extraTurns: number;
		extraMs: number;
		/** When the run left the queue, so throughput excludes waiting. */
		startedAt?: number;
		settled: boolean;
		progress: RunProgress;
		deliveryId: string;
		deliveryError?: string;
		deliveryAttempt: number;
		outcome?: SingleResult;
		claim?: object;
		submitted?: boolean;
		offered?: boolean;
		resolve(result: SingleResult): void;
		result: Promise<SingleResult>;
	}
	const records = new Map<number, Record>();
	/** Sessions of settled runs, retained after delivery confirmation deletes
	 *  the record, so a follow-up can still resume them (ADR-0022). Bounded. */
	const settledSessions = new Map<number, { agent: string; sessionId?: string; sessionFile?: string }>();
	const settledRuns = new Set<number>();
	const SETTLED_SESSION_LIMIT = 32;
	const queue: number[] = [];
	let active = 0;
	let draining = false;
	let aborting = false;
	let busy = false;

	function limits() {
		const value = deps.limits?.();
		return {
			maxConcurrency: Number.isSafeInteger(value?.maxConcurrency) && value!.maxConcurrency > 0 ? value!.maxConcurrency : 4,
			maxQueuedRuns: Number.isSafeInteger(value?.maxQueuedRuns) && value!.maxQueuedRuns >= 0 ? value!.maxQueuedRuns : 32,
		};
	}
	function publish() {
		// UI callbacks never own settlement or prevent a Result submission.
		try { deps.onChange?.(); } catch { /* unavailable UI */ }
		const hasWork = active > 0 || [...records.values()].some((r) => r.state === "queued" || r.state === "paused");
		if (busy && !hasWork) {
			busy = false;
			try { deps.onIdle(); } catch { /* idle UI is not outcome delivery */ }
		}
	}
	function kill(record: Record) {
		if (!record.kill || record.killIssued) return;
		record.killIssued = true;
		try { record.kill(); } catch { /* runner still settles through its promise */ }
	}
	function pauseExpiryLimit(): number {
		const value = deps.pauseExpiryMs?.();
		return typeof value === "number" && Number.isFinite(value) && value > 0 ? value : 900_000;
	}
	/** Clear a pending pause timer and unblock the runner's await. */
	function settlePause(record: Record, outcome: PauseOutcome) {
		const paused = record.paused;
		if (!paused) return;
		clearTimeout(paused.timer);
		record.paused = undefined;
		paused.resolve(outcome);
	}
	function pausedResult(record: Record, reason: PauseReason): SingleResult {
		// A paused run is alive and resumable, not a failed process: carry the real
		// agent source and a neutral exit code (0 — no child process has exited).
		return {
			agent: record.input.agent, agentSource: record.input.agentSource ?? "unknown", task: record.input.task,
			exitCode: 0, completedNormally: false, messages: [], stderr: "",
			stopReason: "paused",
			errorMessage: `Paused at the ${reason.guard} guard after ${reason.turns} turns.`,
			usage: {
				input: record.progress.inputTokens, output: record.progress.outputTokens,
				cacheRead: 0, cacheWrite: 0, cost: 0, contextTokens: record.progress.contextTokens,
				turns: record.progress.turns, toolTurns: record.progress.toolTurns,
			},
			paused: { guard: reason.guard, turns: reason.turns, elapsedMs: reason.elapsedMs, runId: record.input.runId, frozen: reason.frozen ?? false },
		};
	}
	/** Hold the run, release its concurrency slot, and arm the expiry kill. */
	function pauseRun(record: Record, reason: PauseReason): Promise<PauseOutcome> {
		if (record.settled || record.aborted) return Promise.resolve({ expired: true });
		if (record.paused) return record.paused.promise;
		let resolve!: (outcome: PauseOutcome) => void;
		const promise = new Promise<PauseOutcome>((done) => { resolve = done; });
		const timer = setTimeout(() => expirePause(record), pauseExpiryLimit());
		timer.unref?.();
		record.paused = { reason, timer, promise, resolve };
		record.state = "paused";
		if (record.holdsSlot) { record.holdsSlot = false; active--; }
		const paused = pausedResult(record, reason);
		if (record.input.pushResult === true) {
			record.pauseNotice = {
				runId: record.input.runId, deliveryId: randomUUID(),
				agent: record.input.agent, task: record.input.task, mode: record.input.mode,
				result: paused, cancelled: false, paused: paused.paused,
			};
		} else {
			// Blocking dispatch: resolve the awaited handle with the paused result so
			// the parent gets a turn; the final result is pushed once it resumes.
			record.pushResult = true;
			record.resolve(paused);
		}
		publish();
		drain();
		flush();
		return promise;
	}
	/** Expiry timer fire: mark the terminal outcome and kill through the normal path. */
	function expirePause(record: Record) {
		if (!record.paused || record.settled) return;
		record.pauseExpired = true;
		record.pauseNotice = undefined;
		settlePause(record, { expired: true });
		if (record.state === "paused") record.state = "running";
		kill(record);
		publish();
	}
	function delivery(record: Record): RunDelivery {
		return {
			runId: record.input.runId, deliveryId: record.deliveryId,
			agent: record.input.agent, task: record.input.task, mode: record.input.mode,
			result: record.outcome!, cancelled: record.cancelled,
		};
	}
	function eligible(record: Record) {
		return !record.aborted && !!record.outcome && !record.claim && !record.submitted && !record.offered;
	}
	function flush() {
		try { if (deps.canDeliver && !deps.canDeliver()) return; }
		catch { return; /* unavailable host context: retain outcomes */ }
		for (const record of records.values()) {
			if (eligible(record)) submit(record);
			else if (record.pauseNotice && !record.aborted) submitPauseNotice(record);
		}
	}
	function submitPauseNotice(record: Record) {
		const notice = record.pauseNotice;
		if (!notice || record.aborted) return;
		record.pauseNotice = undefined;
		try {
			const returned = deps.deliver(notice);
			if (returned) Promise.resolve(returned).catch(() => {
				if (!record.settled && record.paused && !record.pauseNotice) record.pauseNotice = notice;
			});
		} catch {
			if (!record.settled && record.paused && !record.pauseNotice) record.pauseNotice = notice;
		}
	}
	function submit(record: Record) {
		if (record.aborted || !record.outcome || record.claim) return;
		record.submitted = true;
		record.state = "delivery-pending";
		record.deliveryError = undefined;
		const attempt = ++record.deliveryAttempt;
		const failed = (error: unknown) => {
			if (records.get(record.input.runId) !== record || record.aborted || attempt !== record.deliveryAttempt) return;
			record.state = "delivery-failed";
			record.deliveryError = error instanceof Error ? error.message : String(error);
			publish();
		};
		try {
			const returned = deps.deliver(delivery(record));
			// Real pi returns void. An injected/alternate sender may expose errors,
			// but a resolved promise still is NOT transcript confirmation.
			if (returned) Promise.resolve(returned).catch(failed);
		} catch (error) { failed(error); }
	}
	function finish(record: Record, result: SingleResult) {
		if (record.settled) return;
		record.settled = true;
		record.pauseNotice = undefined;
		settlePause(record, { expired: true });
		if (record.holdsSlot) { record.holdsSlot = false; active--; }
		if (record.cancelled || record.aborted) result = {
			...result, completedNormally: false, stopReason: "aborted",
			errorMessage: record.cancelled ? "Cancelled by orchestrator." : "Parent session aborted.",
		};
		else if (record.pauseExpired) result = {
			...result, completedNormally: false, stopReason: "paused-expired",
			errorMessage: result.errorMessage ?? "Paused child expired before the parent resumed it.",
		};
		record.outcome = result;
		settledRuns.add(record.input.runId);
		while (settledRuns.size > 256) {
			const oldest = settledRuns.values().next().value;
			if (oldest === undefined) break;
			settledRuns.delete(oldest);
		}
		if (result.sessionId || result.sessionFile) {
			settledSessions.set(record.input.runId, {
				agent: record.input.agent,
				sessionId: result.sessionId,
				sessionFile: result.sessionFile,
			});
			while (settledSessions.size > SETTLED_SESSION_LIMIT) {
				const oldest = settledSessions.keys().next().value;
				if (oldest === undefined) break;
				settledSessions.delete(oldest);
			}
		}
		if (record.aborted || !record.pushResult) records.delete(record.input.runId);
		else {
			record.state = "delivery-pending";
			flush();
		}
		record.resolve(result);
		try { deps.onSettled?.(record.outcome, Math.max(0, deps.now() - (record.startedAt ?? record.acceptedAt))); } catch { /* Accounting must never break a run. */ }
		drain();
		publish();
	}
	function drain() {
		if (draining || aborting) return;
		draining = true;
		try {
			while (active < limits().maxConcurrency && queue.length) {
				const record = records.get(queue.shift()!);
				if (!record || record.settled || record.aborted) continue;
				record.started = true;
				record.holdsSlot = true;
				record.startedAt = deps.now();
				record.state = "running";
				active++;
				try {
					const promise = record.input.start({
						signal: record.controller.signal,
						registerKill: (handle) => {
							if (record.kill) return;
							record.kill = handle;
							if (record.killIssued || record.cancelled || record.aborted || record.pauseExpired) kill(record);
						},
						registerSteer: (handle) => {
							if (record.settled) return;
							record.steer = handle;
						},
						pause: (reason) => pauseRun(record, reason),
						onProgress: (progress) => {
							if (record.settled) return;
							record.progress = { ...progress };
							publish();
						},
					});
					Promise.resolve(promise).then(
						(result) => finish(record, result),
						(error) => finish(record, failedResult(record.input, error)),
					);
				} catch (error) { finish(record, failedResult(record.input, error)); }
			}
		} finally { draining = false; }
		publish();
	}
	function startMany(inputs: RunWatcherStartInput[]): RunHandle[] {
		// Apply current limits to existing FIFO work before considering new work.
		drain();
		const { maxConcurrency, maxQueuedRuns } = limits();
		const queued = [...records.values()].filter((r) => r.state === "queued").length;
		const available = Math.max(0, maxConcurrency - active) + Math.max(0, maxQueuedRuns - queued);
		if (inputs.length > available) throw new Error(
			`Fleet capacity exceeded: ${inputs.length} requested, ${available} available (${maxConcurrency} running slots, ${maxQueuedRuns} queue limit). No tasks in this batch were accepted.`,
		);
		const ids = new Set<number>();
		for (const input of inputs) {
			if (records.has(input.runId) || ids.has(input.runId)) throw new Error(`Duplicate run id ${input.runId}.`);
			ids.add(input.runId);
		}
		const handles = inputs.map((input) => {
			let resolve!: (result: SingleResult) => void;
			const result = new Promise<SingleResult>((done) => { resolve = done; });
			const record: Record = {
				input, acceptedAt: deps.now(), controller: new AbortController(),
				state: "queued", started: false, settled: false, cancelled: false, aborted: false,
				killIssued: false, holdsSlot: false, pauseExpired: false,
				pushResult: input.pushResult !== false, extraTurns: 0, extraMs: 0,
				progress: emptyProgress(), deliveryId: randomUUID(), deliveryAttempt: 0, resolve, result,
			};
			records.set(input.runId, record);
			queue.push(input.runId);
			return { runId: input.runId, agent: input.agent, task: input.task, mode: input.mode, state: record.state, result };
		});
		if (inputs.length) busy = true;
		drain();
		for (const handle of handles) handle.state = records.get(handle.runId)?.state ?? "running";
		return handles;
	}
	return {
		flush,
		offer() {
			const drafts: RunDelivery[] = [];
			for (const record of records.values()) if (eligible(record)) {
				record.offered = true;
				drafts.push(delivery(record));
			}
			return drafts;
		},
		finishBoundary() {
			for (const record of records.values()) record.offered = false;
		},
		claim(ids, owner) {
			if (typeof owner !== "string" || !owner.trim() || !Array.isArray(ids) || !ids.length ||
				Array.from(ids).some((id) => !Number.isSafeInteger(id) || id < 1) || new Set(ids).size !== ids.length) {
				throw new Error("Agent claim requires an owner and distinct positive run ids.");
			}
			const batch = ids.map((id) => {
				const record = records.get(id);
				if (!record || record.aborted) throw new Error(`Agent run ${id} is missing or already consumed.`);
				if (record.input.pushResult === false) throw new Error(`Agent run ${id} belongs to a blocking dispatch.`);
				if (record.claim) throw new Error(`Agent run ${id} is already claimed.`);
				if (record.submitted || record.offered) throw new Error(`Agent run ${id} is already submitted; queued delivery cannot be withdrawn.`);
				return record;
			});
			const token = {};
			for (const record of batch) record.claim = token;
			let closed = false;
			const close = (consume: boolean) => {
				if (closed) return;
				if (consume && batch.some((record) => !record.settled && !record.aborted)) {
					return; // Premature cleanup must not throw or consume unfinished work.
				}
				closed = true;
				for (const record of batch) {
					if (records.get(record.input.runId) !== record || record.aborted || record.claim !== token) continue;
					record.claim = undefined;
					if (consume) records.delete(record.input.runId);
				}
				flush();
				publish();
			};
			return {
				result: Promise.all(batch.map(async (record) => {
					await record.result;
					return delivery(record);
				})),
				commit: () => close(true), release: () => close(false),
			};
		},
		start: (input) => startMany([input])[0],
		startMany,
		pump: () => { drain(); },
		entries: () => [...records.values()].filter((r) => !r.aborted).map((r) => ({
			runId: r.input.runId, agent: r.input.agent, task: r.input.task, mode: r.input.mode,
			state: r.state, elapsedMs: Math.max(0, deps.now() - r.acceptedAt), deliveryError: r.deliveryError,
		})),
		snapshot: () => [...records.values()].filter((r) => !r.aborted).map((r) => ({
			id: r.input.widgetKey, agent: r.input.agent, task: r.input.task, mode: r.input.mode,
			state: r.state, ...r.progress,
		})),
		steer(runId, message) {
			const record = records.get(runId);
			if (!record || record.aborted) {
				if (settledRuns.has(runId)) return { ok: false, error: `Run ${runId} has settled; use {action: "follow-up", runId} to continue its session.` };
				return { ok: false, error: `No live run with id ${runId}.` };
			}
			if (record.settled) return { ok: false, error: `Run ${runId} has settled; use {action: "follow-up", runId} to continue its session.` };
			if (!record.started) return { ok: false, error: `Run ${runId} is queued and has no child yet; steering is delivered only after it starts.` };
			if (!record.steer) return { ok: false, error: `Run ${runId} is not accepting steering yet.` };
			if (!record.steer(message)) return { ok: false, error: `Run ${runId} stopped accepting steering (settling or killed).` };
			return { ok: true, agent: record.input.agent };
		},
		sessionInfo(runId) {
			const record = records.get(runId);
			if (record) {
				const outcome = record.outcome;
				return {
					agent: record.input.agent,
					state: record.state,
					settled: record.settled,
					sessionId: outcome?.sessionId,
					sessionFile: outcome?.sessionFile,
				};
			}
			const kept = settledSessions.get(runId);
			if (!kept) return undefined;
			return { agent: kept.agent, state: "delivery-pending", settled: true, sessionId: kept.sessionId, sessionFile: kept.sessionFile };
		},
		cancel(runId) {
			const record = records.get(runId);
			if (!record || record.settled) return { ok: false, error: `No live run with id ${runId}. Finished runs cannot be cancelled; use {action: "status"} to list runs.` };
			record.cancelled = true;
			record.pauseNotice = undefined;
			settlePause(record, { expired: true });
			record.controller.abort();
			kill(record);
			if (!record.started) {
				const index = queue.indexOf(runId);
				if (index >= 0) queue.splice(index, 1);
				finish(record, failedResult(record.input, "Cancelled before launch."));
			}
			publish();
			return { ok: true };
		},
		resume(runId, extension = {}) {
			const record = records.get(runId);
			if (!record || !record.paused) throw new Error(`Run ${runId} is not paused.`);
			const extraTurns = typeof extension.extraTurns === "number" && Number.isFinite(extension.extraTurns) && extension.extraTurns > 0
				? Math.floor(extension.extraTurns) : 0;
			const extraMs = typeof extension.extraMs === "number" && Number.isFinite(extension.extraMs) && extension.extraMs > 0
				? extension.extraMs : 0;
			if (extraTurns <= 0 && extraMs <= 0) {
				throw new Error("resume requires extraTurns or extraMs: a resume with no extension would re-pause at the same guard.");
			}
			record.extraTurns += extraTurns;
			record.extraMs += extraMs;
			const paused = record.paused;
			clearTimeout(paused.timer);
			record.paused = undefined;
			record.pauseNotice = undefined;
			record.state = "running";
			// Re-acquire by bypass: the child is still alive and must continue even
			// when maxConcurrency was filled while it was paused.
			record.holdsSlot = true;
			active++;
			paused.resolve({ extraTurns, extraMs });
			publish();
			return { runId: record.input.runId, agent: record.input.agent, state: record.state, extraTurns, extraMs };
		},
		abortAll() {
			aborting = true;
			const current = [...records.values()];
			// Mark every entry first: cancellation callbacks cannot deliver a sibling.
			for (const record of current) record.aborted = true;
			queue.length = 0;
			try {
				for (const record of current) {
					record.pauseNotice = undefined;
					settlePause(record, { expired: true });
					if (record.settled) { records.delete(record.input.runId); continue; }
					record.controller.abort();
					kill(record);
					if (!record.started) finish(record, failedResult(record.input, "Session aborted before launch."));
				}
			} finally { aborting = false; }
			publish();
		},
		confirmDeliveries(ids) {
			for (const [id, record] of records) {
				if (record.settled && ids.has(record.deliveryId)) records.delete(id);
			}
			publish();
		},
		retryDelivery(runId) {
			const record = records.get(runId);
			if (!record?.settled || record.aborted) return { ok: false, error: `No retained Result for run ${runId}.` };
			if (record.claim || record.offered) return { ok: false, error: `Run ${runId} is owned by a shared wait or boundary delivery.` };
			submit(record);
			publish();
			return { ok: true };
		},
	};
}
