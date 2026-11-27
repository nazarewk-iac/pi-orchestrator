/**
 * Peer message router (ADR-0022).
 *
 * The parent owns every child process, so it is the only component that can
 * deliver a message to one child on behalf of another. This router is a
 * session-scoped Unix-socket server: a child calls its `talk` tool, the tool
 * posts a JSON request, and the router forwards the message to the target
 * child as RPC `steer` — the same delivery path the parent uses to steer.
 *
 * Delivery is asynchronous by design. `send` answers "accepted", not the
 * peer's answer; the peer's reply arrives as a new steering message in the
 * sender's own context. That keeps the protocol deadlock-free (no two peers
 * waiting on each other) and bounded by the children's turn budgets.
 *
 * The socket lives in a 0700 temporary directory, is chmod 0600, and every
 * request must carry the per-session token. It is never exposed on TCP.
 */
import { randomUUID } from "node:crypto";
import * as fs from "node:fs";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";

export interface PeerRun {
	runId: number;
	agent: string;
	task: string;
	state: string;
}

export interface PeerRouterDeps {
	/** Live runs that a peer may address (running or queued). */
	listRuns(): PeerRun[];
	/** Deliver a steering message; the watcher owns liveness checks. */
	steer(runId: number, message: string): { ok: true; agent: string } | { ok: false; error: string };
	/** Per-sender message budget for one session (default 20). */
	maxMessages?: () => number;
}

export interface PeerRequest {
	from: number;
	op: "list" | "send";
	to?: number;
	message?: string;
}

export type PeerResponse =
	| { ok: true; peers?: Array<PeerRun & { self: boolean }>; deliveredTo?: number; agent?: string }
	| { ok: false; error: string };

export interface PeerRouter {
	/** Idempotent: the first call creates the socket and token. */
	start(): { socketPath: string; token: string };
	stop(): void;
}

/** Pure request handling — no socket, no process; unit-tested directly. */
export function routePeerRequest(
	deps: PeerRouterDeps,
	request: PeerRequest,
	counters: Map<number, number>,
): PeerResponse {
	const from = request?.from;
	if (!Number.isSafeInteger(from) || from < 1) return { ok: false, error: "from must be a positive run id" };
	if (request.op === "list") {
		return {
			ok: true,
			peers: deps.listRuns().map((run) => ({ ...run, self: run.runId === from })),
		};
	}
	if (request.op !== "send") return { ok: false, error: `unknown op ${JSON.stringify(request.op)}` };
	const rawTo = request.to;
	if (!Number.isSafeInteger(rawTo) || (rawTo as number) < 1) return { ok: false, error: "to must be a positive run id" };
	const to = rawTo as number;
	if (to === from) return { ok: false, error: "cannot send a peer message to yourself" };
	const message = typeof request.message === "string" ? request.message.trim() : "";
	if (!message) return { ok: false, error: "message must be a non-empty string" };
	const target = deps.listRuns().find((run) => run.runId === to);
	if (!target) return { ok: false, error: `no live peer with run id ${to}; use {action:"list"}` };
	if (target.state !== "running") return { ok: false, error: `peer ${to} (${target.agent}) is ${target.state}, not running` };
	const max = deps.maxMessages?.() ?? 20;
	const sent = counters.get(from) ?? 0;
	if (sent >= max) return { ok: false, error: `peer message budget exhausted (${max} messages per run)` };
	const delivered = deps.steer(to, `[p2p from ${from}] ${message}`);
	if (!delivered.ok) return { ok: false, error: delivered.error };
	counters.set(from, sent + 1);
	return { ok: true, deliveredTo: to, agent: delivered.agent };
}

export function createPeerRouter(deps: PeerRouterDeps): PeerRouter {
	let server: net.Server | undefined;
	let dir: string | undefined;
	let socketPath: string | undefined;
	let token: string | undefined;
	const counters = new Map<number, number>();

	function stop(): void {
		if (server) {
			try { server.close(); } catch { /* already closed */ }
			server = undefined;
		}
		if (dir) {
			try { fs.rmSync(dir, { recursive: true, force: true }); } catch { /* best effort */ }
			dir = undefined;
		}
		socketPath = undefined;
		token = undefined;
		counters.clear();
	}

	function handle(line: string): PeerResponse {
		let request: any;
		try {
			request = JSON.parse(line);
		} catch {
			return { ok: false, error: "malformed JSON request" };
		}
		if (!token || request?.token !== token) return { ok: false, error: "invalid token" };
		return routePeerRequest(deps, request, counters);
	}

	return {
		start() {
			if (server && socketPath && token) return { socketPath, token };
			dir = fs.mkdtempSync(path.join(os.tmpdir(), "pi-orch-p2p-"));
			fs.chmodSync(dir, 0o700);
			socketPath = path.join(dir, "peer.sock");
			token = randomUUID();
			const listening = socketPath;
			const serverInstance = net.createServer((socket) => {
				socket.on("error", () => { /* client vanished */ });
				let buffer = "";
				socket.on("data", (chunk) => {
					buffer += chunk.toString("utf8");
					const newline = buffer.indexOf("\n");
					if (newline < 0) return;
					const line = buffer.slice(0, newline);
					buffer = buffer.slice(newline + 1);
					const response = handle(line);
					try { socket.end(`${JSON.stringify(response)}\n`); } catch { /* client vanished */ }
				});
			});
			serverInstance.on("error", () => { /* surfaced by the child's tool timeout, never fatal to the parent */ });
			serverInstance.listen(listening);
			server = serverInstance;
			return { socketPath: listening, token };
		},
		stop,
	};
}
