/**
 * Peer message router and chat rooms (ADR-0022).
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
 * waiting on each other) and bounded by the children's turn budgets. There is
 * deliberately no blocking wait: pi delivers a steer at the child's next turn
 * boundary, so a tool that waited inside a turn would wait for a message pi
 * has not delivered yet.
 *
 * Rooms are named member sets with a bounded transcript. A message to a room
 * is broadcast to every other member as a peer suggestion; `history` lets a
 * late joiner catch up. Rooms live in the parent process and die with the
 * session.
 *
 * Every peer message is tagged with its sender: `[peer suggestion from
 * <agent> (run N)]`. The child's prompt tells it to treat that as advice, not
 * as an instruction from the user.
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

export interface RoomMessage {
	from: number;
	agent: string;
	text: string;
	at: number;
}

export interface RoomInfo {
	name: string;
	members: Array<{ runId: number; agent: string }>;
	messages: number;
}

export interface Room {
	name: string;
	members: Map<number, string>;
	transcript: RoomMessage[];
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
	op: "list" | "rooms" | "join" | "leave" | "history" | "send";
	to?: number;
	room?: string;
	message?: string;
	limit?: number;
}

export type PeerResponse =
	| {
			ok: true;
			peers?: Array<PeerRun & { self: boolean }>;
			rooms?: RoomInfo[];
			room?: string;
			messages?: RoomMessage[];
			deliveredTo?: number;
			delivered?: number[];
			skipped?: Array<{ runId: number; reason: string }>;
			agent?: string;
	  }
	| { ok: false; error: string };

export interface PeerRouter {
	/** Idempotent: the first call creates the socket and token. */
	start(): { socketPath: string; token: string };
	stop(): void;
	/** Register a run in a room (the parent does this at spawn). */
	join(room: string, runId: number, agent: string): void;
	rooms(): RoomInfo[];
	history(room: string, limit?: number): RoomMessage[];
}

const ROOM_NAME = /^[A-Za-z0-9](?:[A-Za-z0-9._-]{0,62}[A-Za-z0-9])?$/;
const TRANSCRIPT_LIMIT = 200;

/** Peer message text: the tag is the provenance the child's prompt keys on. */
export function peerText(from: number, agent: string, message: string): string {
	return `[peer suggestion from ${agent} (run ${from})] ${message}`;
}

/** Parent-agent steer text: also tagged, also not the user. */
export function parentSteerText(message: string): string {
	return `[parent agent steer] ${message}`;
}

function roomOf(rooms: Map<string, Room>, name: string): Room {
	let room = rooms.get(name);
	if (!room) {
		room = { name, members: new Map(), transcript: [] };
		rooms.set(name, room);
	}
	return room;
}

/** Pure request handling — no socket, no process; unit-tested directly. */
export function routePeerRequest(
	deps: PeerRouterDeps,
	request: PeerRequest,
	counters: Map<number, number>,
	rooms: Map<string, Room>,
	now: () => number = Date.now,
): PeerResponse {
	const from = request?.from;
	if (!Number.isSafeInteger(from) || from < 1) return { ok: false, error: "from must be a positive run id" };
	const sender = deps.listRuns().find((run) => run.runId === from);
	const senderAgent = sender?.agent ?? "unknown";

	if (request.op === "list") {
		return {
			ok: true,
			peers: deps.listRuns().map((run) => ({ ...run, self: run.runId === from })),
		};
	}

	if (request.op === "rooms") {
		return { ok: true, rooms: listRooms(rooms) };
	}

	const roomName = request.room;
	if (request.op === "join" || request.op === "leave" || request.op === "history") {
		if (typeof roomName !== "string" || !ROOM_NAME.test(roomName)) return { ok: false, error: "room must match [A-Za-z0-9][A-Za-z0-9._-]{0,62}" };
		if (request.op === "join") {
			roomOf(rooms, roomName).members.set(from, senderAgent);
			return { ok: true, room: roomName, rooms: listRooms(rooms) };
		}
		const room = rooms.get(roomName);
		if (!room) return { ok: false, error: `no room ${roomName}` };
		if (request.op === "leave") {
			room.members.delete(from);
			return { ok: true, room: roomName, rooms: listRooms(rooms) };
		}
		if (!room.members.has(from)) return { ok: false, error: `run ${from} is not a member of ${roomName}` };
		const limit = Number.isSafeInteger(request.limit) && (request.limit as number) > 0 ? Math.min(request.limit as number, TRANSCRIPT_LIMIT) : 50;
		return { ok: true, room: roomName, messages: room.transcript.slice(-limit) };
	}

	if (request.op !== "send") return { ok: false, error: `unknown op ${JSON.stringify(request.op)}` };
	const message = typeof request.message === "string" ? request.message.trim() : "";
	if (!message) return { ok: false, error: "message must be a non-empty string" };
	const max = deps.maxMessages?.() ?? 20;
	const sent = counters.get(from) ?? 0;
	if (sent >= max) return { ok: false, error: `peer message budget exhausted (${max} messages per run)` };

	if (typeof roomName === "string") {
		if (!ROOM_NAME.test(roomName)) return { ok: false, error: "room must match [A-Za-z0-9][A-Za-z0-9._-]{0,62}" };
		const room = rooms.get(roomName);
		if (!room) return { ok: false, error: `no room ${roomName}; join it first` };
		if (!room.members.has(from)) return { ok: false, error: `run ${from} is not a member of ${roomName}` };
		const delivered: number[] = [];
		const skipped: Array<{ runId: number; reason: string }> = [];
		const text = peerText(from, senderAgent, message);
		for (const [runId, agent] of room.members) {
			if (runId === from) continue;
			const target = deps.listRuns().find((run) => run.runId === runId);
			if (!target) {
				skipped.push({ runId, reason: "not live" });
				continue;
			}
			if (target.state !== "running") {
				skipped.push({ runId, reason: target.state });
				continue;
			}
			const result = deps.steer(runId, text);
			if (result.ok) delivered.push(runId);
			else skipped.push({ runId, reason: result.error });
		}
		room.transcript.push({ from, agent: senderAgent, text: message, at: now() });
		if (room.transcript.length > TRANSCRIPT_LIMIT) room.transcript.splice(0, room.transcript.length - TRANSCRIPT_LIMIT);
		counters.set(from, sent + 1);
		return { ok: true, room: roomName, delivered, skipped };
	}

	const rawTo = request.to;
	if (!Number.isSafeInteger(rawTo) || (rawTo as number) < 1) return { ok: false, error: "send requires to (run id) or room" };
	const to = rawTo as number;
	if (to === from) return { ok: false, error: "cannot send a peer message to yourself" };
	const target = deps.listRuns().find((run) => run.runId === to);
	if (!target) return { ok: false, error: `no live peer with run id ${to}; use {action:"list"}` };
	if (target.state !== "running") return { ok: false, error: `peer ${to} (${target.agent}) is ${target.state}, not running` };
	const delivered = deps.steer(to, peerText(from, senderAgent, message));
	if (!delivered.ok) return { ok: false, error: delivered.error };
	counters.set(from, sent + 1);
	return { ok: true, deliveredTo: to, agent: delivered.agent };
}

function listRooms(rooms: Map<string, Room>): RoomInfo[] {
	return [...rooms.values()].map((room) => ({
		name: room.name,
		members: [...room.members.entries()].map(([runId, agent]) => ({ runId, agent })),
		messages: room.transcript.length,
	}));
}

export function createPeerRouter(deps: PeerRouterDeps): PeerRouter {
	let server: net.Server | undefined;
	let dir: string | undefined;
	let socketPath: string | undefined;
	let token: string | undefined;
	const counters = new Map<number, number>();
	const rooms = new Map<string, Room>();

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
		rooms.clear();
	}

	function handle(line: string): PeerResponse {
		let request: any;
		try {
			request = JSON.parse(line);
		} catch {
			return { ok: false, error: "malformed JSON request" };
		}
		if (!token || request?.token !== token) return { ok: false, error: "invalid token" };
		return routePeerRequest(deps, request, counters, rooms);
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
		join(room, runId, agent) {
			if (!ROOM_NAME.test(room) || !Number.isSafeInteger(runId) || runId < 1) return;
			roomOf(rooms, room).members.set(runId, agent);
		},
		rooms: () => listRooms(rooms),
		history(room, limit) {
			const found = rooms.get(room);
			if (!found) return [];
			return found.transcript.slice(-(limit && limit > 0 ? Math.min(limit, TRANSCRIPT_LIMIT) : 50));
		},
	};
}
