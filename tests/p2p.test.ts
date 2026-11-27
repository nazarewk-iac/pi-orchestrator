/**
 * Peer router tests (ADR-0022): the pure request rules, then one real socket
 * round-trip. The router is the only component that can turn a child's
 * `talk` call into a steering message on another child, so the rules that
 * matter are self-send, queued targets, the per-sender budget, room
 * membership, the transcript and the token.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as net from "node:net";
import * as path from "node:path";

import { createPeerRouter, peerText, routePeerRequest, type Room } from "../src/p2p.ts";

const RUNS = [
	{ runId: 1, agent: "scout", task: "recon", state: "running" },
	{ runId: 2, agent: "worker", task: "edit", state: "running" },
	{ runId: 3, agent: "planner", task: "plan", state: "queued" },
];

function harness(maxMessages = 20) {
	const steered: Array<{ to: number; message: string }> = [];
	const rooms = new Map<string, Room>();
	return {
		steered,
		rooms,
		deps: {
			listRuns: () => RUNS,
			steer: (to: number, message: string) => {
				steered.push({ to, message });
				return { ok: true as const, agent: RUNS.find((run) => run.runId === to)?.agent ?? "unknown" };
			},
			maxMessages: () => maxMessages,
		},
	};
}

test("list marks the sender as self and includes every live run", () => {
	const { deps, rooms } = harness();
	const response = routePeerRequest(deps, { from: 1, op: "list" }, new Map(), rooms);
	assert.equal(response.ok, true);
	assert.deepEqual(response.peers?.map((p) => [p.runId, p.self]), [[1, true], [2, false], [3, false]]);
});

test("send prefixes the sender as a peer suggestion and targets the requested run", () => {
	const { deps, steered, rooms } = harness();
	const response = routePeerRequest(deps, { from: 1, op: "send", to: 2, message: "  check the tests  " }, new Map(), rooms);
	assert.deepEqual(response, { ok: true, deliveredTo: 2, agent: "worker" });
	assert.deepEqual(steered, [{ to: 2, message: peerText(1, "scout", "check the tests") }]);
	assert.match(steered[0].message, /^\[peer suggestion from scout \(run 1\)\]/);
});

test("a peer cannot message itself", () => {
	const { deps, steered, rooms } = harness();
	const response = routePeerRequest(deps, { from: 1, op: "send", to: 1, message: "hi" }, new Map(), rooms);
	assert.equal(response.ok, false);
	assert.equal(steered.length, 0);
});

test("a queued target is rejected (it has no child to steer yet)", () => {
	const { deps, steered, rooms } = harness();
	const response = routePeerRequest(deps, { from: 1, op: "send", to: 3, message: "hi" }, new Map(), rooms);
	assert.equal(response.ok, false);
	assert.match((response as any).error, /queued.*not running/);
	assert.equal(steered.length, 0);
});

test("the per-sender budget stops the next send", () => {
	const { deps, steered, rooms } = harness(1);
	const counters = new Map<number, number>();
	assert.equal(routePeerRequest(deps, { from: 1, op: "send", to: 2, message: "one" }, counters, rooms).ok, true);
	const second = routePeerRequest(deps, { from: 1, op: "send", to: 2, message: "two" }, counters, rooms);
	assert.equal(second.ok, false);
	assert.match((second as any).error, /budget/);
	assert.equal(steered.length, 1);
	// A different sender has its own budget.
	assert.equal(routePeerRequest(deps, { from: 2, op: "send", to: 1, message: "reply" }, counters, rooms).ok, true);
});

test("invalid requests are refused before any delivery", () => {
	const { deps, steered, rooms } = harness();
	for (const request of [
		{ from: 0, op: "list" as const },
		{ from: 1, op: "nope" as any },
		{ from: 1, op: "send" as const, to: 2, message: "   " },
	]) {
		assert.equal(routePeerRequest(deps, request, new Map(), rooms).ok, false, JSON.stringify(request));
	}
	assert.equal(steered.length, 0);
});

// ── Rooms ──────────────────────────────────────────────────────────────────

test("join creates a room and rooms lists the members", () => {
	const { deps, rooms } = harness();
	const joined = routePeerRequest(deps, { from: 1, op: "join", room: "design" }, new Map(), rooms);
	assert.equal(joined.ok, true);
	routePeerRequest(deps, { from: 2, op: "join", room: "design" }, new Map(), rooms);
	const listed = routePeerRequest(deps, { from: 1, op: "rooms" }, new Map(), rooms) as any;
	assert.deepEqual(listed.rooms, [{ name: "design", members: [{ runId: 1, agent: "scout" }, { runId: 2, agent: "worker" }], messages: 0 }]);
});

test("a room send broadcasts to running members, skips queued ones, and records the transcript", () => {
	const { deps, steered, rooms } = harness();
	const counters = new Map<number, number>();
	for (const runId of [1, 2, 3]) routePeerRequest(deps, { from: runId, op: "join", room: "design" }, counters, rooms);
	const response = routePeerRequest(deps, { from: 1, op: "send", room: "design", message: "review the schema" }, counters, rooms);
	assert.equal(response.ok, true);
	assert.deepEqual(response.delivered, [2]);
	assert.deepEqual(response.skipped, [{ runId: 3, reason: "queued" }]);
	assert.deepEqual(steered, [{ to: 2, message: peerText(1, "scout", "review the schema") }]);
	const history = routePeerRequest(deps, { from: 2, op: "history", room: "design" }, counters, rooms) as any;
	assert.equal(history.messages?.length, 1);
	assert.equal(history.messages?.[0].text, "review the schema");
	assert.equal(history.messages?.[0].agent, "scout");
});

test("a non-member cannot send to or read a room", () => {
	const { deps, steered, rooms } = harness();
	routePeerRequest(deps, { from: 1, op: "join", room: "design" }, new Map(), rooms);
	const sent = routePeerRequest(deps, { from: 2, op: "send", room: "design", message: "hi" }, new Map(), rooms);
	assert.equal(sent.ok, false);
	assert.match((sent as any).error, /not a member/);
	const read = routePeerRequest(deps, { from: 2, op: "history", room: "design" }, new Map(), rooms);
	assert.equal(read.ok, false);
	assert.equal(steered.length, 0);
});

test("leave removes the member and the room still exists for the others", () => {
	const { deps, rooms } = harness();
	routePeerRequest(deps, { from: 1, op: "join", room: "design" }, new Map(), rooms);
	routePeerRequest(deps, { from: 2, op: "join", room: "design" }, new Map(), rooms);
	routePeerRequest(deps, { from: 2, op: "leave", room: "design" }, new Map(), rooms);
	const listed = routePeerRequest(deps, { from: 1, op: "rooms" }, new Map(), rooms) as any;
	assert.deepEqual(listed.rooms?.[0].members, [{ runId: 1, agent: "scout" }]);
	assert.equal(routePeerRequest(deps, { from: 2, op: "send", room: "design", message: "x" }, new Map(), rooms).ok, false);
});

test("room names and sends are validated", () => {
	const { deps, rooms } = harness();
	assert.equal(routePeerRequest(deps, { from: 1, op: "join", room: "bad name" }, new Map(), rooms).ok, false);
	assert.equal(routePeerRequest(deps, { from: 1, op: "send", room: "missing", message: "x" }, new Map(), rooms).ok, false);
	assert.equal(routePeerRequest(deps, { from: 1, op: "send", room: "design", message: "" }, new Map(), rooms).ok, false);
});

// ── Socket ─────────────────────────────────────────────────────────────────

function request(socketPath: string, payload: Record<string, unknown>): Promise<any> {
	return new Promise((resolve, reject) => {
		const socket = net.connect(socketPath);
		let buffer = "";
		socket.on("connect", () => socket.write(`${JSON.stringify(payload)}\n`));
		socket.on("data", (chunk) => {
			buffer += chunk.toString("utf8");
			const newline = buffer.indexOf("\n");
			if (newline < 0) return;
			socket.destroy();
			resolve(JSON.parse(buffer.slice(0, newline)));
		});
		socket.on("error", reject);
	});
}

test("socket round-trip: token required, room send delivers, stop removes the socket", async (t) => {
	const { deps, steered } = harness();
	const router = createPeerRouter(deps);
	t.after(() => router.stop());
	const { socketPath, token } = router.start();
	// The security boundary is the 0700 directory: the socket itself is
	// chmodded best-effort once listen() creates it.
	assert.equal(fs.statSync(path.dirname(socketPath)).mode & 0o777, 0o700);

	const bad = await request(socketPath, { token: "wrong", from: 1, op: "list" });
	assert.equal(bad.ok, false);

	router.join("design", 1, "scout");
	router.join("design", 2, "worker");
	const joined = await request(socketPath, { token, from: 2, op: "join", room: "design" });
	assert.equal(joined.ok, true);
	const sent = await request(socketPath, { token, from: 1, op: "send", room: "design", message: "hello" });
	assert.equal(sent.ok, true);
	assert.deepEqual(sent.delivered, [2]);
	assert.deepEqual(steered, [{ to: 2, message: peerText(1, "scout", "hello") }]);

	router.stop();
	assert.equal(fs.existsSync(socketPath), false, "stop removes the socket");
});
