/**
 * Peer router tests (ADR-0022): the pure request rules, then one real socket
 * round-trip. The router is the only component that can turn a child's
 * `talk` call into a steering message on another child, so the rules that
 * matter are self-send, queued targets, the per-sender budget and the token.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as net from "node:net";
import * as path from "node:path";

import { createPeerRouter, routePeerRequest, type PeerRun } from "../src/p2p.ts";

const RUNS: PeerRun[] = [
	{ runId: 1, agent: "scout", task: "recon", state: "running" },
	{ runId: 2, agent: "worker", task: "edit", state: "running" },
	{ runId: 3, agent: "planner", task: "plan", state: "queued" },
];

function harness(maxMessages = 20) {
	const steered: Array<{ to: number; message: string }> = [];
	return {
		steered,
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
	const { deps } = harness();
	const response = routePeerRequest(deps, { from: 1, op: "list" }, new Map());
	assert.equal(response.ok, true);
	assert.deepEqual(response.peers?.map((p) => [p.runId, p.self]), [[1, true], [2, false], [3, false]]);
});

test("send prefixes the sender and targets the requested run", () => {
	const { deps, steered } = harness();
	const response = routePeerRequest(deps, { from: 1, op: "send", to: 2, message: "  check the tests  " }, new Map());
	assert.deepEqual(response, { ok: true, deliveredTo: 2, agent: "worker" });
	assert.deepEqual(steered, [{ to: 2, message: "[p2p from 1] check the tests" }]);
});

test("a peer cannot message itself", () => {
	const { deps, steered } = harness();
	const response = routePeerRequest(deps, { from: 1, op: "send", to: 1, message: "hi" }, new Map());
	assert.equal(response.ok, false);
	assert.equal(steered.length, 0);
});

test("a queued target is rejected (it has no child to steer yet)", () => {
	const { deps, steered } = harness();
	const response = routePeerRequest(deps, { from: 1, op: "send", to: 3, message: "hi" }, new Map());
	assert.equal(response.ok, false);
	assert.match((response as any).error, /queued.*not running/);
	assert.equal(steered.length, 0);
});

test("the per-sender budget stops the next send", () => {
	const { deps, steered } = harness(1);
	const counters = new Map<number, number>();
	assert.equal(routePeerRequest(deps, { from: 1, op: "send", to: 2, message: "one" }, counters).ok, true);
	const second = routePeerRequest(deps, { from: 1, op: "send", to: 2, message: "two" }, counters);
	assert.equal(second.ok, false);
	assert.match((second as any).error, /budget/);
	assert.equal(steered.length, 1);
	// A different sender has its own budget.
	assert.equal(routePeerRequest(deps, { from: 2, op: "send", to: 1, message: "reply" }, counters).ok, true);
});

test("invalid requests are refused before any delivery", () => {
	const { deps, steered } = harness();
	for (const request of [
		{ from: 0, op: "list" as const },
		{ from: 1, op: "nope" as any },
		{ from: 1, op: "send" as const, to: 2, message: "   " },
	]) {
		assert.equal(routePeerRequest(deps, request, new Map()).ok, false, JSON.stringify(request));
	}
	assert.equal(steered.length, 0);
});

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

test("socket round-trip: token required, delivery happens, stop removes the socket", async (t) => {
	const { deps, steered } = harness();
	const router = createPeerRouter(deps);
	t.after(() => router.stop());
	const { socketPath, token } = router.start();
	// The security boundary is the 0700 directory: the socket itself is
	// chmodded best-effort once listen() creates it.
	assert.equal(fs.statSync(path.dirname(socketPath)).mode & 0o777, 0o700);

	const bad = await request(socketPath, { token: "wrong", from: 1, op: "list" });
	assert.equal(bad.ok, false);

	const listed = await request(socketPath, { token, from: 1, op: "list" });
	assert.equal(listed.ok, true);
	assert.equal(listed.peers.length, 3);

	const sent = await request(socketPath, { token, from: 1, op: "send", to: 2, message: "hello" });
	assert.deepEqual(sent, { ok: true, deliveredTo: 2, agent: "worker" });
	assert.deepEqual(steered, [{ to: 2, message: "[p2p from 1] hello" }]);

	router.stop();
	assert.equal(fs.existsSync(socketPath), false, "stop removes the socket");
});
