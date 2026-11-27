/**
 * Child-side peer tool (ADR-0022).
 *
 * Registered only when the parent passed the p2p environment: the socket, the
 * session token and this child's run id. The tool posts one newline-delimited
 * JSON request and reads one response; no dependency, no state, no retries
 * (a duplicate peer message is worse than a missing one).
 *
 * `send` is asynchronous by contract: it returns "accepted", and the peer's
 * answer arrives later as a steering message in this child's own context.
 */
import * as net from "node:net";
import { Type } from "typebox";

const REQUEST_TIMEOUT_MS = 3000;

interface PeerInfo {
	runId: number;
	agent: string;
	task: string;
	state: string;
	self: boolean;
}

function once(socketPath: string, payload: Record<string, unknown>): Promise<any> {
	return new Promise((resolve, reject) => {
		const socket = net.connect(socketPath);
		let buffer = "";
		let settled = false;
		const finish = (error: Error | undefined, value?: any) => {
			if (settled) return;
			settled = true;
			socket.destroy();
			if (error) reject(error);
			else resolve(value);
		};
		const timer = setTimeout(() => finish(new Error(`peer router did not answer within ${REQUEST_TIMEOUT_MS} ms`)), REQUEST_TIMEOUT_MS);
		timer.unref?.();
		socket.on("connect", () => socket.write(`${JSON.stringify(payload)}\n`));
		socket.on("data", (chunk) => {
			buffer += chunk.toString("utf8");
			const newline = buffer.indexOf("\n");
			if (newline < 0) return;
			clearTimeout(timer);
			try {
				finish(undefined, JSON.parse(buffer.slice(0, newline)));
			} catch (error) {
				finish(new Error(`malformed peer response: ${(error as Error).message}`));
			}
		});
		socket.on("error", (error) => {
			clearTimeout(timer);
			const wrapped = new Error(`peer router unavailable: ${error.message}`) as NodeJS.ErrnoException;
			wrapped.code = (error as NodeJS.ErrnoException).code;
			finish(wrapped);
		});
	});
}

/** One retry covers the bind race: the router calls listen() before the child
 *  spawns, but a Unix socket can exist a tick before it accepts. */
async function request(socketPath: string, payload: Record<string, unknown>): Promise<any> {
	try {
		return await once(socketPath, payload);
	} catch (error) {
		const code = (error as NodeJS.ErrnoException)?.code;
		if (code !== "ENOENT" && code !== "ECONNREFUSED") throw error;
		await new Promise((resolve) => setTimeout(resolve, 100));
		return once(socketPath, payload);
	}
}

export function registerPeerTool(pi: any): void {
	const socketPath = process.env.PI_ORCHESTRATOR_P2P_SOCKET;
	const token = process.env.PI_ORCHESTRATOR_P2P_TOKEN;
	const from = Number(process.env.PI_ORCHESTRATOR_RUN_ID);
	if (!socketPath || !token || !Number.isSafeInteger(from) || from < 1) return;

	pi.registerTool({
		name: "talk",
		label: "Talk",
		description:
			"Message another RUNNING subagent in this session. action:'list' shows live peers with their run ids; " +
			"action:'send' delivers a message to one peer. Delivery is asynchronous: the call returns accepted, and the " +
			"peer's reply arrives later as a new message in your own context. Use it for short questions, reviews and " +
			"split work — keep messages short, do not loop, and never wait for a reply in the same turn.",
		parameters: Type.Object({
			action: Type.Optional(Type.Enum(["list", "send"], { description: "list live peers, or send one message" })),
			to: Type.Optional(Type.Integer({ minimum: 1, description: "Target run id from action:'list'" })),
			message: Type.Optional(Type.String({ minLength: 1, description: "Message text (action:'send')" })),
		}),
		async execute(_id: string, params: any) {
			try {
				const payload: Record<string, unknown> = { token, from, op: params?.action === "send" ? "send" : "list" };
				if (params?.action === "send") {
					payload.to = params.to;
					payload.message = params.message;
				}
				const response = await request(socketPath, payload);
				if (!response?.ok) {
					return { content: [{ type: "text", text: `talk failed: ${response?.error ?? "unknown error"}` }], isError: true };
				}
				if (response.peers) {
					const peers = (response.peers as PeerInfo[]).filter((peer) => !peer.self);
					const lines = peers.length
						? peers.map((peer) => `- run ${peer.runId} · ${peer.agent} · ${peer.state} · "${peer.task.replace(/\s+/g, " ").slice(0, 80)}"`)
						: ["(no other live subagents in this session)"];
					return { content: [{ type: "text", text: `Live peers:\n${lines.join("\n")}\n\nSend with {action:"send", to:<runId>, message:"..."}.` }] };
				}
				return { content: [{ type: "text", text: `Message accepted for run ${response.deliveredTo} (${response.agent}). Its reply will arrive as a new message in your context; continue your own work.` }] };
			} catch (error) {
				return { content: [{ type: "text", text: `talk failed: ${(error as Error).message}` }], isError: true };
			}
		},
	});
}
