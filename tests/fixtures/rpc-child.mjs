// Minimal real RPC child: no pi executable, provider, mock process or transport.
import * as fs from "node:fs";
import * as path from "node:path";
import * as readline from "node:readline";

const [scenario, directory, ...args] = process.argv.slice(2);
const auditFile = path.join(directory, "audit.json");
const flag = (name) => args[args.indexOf(name) + 1];
const promptFile = args.includes("--append-system-prompt") ? flag("--append-system-prompt") : undefined;
const parentFile = process.env.PI_ORCHESTRATOR_PARENT_PROMPT_FILE;
const audit = {
	pid: process.pid, args, commands: [], promptFile, parentFile,
	prompt: promptFile ? fs.readFileSync(promptFile, "utf8") : undefined,
	parentPrompt: parentFile ? fs.readFileSync(parentFile, "utf8") : undefined,
	child: process.env.PI_ORCHESTRATOR_CHILD,
	blocked: process.env.PI_ORCHESTRATOR_BLOCKED_TOOLS,
	room: process.env.PI_ORCHESTRATOR_ROOM,
	p2pSocket: process.env.PI_ORCHESTRATOR_P2P_SOCKET,
};
const save = () => fs.writeFileSync(auditFile, JSON.stringify(audit));
const emit = (event) => process.stdout.write(`${JSON.stringify(event)}\n`);
const assistant = (text) => ({
	role: "assistant", content: [{ type: "text", text }], stopReason: "stop",
	usage: { input: 11, output: 7, cacheRead: 2, cacheWrite: 1, totalTokens: 21, cost: { total: 0.01 } },
});
const partial = () => emit({ type: "message_end", message: assistant("partial output") });
const turn = () => emit({ type: "turn_end", message: { role: "assistant", content: [{ type: "toolCall", name: "read", id: "t", arguments: {} }] } });
const progressFile = process.env.PI_ORCHESTRATOR_PROGRESS_FILE;
const writeProgress = (payload) => {
	if (!progressFile) return;
	fs.mkdirSync(path.dirname(progressFile), { recursive: true });
	fs.writeFileSync(progressFile, JSON.stringify({
		turns: 0, toolTurns: 0, currentTool: null, currentToolStartedAt: null,
		lastEventAt: Date.now(), repeatCount: 0, updatedAt: Date.now(), ...payload,
	}));
};
setInterval(() => {}, 1000);
save();
if (scenario === "early-exit") {
	process.stderr.write("fixture unexpected failure\n");
	process.exit(23);
}
if (scenario === "ignore-term") process.on("SIGTERM", () => { audit.termCount = (audit.termCount ?? 0) + 1; save(); });
// On POSIX delay termination to prove settlement is not the completion boundary.
else process.on("SIGTERM", () => {
	audit.termCount = (audit.termCount ?? 0) + 1;
	save();
	setTimeout(() => {
		audit.filesAtClose = [promptFile, parentFile].filter(Boolean).every((p) => fs.existsSync(p));
		audit.closed = true;
		save();
		process.exit(0);
	}, 40);
});
let linked = false;
readline.createInterface({ input: process.stdin }).on("line", (line) => {
	const command = JSON.parse(line);
	audit.commands.push(command);
	save();
	if (command.type === "get_state") {
		if (scenario === "setup-stall") return;
		emit({ type: "response", id: command.id, success: true, data: { sessionId: linked ? "linked" : "startup", sessionFile: path.join(directory, linked ? "linked.jsonl" : "startup.jsonl") } });
	} else if (command.type === "new_session") {
		linked = true;
		emit({ type: "response", id: command.id, success: true, data: { cancelled: false } });
	} else if (command.type === "set_session_name") {
		emit({ type: "response", id: command.id, success: true });
	} else if (command.type === "steer") {
		emit({ type: "response", id: command.id, success: true });
		if (scenario === "budget") for (let i = 0; i < 5; i++) turn();
		if (scenario === "repeat-steer") {
			writeProgress({ turns: 2, repeatCount: 4, lastEventAt: Date.now() });
			turn();
			emit({ type: "agent_settled" });
		}
	} else if (command.type === "prompt") {
		if (scenario === "rejected") {
			emit({ type: "response", id: command.id, success: false, error: "fixture rejection" });
			return;
		}
		emit({ type: "response", id: command.id, success: true });
		if (scenario === "malformed") process.stdout.write('not json\nnull\n42\n{"broken":\n');
		partial();
		if (scenario === "lifespan") {
			writeProgress({ turns: 1, lastEventAt: Date.now() });
			return;
		}
		if (scenario === "lifespan-open-tool" || scenario === "tool-timeout") {
			writeProgress({ turns: 1, currentTool: "bash", currentToolStartedAt: Date.now(), lastEventAt: Date.now() });
			emit({ type: "tool_execution_start", toolName: "bash" });
			return;
		}
		if (scenario === "tool-producing-output") {
			writeProgress({ turns: 1, currentTool: "bash", currentToolStartedAt: Date.now(), lastEventAt: Date.now() });
			emit({ type: "tool_execution_start", toolCallId: "t-long", toolName: "bash" });
			let n = 0;
			const timer = setInterval(() => {
				emit({ type: "tool_execution_update", toolCallId: "t-long", partialResult: { content: [{ type: "text", text: `line ${++n}` }] } });
			}, 25);
			setTimeout(() => {
				clearInterval(timer);
				emit({ type: "tool_execution_end", toolCallId: "t-long", toolName: "bash" });
				writeProgress({ turns: 1, currentTool: null, currentToolStartedAt: null, lastEventAt: Date.now() });
				emit({ type: "agent_settled" });
			}, 350);
			return;
		}
		if (scenario === "tool-open-then-done") {
			writeProgress({ turns: 1, currentTool: "bash", currentToolStartedAt: Date.now(), lastEventAt: Date.now() });
			emit({ type: "tool_execution_start", toolName: "bash" });
			setTimeout(() => {
				writeProgress({ turns: 1, currentTool: null, currentToolStartedAt: null, lastEventAt: Date.now() });
				emit({ type: "tool_execution_end", toolName: "bash" });
				emit({ type: "agent_settled" });
			}, 250);
			return;
		}
		if (scenario === "tool-interleaved") {
			// Parallel tool mode: both siblings start up front, the short one
			// ends first, the long one stays open until the parent kills it.
			emit({ type: "tool_execution_start", toolCallId: "long-a", toolName: "bash" });
			emit({ type: "tool_execution_start", toolCallId: "short-b", toolName: "read" });
			setTimeout(() => {
				emit({ type: "tool_execution_end", toolCallId: "short-b", toolName: "read" });
			}, 50);
			return;
		}
		if (scenario === "repeat-steer" || scenario === "repeat-kill") {
			writeProgress({ turns: 1, repeatCount: scenario === "repeat-kill" ? 5 : 3, lastEventAt: Date.now() });
			turn();
			return;
		}
		if (scenario === "budget-pause-burst") {
			// One synchronous write of a turn burst: the parent pauses at the budget
			// guard mid-burst and keeps reading turn_end lines while paused.
			const burst = Array.from({ length: 10 }, () => JSON.stringify({
				type: "turn_end",
				message: { role: "assistant", content: [{ type: "toolCall", name: "read", id: "t", arguments: {} }] },
			})).join("\n");
			process.stdout.write(`${burst}\n`);
			const releaseFile = path.join(directory, "release");
			const timer = setInterval(() => {
				if (!fs.existsSync(releaseFile)) return;
				clearInterval(timer);
				// One more turn after the resume, then settle: it proves the turns
				// emitted while paused were not charged against the resumed budget.
				turn();
				writeProgress({ turns: 11, repeatCount: 0, lastEventAt: Date.now() });
				emit({ type: "agent_settled" });
			}, 10);
			return;
		}
		if (scenario === "lifespan-pause" || scenario === "stall-pause") {
			writeProgress({ turns: 1, lastEventAt: Date.now() });
			const releaseFile = path.join(directory, "release");
			const timer = setInterval(() => {
				if (!fs.existsSync(releaseFile)) return;
				clearInterval(timer);
				writeProgress({ turns: 2, repeatCount: 0, lastEventAt: Date.now() });
				emit({ type: "agent_settled" });
			}, 10);
			return;
		}
		if (scenario === "tool-timeout-pause") {
			writeProgress({ turns: 1, currentTool: "bash", currentToolStartedAt: Date.now(), lastEventAt: Date.now() });
			emit({ type: "tool_execution_start", toolCallId: "t-pause", toolName: "bash" });
			const releaseFile = path.join(directory, "release");
			const timer = setInterval(() => {
				if (!fs.existsSync(releaseFile)) return;
				clearInterval(timer);
				emit({ type: "tool_execution_end", toolCallId: "t-pause", toolName: "bash" });
				writeProgress({ turns: 2, currentTool: null, currentToolStartedAt: null, repeatCount: 0, lastEventAt: Date.now() });
				emit({ type: "agent_settled" });
			}, 10);
			return;
		}
		if (scenario === "repeat-pause" || scenario === "budget-pause") {
			const releaseFile = path.join(directory, "release");
			const settleOnRelease = () => {
				const timer = setInterval(() => {
					if (!fs.existsSync(releaseFile)) return;
					clearInterval(timer);
					writeProgress({ turns: 2, repeatCount: 0, lastEventAt: Date.now() });
					emit({ type: "agent_settled" });
				}, 10);
			};
			if (scenario === "repeat-pause") {
				writeProgress({ turns: 1, repeatCount: 5, lastEventAt: Date.now() });
				turn();
			} else {
				for (let i = 0; i < 8; i++) turn();
			}
			settleOnRelease();
			return;
		}
		if (scenario === "cancel" || scenario === "ignore-term" || scenario === "stall") return;
		if (scenario === "noise") {
			let n = 0;
			const timer = setInterval(() => {
				process.stdout.write("unparseable activity\n");
				if (++n === 25) { clearInterval(timer); emit({ type: "agent_settled" }); }
			}, 30);
			return;
		}
		turn();
		if (scenario === "budget") return; // More turns only after the soft-grace steer.
		emit({ type: "agent_settled" });
	}
});
