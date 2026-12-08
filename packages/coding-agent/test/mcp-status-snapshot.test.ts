import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import type { HostLink } from "@oh-my-pi/pi-coding-agent/mcp/link";
import { MCPManager, type MCPStatusSnapshot } from "@oh-my-pi/pi-coding-agent/mcp/manager";
import { createRpcMcpStatus } from "@oh-my-pi/pi-coding-agent/modes/rpc/rpc-mcp";
import { removeSyncWithRetries } from "@oh-my-pi/pi-utils";

const FIXTURE_PATH = path.join(import.meta.dir, "fixtures", "many-tools-mcp.ts");
const statusOf = (snapshot: MCPStatusSnapshot, name: string) => snapshot.servers.find(s => s.name === name)?.status;

// Resolves on the first status change (the manager's own signal) after which `check` holds.
function until(manager: MCPManager, check: () => boolean): Promise<void> {
	if (check()) return Promise.resolve();
	const { promise, resolve } = Promise.withResolvers<void>();
	const off = manager.addStatusChangeListener(() => {
		if (!check()) return;
		off();
		resolve();
	});
	return promise;
}

describe("MCP status snapshot", () => {
	let workDir: string;
	beforeEach(() => {
		workDir = fs.mkdtempSync(path.join(os.tmpdir(), "omp-mcp-snapshot-"));
	});
	afterEach(() => {
		removeSyncWithRetries(workDir);
	});

	it("a re-attached link is not connected until it is ready on the new attachment; a dead upstream is disconnected while its tools stay", async () => {
		const manager = new MCPManager(workDir);
		const ready = (name: string) => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), name) ?? "");
		const seen: Array<string | undefined> = [];
		manager.addStatusChangeListener(() => seen.push(statusOf(manager.getStatusSnapshot(), "bravo")));
		const server = { type: "stdio" as const, command: process.execPath, args: [FIXTURE_PATH] };
		try {
			await manager.connectServers({ alpha: server, bravo: { ...server, args: [FIXTURE_PATH, "bravo"] } }, {}, undefined, 0);
			await until(manager, () => statusOf(manager.getStatusSnapshot(), "alpha") === "connected");

			// alpha's upstream process dies: the host reports it failed, the link stays, the tools stay registered.
			const pid = manager.getServerRuntime("alpha")?.pid;
			expect(pid).toBeNumber();
			process.kill(pid!);
			await until(manager, () => statusOf(manager.getStatusSnapshot(), "alpha") === "disconnected");
			expect(manager.getTools().some(tool => tool.mcpServerName === "alpha")).toBe(true);

			// bravo leaves its attachment and takes a new one: nothing of the old one may read as ready meanwhile.
			await until(manager, () => ready("bravo"));
			const link = manager.getConnection("bravo")!.transport as HostLink;
			seen.length = 0;
			const retarget = link.retarget(link.spec);
			expect(ready("bravo")).toBe(false);
			await retarget;
			await until(manager, () => ready("bravo"));
			expect(["connected", "idle"]).not.toContain(seen[0]);
		} finally {
			await manager.disconnectAll();
		}
	}, 30_000);

	/**
	 * Holds each `tools/list` answer after it arrived until released (`only`: just the first n), so a listing can outlive
	 * the attachment it ran on. The first answer is marked with a tool no later listing has (`stale_from_A`).
	 */
	interface HeldLists {
		held: Array<() => void>;
		count(n: number): Promise<void>;
		releaseAll(): void;
	}
	function holdToolLists(link: HostLink, only = Infinity): HeldLists {
		const held: Array<() => void> = [];
		let changed = () => {};
		let calls = 0;
		const request = link.request.bind(link);
		link.request = (async (method: string, params?: unknown, options?: unknown) => {
			const result = await request(method, params as never, options as never);
			if (method !== "tools/list") return result;
			const call = calls++;
			if (call === 0) (result as { tools: unknown[] }).tools = [{ name: "stale_from_A", inputSchema: { type: "object" } }];
			if (call < only) {
				const gate = Promise.withResolvers<void>();
				held.push(gate.resolve);
				changed();
				await gate.promise;
			}
			return result;
		}) as typeof link.request;
		const count = (n: number) => {
			const reached = Promise.withResolvers<void>();
			changed = () => held.length >= n && reached.resolve();
			changed();
			return reached.promise;
		};
		return { held, count, releaseAll: () => held.forEach(release => release()) };
	}

	it("a listing that finishes on a replaced attachment writes neither the tool cache nor the tools, even after B's own", async () => {
		const manager = new MCPManager(workDir);
		const ready = () => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), "alpha") ?? "");
		const stale = () =>
			manager.getTools().some(tool => tool.mcpToolName === "stale_from_A") ||
			!!manager.getConnection("alpha")?.tools?.some(tool => tool.name === "stale_from_A");
		let gates: HeldLists | undefined;
		try {
			await manager.connectServers({ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } }, {}, undefined, 0);
			await until(manager, ready);
			const link = manager.getConnection("alpha")!.transport as HostLink;
			gates = holdToolLists(link);
			await link.retarget(link.spec); // attachment A: its reload's listing is held
			await gates.count(1);
			await link.retarget(link.spec); // attachment B replaces A; B's reload is held too
			await gates.count(2);
			gates.held[0](); // A's listing completes after A is gone, while B's is still out
			await Bun.sleep(0); // one macrotask: A's continuation runs to its end
			expect([ready(), stale()]).toEqual([false, false]);
			gates.held[1](); // B supplies its tools: ready
			await until(manager, ready);
			gates.releaseAll(); // anything A's reload asked for later
			await Bun.sleep(0);
			expect([ready(), stale()]).toEqual([true, false]);
		} finally {
			gates?.releaseAll();
			await manager.disconnectAll();
		}
	}, 30_000);

	it("a reconnect whose link an auth refresh moves meanwhile lists the new attachment and succeeds with its tools", async () => {
		const manager = new MCPManager(workDir);
		const ready = () => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), "alpha") ?? "");
		let gates: HeldLists | undefined;
		try {
			await manager.connectServers({ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } }, {}, undefined, 0);
			await until(manager, ready);
			const link = manager.getConnection("alpha")!.transport as HostLink;
			gates = holdToolLists(link, 1);
			const reconnect = manager.reconnectServer("alpha"); // reloads on attachment A; its listing is held
			await gates.count(1);
			await link.retarget(link.spec); // the auth refresh moves the link: attachment B
			gates.held[0](); // A's listing completes late
			expect(await reconnect).not.toBeNull();
			expect(ready()).toBe(true);
			const tools = manager.getTools().filter(tool => tool.mcpServerName === "alpha");
			expect(tools.length).toBeGreaterThan(0);
			expect(tools.some(tool => tool.mcpToolName === "stale_from_A")).toBe(false);
		} finally {
			gates?.releaseAll();
			await manager.disconnectAll();
		}
	}, 30_000);

	it("RPC sends plain server names only: a URL, path or command never crosses, not even in part", () => {
		const frames: unknown[] = [];
		const status = createRpcMcpStatus(
			{
				getStatusSnapshot: () => ({
					settled: true,
					servers: [
						{ name: "alpha", status: "connected" },
						{ name: "https://user:hunter2@example.test/mcp", status: "connected" },
						{ name: "C:\\Users\\me\\.omp\\agent\\mcp.json", status: "idle" },
						{ name: "npx -y secret-server", status: "disconnected" },
						{ name: "x".repeat(65), status: "connected" },
					],
				}),
				addStatusChangeListener: () => () => {},
			},
			() => "session-1",
			frame => frames.push(frame),
		);
		const snapshot = status.snapshot()!;
		expect(snapshot.servers).toEqual([{ name: "alpha", status: "connected" }]);
		expect(snapshot.omitted).toBe(4);
		expect(JSON.stringify(snapshot)).not.toMatch(/hunter2|example|Users|npx|secret/);
	});
});
