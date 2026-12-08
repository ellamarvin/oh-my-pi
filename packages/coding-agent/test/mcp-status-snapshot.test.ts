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
