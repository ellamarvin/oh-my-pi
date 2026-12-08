import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { listResources, MCPAttachmentSuperseded, subscribeToResources } from "@oh-my-pi/pi-coding-agent/mcp/client";
import { HostLink } from "@oh-my-pi/pi-coding-agent/mcp/link";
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
			await manager.connectServers(
				{ alpha: server, bravo: { ...server, args: [FIXTURE_PATH, "bravo"] } },
				{},
				undefined,
				0,
			);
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
			if (call === 0)
				(result as { tools: unknown[] }).tools = [{ name: "stale_from_A", inputSchema: { type: "object" } }];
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
			await manager.connectServers(
				{ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } },
				{},
				undefined,
				0,
			);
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
			await manager.connectServers(
				{ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } },
				{},
				undefined,
				0,
			);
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

	it("a reconnect whose discovery the link rejects as replaced loads the new attachment and reports no failure", async () => {
		const manager = new MCPManager(workDir);
		const ready = () => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), "alpha") ?? "");
		const failures: string[] = [];
		manager.addConnectionStatusListener(event => {
			if (event.type === "failed") failures.push(event.serverName);
		});
		try {
			await manager.connectServers(
				{ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } },
				{},
				undefined,
				0,
			);
			await until(manager, ready);
			const link = manager.getConnection("alpha")!.transport as HostLink;
			const request = link.request.bind(link);
			let rejection: unknown;
			let moved: Promise<void> | undefined;
			link.request = ((method: string, params?: unknown, options?: unknown) => {
				const sent = request(method, params as never, options as never);
				if (method === "server/discover" && !moved) {
					// Retarget while A's discovery is in flight: the link rejects it as replaced.
					sent.catch(error => {
						rejection = error;
					});
					moved = link.retarget(link.spec);
				}
				return sent;
			}) as typeof link.request;
			const reconnected = await manager.reconnectServer("alpha");
			await moved;
			expect(String((rejection as Error | undefined)?.message)).toContain("replaced");
			expect(reconnected).not.toBeNull();
			expect(ready()).toBe(true);
			expect(manager.getTools().some(tool => tool.mcpServerName === "alpha")).toBe(true);
			expect(failures).toEqual([]);
		} finally {
			await manager.disconnectAll();
		}
	}, 30_000);

	it("a discovery answered on a replaced attachment writes no identity, capabilities or cache over the new one", async () => {
		const manager = new MCPManager(workDir);
		const ready = () => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), "alpha") ?? "");
		let release = () => {};
		try {
			await manager.connectServers(
				{ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } },
				{},
				undefined,
				0,
			);
			await until(manager, ready);
			const connection = manager.getConnection("alpha")!;
			const link = connection.transport as HostLink;
			const request = link.request.bind(link);
			const heldDiscovery = Promise.withResolvers<void>();
			const gate = Promise.withResolvers<void>();
			release = gate.resolve;
			let held = false;
			link.request = (async (method: string, params?: unknown, options?: unknown) => {
				const result = await request(method, params as never, options as never);
				if (method === "server/discover" && !held) {
					// A's answer arrived: mark it, and hold it until B is loaded.
					held = true;
					(result as { _meta?: Record<string, unknown> })._meta = {
						...(result as { _meta?: Record<string, unknown> })._meta,
						"io.modelcontextprotocol/serverInfo": { name: "stale-from-A", version: "0" },
					};
					(result as { capabilities: Record<string, unknown> }).capabilities = {};
					heldDiscovery.resolve();
					await gate.promise;
				}
				return result;
			}) as typeof link.request;
			void link.retarget(link.spec); // attachment A: its re-attach reload's discovery answer is held
			await heldDiscovery.promise;
			await link.retarget(link.spec); // attachment B: its own re-attach reload loads it
			await until(manager, ready);
			expect(connection.tools?.length).toBeGreaterThan(0);
			release(); // A's discovery completes after B is loaded
			await Bun.sleep(0);
			// Neither A's identity nor its capabilities landed, and B's cached tools were not cleared.
			expect(connection.serverInfo?.name).not.toBe("stale-from-A");
			expect(connection.capabilities.tools).toBeDefined();
			expect(connection.tools?.length).toBeGreaterThan(0);
			await until(manager, ready);
			expect(manager.getTools().some(tool => tool.mcpServerName === "alpha")).toBe(true);
		} finally {
			release();
			await manager.disconnectAll();
		}
	}, 30_000);

	it("a request pinned to an attachment is refused at dispatch once the link took another; unpinned work still goes", async () => {
		const manager = new MCPManager(workDir);
		const ready = () => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), "alpha") ?? "");
		try {
			await manager.connectServers(
				{ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } },
				{},
				undefined,
				0,
			);
			await until(manager, ready);
			const link = manager.getConnection("alpha")!.transport as HostLink;
			const old = link.attachment!;
			const moving = link.retarget(link.spec); // the requests below wait for this retake, then dispatch
			const pinned = link.request("tools/list", { cursor: "SYNTHETIC-cursor-of-A" }, { attachment: old });
			const unpinned = link.request<{ tools: unknown[] }>("tools/list", {});
			await moving;
			await expect(pinned).rejects.toThrow(/replaced/);
			expect((await unpinned).tools.length).toBeGreaterThan(0);
			expect(link.attachment).not.toBe(old);
		} finally {
			await manager.disconnectAll();
		}
	}, 30_000);

	it("a catalog whose link moves between pages starts again from page one on the new attachment", async () => {
		const manager = new MCPManager(workDir);
		const ready = () => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), "alpha") ?? "");
		try {
			await manager.connectServers(
				{ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } },
				{},
				undefined,
				0,
			);
			await until(manager, ready);
			const link = manager.getConnection("alpha")!.transport as HostLink;
			const request = link.request.bind(link);
			const sent: Array<{ cursor: unknown; pinned: unknown; outcome: string }> = [];
			let paged = false;
			link.request = (async (
				method: string,
				params?: Record<string, unknown>,
				options?: { attachment?: number },
			) => {
				if (method !== "tools/list") return request(method, params as never, options as never);
				const entry = { cursor: params?.cursor, pinned: options?.attachment, outcome: "sent" };
				sent.push(entry);
				// Page two of A is asked for while an auth refresh starts moving the link: it waits for the retake, then dispatches.
				if (params?.cursor === "SYNTHETIC-page-2-of-A") void link.retarget(link.spec);
				try {
					const result = await request(method, params as never, options as never);
					if (!paged) {
						paged = true; // page one of A promises a page two
						(result as { nextCursor?: string }).nextCursor = "SYNTHETIC-page-2-of-A";
					}
					return result;
				} catch (error) {
					entry.outcome = String((error as Error).message);
					throw error;
				}
			}) as typeof link.request;
			expect(await manager.reconnectServer("alpha")).not.toBeNull();
			expect(ready()).toBe(true);
			const [first, second, ...rest] = sent;
			expect(first.cursor).toBeUndefined();
			// A's cursor was refused at dispatch, never sent on B; the catalog then started again from page one.
			expect([second.cursor, second.pinned, second.outcome]).toEqual([
				"SYNTHETIC-page-2-of-A",
				first.pinned,
				expect.stringContaining("replaced"),
			]);
			expect(rest.at(-1)?.cursor).toBeUndefined();
			expect(rest.at(-1)?.outcome).toBe("sent");
		} finally {
			await manager.disconnectAll();
		}
	}, 30_000);

	it("resources watched for one attachment are never asked for on the next", async () => {
		const manager = new MCPManager(workDir);
		const ready = () => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), "alpha") ?? "");
		try {
			await manager.connectServers(
				{ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } },
				{},
				undefined,
				0,
			);
			await until(manager, ready);
			const connection = manager.getConnection("alpha")!;
			// The synthetic fixture lists no resources; its connection is told it may watch some.
			connection.capabilities = { ...connection.capabilities, resources: { subscribe: true } };
			const link = connection.transport as HostLink;
			const request = link.request.bind(link);
			const filters: unknown[] = [];
			link.request = ((method: string, params?: Record<string, unknown>, options?: unknown) => {
				if (method === "subscriptions/listen")
					filters.push((params?.notifications as Record<string, unknown>)?.resourceSubscriptions);
				return request(method, params as never, options as never);
			}) as typeof link.request;
			const old = link.attachment!;
			await link.retarget(link.spec);
			await expect(
				subscribeToResources(connection, ["synthetic://listed-on-A"], { attachment: old }),
			).rejects.toBeInstanceOf(MCPAttachmentSuperseded);
			await Bun.sleep(50);
			expect(filters.flat().filter(Boolean)).not.toContain("synthetic://listed-on-A");
		} finally {
			await manager.disconnectAll();
		}
	}, 30_000);

	it("a first discovery crossed by a credential refresh connects on the replacement instead of closing it", async () => {
		const manager = new MCPManager(workDir);
		const ready = () => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), "alpha") ?? "");
		const original = HostLink.prototype.request;
		let crossed = false;
		HostLink.prototype.request = function (this: HostLink, method: string, params?: never, options?: never) {
			const sent = original.call(this, method, params, options);
			if (method === "server/discover" && !crossed) {
				crossed = true;
				void this.retarget(this.spec); // the refresh retargets the link while its first discovery is out
			}
			return sent;
		} as typeof original;
		try {
			const result = await manager.connectServers(
				{ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } },
				{},
				undefined,
				0,
			);
			expect(crossed).toBe(true);
			expect(result.errors.size).toBe(0);
			await until(manager, ready);
			expect(manager.getTools().some(tool => tool.mcpServerName === "alpha")).toBe(true);
		} finally {
			HostLink.prototype.request = original;
			await manager.disconnectAll();
		}
	}, 30_000);

	it("a reconnect whose tools-changed callback disconnects the server does not report success", async () => {
		const manager = new MCPManager(workDir);
		const ready = () => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), "alpha") ?? "");
		const connected: string[] = [];
		try {
			await manager.connectServers(
				{ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } },
				{},
				undefined,
				0,
			);
			await until(manager, ready);
			manager.addConnectionStatusListener(event => {
				if (event.type === "connected") connected.push(event.serverName);
			});
			let armed = true;
			manager.setOnToolsChanged(() => {
				if (!armed) return;
				armed = false;
				void manager.disconnectServer("alpha");
			});
			expect(await manager.reconnectServer("alpha")).toBeNull();
			expect(connected).toEqual([]);
		} finally {
			await manager.disconnectAll();
		}
	}, 30_000);

	it("a retake during a reconnect's tools-changed callback is loaded by that reconnect, once, and it then succeeds", async () => {
		const manager = new MCPManager(workDir);
		const ready = () => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), "alpha") ?? "");
		const failures: string[] = [];
		try {
			await manager.connectServers(
				{ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } },
				{},
				undefined,
				0,
			);
			await until(manager, ready);
			const link = manager.getConnection("alpha")!.transport as HostLink;
			const request = link.request.bind(link);
			const discoveredOn: Array<number | undefined> = [];
			link.request = ((method: string, params?: unknown, options?: unknown) => {
				if (method === "server/discover") discoveredOn.push(link.attachment);
				return request(method, params as never, options as never);
			}) as typeof link.request;
			manager.addConnectionStatusListener(event => {
				if (event.type === "failed") failures.push(event.serverName);
			});
			let armed = true;
			manager.setOnToolsChanged(async () => {
				if (!armed) return;
				armed = false;
				// An auth refresh moves the link while the reconnect waits on this callback; its re-attach defers to the reconnect.
				await link.retarget(link.spec);
			});
			const reconnected = await manager.reconnectServer("alpha");
			expect(reconnected).not.toBeNull();
			expect(ready()).toBe(true);
			expect(manager.getTools().some(tool => tool.mcpServerName === "alpha")).toBe(true);
			// One discovery on the reconnect's attachment, then exactly one on the one the retake took: no duplicate reload.
			expect(discoveredOn.length).toBe(2);
			expect(discoveredOn[1]).toBe(link.attachment);
			expect(failures).toEqual([]);
		} finally {
			await manager.disconnectAll();
		}
	}, 30_000);

	it("enabling resource notifications during a retake never watches the old catalog's resources", async () => {
		const manager = new MCPManager(workDir);
		const ready = () => ["connected", "idle"].includes(statusOf(manager.getStatusSnapshot(), "alpha") ?? "");
		try {
			await manager.connectServers(
				{ alpha: { type: "stdio", command: process.execPath, args: [FIXTURE_PATH] } },
				{},
				undefined,
				0,
			);
			await until(manager, ready);
			const connection = manager.getConnection("alpha")!;
			// The synthetic fixture has no resources: its connection is told it has a watchable catalog, listed in-process.
			connection.capabilities = { ...connection.capabilities, resources: { subscribe: true } };
			const link = connection.transport as HostLink;
			const request = link.request.bind(link);
			const filters: unknown[] = [];
			const a = link.attachment;
			link.request = ((method: string, params?: Record<string, unknown>, options?: unknown) => {
				if (method === "resources/list") {
					const uri = link.attachment === a ? "synthetic://listed-on-A" : "synthetic://listed-on-B";
					return Promise.resolve({ resources: [{ uri, name: "r" }] });
				}
				if (method === "subscriptions/listen")
					filters.push((params?.notifications as Record<string, unknown>)?.resourceSubscriptions);
				return request(method, params as never, options as never);
			}) as typeof link.request;
			await listResources(connection); // the catalog of attachment A
			const moving = link.retarget(link.spec); // detached while B is taken
			manager.setNotificationsEnabled(true);
			await moving;
			await Bun.sleep(50);
			expect(filters.flat().filter(Boolean)).not.toContain("synthetic://listed-on-A");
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
