/**
 * MCP connection status over RPC: `get_state.mcp` and an `mcp_update` frame whenever it changes.
 * A pure read of the session's MCP manager, never a connect, probe or config load; names and
 * enumerated states only.
 */
import type { MCPStatusSnapshot } from "../../mcp/manager";
import type { RpcMcpSnapshot, RpcMcpUpdateFrame } from "./rpc-types";

/** Servers a snapshot lists; the rest are only counted. */
export const MAX_MCP_SERVERS = 64;
/** A longer name is never listed, only counted. */
const MAX_NAME_LENGTH = 64;

interface McpStatusSource {
	getStatusSnapshot(): MCPStatusSnapshot;
	addStatusChangeListener(listener: () => void): () => void;
}

export interface RpcMcpStatus {
	/** The snapshot now. A change of its content (or of the session) counts as a new revision. */
	snapshot(): RpcMcpSnapshot | undefined;
	/** Emit an `mcp_update` frame when the snapshot changed since the host last saw one. */
	publish(): void;
}

export function createRpcMcpStatus(
	manager: McpStatusSource | undefined,
	sessionId: () => string,
	emit: (frame: RpcMcpUpdateFrame) => void,
): RpcMcpStatus {
	let revision = 0;
	let key: string | undefined;
	let seen: string | undefined;
	const current = (): RpcMcpSnapshot | undefined => {
		if (!manager) return undefined;
		const { settled, servers } = manager.getStatusSnapshot();
		const listed = servers.filter(server => server.name.length <= MAX_NAME_LENGTH).slice(0, MAX_MCP_SERVERS);
		const omitted = servers.length - listed.length;
		const id = sessionId();
		const next = JSON.stringify([id, settled, listed, omitted]);
		if (next !== key) {
			key = next;
			revision++;
		}
		return { sessionId: id, revision, settled, servers: listed, ...(omitted > 0 ? { omitted } : {}) };
	};
	const publish = (): void => {
		const mcp = current();
		if (!mcp || key === seen) return;
		seen = key;
		emit({ type: "mcp_update", mcp });
	};
	manager?.addStatusChangeListener(publish);
	return {
		snapshot() {
			const mcp = current();
			seen = key;
			return mcp;
		},
		publish,
	};
}
