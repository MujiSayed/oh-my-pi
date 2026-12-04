/**
 * Wire protocol of the agent mesh: omp instances messaging each other's
 * agents through the daemon's `agents` room unit, on one machine and across
 * the user's paired workstations.
 *
 * Each instance attaches one tunnel (LF-delimited JSON) to the daemon's single
 * global room and advertises its project directory; listings default to the
 * instance's own project, while addressing by pid works across projects.
 * An instance is addressed by its pid: `agent://<pid>` is its main agent,
 * `agent://<pid>/<id>` one of its subagents. The room only forwards; delivery
 * semantics (inject, wake, revive) stay with the recipient's local IrcBus.
 *
 * Paired workstations (`mesh-pairing.ts`) join their rooms through a relay
 * (`mesh-uplink.ts`). Each room advertises its instances to the others, so an
 * instance elsewhere joins the roster tagged with its {@link MeshStation} and
 * is addressed as `<pid>@<workstation>`. A send or a read for it crosses both
 * rooms as a {@link StationMessage} and is answered by the instance that owns
 * the agent: nothing is read from another machine's disk.
 *
 * Implementations: `daemon/modules/agents.ts` (room), `irc/mesh.ts` (instance).
 */
import type { AgentStatus } from "../registry/agent-hub-types";
import type { IrcDeliveryReceipt } from "./irc-types";

/** Daemon module kind and `caps` key. */
export const AGENT_MESH_KIND = "agents";
/** Bumped on incompatible changes to {@link MeshUp} and {@link MeshDown}. */
export const AGENT_MESH_VERSION = 4;
/** Key of the one room unit, in the global scope. */
export const AGENT_MESH_ROOM_KEY = "room";
/**
 * Bumped on incompatible changes to {@link StationMessage}. `hello` and
 * `refuse` keep their shape across versions, so a mismatch is reported
 * instead of ignored.
 */
export const MESH_LINK_VERSION = 1;

/**
 * A workstation of a paired mesh. `id` routes; `name` is what addresses carry
 * (`<pid>@<name>`), and rooms hand it out unique among the connected
 * workstations.
 */
export interface MeshStation {
	id: string;
	name: string;
}

/** Status and transcript location published by a subagent's owning process. */
export interface MeshSubagent {
	id: string;
	status: AgentStatus;
	sessionFile: string;
}

/** Current registry state advertised by an instance. */
export interface MeshState {
	/** Canonical project directory (`canonicalProjectDir`) the instance runs in. */
	project: string;
	/**
	 * `host/path` of the project's `origin` remote (`repositoryIdentity`): what
	 * names the same project on another workstation, where paths differ.
	 * Absent without such a remote, and from older builds.
	 */
	repo?: string;
	/** Root transcript; its artifact directory holds the published outputs. */
	sessionFile: string | null;
	/** Id of the root session (`--resume <id>`). Optional: older builds omit it. */
	sessionId?: string;
	/** Runtime cwd of the root session; differs from {@link project} after `/move`. Optional: older builds omit it. */
	cwd?: string;
	status: AgentStatus | "unknown";
	/**
	 * Epoch ms of the main agent's last activity the registry recorded, as of this
	 * publish. Republished on status transitions, not per event. Optional: older builds omit it.
	 */
	lastActivity?: number;
	agents: MeshSubagent[];
	/** Title of the root session; peers show it in place of the pid. */
	title?: string;
}

/** One instance in the room, as the roster shows it. */
export interface MeshPeer extends MeshState {
	pid: number;
	/**
	 * The workstation the instance runs on; absent for one on this machine.
	 * Its paths ({@link MeshState.project}, session files) are that machine's.
	 */
	station?: MeshStation;
}

/** What a read of another workstation's agent resolved to, or why it could not. */
export type MeshReadResult =
	| {
			ok: true;
			content: string;
			contentType: string;
			notes?: string[];
			shape?: "document" | "value";
			absent?: true;
	  }
	| { ok: false; error: string };

/** Instance → room. `toStation` is a workstation id; without it the target is on this machine. */
export type MeshUp =
	| { t: "state"; state: MeshState }
	| {
			t: "send";
			id: string;
			toPid: number;
			toStation?: string;
			to: string;
			from: string;
			body: string;
			progress?: boolean;
	  }
	| { t: "receipt"; id: string; receipt: IrcDeliveryReceipt }
	/** Read agent `agent` (its main agent without one) of an instance on another workstation. */
	| { t: "read"; id: string; toStation: string; toPid: number; agent?: string; segments: string[] }
	/** Answer to a {@link MeshDown} `read`. */
	| { t: "read-result"; id: string; result: MeshReadResult };

/** Room → instance. */
export type MeshDown =
	| { t: "roster"; peers: MeshPeer[] }
	| { t: "peer"; peer: MeshPeer }
	/** This workstation (when paired) and the other workstations now connected. */
	| { t: "link"; station?: MeshStation; stations: MeshStation[] }
	| {
			t: "deliver";
			id: string;
			fromPid: number;
			/** The sender's workstation; absent for an instance on this machine. */
			fromStation?: MeshStation;
			from: string;
			to: string;
			body: string;
			progress?: boolean;
	  }
	| { t: "receipt"; id: string; receipt: IrcDeliveryReceipt }
	/** Another workstation reads one of this instance's agents; answer with `read-result`. */
	| { t: "read"; id: string; agent?: string; segments: string[] }
	| { t: "read-result"; id: string; result: MeshReadResult };

/**
 * Room → room, between paired workstations. An `id` is the asking room's and
 * is echoed by the answer (`receipt`, `read-result`).
 */
export type StationMessage =
	/** Every instance of the sending workstation; replaces what it sent before. */
	| { t: "roster"; peers: MeshPeer[] }
	| {
			t: "send";
			id: string;
			toPid: number;
			to: string;
			fromPid: number;
			from: string;
			body: string;
			progress?: boolean;
	  }
	| { t: "receipt"; id: string; receipt: IrcDeliveryReceipt }
	| { t: "read"; id: string; toPid: number; agent?: string; segments: string[] }
	| { t: "read-result"; id: string; result: MeshReadResult };

/** Sealed frames of a mesh's relay room (`mesh-uplink.ts`). */
export type LinkFrame =
	/** Spoke → hub: this workstation joins. */
	| { t: "hello"; v: number; station: MeshStation }
	/** Hub → one spoke: it cannot join; `reason` is shown to its user. */
	| { t: "refuse"; reason: string }
	/** Hub → spokes: every workstation in the room, the hub included. */
	| { t: "members"; stations: MeshStation[] }
	/** A {@link StationMessage} from workstation `from` to workstation `to`; to all of them without `to`. */
	| { t: "route"; from: string; to?: string; msg: StationMessage };

/** Split LF-delimited JSON from a tunnel's byte stream. */
export function lineReader(onMessage: (message: unknown) => void): (chunk: Uint8Array) => void {
	const decoder = new TextDecoder();
	let buffered = "";
	return chunk => {
		buffered += decoder.decode(chunk, { stream: true });
		for (let newline = buffered.indexOf("\n"); newline >= 0; newline = buffered.indexOf("\n")) {
			const line = buffered.slice(0, newline).trim();
			buffered = buffered.slice(newline + 1);
			if (!line) continue;
			try {
				onMessage(JSON.parse(line));
			} catch {
				// Malformed line from a mismatched build: skip it.
			}
		}
	};
}

/** A workstation's address label: what `sanitizeStationName` produces. */
export const STATION_NAME_PATTERN = "[a-z0-9][a-z0-9-]{0,31}";

/** A remote mesh address: `<pid>[@<workstation>]` (its main agent) or `<pid>[@<workstation>]/<id>`. */
export interface PeerAddress {
	pid: number;
	/** Address label of the workstation the instance runs on; undefined means this one. */
	station?: string;
	/** Agent id inside that instance; undefined means its main agent. */
	id?: string;
}

const PEER_ADDRESS = new RegExp(`^(\\d+)(?:@(${STATION_NAME_PATTERN}))?(?:/([A-Za-z0-9_.-]+))?$`, "i");

/** Parse `<pid>[@<workstation>][/<id>]`; undefined for a local id. */
export function parsePeerAddress(address: string): PeerAddress | undefined {
	const match = PEER_ADDRESS.exec(address);
	if (!match) return undefined;
	return {
		pid: Number(match[1]),
		...(match[2] ? { station: match[2].toLowerCase() } : {}),
		...(match[3] ? { id: match[3] } : {}),
	};
}

/** Text form of a {@link PeerAddress}, as used for `IrcMessage.from`/`to`. */
export function formatPeerAddress(address: PeerAddress): string {
	const instance = address.station ? `${address.pid}@${address.station}` : String(address.pid);
	return address.id ? `${instance}/${address.id}` : instance;
}

/** Roster key of an instance: pids are unique per workstation only. */
export function meshPeerKey(pid: number, stationId?: string): string {
	return stationId ? `${pid}@${stationId}` : String(pid);
}
