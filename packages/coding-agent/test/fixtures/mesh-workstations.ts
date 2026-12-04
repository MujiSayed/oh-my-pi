/**
 * Paired workstations in one process, for agent-mesh tests. Each is the `agents` daemon module
 * behind a {@link LocalModuleDaemon} with a state directory of its own; they meet through a
 * loopback relay, the way two machines meet through the public one.
 */
import { TempDir } from "@oh-my-pi/pi-utils";
import { type LocalRelay, startLocalRelay } from "../../../collab-web/scripts/local-relay";
import { agentsModule } from "../../src/daemon/modules/agents";
import { type DaemonTunnel, GLOBAL_SCOPE } from "../../src/daemon/protocol";
import {
	MESH_JOIN_METHOD,
	MESH_PAIR_METHOD,
	MESH_RENAME_METHOD,
	type MeshLinkStatus,
} from "../../src/irc/mesh-pairing";
import {
	AGENT_MESH_KIND,
	AGENT_MESH_ROOM_KEY,
	lineReader,
	type MeshDown,
	type MeshPeer,
	type MeshState,
	type MeshStation,
	type MeshUp,
} from "../../src/irc/mesh-protocol";
import { LocalModuleDaemon } from "./local-module-daemon";

// Real sockets through a real relay: no fake clock moves them, so conditions are polled.
export async function settle(predicate: () => boolean, what: string): Promise<void> {
	const deadline = Date.now() + 5_000;
	while (!predicate()) {
		if (Date.now() > deadline) throw new Error(`timed out waiting until ${what}`);
		await Bun.sleep(5);
	}
}

/** One simulated omp session: a raw tunnel into its workstation's room. */
export class RawSession {
	readonly #unread: MeshDown[] = [];
	#roster: MeshPeer[] = [];

	constructor(
		readonly pid: number,
		readonly tunnel: DaemonTunnel,
	) {
		tunnel.start(
			lineReader(message => {
				const down = message as MeshDown;
				if (down.t === "roster") this.#roster = down.peers;
				else this.#unread.push(down);
			}),
			() => {},
		);
	}

	send(message: MeshUp): void {
		this.tunnel.send(`${JSON.stringify(message)}\n`);
	}

	/** The room's latest full roster, as `<pid>[@<workstation>] <title>`, sorted. */
	get roster(): string[] {
		return this.#roster
			.map(peer => `${peer.pid}${peer.station ? `@${peer.station.name}` : ""} ${peer.title ?? ""}`)
			.sort();
	}

	/** The oldest unread message of kind `t`, once one arrived. */
	async next<T extends MeshDown["t"]>(t: T): Promise<Extract<MeshDown, { t: T }>> {
		const isKind = (message: MeshDown): message is Extract<MeshDown, { t: T }> => message.t === t;
		await settle(() => this.#unread.some(isKind), `a ${t} message arrived`);
		const index = this.#unread.findIndex(isKind);
		return this.#unread.splice(index, 1)[0] as Extract<MeshDown, { t: T }>;
	}
}

/** One paired machine. */
export class Workstation {
	constructor(
		readonly daemon: LocalModuleDaemon,
		/** Under the name it was given, which is its address label while no other shares it. */
		readonly station: MeshStation,
		/** What another workstation joins with. */
		readonly code: string,
	) {}

	/** Start an omp session `pid` here that advertises `title`, plus whatever of its state `state` sets. */
	async session(pid: number, title: string, state: Partial<MeshState> = {}): Promise<RawSession> {
		const session = new RawSession(pid, await this.daemon.attachAs(pid));
		session.send({
			t: "state",
			state: { project: "/src/app", sessionFile: null, status: "idle", agents: [], title, ...state },
		});
		return session;
	}
}

export class MeshLab {
	readonly relay: LocalRelay = startLocalRelay();
	readonly #workstations: Workstation[] = [];
	readonly #dirs: TempDir[] = [];

	/** A workstation named `name`, its room open: the first one starts the mesh, the others join it. */
	async workstation(name: string): Promise<Workstation> {
		const dir = TempDir.createSync("@omp-mesh-workstation-");
		this.#dirs.push(dir);
		const daemon = new LocalModuleDaemon(agentsModule, dir.path());
		const first = this.#workstations[0];
		await (first
			? daemon.call(MESH_JOIN_METHOD, { code: first.code })
			: daemon.call(MESH_PAIR_METHOD, { relay: this.relay.url }));
		const { station, code } = await daemon.call<MeshLinkStatus>(MESH_RENAME_METHOD, { name });
		if (!station || !code) throw new Error("pairing reported no workstation");
		await daemon.open({ kind: AGENT_MESH_KIND, scope: GLOBAL_SCOPE, key: AGENT_MESH_ROOM_KEY });
		const workstation = new Workstation(daemon, station, code);
		this.#workstations.push(workstation);
		return workstation;
	}

	async dispose(): Promise<void> {
		for (const { daemon } of this.#workstations) await daemon.stop();
		this.relay.stop();
		for (const dir of this.#dirs) dir.removeSync();
	}
}
