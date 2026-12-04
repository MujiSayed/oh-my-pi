/**
 * Instance side of the agent mesh (see `mesh-protocol.ts`): joins the
 * daemon's global room, mirrors its roster, sends messages to agents of other
 * omp instances (any project, on this machine or a paired workstation) and
 * hands theirs to the local {@link IrcBus}. It also answers reads of this
 * instance's agents that come from another workstation, and asks theirs.
 *
 * Bound to the interactive or RPC main session's settings by {@link bindAgentMesh};
 * without a daemon (or one lacking the `agents` module) the mesh stays empty
 * and every remote send fails with a clear receipt.
 */
import * as vcs from "@oh-my-pi/pi-natives/vcs";
import { isRecord, logger, toError } from "@oh-my-pi/pi-utils";
import { canonicalProjectDir, daemonClient } from "../daemon/client";
import { type DaemonClient, type DaemonTunnel, GLOBAL_SCOPE } from "../daemon/protocol";
import { InternalUrlRouter } from "../internal-urls/router";
import type { InternalResource } from "../internal-urls/types";
import { AgentRegistry, MAIN_AGENT_ID } from "../registry/agent-registry";
import { sessionFileBelongsToRoot } from "../registry/persisted-agents";
import type { AgentSession } from "../session/agent-session";
import { repositoryIdentity } from "../utils/repository-identity";
import { IrcBus } from "./bus";
import type { IrcDeliveryReceipt } from "./irc-types";
import {
	AGENT_MESH_KIND,
	AGENT_MESH_ROOM_KEY,
	AGENT_MESH_VERSION,
	formatPeerAddress,
	lineReader,
	type MeshDown,
	type MeshPeer,
	type MeshReadResult,
	type MeshStation,
	type MeshSubagent,
	type MeshUp,
	meshPeerKey,
	type PeerAddress,
	parsePeerAddress,
} from "./mesh-protocol";

/** Wakes one remote instance may cause here per {@link WAKE_WINDOW_MS}; beyond it, sends are refused. */
const WAKE_BUDGET = 20;
const WAKE_WINDOW_MS = 10 * 60_000;

/**
 * Per-peer wake budget. Bounds how long two instances can keep waking each
 * other unattended: ping-pong between models stops at the budget instead of
 * running forever. A person typing here attends the conversations this
 * instance took part in, so those peers' budgets start over. Peers are keyed
 * by {@link meshPeerKey}: a pid alone names an instance on one workstation only.
 */
export class WakeBudget {
	readonly #wakes = new Map<string, number[]>();
	/** When this instance last messaged each peer. */
	readonly #sentTo = new Map<string, number>();

	/** Count one message from `peer`; false once its budget for the window is spent. */
	spend(peer: string, now = Date.now()): boolean {
		const recent = (this.#wakes.get(peer) ?? []).filter(at => now - at < WAKE_WINDOW_MS);
		if (recent.length >= WAKE_BUDGET) {
			this.#wakes.set(peer, recent);
			return false;
		}
		recent.push(now);
		this.#wakes.set(peer, recent);
		return true;
	}

	/** Record a message from this instance to `peer`. */
	sent(peer: string, now = Date.now()): void {
		this.#sentTo.set(peer, now);
	}

	/**
	 * User input arrived here: reset the budgets of peers this instance messaged
	 * within the window. A peer it never answered keeps its count.
	 */
	attended(now = Date.now()): void {
		for (const [peer, at] of this.#sentTo) {
			if (now - at < WAKE_WINDOW_MS) this.#wakes.delete(peer);
			else this.#sentTo.delete(peer);
		}
	}
}

const RECEIPT_TIMEOUT_MS = 40_000;
/** Longer than the rooms' own read timeouts, so their failure arrives first. */
const READ_TIMEOUT_MS = 25_000;
const REJOIN_DELAY_MS = 1_000;
/** Characters of an agent's output another workstation gets in one read; the rest is cut, with a note. */
const MAX_READ_CHARS = 1_000_000;

/** The part of the daemon client the mesh uses. */
export type MeshDaemon = Pick<DaemonClient, "welcome" | "open" | "attach" | "release" | "onReconnect">;

/** `host/path` of the `origin` remote of the repository holding `projectDir`; undefined without one. */
async function projectRepository(projectDir: string): Promise<string | undefined> {
	try {
		const origin = await vcs.git(projectDir)?.remoteUrl("origin");
		return origin ? repositoryIdentity(origin) : undefined;
	} catch (error) {
		logger.debug("agent mesh: no repository identity", { error: toError(error).message });
		return undefined;
	}
}

/** What another workstation gets of a resolved `agent://` read. */
function readResult(resource: InternalResource<string | Buffer>): MeshReadResult {
	if (typeof resource.content !== "string") {
		return { ok: false, error: "This agent's output is binary and cannot be read from another workstation." };
	}
	const notes = [...(resource.notes ?? [])];
	let content = resource.content;
	if (content.length > MAX_READ_CHARS) {
		notes.push(`Truncated: the first ${MAX_READ_CHARS} of ${content.length} characters crossed the mesh`);
		content = content.slice(0, MAX_READ_CHARS);
	}
	return {
		ok: true,
		content,
		contentType: resource.contentType,
		...(notes.length > 0 ? { notes } : {}),
		...(resource.shape ? { shape: resource.shape } : {}),
		...(resource.absent ? { absent: true } : {}),
	};
}

/** The mesh link of this process. */
export class AgentMesh {
	readonly #projectDir: string;
	/** Canonical {@link #projectDir}, resolved on the first join. */
	#project: string | undefined;
	/** {@link projectRepository} of {@link #projectDir}, looked up once. */
	#repo: Promise<string | undefined> | undefined;
	/** What {@link #repo} resolved to. */
	#repoIdentity: string | undefined;
	readonly #session: AgentSession;
	readonly #connectDaemon: () => Promise<MeshDaemon>;
	readonly #unsubscribeSession: (() => void)[];
	readonly #lifetime = new AbortController();
	#unsubscribeReconnect?: () => void;
	#unsubscribeRegistry?: () => void;
	#client: MeshDaemon | undefined;
	#tunnel: DaemonTunnel | undefined;
	#lease: string | undefined;
	#joining: Promise<void> | undefined;
	/** The roster, by {@link meshPeerKey}. */
	#peers = new Map<string, MeshPeer>();
	/** This workstation, once the room reports it paired. */
	#station: MeshStation | undefined;
	/** The other workstations now connected. */
	#stations: MeshStation[] = [];
	readonly #pending = new Map<string, { resolve: (receipt: IrcDeliveryReceipt) => void; timer: NodeJS.Timeout }>();
	readonly #reads = new Map<string, { resolve: (result: MeshReadResult) => void; timer: NodeJS.Timeout }>();
	readonly #wakes = new WakeBudget();
	#publishQueued = false;

	constructor(projectDir: string, session: AgentSession, connectDaemon: () => Promise<MeshDaemon> = daemonClient) {
		this.#projectDir = projectDir;
		this.#session = session;
		this.#connectDaemon = connectDaemon;
		// A rename, a switch to another session or a `/move` changes what peers see of this instance.
		this.#unsubscribeSession = [
			session.sessionManager.onSessionNameChanged(() => this.#schedulePublish()),
			session.sessionManager.onLocationChanged(() => this.#schedulePublish()),
			session.registerSessionChangeCallback(() => this.#schedulePublish()),
		];
		this.#rejoin();
	}

	/** Canonical project directory this instance advertises; undefined until it first joins. */
	get project(): string | undefined {
		return this.#project;
	}

	/** This workstation under its address label; undefined while it is not paired with others. */
	get station(): MeshStation | undefined {
		return this.#station;
	}

	/** The user's other workstations now connected. */
	get stations(): readonly MeshStation[] {
		return this.#stations;
	}

	/**
	 * Whether `peer` works on this instance's project: the same directory on this
	 * machine, the same repository on another workstation, where paths differ.
	 */
	sameProject(peer: MeshPeer): boolean {
		if (!peer.station) return peer.project === this.#project;
		return this.#repoIdentity !== undefined && peer.repo === this.#repoIdentity;
	}

	/** Live instances in this project, or in every project with `allProjects`; this one excluded. */
	peers(options?: { allProjects?: boolean }): MeshPeer[] {
		return [...this.#peers.values()].filter(
			peer =>
				(peer.station !== undefined || peer.pid !== process.pid) &&
				(options?.allProjects || this.sameProject(peer)),
		);
	}

	/** `address` with its workstation label dropped when that names this workstation. */
	localize(address: PeerAddress): PeerAddress {
		if (address.station === undefined || address.station !== this.#station?.name) return address;
		return { pid: address.pid, ...(address.id === undefined ? {} : { id: address.id }) };
	}

	/** A live instance by address, whatever its project; never this one. */
	peer(address: Pick<PeerAddress, "pid" | "station">): MeshPeer | undefined {
		const { pid, station: label } = this.localize(address);
		if (label === undefined) return pid === process.pid ? undefined : this.#peers.get(meshPeerKey(pid));
		const station = this.#stations.find(candidate => candidate.name === label);
		return station && this.#peers.get(meshPeerKey(pid, station.id));
	}

	/**
	 * Display name of a remote agent: its instance's session title in place of
	 * the pid (`<title>/<id>` for a subagent), with its workstation when it runs
	 * on another. Undefined while that instance has no title; messages still
	 * address {@link formatPeerAddress}.
	 */
	label(address: PeerAddress): string | undefined {
		const peer = this.peer(address);
		if (!peer?.title) return undefined;
		const name = address.id ? `${peer.title}/${address.id}` : peer.title;
		return peer.station ? `${name} @${peer.station.name}` : name;
	}

	/** Deliver `body` from local agent `from` to a remote agent; resolves with the recipient's receipt. */
	send(to: PeerAddress, from: string, body: string, progress?: boolean): Promise<IrcDeliveryReceipt> {
		const address = formatPeerAddress(to);
		const tunnel = this.#tunnel;
		if (!tunnel)
			return Promise.resolve({ to: address, outcome: "failed", error: "Not connected to the agent mesh." });
		const peer = this.peer(to);
		if (!peer) {
			const where = to.station === undefined ? "" : ` on workstation ${to.station}`;
			return Promise.resolve({
				to: address,
				outcome: "failed",
				error: `No live omp instance with pid ${to.pid}${where}.`,
			});
		}
		this.#wakes.sent(meshPeerKey(peer.pid, peer.station?.id));
		const id = crypto.randomUUID();
		const { promise, resolve } = Promise.withResolvers<IrcDeliveryReceipt>();
		const timer = setTimeout(() => {
			if (this.#pending.delete(id))
				resolve({ to: address, outcome: "failed", error: "Delivery unconfirmed (timed out)." });
		}, RECEIPT_TIMEOUT_MS);
		timer.unref();
		this.#pending.set(id, {
			resolve: receipt => resolve({ ...receipt, to: address }),
			timer,
		});
		this.#emit({
			t: "send",
			id,
			toPid: peer.pid,
			...(peer.station ? { toStation: peer.station.id } : {}),
			to: to.id ?? MAIN_AGENT_ID,
			from,
			body,
			...(progress ? { progress } : {}),
		});
		return promise;
	}

	/**
	 * Read an agent of an instance on another workstation (its main agent
	 * without `to.id`), with `segments` as the JSON path into its output. The
	 * owning instance resolves it as its own `agent://<id>` read.
	 */
	read(to: PeerAddress, segments: string[]): Promise<MeshReadResult> {
		const peer = this.peer(to);
		if (!this.#tunnel) return Promise.resolve({ ok: false, error: "Not connected to the agent mesh." });
		if (!peer?.station) {
			const instance = formatPeerAddress({
				pid: to.pid,
				...(to.station === undefined ? {} : { station: to.station }),
			});
			return Promise.resolve({
				ok: false,
				error: `No live omp instance ${instance} on another workstation. List them with agent://peers?all`,
			});
		}
		const id = crypto.randomUUID();
		const { promise, resolve } = Promise.withResolvers<MeshReadResult>();
		const timer = setTimeout(() => {
			if (this.#reads.delete(id)) resolve({ ok: false, error: "Read timed out." });
		}, READ_TIMEOUT_MS);
		timer.unref();
		this.#reads.set(id, { resolve, timer });
		this.#emit({
			t: "read",
			id,
			toStation: peer.station.id,
			toPid: peer.pid,
			...(to.id ? { agent: to.id } : {}),
			segments,
		});
		return promise;
	}

	/** A person submitted input to this instance; see {@link WakeBudget.attended}. */
	noteUserInput(): void {
		this.#wakes.attended();
	}

	/** Leave the room and dispose subscriptions and pending deliveries. */
	stop(): void {
		this.#lifetime.abort();
		for (const unsubscribe of this.#unsubscribeSession) unsubscribe();
		this.#unsubscribeReconnect?.();
		this.#unsubscribeRegistry?.();
		this.#tunnel?.close();
		this.#clearConnection();
	}

	#clearConnection(): void {
		this.#tunnel = undefined;
		this.#peers.clear();
		this.#station = undefined;
		this.#stations = [];
		const lease = this.#lease;
		this.#lease = undefined;
		if (lease) void this.#client?.release(lease).catch(() => {});
		for (const pending of this.#pending.values()) {
			clearTimeout(pending.timer);
			pending.resolve({ to: "", outcome: "failed", error: "Agent mesh connection closed." });
		}
		this.#pending.clear();
		for (const read of this.#reads.values()) {
			clearTimeout(read.timer);
			read.resolve({ ok: false, error: "Agent mesh connection closed." });
		}
		this.#reads.clear();
	}

	#rejoin(): void {
		if (this.#lifetime.signal.aborted || this.#joining || this.#tunnel) return;
		this.#joining = this.#connect()
			.catch(error => {
				logger.debug("agent mesh unavailable", { error: toError(error).message });
			})
			.finally(() => {
				this.#joining = undefined;
			});
	}

	async #connect(): Promise<void> {
		const signal = this.#lifetime.signal;
		this.#project ??= await canonicalProjectDir(this.#projectDir);
		if (signal.aborted) return;
		this.#repo ??= projectRepository(this.#projectDir);
		const [client, repo] = await Promise.all([this.#connectDaemon(), this.#repo]);
		this.#repoIdentity = repo;
		if (signal.aborted || client.welcome.caps[AGENT_MESH_KIND] !== AGENT_MESH_VERSION) return;
		if (!this.#client) {
			this.#client = client;
			// Leases and tunnels die with the daemon connection.
			this.#unsubscribeReconnect = client.onReconnect(() => {
				this.#tunnel?.close();
				this.#clearConnection();
				this.#rejoin();
			});
			this.#unsubscribeRegistry = AgentRegistry.global().onChange(event => {
				if (event.type !== "metadata_changed" && event.ref.kind !== "advisor") this.#schedulePublish();
			});
		}
		const opened = await client.open({
			kind: AGENT_MESH_KIND,
			scope: GLOBAL_SCOPE,
			key: AGENT_MESH_ROOM_KEY,
			label: "agent mesh",
		});
		this.#lease = opened.lease;
		if (signal.aborted) {
			this.#clearConnection();
			return;
		}
		let tunnel: DaemonTunnel;
		try {
			tunnel = await client.attach(opened.unit.id, undefined, signal);
		} catch (error) {
			this.#clearConnection();
			throw error;
		}
		if (signal.aborted) {
			tunnel.close();
			return;
		}
		this.#tunnel = tunnel;
		tunnel.start(
			lineReader(message => {
				if (this.#tunnel === tunnel && isRecord(message)) this.#onMessage(message as unknown as MeshDown);
			}),
			() => {
				if (this.#tunnel !== tunnel) return;
				this.#clearConnection();
				if (!signal.aborted) setTimeout(() => this.#rejoin(), REJOIN_DELAY_MS).unref();
			},
		);
		this.#publishState();
	}

	/** Publish state once per microtask, however many changes land in it. */
	#schedulePublish(): void {
		if (this.#publishQueued) return;
		this.#publishQueued = true;
		queueMicrotask(() => {
			this.#publishQueued = false;
			this.#publishState();
		});
	}

	#publishState(): void {
		const project = this.#project;
		if (!this.#tunnel || project === undefined) return;
		const registry = AgentRegistry.global();
		const main = registry.get(MAIN_AGENT_ID);
		const sessionManager = this.#session.sessionManager;
		// The live session, not the registry ref: `/resume`, `/new` and `/move` repoint it without re-registering.
		const sessionFile = sessionManager.getSessionFile() ?? null;
		const agents: MeshSubagent[] = [];
		if (sessionFile) {
			for (const ref of registry.list()) {
				if (ref.kind === "sub" && ref.sessionFile && sessionFileBelongsToRoot(ref.sessionFile, sessionFile)) {
					agents.push({ id: ref.id, status: ref.status, sessionFile: ref.sessionFile });
				}
			}
		}
		this.#emit({
			t: "state",
			state: {
				project,
				...(this.#repoIdentity === undefined ? {} : { repo: this.#repoIdentity }),
				sessionFile,
				sessionId: sessionManager.getSessionId(),
				cwd: sessionManager.getCwd(),
				status: main?.status ?? "unknown",
				lastActivity: main?.lastActivity,
				agents,
				title: sessionManager.getSessionName(),
			},
		});
	}

	#emit(message: MeshUp): void {
		this.#tunnel?.send(`${JSON.stringify(message)}\n`);
	}

	#onMessage(message: MeshDown): void {
		switch (message.t) {
			case "roster":
				this.#peers = new Map(message.peers.map(peer => [meshPeerKey(peer.pid, peer.station?.id), peer]));
				return;
			case "peer":
				this.#peers.set(meshPeerKey(message.peer.pid, message.peer.station?.id), message.peer);
				return;
			case "link":
				this.#station = message.station;
				this.#stations = message.stations;
				return;
			case "receipt": {
				const pending = this.#pending.get(message.id);
				if (!pending) return;
				this.#pending.delete(message.id);
				clearTimeout(pending.timer);
				pending.resolve(message.receipt);
				return;
			}
			case "read-result": {
				const read = this.#reads.get(message.id);
				if (!read) return;
				this.#reads.delete(message.id);
				clearTimeout(read.timer);
				read.resolve(message.result);
				return;
			}
			case "deliver":
				void this.#deliver(message);
				return;
			case "read":
				void this.#answerRead(message);
				return;
		}
	}

	async #deliver(message: Extract<MeshDown, { t: "deliver" }>): Promise<void> {
		let receipt: IrcDeliveryReceipt;
		if (!message.progress && !this.#wakes.spend(meshPeerKey(message.fromPid, message.fromStation?.id))) {
			receipt = {
				to: message.to,
				outcome: "failed",
				error: `Refused: instance ${process.pid} accepts at most ${WAKE_BUDGET} messages per ${WAKE_WINDOW_MS / 60_000} minutes from one peer until its user types.`,
			};
		} else {
			const sender: PeerAddress = {
				pid: message.fromPid,
				...(message.fromStation ? { station: message.fromStation.name } : {}),
				...(message.from === MAIN_AGENT_ID ? {} : { id: message.from }),
			};
			const fromLabel = this.label(sender);
			try {
				receipt = await IrcBus.global().send({
					from: formatPeerAddress(sender),
					...(fromLabel ? { fromLabel } : {}),
					to: message.to,
					body: message.body,
					localOnly: true,
					...(message.progress ? { progress: true } : {}),
				});
			} catch (error) {
				receipt = { to: message.to, outcome: "failed", error: toError(error).message };
			}
		}
		this.#emit({ t: "receipt", id: message.id, receipt });
	}

	/** Another workstation reads one of this instance's agents: resolve it as this instance's own read. */
	async #answerRead(message: Extract<MeshDown, { t: "read" }>): Promise<void> {
		let result: MeshReadResult;
		try {
			const agent = message.agent ?? MAIN_AGENT_ID;
			// A roster, a broadcast target or another instance's address is not an agent of this one.
			if (agent === "peers" || agent === "all" || parsePeerAddress(agent)) {
				throw new Error(`Not an agent of this instance: ${agent}`);
			}
			const sessionFile = this.#session.sessionManager.getSessionFile();
			const target = [agent, ...message.segments].map(encodeURIComponent).join("/");
			result = readResult(
				await InternalUrlRouter.instance().resolve(`agent://${target}`, {
					settings: this.#session.settings,
					...(sessionFile ? { sessionFile } : {}),
				}),
			);
		} catch (error) {
			result = { ok: false, error: toError(error).message };
		}
		this.#emit({ t: "read-result", id: message.id, result });
	}
}
