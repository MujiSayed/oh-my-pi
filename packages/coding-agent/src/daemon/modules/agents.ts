/**
 * `agents` module: the switchboard of the agent mesh (`irc/mesh-protocol.ts`).
 *
 * One global unit is the room. Every omp instance, whatever its project,
 * attaches one tunnel. The room fans out peer status to its members and
 * forwards `send`s to the recipient instance and its receipt back.
 * It holds no mailbox: an absent recipient fails the send at once.
 *
 * On a paired workstation (`irc/mesh-pairing.ts`) the room also keeps the
 * uplink to the user's other workstations (`irc/mesh-uplink.ts`). Their
 * instances join the roster tagged with their workstation, and a send or a
 * read for one of them crosses to its room, which hands it to the instance
 * that owns the agent. The module's `mesh.*` calls pair this workstation,
 * unpair it, and report where its link stands.
 */
import { isRecord, logger, toError } from "@oh-my-pi/pi-utils";
import { DEFAULT_RELAY_URL } from "@oh-my-pi/pi-wire";
import type { IrcDeliveryReceipt } from "../../irc/irc-types";
import {
	createPairingCode,
	labelStations,
	loadMeshCredentials,
	MESH_JOIN_METHOD,
	MESH_LEAVE_METHOD,
	MESH_PAIR_METHOD,
	MESH_RENAME_METHOD,
	MESH_STATUS_METHOD,
	type MeshCredentials,
	type MeshLinkState,
	type MeshLinkStatus,
	newStation,
	parsePairingCode,
	removeMeshCredentials,
	sanitizeStationName,
	saveMeshCredentials,
} from "../../irc/mesh-pairing";
import {
	AGENT_MESH_KIND,
	AGENT_MESH_ROOM_KEY,
	AGENT_MESH_VERSION,
	lineReader,
	type MeshDown,
	type MeshPeer,
	type MeshReadResult,
	type MeshStation,
	type MeshUp,
	type StationMessage,
} from "../../irc/mesh-protocol";
import { MeshUplink } from "../../irc/mesh-uplink";
import type { DaemonModule, ModuleContext, ModuleTunnel, ModuleUnit } from "../module";
import { GLOBAL_SCOPE, type UnitPolicy } from "../protocol";

/** How long a forwarded send waits for the recipient's receipt. */
const RECEIPT_TIMEOUT_MS = 30_000;
/** How long a forwarded read waits for the owning instance's answer. */
const READ_TIMEOUT_MS = 20_000;
/**
 * How much sooner a request from another workstation times out here than in
 * the room that asked, so this room's own failure reaches it first.
 */
const REMOTE_TIMEOUT_MARGIN_MS = 5_000;
/** Instances one workstation may advertise; what a roster holds beyond it is dropped. */
const MAX_STATION_PEERS = 256;
/** Local state changes within this window reach the other workstations as one roster. */
const ROSTER_PUBLISH_DELAY_MS = 100;

const POLICY: UnitPolicy = { hold: "leases", idleMs: 0, onIdle: "stop", restart: "no", survive: "none" };

interface Member {
	tunnel: ModuleTunnel;
	pid: number;
	/** Last advertised state; the member joins the roster with its first. */
	peer?: MeshPeer;
}

/** One end of an exchange: an instance of this workstation, or another workstation's room. */
type Party = { pid: number } | { station: string };

/** What settles an exchange, before the asker's own request id is put on it. */
type Answer = { t: "receipt"; receipt: IrcDeliveryReceipt } | { t: "read-result"; result: MeshReadResult };

/** A send or read forwarded to `target`, awaiting its answer for `origin`'s request `originId`. */
interface Exchange {
	kind: "send" | "read";
	origin: Party;
	originId: string;
	target: Party;
	/** Agent the request names inside the target instance. */
	to: string;
	timer: NodeJS.Timeout;
}

/** Where this workstation's link stands, as {@link RoomUnit.link} reports it. */
interface RoomLink {
	state: Exclude<MeshLinkState, "off">;
	error?: string;
	station: MeshStation;
	stations: MeshLinkStatus["stations"];
}

function emit(tunnel: ModuleTunnel, message: MeshDown): void {
	tunnel.send(`${JSON.stringify(message)}\n`);
}

function sameParty(a: Party, b: Party): boolean {
	return "pid" in a ? "pid" in b && a.pid === b.pid : "station" in b && a.station === b.station;
}

function failure(kind: Exchange["kind"], to: string, error: string): Answer {
	return kind === "send"
		? { t: "receipt", receipt: { to, outcome: "failed", error } }
		: { t: "read-result", result: { ok: false, error } };
}

/** The instances another workstation advertises, without any workstation tag of its own making. */
function advertisedPeers(value: unknown): MeshPeer[] {
	if (!Array.isArray(value)) return [];
	const peers: MeshPeer[] = [];
	for (const candidate of value.slice(0, MAX_STATION_PEERS)) {
		if (!isRecord(candidate) || !Number.isSafeInteger(candidate.pid)) continue;
		if (typeof candidate.project !== "string" || !Array.isArray(candidate.agents)) continue;
		const { station: _station, ...peer } = candidate as unknown as MeshPeer;
		peers.push(peer);
	}
	return peers;
}

function isStringArray(value: unknown): value is string[] {
	return Array.isArray(value) && value.every(item => typeof item === "string");
}

/** Loads this workstation's pairing, if it has one. */
type MeshCredentialsSource = () => Promise<MeshCredentials | undefined>;

class RoomUnit implements ModuleUnit {
	label = "agent mesh";
	readonly ready = Promise.resolve();
	readonly exited: Promise<{ exitCode?: number; reason?: string }>;
	readonly #exit = Promise.withResolvers<{ exitCode?: number; reason?: string }>();
	readonly #members = new Map<number, Member>();
	readonly #exchanges = new Map<string, Exchange>();
	readonly #credentials: MeshCredentialsSource;
	#uplink: MeshUplink | undefined;
	/** Bumped by every {@link reloadLink}, so a slow load cannot install the uplink of a pairing since replaced. */
	#linkGeneration = 0;
	/** The other workstations now connected, under their address labels, by id. */
	#stations = new Map<string, MeshStation>();
	/** What each of them last advertised. */
	readonly #remote = new Map<string, MeshPeer[]>();
	#publishTimer: NodeJS.Timeout | undefined;
	#stopped = false;

	constructor(credentials: MeshCredentialsSource) {
		this.exited = this.#exit.promise;
		this.#credentials = credentials;
		void this.reloadLink();
	}

	pids(): number[] {
		return [];
	}

	busy(): boolean {
		return this.#exchanges.size > 0;
	}

	/** Where the link to the other workstations stands; undefined when this one is not paired. */
	link(): RoomLink | undefined {
		const uplink = this.#uplink;
		if (!uplink) return undefined;
		return {
			state: uplink.state,
			...(uplink.error ? { error: uplink.error } : {}),
			station: uplink.station,
			stations: [...this.#stations.values()].map(station => ({
				...station,
				instances: this.#remote.get(station.id)?.length ?? 0,
			})),
		};
	}

	/** Start the uplink of the stored pairing, replacing the current one; without a pairing the room stays local. */
	async reloadLink(): Promise<void> {
		const generation = ++this.#linkGeneration;
		this.#uplink?.stop();
		this.#uplink = undefined;
		this.#setStations([]);
		let credentials: MeshCredentials | undefined;
		try {
			credentials = await this.#credentials();
		} catch (error) {
			logger.warn("agent mesh: could not load the workstation pairing", { error: toError(error).message });
		}
		if (this.#stopped || generation !== this.#linkGeneration) return;
		if (credentials) {
			const uplink = new MeshUplink(credentials, {
				onStations: stations => {
					if (this.#uplink === uplink) this.#setStations(stations);
				},
				onMessage: (from, message) => {
					if (this.#uplink === uplink) this.#onStationMessage(from, message);
				},
			});
			this.#uplink = uplink;
			uplink.start();
		}
		this.#broadcastLink();
	}

	attach(tunnel: ModuleTunnel): void {
		const pid = tunnel.client.pid;
		const member: Member = { tunnel, pid };
		// A reconnecting instance replaces its stale tunnel.
		this.#members.get(pid)?.tunnel.close();
		this.#members.set(pid, member);
		tunnel.start(
			lineReader(message => {
				if (isRecord(message)) this.#onMessage(member, message as unknown as MeshUp);
			}),
			() => {
				if (this.#members.get(pid) !== member) return;
				this.#members.delete(pid);
				this.#partyLeft({ pid }, `Instance ${pid} left.`);
				this.#broadcastRoster();
				this.#schedulePublish();
			},
		);
		this.#broadcastRoster();
		emit(tunnel, this.#linkMessage());
	}

	#onMessage(member: Member, message: MeshUp): void {
		if (this.#members.get(member.pid) !== member) return;
		switch (message.t) {
			case "state": {
				const peer: MeshPeer = { ...message.state, pid: member.pid };
				// Only another workstation's room tags its instances.
				delete peer.station;
				member.peer = peer;
				for (const other of this.#members.values()) {
					if (other !== member) emit(other.tunnel, { t: "peer", peer });
				}
				this.#schedulePublish();
				return;
			}
			case "send":
				this.#onSend(member, message);
				return;
			case "read":
				this.#onRead(member, message);
				return;
			case "receipt":
				this.#answerFrom({ pid: member.pid }, "send", message.id, { t: "receipt", receipt: message.receipt });
				return;
			case "read-result":
				this.#answerFrom({ pid: member.pid }, "read", message.id, { t: "read-result", result: message.result });
				return;
			default:
				logger.debug("agent mesh: unknown message", { pid: member.pid });
		}
	}

	#onSend(member: Member, message: Extract<MeshUp, { t: "send" }>): void {
		const origin: Party = { pid: member.pid };
		const { to, toPid } = message;
		if (message.toStation === undefined || message.toStation === this.#uplink?.station.id) {
			const target = this.#members.get(toPid);
			if (!target) {
				this.#answer(origin, message.id, failure("send", to, `No live omp instance with pid ${toPid}.`));
				return;
			}
			const id = this.#begin("send", origin, message.id, { pid: toPid }, to, RECEIPT_TIMEOUT_MS);
			emit(target.tunnel, {
				t: "deliver",
				id,
				fromPid: member.pid,
				from: message.from,
				to,
				body: message.body,
				...(message.progress ? { progress: true } : {}),
			});
			return;
		}
		const station = this.#reachable("send", origin, message.id, message.toStation, toPid, to);
		if (!station) return;
		this.#forward("send", origin, message.id, station, to, RECEIPT_TIMEOUT_MS, id => ({
			t: "send",
			id,
			toPid,
			to,
			fromPid: member.pid,
			from: message.from,
			body: message.body,
			...(message.progress ? { progress: true } : {}),
		}));
	}

	#onRead(member: Member, message: Extract<MeshUp, { t: "read" }>): void {
		const origin: Party = { pid: member.pid };
		const { toPid, agent, segments } = message;
		const to = agent ?? String(toPid);
		const station = this.#reachable("read", origin, message.id, message.toStation, toPid, to);
		if (!station) return;
		this.#forward("read", origin, message.id, station, to, READ_TIMEOUT_MS, id => ({
			t: "read",
			id,
			toPid,
			...(agent === undefined ? {} : { agent }),
			segments,
		}));
	}

	/**
	 * The connected workstation `stationId` when it advertises instance `pid`;
	 * otherwise `origin`'s request is answered with the reason, and undefined returned.
	 */
	#reachable(
		kind: Exchange["kind"],
		origin: Party,
		originId: string,
		stationId: string,
		pid: number,
		to: string,
	): MeshStation | undefined {
		const station = this.#stations.get(stationId);
		if (station && this.#remote.get(stationId)?.some(peer => peer.pid === pid)) return station;
		const where = station ? `workstation ${station.name}` : "a workstation that is not connected";
		this.#answer(origin, originId, failure(kind, to, `No live omp instance with pid ${pid} on ${where}.`));
		return undefined;
	}

	/** Hand `origin`'s request to another workstation's room, as the message `build` makes of the exchange id. */
	#forward(
		kind: Exchange["kind"],
		origin: Party,
		originId: string,
		station: MeshStation,
		to: string,
		timeoutMs: number,
		build: (id: string) => StationMessage,
	): void {
		const id = this.#begin(kind, origin, originId, { station: station.id }, to, timeoutMs);
		if (this.#uplink?.send(station.id, build(id))) return;
		this.#settle(id, failure(kind, to, `Workstation ${station.name} is not reachable.`));
	}

	#onStationMessage(from: string, message: StationMessage): void {
		const station = this.#stations.get(from);
		if (!station) return;
		const origin: Party = { station: from };
		switch (message.t) {
			case "roster":
				this.#remote.set(from, advertisedPeers(message.peers));
				this.#broadcastRoster();
				return;
			case "send": {
				const { id, toPid, to, fromPid, body } = message;
				if (typeof id !== "string" || typeof to !== "string" || typeof body !== "string") return;
				if (typeof message.from !== "string" || !Number.isSafeInteger(fromPid)) return;
				const target = this.#localTarget("send", origin, id, toPid, to);
				if (!target) return;
				const timeoutMs = RECEIPT_TIMEOUT_MS - REMOTE_TIMEOUT_MARGIN_MS;
				emit(target.tunnel, {
					t: "deliver",
					id: this.#begin("send", origin, id, { pid: target.pid }, to, timeoutMs),
					fromPid,
					fromStation: station,
					from: message.from,
					to,
					body,
					...(message.progress ? { progress: true } : {}),
				});
				return;
			}
			case "read": {
				const { id, toPid, agent, segments } = message;
				if (typeof id !== "string" || !isStringArray(segments)) return;
				if (agent !== undefined && typeof agent !== "string") return;
				const to = agent ?? String(toPid);
				const target = this.#localTarget("read", origin, id, toPid, to);
				if (!target) return;
				const timeoutMs = READ_TIMEOUT_MS - REMOTE_TIMEOUT_MARGIN_MS;
				emit(target.tunnel, {
					t: "read",
					id: this.#begin("read", origin, id, { pid: target.pid }, to, timeoutMs),
					...(agent === undefined ? {} : { agent }),
					segments,
				});
				return;
			}
			case "receipt":
				if (typeof message.id !== "string" || !isRecord(message.receipt)) return;
				this.#answerFrom(origin, "send", message.id, { t: "receipt", receipt: message.receipt });
				return;
			case "read-result":
				if (typeof message.id !== "string" || !isRecord(message.result)) return;
				this.#answerFrom(origin, "read", message.id, { t: "read-result", result: message.result });
				return;
		}
	}

	/**
	 * The member another workstation's request names; when it is not here, the
	 * request is answered with that, and undefined returned.
	 */
	#localTarget(kind: Exchange["kind"], origin: Party, originId: string, pid: unknown, to: string): Member | undefined {
		const target = typeof pid === "number" ? this.#members.get(pid) : undefined;
		if (target) return target;
		const where = this.#uplink?.station.name ?? "this workstation";
		this.#answer(origin, originId, failure(kind, to, `No live omp instance with pid ${String(pid)} on ${where}.`));
		return undefined;
	}

	/** Open an exchange that times out with a failure; returns the id its answer must carry. */
	#begin(
		kind: Exchange["kind"],
		origin: Party,
		originId: string,
		target: Party,
		to: string,
		timeoutMs: number,
	): string {
		const id = crypto.randomUUID();
		const unanswered = kind === "send" ? "Delivery unconfirmed (timed out)." : "Read timed out.";
		const timer = setTimeout(() => this.#settle(id, failure(kind, to, unanswered)), timeoutMs);
		timer.unref();
		this.#exchanges.set(id, { kind, origin, originId, target, to, timer });
		return id;
	}

	/** Settle exchange `id` with `answer`, provided it is of `kind` and `from` is the party it was forwarded to. */
	#answerFrom(from: Party, kind: Exchange["kind"], id: string, answer: Answer): void {
		const exchange = this.#exchanges.get(id);
		if (exchange?.kind === kind && sameParty(exchange.target, from)) this.#settle(id, answer);
	}

	#settle(id: string, answer: Answer): void {
		const exchange = this.#drop(id);
		if (exchange) this.#answer(exchange.origin, exchange.originId, answer);
	}

	#answer(origin: Party, originId: string, answer: Answer): void {
		if ("station" in origin) {
			this.#uplink?.send(origin.station, { ...answer, id: originId });
			return;
		}
		const member = this.#members.get(origin.pid);
		if (member) emit(member.tunnel, { ...answer, id: originId });
	}

	#drop(id: string): Exchange | undefined {
		const exchange = this.#exchanges.get(id);
		if (!exchange) return undefined;
		clearTimeout(exchange.timer);
		this.#exchanges.delete(id);
		return exchange;
	}

	/** `party` is gone: what it was asked fails, and what it asked has nobody to answer to. */
	#partyLeft(party: Party, error: string): void {
		for (const [id, exchange] of this.#exchanges) {
			if (sameParty(exchange.target, party)) this.#settle(id, failure(exchange.kind, exchange.to, error));
			else if (sameParty(exchange.origin, party)) this.#drop(id);
		}
	}

	/** Take the uplink's view of who is connected; `stations` carry their address labels. */
	#setStations(stations: MeshStation[]): void {
		const next = new Map(stations.map(station => [station.id, station]));
		let changed = next.size !== this.#stations.size;
		let grew = false;
		for (const [id, station] of next) {
			const known = this.#stations.get(id);
			if (!known) grew = true;
			if (known?.name !== station.name) changed = true;
		}
		for (const [id, station] of this.#stations) {
			if (next.has(id)) continue;
			this.#remote.delete(id);
			this.#partyLeft({ station: id }, `Workstation ${station.name} left the mesh.`);
		}
		if (!changed) return;
		this.#stations = next;
		// A workstation that just arrived has not heard of this one's instances.
		if (grew) this.#publish();
		this.#broadcastRoster();
		this.#broadcastLink();
	}

	#localPeers(): MeshPeer[] {
		return [...this.#members.values()].flatMap(member => (member.peer ? [member.peer] : []));
	}

	#schedulePublish(): void {
		if (!this.#uplink || this.#publishTimer) return;
		this.#publishTimer = setTimeout(() => this.#publish(), ROSTER_PUBLISH_DELAY_MS);
	}

	/** Advertise this workstation's instances to the others. */
	#publish(): void {
		clearTimeout(this.#publishTimer);
		this.#publishTimer = undefined;
		this.#uplink?.broadcast({ t: "roster", peers: this.#localPeers() });
	}

	#broadcastRoster(): void {
		const peers = this.#localPeers();
		for (const [id, advertised] of this.#remote) {
			const station = this.#stations.get(id);
			if (station) for (const peer of advertised) peers.push({ ...peer, station });
		}
		for (const member of this.#members.values()) emit(member.tunnel, { t: "roster", peers });
	}

	#linkMessage(): MeshDown {
		const station = this.#uplink?.station;
		return { t: "link", ...(station ? { station } : {}), stations: [...this.#stations.values()] };
	}

	#broadcastLink(): void {
		const message = this.#linkMessage();
		for (const member of this.#members.values()) emit(member.tunnel, message);
	}

	async stop(reason: string): Promise<void> {
		this.#stopped = true;
		clearTimeout(this.#publishTimer);
		this.#uplink?.stop();
		this.#uplink = undefined;
		// oxlint-disable-next-line unicorn/no-useless-spread -- snapshot: the loop body removes exchanges
		for (const id of [...this.#exchanges.keys()]) this.#drop(id);
		for (const member of this.#members.values()) member.tunnel.close();
		this.#members.clear();
		this.#exit.resolve({ reason });
	}
}

function liveRoom(context: ModuleContext): RoomUnit | undefined {
	const unit = context.unit(GLOBAL_SCOPE, AGENT_MESH_ROOM_KEY);
	return unit instanceof RoomUnit ? unit : undefined;
}

function linkStatus(context: ModuleContext, credentials: MeshCredentials | undefined): MeshLinkStatus {
	if (!credentials) return { stations: [] };
	const link = liveRoom(context)?.link();
	return {
		station: link?.station ?? labelStations([credentials.station])[0]!,
		code: credentials.code,
		relay: parsePairingCode(credentials.code).relay,
		state: link?.state ?? "off",
		...(link?.error ? { error: link.error } : {}),
		stations: link?.stations ?? [],
	};
}

/** Store `credentials` as this workstation's pairing and move the live room's uplink onto it. */
async function adopt(context: ModuleContext, credentials: MeshCredentials): Promise<MeshLinkStatus> {
	await saveMeshCredentials(context.stateDir, credentials);
	await liveRoom(context)?.reloadLink();
	return linkStatus(context, credentials);
}

async function meshCall(context: ModuleContext, method: string, params: unknown): Promise<MeshLinkStatus> {
	const current = await loadMeshCredentials(context.stateDir);
	const args = isRecord(params) ? params : {};
	switch (method) {
		case MESH_STATUS_METHOD:
			return linkStatus(context, current);
		case MESH_PAIR_METHOD: {
			// Pairing again shows the code of the mesh this workstation is in: that is what the next one joins with.
			if (current) return linkStatus(context, current);
			const relay = typeof args.relay === "string" && args.relay ? args.relay : DEFAULT_RELAY_URL;
			return adopt(context, { code: createPairingCode(relay), station: newStation() });
		}
		case MESH_JOIN_METHOD: {
			if (typeof args.code !== "string") throw new Error("A pairing code is required.");
			const { code } = parsePairingCode(args.code);
			if (current?.code === code) return linkStatus(context, current);
			if (current) throw new Error("This workstation is already in a mesh. Leave it first: /collab mesh leave");
			return adopt(context, { code, station: newStation() });
		}
		case MESH_LEAVE_METHOD:
			if (current) {
				await removeMeshCredentials(context.stateDir);
				await liveRoom(context)?.reloadLink();
			}
			return linkStatus(context, undefined);
		case MESH_RENAME_METHOD: {
			if (!current) throw new Error("This workstation is not in a mesh.");
			const name = typeof args.name === "string" ? sanitizeStationName(args.name) : undefined;
			if (!name) throw new Error("A workstation name needs at least one letter or digit.");
			return adopt(context, { code: current.code, station: { id: current.station.id, name } });
		}
		default:
			throw new Error(`unknown agents method ${method}`);
	}
}

/** Pairing calls run one at a time: each reads the stored pairing, then replaces it. */
let pairing: Promise<unknown> = Promise.resolve();

/** Agent mesh switchboard, one global room unit (key: `AGENT_MESH_ROOM_KEY`). */
export const agentsModule: DaemonModule = {
	kind: AGENT_MESH_KIND,
	version: AGENT_MESH_VERSION,
	policy: () => POLICY,
	open: context => new RoomUnit(() => loadMeshCredentials(context.stateDir)),
	call: (context, method, params) => {
		const result = pairing.then(() => meshCall(context, method, params));
		pairing = result.catch(() => {});
		return result;
	},
};
