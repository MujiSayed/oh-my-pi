/**
 * The link one workstation's agent room (`daemon/modules/agents.ts`) keeps to
 * the rooms of the user's other paired workstations (`mesh-pairing.ts`).
 *
 * The relay knows one host and its guests per room, and guests reach only the
 * host. The paired workstations therefore elect a hub through the relay
 * itself: each asks for the room as host, the relay admits one and refuses the
 * others (`RELAY_CLOSE_HOST_TAKEN`), which join as guests. When the hub leaves,
 * the relay closes the room on every guest and the same race picks the next
 * hub. The hub forwards {@link StationMessage}s between the spokes; all hold
 * the same key, so a workstation is as trusted as the pairing code it holds.
 *
 * `CollabSocket` supplies sealing, the send queue and the liveness ping. Its
 * own reconnection assumes a fixed role, so this link closes the socket on
 * every `onClose` and decides the next role itself.
 */
import { isRecord, toError } from "@oh-my-pi/pi-utils";
import { RelayRetry } from "@oh-my-pi/pi-wire/relay-retry";
import type { RelayControlMessage } from "../collab/protocol";
import {
	CollabSocket,
	HOST_RECLAIM_CONFIRM_MS,
	RELAY_CLOSE_HOST_TAKEN,
	RELAY_CLOSE_NO_ROOM,
	RELAY_CLOSE_ROOM_CLOSED,
} from "../collab/relay-client";
import { labelStations, type MeshCredentials, type MeshLinkState, parseStation, resolveMeshRoom } from "./mesh-pairing";
import { type LinkFrame, MESH_LINK_VERSION, type MeshStation, type StationMessage } from "./mesh-protocol";

/** How often a spoke repeats its `hello` until the hub lists it. */
const HELLO_RETRY_MS = 10_000;
/** Role hand-overs (hub refused → join it; hub left → race for the room) made at once before the link backs off. */
const IMMEDIATE_HANDOVERS = 2;

export interface MeshUplinkHandlers {
	/**
	 * The other workstations now reachable, under their address labels. Called
	 * on every change; an empty list means the link is down or this workstation
	 * is alone.
	 */
	onStations(stations: MeshStation[]): void;
	/** `message` from the workstation with id `from`, one of the last {@link onStations}. */
	onMessage(from: string, message: StationMessage): void;
}

export class MeshUplink {
	readonly #credentials: MeshCredentials;
	readonly #handlers: MeshUplinkHandlers;
	readonly #retry = new RelayRetry();
	#room: { wsUrl: string; key: CryptoKey } | undefined;
	#socket: CollabSocket<LinkFrame> | undefined;
	#role: "host" | "guest" = "host";
	#state: Exclude<MeshLinkState, "off"> = "connecting";
	#error: string | undefined;
	#stopped = false;
	/** Connections tried since the link last settled as hub or spoke. */
	#attempts = 0;
	#confirmTimer: NodeJS.Timeout | undefined;
	#helloTimer: NodeJS.Timeout | undefined;
	/** Hub only: relay peer id → the workstation that said hello on it. */
	readonly #spokes = new Map<number, MeshStation>();
	/** Everyone in the room as last announced, this workstation included; empty until the link settles. */
	#members: MeshStation[] = [];
	/** Address label of each of {@link #members}, by workstation id. */
	#labels = new Map<string, string>();

	constructor(credentials: MeshCredentials, handlers: MeshUplinkHandlers) {
		this.#credentials = credentials;
		this.#handlers = handlers;
	}

	get state(): Exclude<MeshLinkState, "off"> {
		return this.#state;
	}

	/** Why the link is `refused` or `retrying`. */
	get error(): string | undefined {
		return this.#error;
	}

	/** This workstation under its current address label. */
	get station(): MeshStation {
		const own = this.#credentials.station;
		return { id: own.id, name: this.#labels.get(own.id) ?? labelStations([own])[0]!.name };
	}

	start(): void {
		void resolveMeshRoom(this.#credentials.code).then(
			room => {
				this.#room = room;
				this.#connect("host");
			},
			error => {
				this.#state = "refused";
				this.#error = toError(error).message;
			},
		);
	}

	/** Leave the room for good. No handler runs afterwards. */
	stop(): void {
		this.#stopped = true;
		this.#retry.clear();
		this.#dropSocket();
	}

	/** Queue `message` for the workstation with id `to`; false when it is not reachable now. */
	send(to: string, message: StationMessage): boolean {
		const socket = this.#socket;
		if (!socket || !this.#labels.has(to)) return false;
		const frame: LinkFrame = { t: "route", from: this.#credentials.station.id, to, msg: message };
		if (this.#state === "spoke") return socket.send(frame);
		const peer = this.#state === "hub" ? this.#spokeOf(to) : undefined;
		return peer !== undefined && socket.send(frame, peer);
	}

	/** Queue `message` for every other workstation. */
	broadcast(message: StationMessage): void {
		if (this.#members.length < 2) return;
		this.#socket?.send({ t: "route", from: this.#credentials.station.id, msg: message });
	}

	#connect(role: "host" | "guest"): void {
		const room = this.#room;
		if (this.#stopped || !room) return;
		this.#role = role;
		const socket = new CollabSocket<LinkFrame>({ wsUrl: room.wsUrl, role, key: room.key });
		this.#socket = socket;
		socket.onOpen = () => {
			if (this.#socket === socket) this.#opened(socket);
		};
		socket.onControl = message => {
			if (this.#socket === socket) this.#onControl(message);
		};
		socket.onFrame = (frame, peer) => {
			if (this.#socket === socket) this.#onFrame(socket, frame, peer);
		};
		socket.onClose = (reason, _willReconnect, code) => {
			// After the socket's own close handling, so dropping it also cancels the retry it scheduled.
			queueMicrotask(() => {
				if (this.#socket === socket) this.#closed(reason, code);
			});
		};
		socket.connect();
	}

	#opened(socket: CollabSocket<LinkFrame>): void {
		if (this.#role === "host") {
			// The relay completes a second host's upgrade before refusing it, so an open socket is the
			// hub's only once the relay had the chance to close it, or has spoken on it.
			this.#confirmTimer = setTimeout(() => this.#becomeHub(), HOST_RECLAIM_CONFIRM_MS);
			return;
		}
		const hello = (): boolean =>
			socket.send({ t: "hello", v: MESH_LINK_VERSION, station: this.#credentials.station });
		hello();
		this.#helloTimer = setInterval(hello, HELLO_RETRY_MS);
	}

	#becomeHub(): void {
		clearTimeout(this.#confirmTimer);
		this.#confirmTimer = undefined;
		if (this.#state === "hub") return;
		this.#settled("hub");
		this.#setMembers([this.#credentials.station]);
	}

	#settled(state: "hub" | "spoke"): void {
		this.#state = state;
		this.#error = undefined;
		this.#attempts = 0;
	}

	#setMembers(members: MeshStation[]): void {
		this.#members = members;
		const labelled = labelStations(members);
		this.#labels = new Map(labelled.map(station => [station.id, station.name]));
		this.#handlers.onStations(labelled.filter(station => station.id !== this.#credentials.station.id));
	}

	#onControl(message: RelayControlMessage): void {
		if (this.#role !== "host") return;
		this.#becomeHub();
		if (message.t === "peer-left" && this.#spokes.delete(message.peer)) this.#announceMembers();
	}

	/** Hub: tell every spoke who is in the room. */
	#announceMembers(): void {
		const members = [this.#credentials.station, ...this.#spokes.values()];
		this.#socket?.send({ t: "members", stations: members });
		this.#setMembers(members);
	}

	#onFrame(socket: CollabSocket<LinkFrame>, frame: LinkFrame, peer: number): void {
		// Sealed with the mesh key, but possibly by another build: take nothing about its shape on trust.
		if (!isRecord(frame)) return;
		if (this.#role === "host") {
			this.#becomeHub();
			this.#onSpokeFrame(socket, frame, peer);
		} else {
			this.#onHubFrame(frame);
		}
	}

	#onSpokeFrame(socket: CollabSocket<LinkFrame>, frame: LinkFrame, peer: number): void {
		switch (frame.t) {
			case "hello": {
				const refusal = this.#admit(frame, peer);
				if (refusal) socket.send({ t: "refuse", reason: refusal }, peer);
				else this.#announceMembers();
				return;
			}
			case "route": {
				const spoke = this.#spokes.get(peer);
				if (!spoke || frame.from !== spoke.id || !isRecord(frame.msg)) return;
				if (frame.to === undefined) {
					// To everyone: the sender hears its own frame back and skips it.
					socket.send(frame);
					this.#handlers.onMessage(spoke.id, frame.msg);
				} else if (frame.to === this.#credentials.station.id) {
					this.#handlers.onMessage(spoke.id, frame.msg);
				} else {
					const target = this.#spokeOf(frame.to);
					if (target !== undefined) socket.send(frame, target);
				}
				return;
			}
		}
	}

	/** Hub: bind `peer` to the workstation its `hello` names; returns why it cannot join instead. */
	#admit(hello: Extract<LinkFrame, { t: "hello" }>, peer: number): string | undefined {
		const own = this.station;
		if (hello.v !== MESH_LINK_VERSION) {
			return `Workstation ${own.name} speaks mesh protocol ${MESH_LINK_VERSION}, this one ${String(hello.v)}. Update omp on both.`;
		}
		const station = parseStation(hello.station);
		if (!station) return "This workstation's mesh identity is malformed. Run /collab mesh leave, then join again.";
		if (station.id === own.id) {
			return `Workstation ${own.name} holds the same mesh identity as this one. Run /collab mesh leave here, then join again.`;
		}
		// A workstation that reconnected: its earlier connection is gone, whatever the relay still holds.
		for (const [other, bound] of this.#spokes) {
			if (bound.id === station.id && other !== peer) this.#spokes.delete(other);
		}
		this.#spokes.set(peer, station);
		return undefined;
	}

	#onHubFrame(frame: LinkFrame): void {
		const own = this.#credentials.station.id;
		switch (frame.t) {
			case "members": {
				if (!Array.isArray(frame.stations)) return;
				const members: MeshStation[] = [];
				for (const candidate of frame.stations) {
					const station = parseStation(candidate);
					if (station) members.push(station);
				}
				// Not listed: the hub has not taken this workstation's hello yet, which keeps repeating.
				if (!members.some(station => station.id === own)) return;
				clearInterval(this.#helloTimer);
				this.#helloTimer = undefined;
				this.#settled("spoke");
				this.#setMembers(members);
				return;
			}
			case "refuse":
				clearInterval(this.#helloTimer);
				this.#helloTimer = undefined;
				this.#state = "refused";
				this.#error = typeof frame.reason === "string" ? frame.reason : "The mesh's hub refused this workstation.";
				this.#setMembers([]);
				return;
			case "route":
				if (frame.from === own || (frame.to !== undefined && frame.to !== own)) return;
				if (!this.#labels.has(frame.from) || !isRecord(frame.msg)) return;
				this.#handlers.onMessage(frame.from, frame.msg);
				return;
		}
	}

	/** Hub: relay peer id of the spoke with workstation id `station`. */
	#spokeOf(station: string): number | undefined {
		for (const [peer, bound] of this.#spokes) {
			if (bound.id === station) return peer;
		}
		return undefined;
	}

	#closed(reason: string, code: number | undefined): void {
		const role = this.#role;
		this.#dropSocket();
		this.#handlers.onStations([]);
		// A hub exists: join it. Anything else (it left, no room, a dropped network) reopens the race
		// for the room, which the relay settles by sending all but one back here as refused hosts.
		const next = role === "host" && code === RELAY_CLOSE_HOST_TAKEN ? "guest" : "host";
		const handover =
			next === "guest" || (role === "guest" && (code === RELAY_CLOSE_ROOM_CLOSED || code === RELAY_CLOSE_NO_ROOM));
		const attempt = this.#attempts++;
		if (handover && attempt < IMMEDIATE_HANDOVERS) {
			this.#state = "connecting";
			this.#connect(next);
			return;
		}
		this.#state = "retrying";
		this.#error = reason;
		this.#retry.schedule(Math.max(0, attempt - IMMEDIATE_HANDOVERS), () => this.#connect(next));
	}

	#dropSocket(): void {
		const socket = this.#socket;
		this.#socket = undefined;
		clearTimeout(this.#confirmTimer);
		this.#confirmTimer = undefined;
		clearInterval(this.#helloTimer);
		this.#helloTimer = undefined;
		this.#spokes.clear();
		this.#members = [];
		this.#labels = new Map();
		socket?.close();
	}
}
