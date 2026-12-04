/**
 * The workstation link over a real loopback relay (`collab-web/scripts/local-relay.ts`),
 * which enforces the one-host-per-room contract the hub election rests on.
 */
import { afterEach, describe, expect, it } from "bun:test";
import { type LocalRelay, startLocalRelay } from "../../../collab-web/scripts/local-relay";
import { CollabSocket } from "../../src/collab/relay-client";
import { createPairingCode, resolveMeshRoom } from "../../src/irc/mesh-pairing";
import type { LinkFrame, MeshStation, StationMessage } from "../../src/irc/mesh-protocol";
import { MeshUplink } from "../../src/irc/mesh-uplink";

interface Workstation {
	station: MeshStation;
	uplink: MeshUplink;
	/** The other workstations, as last reported. */
	stations: MeshStation[];
	received: Array<{ from: string; message: StationMessage }>;
}

let relay: LocalRelay;
let cleanups: Array<() => void> = [];

afterEach(() => {
	for (const cleanup of cleanups) cleanup();
	cleanups = [];
	relay?.stop();
});

function workstation(code: string, id: string, name: string): Workstation {
	const station = { id: id.padEnd(16, "0"), name };
	const self: Workstation = {
		station,
		stations: [],
		received: [],
		uplink: new MeshUplink(
			{ code, station },
			{
				onStations: stations => {
					self.stations = stations;
				},
				onMessage: (from, message) => {
					self.received.push({ from, message });
				},
			},
		),
	};
	cleanups.push(() => self.uplink.stop());
	self.uplink.start();
	return self;
}

/** Every station of `code`, once each sees all the others. */
async function mesh(code: string, ...members: Array<[id: string, name: string]>): Promise<Workstation[]> {
	const all = members.map(([id, name]) => workstation(code, id, name));
	await settle(() => all.every(each => each.stations.length === all.length - 1), "the workstations found each other");
	return all;
}

// Real sockets through a real relay: no fake clock moves them, so conditions are polled.
async function settle(predicate: () => boolean, what: string): Promise<void> {
	const deadline = Date.now() + 5_000;
	while (!predicate()) {
		if (Date.now() > deadline) throw new Error(`timed out waiting until ${what}`);
		await Bun.sleep(5);
	}
}

const note = (id: string): StationMessage => ({ t: "receipt", id, receipt: { to: "Main", outcome: "injected" } });
/** `<sender's id initial>:<note id>` of each message, in arrival order. */
const ids = (received: Workstation["received"]): string[] =>
	received.map(({ from, message }) => `${from.slice(0, 1)}:${message.t === "receipt" ? message.id : message.t}`);
const names = (stations: MeshStation[]): string[] => stations.map(station => station.name).sort();

describe("mesh uplink", () => {
	it("elects one hub among the paired workstations and carries messages between any two of them", async () => {
		relay = startLocalRelay();
		const all = await mesh(createPairingCode(relay.url), ["a", "len"], ["b", "desk"], ["c", "mini"]);
		const [len, desk, mini] = all as [Workstation, Workstation, Workstation];

		expect(all.map(each => each.uplink.state).sort()).toEqual(["hub", "spoke", "spoke"]);
		expect(names(len.stations)).toEqual(["desk", "mini"]);

		// Every ordered pair: hub to spoke, spoke to hub, and spoke to spoke through the hub.
		for (const from of all) {
			for (const to of all) {
				if (from === to) continue;
				expect(from.uplink.send(to.station.id, note(`${from.station.name}>${to.station.name}`))).toBe(true);
			}
		}
		await settle(() => all.every(each => each.received.length === 2), "each got one message from each of the others");
		expect(ids(len.received).sort()).toEqual(["b:desk>len", "c:mini>len"]);
		expect(ids(desk.received).sort()).toEqual(["a:len>desk", "c:mini>desk"]);
		expect(ids(mini.received).sort()).toEqual(["a:len>mini", "b:desk>mini"]);

		// To everyone means everyone else. The hub answers the sender only after it handled the broadcast,
		// so an echo of the sender's own frame would have to arrive ahead of that answer.
		const hub = all.find(each => each.uplink.state === "hub")!;
		const spoke = all.find(each => each.uplink.state === "spoke")!;
		spoke.uplink.broadcast(note("all"));
		await settle(
			() => all.filter(each => each !== spoke).every(each => each.received.length === 3),
			"the broadcast arrived",
		);
		hub.uplink.send(spoke.station.id, note("after"));
		await settle(() => ids(spoke.received).some(id => id.endsWith(":after")), "the hub's answer arrived");
		expect(ids(spoke.received).filter(id => id.endsWith(":all"))).toEqual([]);
	});

	it("hands the hub over when it leaves, and the rest keep talking", async () => {
		relay = startLocalRelay();
		const all = await mesh(createPairingCode(relay.url), ["a", "len"], ["b", "desk"], ["c", "mini"]);
		const hub = all.find(each => each.uplink.state === "hub")!;
		const [first, second] = all.filter(each => each !== hub) as [Workstation, Workstation];

		hub.uplink.stop();
		await settle(
			() =>
				first.stations.length === 1 && second.stations.length === 1 && first.uplink.state !== second.uplink.state,
			"the two left found each other under a new hub",
		);
		expect([first.uplink.state, second.uplink.state].sort()).toEqual(["hub", "spoke"]);
		expect(names(first.stations)).toEqual([second.station.name]);

		expect(first.uplink.send(second.station.id, note("after"))).toBe(true);
		expect(first.uplink.send(hub.station.id, note("gone"))).toBe(false);
		await settle(() => second.received.length === 1, "the message crossed the new hub");
		expect(second.received[0]).toEqual({ from: first.station.id, message: note("after") });
	});

	it("gives two workstations of one name distinct addresses", async () => {
		relay = startLocalRelay();
		const [first, second] = (await mesh(createPairingCode(relay.url), ["aaaa", "laptop"], ["bbbb", "Laptop"])) as [
			Workstation,
			Workstation,
		];

		expect(first.stations).toEqual([{ id: second.station.id, name: "laptop-bbbb" }]);
		expect(second.stations).toEqual([{ id: first.station.id, name: "laptop-aaaa" }]);
		expect(first.uplink.station.name).toBe("laptop-aaaa");
	});

	it("keeps meshes of different pairing codes apart on one relay", async () => {
		relay = startLocalRelay();
		const [mine, theirs] = await Promise.all([
			mesh(createPairingCode(relay.url), ["a", "len"], ["b", "desk"]),
			mesh(createPairingCode(relay.url), ["c", "mini"], ["d", "tower"]),
		]);

		expect(mine.map(each => names(each.stations))).toEqual([["desk"], ["len"]]);
		expect(theirs.map(each => names(each.stations))).toEqual([["tower"], ["mini"]]);
		expect(mine[0]!.uplink.send(theirs[0]!.station.id, note("x"))).toBe(false);
	});

	it("tells a workstation of another protocol version why it cannot join, and does not list it", async () => {
		relay = startLocalRelay();
		const code = createPairingCode(relay.url);
		const paired = await mesh(code, ["a", "len"], ["b", "desk"]);

		const { wsUrl, key } = await resolveMeshRoom(code);
		const newer = new CollabSocket<LinkFrame>({ wsUrl, role: "guest", key });
		cleanups.push(() => newer.close());
		const refusal = Promise.withResolvers<string>();
		newer.onOpen = () => newer.send({ t: "hello", v: 999, station: { id: "c".padEnd(16, "0"), name: "mini" } });
		newer.onFrame = frame => {
			if (frame.t === "refuse") refusal.resolve(frame.reason);
		};
		newer.connect();

		expect(await refusal.promise).toContain("mesh protocol");
		expect(paired.map(each => names(each.stations))).toEqual([["desk"], ["len"]]);
	});
});
