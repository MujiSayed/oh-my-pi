/**
 * The daemon `agents` module across paired workstations: the pairing calls, and what the rooms of
 * two machines forward to each other (see test/fixtures/mesh-workstations.ts).
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { TempDir } from "@oh-my-pi/pi-utils";
import { agentsModule } from "../../src/daemon/modules/agents";
import {
	createPairingCode,
	MESH_JOIN_METHOD,
	MESH_LEAVE_METHOD,
	MESH_PAIR_METHOD,
	MESH_RENAME_METHOD,
	MESH_STATUS_METHOD,
	type MeshLinkStatus,
} from "../../src/irc/mesh-pairing";
import { LocalModuleDaemon } from "../fixtures/local-module-daemon";
import { MeshLab, type RawSession, settle, type Workstation } from "../fixtures/mesh-workstations";

describe("agents module pairing calls", () => {
	const dir = TempDir.createSync("@omp-agents-pairing-");
	afterEach(() => dir.removeSync());

	it("pairs once, joins by code, and takes a second mesh only after the workstation left the first", async () => {
		// No room is open here, so nothing dials the relay these codes name.
		const daemon = new LocalModuleDaemon(agentsModule, dir.path());
		const status = <T = MeshLinkStatus>(method: string, params?: unknown) => daemon.call<T>(method, params);
		expect(await status(MESH_STATUS_METHOD)).toEqual({ stations: [] });

		const paired = await status(MESH_PAIR_METHOD, { relay: "ws://localhost:7475" });
		expect(paired).toMatchObject({ relay: "ws://localhost:7475", state: "off", stations: [] });
		// Pairing again hands out the code of the mesh it is in: that is what the next workstation needs.
		expect((await status(MESH_PAIR_METHOD, { relay: "ws://localhost:9" })).code).toBe(paired.code);
		expect((await status(MESH_JOIN_METHOD, { code: ` ${paired.code} ` })).station).toEqual(paired.station);

		const other = createPairingCode("ws://localhost:7475");
		await expect(status(MESH_JOIN_METHOD, { code: other })).rejects.toThrow("already in a mesh");
		expect((await status(MESH_RENAME_METHOD, { name: "My Desk!" })).station?.name).toBe("my-desk");

		expect(await status(MESH_LEAVE_METHOD)).toEqual({ stations: [] });
		const rejoined = await status(MESH_JOIN_METHOD, { code: other });
		expect(rejoined.code).toBe(other);
		// A new membership is a new identity: the old one may still be listed by workstations of the first mesh.
		expect(rejoined.station?.id).not.toBe(paired.station?.id);
	});
});

describe("agents module across paired workstations", () => {
	let lab: MeshLab;
	let len: Workstation;
	let desk: Workstation;
	/** pid 100 on len; pid 100 and pid 200 on desk. */
	let mine: RawSession;
	let twin: RawSession;
	let other: RawSession;

	beforeEach(async () => {
		lab = new MeshLab();
		len = await lab.workstation("len");
		desk = await lab.workstation("desk");
		mine = await len.session(100, "Fix login");
		// The same pid on another machine is another session.
		twin = await desk.session(100, "Write docs");
		other = await desk.session(200, "Refactor relay");
		await settle(() => mine.roster.length === 3 && other.roster.length === 3, "both rooms list all three sessions");
	});

	afterEach(() => lab.dispose());

	it("shows each workstation the other's sessions under its name, and forgets them when it goes", async () => {
		expect(mine.roster).toEqual(["100 Fix login", "100@desk Write docs", "200@desk Refactor relay"]);
		expect(other.roster).toEqual(["100 Write docs", "100@len Fix login", "200 Refactor relay"]);
		const status = await len.daemon.call<MeshLinkStatus>(MESH_STATUS_METHOD);
		expect(status.stations).toEqual([{ ...desk.station, instances: 2 }]);
		expect(["hub", "spoke"]).toContain(status.state ?? "");

		await desk.daemon.stop();
		await settle(() => mine.roster.length === 1, "len dropped desk's sessions");
		expect(mine.roster).toEqual(["100 Fix login"]);
		expect((await len.daemon.call<MeshLinkStatus>(MESH_STATUS_METHOD)).stations).toEqual([]);
	});

	it("delivers a message to a session on another workstation and returns that session's own receipt", async () => {
		mine.send({
			t: "send",
			id: "m1",
			toPid: 200,
			toStation: desk.station.id,
			to: "Worker",
			from: "Main",
			body: "status?",
		});
		const delivery = await other.next("deliver");
		expect(delivery).toMatchObject({
			fromPid: 100,
			fromStation: len.station,
			from: "Main",
			to: "Worker",
			body: "status?",
		});

		// Only the session the delivery went to may answer it: a neighbour's receipt is dropped.
		twin.send({ t: "receipt", id: delivery.id, receipt: { to: "Worker", outcome: "failed", error: "forged" } });
		other.send({ t: "receipt", id: delivery.id, receipt: { to: "Worker", outcome: "woken" } });
		expect(await mine.next("receipt")).toEqual({
			t: "receipt",
			id: "m1",
			receipt: { to: "Worker", outcome: "woken" },
		});
	});

	it("fails a send at once when that workstation has no such session, or is not connected", async () => {
		mine.send({ t: "send", id: "m1", toPid: 999, toStation: desk.station.id, to: "Main", from: "Main", body: "x" });
		const absent = (await mine.next("receipt")).receipt;
		expect(absent.outcome).toBe("failed");
		expect(absent.error).toContain("pid 999 on workstation desk");

		mine.send({ t: "send", id: "m2", toPid: 200, toStation: "f".repeat(16), to: "Main", from: "Main", body: "x" });
		const offline = (await mine.next("receipt")).receipt;
		expect(offline.outcome).toBe("failed");
		expect(offline.error).toContain("not connected");
	});

	it("has the session that owns an agent answer a read from another workstation", async () => {
		mine.send({
			t: "read",
			id: "r1",
			toStation: desk.station.id,
			toPid: 200,
			agent: "Worker",
			segments: ["report", "0"],
		});
		const read = await other.next("read");
		expect(read).toMatchObject({ agent: "Worker", segments: ["report", "0"] });

		const result = { ok: true, content: "42", contentType: "application/json", shape: "value" } as const;
		other.send({ t: "read-result", id: read.id, result });
		expect(await mine.next("read-result")).toEqual({ t: "read-result", id: "r1", result });
	});
});
