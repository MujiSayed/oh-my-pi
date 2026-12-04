import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { TempDir } from "@oh-my-pi/pi-utils";
import { openText, sealText } from "@oh-my-pi/pi-utils/aes-gcm";
import { formatCollabLink } from "@oh-my-pi/pi-wire";
import { generateRoomKey, generateWriteToken, importRoomKey } from "../../src/collab/crypto";
import {
	createPairingCode,
	labelStations,
	loadMeshCredentials,
	type MeshCredentials,
	parsePairingCode,
	removeMeshCredentials,
	resolveMeshRoom,
	sanitizeStationName,
	saveMeshCredentials,
} from "../../src/irc/mesh-pairing";

const LEN = { id: "0123456789abcdef", name: "len" };
const DESK = { id: "fedcba9876543210", name: "desk" };

describe("mesh pairing code", () => {
	it("reads the same mesh from every spelling of a code, on the relay the code names", () => {
		const local = parsePairingCode(createPairingCode("ws://localhost:7475"));
		expect(local.relay).toBe("ws://localhost:7475");
		expect(parsePairingCode(`  ${local.code}\n`).code).toBe(local.code);

		// The default relay is left out of the code; a browser deep link spells it out again.
		const hosted = parsePairingCode(createPairingCode("wss://my.omp.sh"));
		expect(hosted.relay).toBe("wss://my.omp.sh");
		expect(hosted.code).not.toContain("my.omp.sh");
		expect(parsePairingCode(`https://my.omp.sh/#${hosted.code}`).code).toBe(hosted.code);
	});

	it("meets in a room and under a key that a /collab link with the same secret would not use", async () => {
		const code = createPairingCode("wss://relay.example");
		const { meshId, secret } = parsePairingCode(code);
		const room = await resolveMeshRoom(code);
		expect((await resolveMeshRoom(code)).wsUrl).toBe(room.wsUrl);
		expect(room.wsUrl.startsWith("wss://relay.example/r/")).toBe(true);
		// `/join <code>` would ask for the room named by the code's public half, sealed with its raw secret.
		expect(room.wsUrl).not.toContain(meshId);
		const sealed = await sealText(room.key, "roster");
		expect(await openText(room.key, sealed)).toBe("roster");
		await expect(openText(await importRoomKey(secret), sealed)).rejects.toThrow();
	});

	it("refuses text that is not a pairing code, and a /collab control link by name", () => {
		expect(() => parsePairingCode("hello")).toThrow("Not a mesh pairing code");
		const control = formatCollabLink(
			"wss://my.omp.sh",
			"mgAYTZwEnpRQtca0CTgn-Q",
			generateRoomKey(),
			generateWriteToken(),
		);
		expect(() => parsePairingCode(control)).toThrow("/collab session link");
	});
});

describe("workstation names", () => {
	it.each([
		["Len's MacBook-Pro", "len-s-macbook-pro"],
		["  desk  ", "desk"],
		["--Über_Box--", "ber-box"],
		["a".repeat(40), "a".repeat(32)],
	])("turns %j into the address label %s", (raw, label) => {
		expect(sanitizeStationName(raw)).toBe(label);
	});

	it("has no label for a name without a letter or digit", () => {
		expect(sanitizeStationName(" -_. ")).toBeUndefined();
	});

	it("keeps unique names and tells workstations that share one apart by their ids", () => {
		const twin = { id: "abcd000000000000", name: "Len" };
		expect(labelStations([LEN, DESK])).toEqual([LEN, DESK]);
		expect(labelStations([LEN, DESK, twin])).toEqual([
			{ id: LEN.id, name: "len-0123" },
			DESK,
			{ id: twin.id, name: "len-abcd" },
		]);
		// A name that sanitizes to nothing still yields an address.
		expect(labelStations([{ id: LEN.id, name: "???" }])[0]!.name).toBe("workstation");
	});
});

describe("stored pairing", () => {
	const dirs: TempDir[] = [];
	const stateDir = (): string => {
		const dir = TempDir.createSync("@omp-mesh-pairing-");
		dirs.push(dir);
		return dir.path();
	};
	afterEach(() => {
		for (const dir of dirs.splice(0)) dir.removeSync();
	});

	it("survives a reload, readable by its owner only, until the workstation leaves", async () => {
		const dir = stateDir();
		const credentials: MeshCredentials = { code: createPairingCode("ws://localhost:7475"), station: LEN };
		expect(await loadMeshCredentials(dir)).toBeUndefined();

		await saveMeshCredentials(dir, credentials);
		expect(await loadMeshCredentials(dir)).toEqual(credentials);
		const [file, ...others] = await fs.readdir(dir);
		expect(others).toEqual([]);
		if (process.platform !== "win32") expect((await fs.stat(path.join(dir, file!))).mode & 0o777).toBe(0o600);

		await saveMeshCredentials(dir, { ...credentials, station: DESK });
		expect((await loadMeshCredentials(dir))?.station).toEqual(DESK);

		await removeMeshCredentials(dir);
		expect(await loadMeshCredentials(dir)).toBeUndefined();
	});

	it("treats a pairing it cannot use as none", async () => {
		const dir = stateDir();
		await saveMeshCredentials(dir, { code: "not-a-code", station: LEN });
		expect(await loadMeshCredentials(dir)).toBeUndefined();
		await saveMeshCredentials(dir, {
			code: createPairingCode("ws://localhost:7475"),
			station: { id: "LEN", name: "len" },
		});
		expect(await loadMeshCredentials(dir)).toBeUndefined();
	});
});
