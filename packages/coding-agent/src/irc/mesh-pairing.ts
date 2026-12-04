/**
 * Pairing of the user's workstations into one agent mesh (`mesh-protocol.ts`).
 *
 * A pairing code names a relay and carries a random secret; a workstation that
 * holds it is in the mesh. The code has the shape of a `/collab` link
 * (`<id>.<secret>`, or `host/r/<id>.<secret>` on another relay) but is never
 * used as one: the relay room and its AES key are both derived from the secret
 * under mesh-only labels, so a pairing code opens no collab session and a
 * collab link pairs with no mesh.
 *
 * The pairing is stored in the state directory of the daemon's `agents`
 * module: the daemon is one per user and shared by every profile, and so is
 * the workstation's membership. Only that module reads or writes it, through
 * the `mesh.*` calls below.
 */
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { asStrictBytes, isEnoent, isRecord, logger, toError } from "@oh-my-pi/pi-utils";
import {
	encodeBase64Url,
	formatCollabLink,
	generateRoomId,
	parseCollabLink,
	ROOM_ID_BYTES,
	ROOM_KEY_BYTES,
} from "@oh-my-pi/pi-wire";
import { generateRoomKey, importRoomKey } from "../collab/crypto";
import { replaceFileAtomically } from "../utils/atomic-file";
import type { MeshStation } from "./mesh-protocol";

/** `call` methods of the `agents` daemon module; each answers a {@link MeshLinkStatus}. */
export const MESH_STATUS_METHOD = "mesh.status";
/** Params: `{ relay?: string }`. Creates the mesh unless this workstation is already in one. */
export const MESH_PAIR_METHOD = "mesh.pair";
/** Params: `{ code: string }`. */
export const MESH_JOIN_METHOD = "mesh.join";
export const MESH_LEAVE_METHOD = "mesh.leave";
/** Params: `{ name: string }`. */
export const MESH_RENAME_METHOD = "mesh.rename";

/**
 * Where the link to the other workstations stands. `off`: paired, but no omp
 * instance of this workstation is in the agent mesh, so nothing is connected.
 */
export type MeshLinkState = "off" | "connecting" | "hub" | "spoke" | "refused" | "retrying";

/** This workstation's place in its mesh, as the `mesh.*` calls report it. */
export interface MeshLinkStatus {
	/** This workstation under its current address label; absent when it is not paired. */
	station?: MeshStation;
	/** The pairing code another workstation joins with. */
	code?: string;
	/** Relay origin the mesh meets at. */
	relay?: string;
	state?: MeshLinkState;
	/** Why the link is `refused` or `retrying`. */
	error?: string;
	/** The other workstations now connected, with the omp instances each advertises. */
	stations: Array<MeshStation & { instances: number }>;
}

/** What a paired workstation stores. */
export interface MeshCredentials {
	/** Pairing code in canonical form. */
	code: string;
	/** This workstation; `name` as its user set it, before {@link labelStations}. */
	station: MeshStation;
}

/** A pairing code taken apart. */
export interface PairingCode {
	/** Relay origin (`wss://host[:port]`). */
	relay: string;
	/** Public half; salts the derivation. */
	meshId: string;
	secret: Uint8Array;
	/** Canonical text: two spellings of one code compare equal. */
	code: string;
}

const CREDENTIALS_VERSION = 1;
const CREDENTIALS_FILE = "mesh.json";
const ROOM_LABEL = "omp-mesh/room";
const KEY_LABEL = "omp-mesh/key";
const STATION_ID = /^[0-9a-f]{16}$/;
const STATION_NAME_MAX = 32;
/** Characters of a workstation id that tell two same-named workstations apart. */
const STATION_ID_TAG = 4;
const FALLBACK_STATION_NAME = "workstation";

/** A new pairing code for a mesh that meets at `relayUrl`. Throws on a relay URL the relay client would refuse. */
export function createPairingCode(relayUrl: string): string {
	return formatCollabLink(relayUrl, generateRoomId(), generateRoomKey());
}

/** Take `text` apart; throws when it is not a pairing code. */
export function parsePairingCode(text: string): PairingCode {
	const parsed = parseCollabLink(text);
	if ("error" in parsed) throw new Error("Not a mesh pairing code. Copy the one `/collab mesh pair` printed.");
	if (parsed.writeToken) throw new Error("That is a /collab session link, not a mesh pairing code.");
	const relay = parsed.wsUrl.slice(0, -`/r/${parsed.roomId}`.length);
	return {
		relay,
		meshId: parsed.roomId,
		secret: parsed.key,
		code: formatCollabLink(relay, parsed.roomId, parsed.key),
	};
}

/** The relay room every workstation holding `code` meets in, and the key its frames are sealed with. */
export async function resolveMeshRoom(code: string): Promise<{ wsUrl: string; key: CryptoKey }> {
	const { relay, meshId, secret } = parsePairingCode(code);
	const encoder = new TextEncoder();
	const material = await crypto.subtle.importKey("raw", asStrictBytes(secret), "HKDF", false, ["deriveBits"]);
	const derive = async (label: string, bytes: number): Promise<Uint8Array> =>
		new Uint8Array(
			await crypto.subtle.deriveBits(
				{ name: "HKDF", hash: "SHA-256", salt: encoder.encode(meshId), info: encoder.encode(label) },
				material,
				bytes * 8,
			),
		);
	const [roomId, key] = await Promise.all([derive(ROOM_LABEL, ROOM_ID_BYTES), derive(KEY_LABEL, ROOM_KEY_BYTES)]);
	return { wsUrl: `${relay}/r/${encodeBase64Url(roomId)}`, key: await importRoomKey(key) };
}

/**
 * `raw` as an address label (`STATION_NAME_PATTERN`): lowercase letters,
 * digits and inner hyphens. Undefined when nothing usable remains.
 */
export function sanitizeStationName(raw: string): string | undefined {
	const name = raw
		.toLowerCase()
		.replace(/[^a-z0-9]+/g, "-")
		.replace(/^-+/, "")
		.slice(0, STATION_NAME_MAX)
		.replace(/-+$/, "");
	return name || undefined;
}

/** A fresh identity for this machine, named after its hostname. */
export function newStation(): MeshStation {
	return {
		id: Buffer.from(crypto.getRandomValues(new Uint8Array(8))).toString("hex"),
		name: sanitizeStationName(os.hostname().split(".")[0] ?? "") ?? FALLBACK_STATION_NAME,
	};
}

/** A workstation as stored, or as another one announced it; undefined when `value` is not one. */
export function parseStation(value: unknown): MeshStation | undefined {
	if (!isRecord(value) || typeof value.id !== "string" || typeof value.name !== "string") return undefined;
	if (!STATION_ID.test(value.id)) return undefined;
	return { id: value.id, name: value.name.slice(0, 2 * STATION_NAME_MAX) };
}

/**
 * `stations` under their address labels: each one's sanitized name, with the
 * start of its id appended when another shares that name. Every workstation
 * derives the same labels from the same membership.
 */
export function labelStations(stations: readonly MeshStation[]): MeshStation[] {
	const names = stations.map(station => sanitizeStationName(station.name) ?? FALLBACK_STATION_NAME);
	const holders = new Map<string, number>();
	for (const name of names) holders.set(name, (holders.get(name) ?? 0) + 1);
	return stations.map((station, index) => {
		const name = names[index]!;
		if (holders.get(name) === 1) return { id: station.id, name };
		const tag = station.id.slice(0, STATION_ID_TAG);
		return { id: station.id, name: `${name.slice(0, STATION_NAME_MAX - tag.length - 1)}-${tag}` };
	});
}

/** The pairing stored in `stateDir`; undefined when this workstation has none, or it is unusable. */
export async function loadMeshCredentials(stateDir: string): Promise<MeshCredentials | undefined> {
	let stored: unknown;
	try {
		stored = await Bun.file(path.join(stateDir, CREDENTIALS_FILE)).json();
	} catch (error) {
		if (!isEnoent(error))
			logger.warn("Unreadable mesh pairing; treating this workstation as unpaired", {
				error: toError(error).message,
			});
		return undefined;
	}
	if (!isRecord(stored) || stored.v !== CREDENTIALS_VERSION || typeof stored.code !== "string") return undefined;
	const station = parseStation(stored.station);
	if (!station) return undefined;
	try {
		return { code: parsePairingCode(stored.code).code, station };
	} catch {
		return undefined;
	}
}

/** Store `credentials` in `stateDir`, readable by the owner only. */
export async function saveMeshCredentials(stateDir: string, credentials: MeshCredentials): Promise<void> {
	const file = path.join(stateDir, CREDENTIALS_FILE);
	const staged = `${file}.${process.pid}.${crypto.randomUUID()}`;
	const stored = { v: CREDENTIALS_VERSION, code: credentials.code, station: credentials.station };
	// Not `Bun.write`: its `mode` left the new file 0644, and the secret must never be group- or world-readable.
	await fs.writeFile(staged, `${JSON.stringify(stored, null, "\t")}\n`, { mode: 0o600, flag: "wx" });
	try {
		await replaceFileAtomically(staged, file);
	} catch (error) {
		await fs.rm(staged, { force: true });
		throw error;
	}
}

/** Forget the pairing stored in `stateDir`. */
export async function removeMeshCredentials(stateDir: string): Promise<void> {
	await fs.rm(path.join(stateDir, CREDENTIALS_FILE), { force: true });
}
