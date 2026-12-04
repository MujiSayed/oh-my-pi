/**
 * `agent://` addresses that name a session on a paired workstation (`<pid>@<workstation>`), against a
 * stand-in for the mesh link: what the handler lists, where a read is asked, and where a message goes.
 */
import { afterEach, expect, it, vi } from "bun:test";
import { Settings } from "../../src/config/settings";
import { AgentProtocolHandler } from "../../src/internal-urls/agent-protocol";
import { parseInternalUrl } from "../../src/internal-urls/parse";
import { IrcBus } from "../../src/irc/bus";
import type { IrcDeliveryReceipt } from "../../src/irc/irc-types";
import * as meshModule from "../../src/irc/mesh";
import type { AgentMesh } from "../../src/irc/mesh-link";
import type { MeshPeer, MeshReadResult, PeerAddress } from "../../src/irc/mesh-protocol";
import { AgentRegistry } from "../../src/registry/agent-registry";

const DESK = { id: "fedcba9876543210", name: "desk" };
/** A clone of this project on workstation `desk`. */
const CLONE: MeshPeer = {
	pid: 4812,
	station: DESK,
	project: "/Users/me/app",
	repo: "github.com/me/app",
	cwd: "/Users/me/app",
	sessionFile: "/Users/me/.omp/sessions/desk.jsonl",
	sessionId: "session-desk",
	status: "idle",
	agents: [],
	title: "Clone",
};

interface MeshStandIn {
	read?: (to: PeerAddress, segments: string[]) => Promise<MeshReadResult>;
	send?: (to: PeerAddress, from: string, body: string) => Promise<IrcDeliveryReceipt>;
}

/** Workstation `len`, paired with `desk`, which runs {@link CLONE}. */
function pairWithDesk(standIn: MeshStandIn = {}): void {
	const mesh = {
		station: { id: "0123456789abcdef", name: "len" },
		peers: () => [CLONE],
		sameProject: () => true,
		localize: (address: PeerAddress) => address,
		peer: (address: PeerAddress) => (address.station === "desk" && address.pid === CLONE.pid ? CLONE : undefined),
		label: (address: PeerAddress) => `Clone/${address.id} @desk`,
		...standIn,
	};
	vi.spyOn(meshModule, "agentMesh").mockReturnValue(mesh as unknown as AgentMesh);
}

const handler = new AgentProtocolHandler();
const context = { settings: Settings.isolated({}) };

afterEach(() => {
	vi.restoreAllMocks();
	AgentRegistry.resetGlobalForTests();
	IrcBus.resetGlobalForTests();
});

it("lists a session on another workstation under an address that names the workstation", async () => {
	pairWithDesk();
	const roster = await handler.resolve(parseInternalUrl("agent://peers"), context);
	expect(roster.content).toContain("- agent://4812@desk (idle): Clone");
	// Its session file is a path on that machine: the roster names the session, not a file to open here.
	expect(roster.content).toContain("session session-desk");
	expect(roster.content).not.toContain(CLONE.sessionFile!);
	expect(roster.notes).toEqual([`This instance: ${process.pid} on workstation len`]);

	const listed = JSON.parse((await handler.resolve(parseInternalUrl("agent://peers?json"), context)).content);
	expect(listed).toMatchObject([{ pid: 4812, workstation: "desk", repo: "github.com/me/app" }]);
});

it("reads agent://<pid>@<workstation>/<id>/<json-path> by asking the session that owns the agent", async () => {
	const asked: Array<[PeerAddress, string[]]> = [];
	pairWithDesk({
		read: async (to, segments) => {
			asked.push([to, segments]);
			if (to.id !== "Worker") return { ok: false, error: "Read timed out." };
			return {
				ok: true,
				content: "42",
				contentType: "application/json",
				shape: "value",
				notes: ["Extracted: /report/0"],
			};
		},
	});

	const value = await handler.resolve(parseInternalUrl("agent://4812@Desk/Worker/report/0"), context);
	expect(asked).toEqual([[{ pid: 4812, station: "desk", id: "Worker" }, ["report", "0"]]]);
	expect(value).toMatchObject({ content: "42", contentType: "application/json", shape: "value" });
	expect(value.notes?.at(-1)).toBe("Extracted: /report/0");

	// The owner's failure is the read's failure, and a workstation that is not there is said to be so.
	await expect(handler.resolve(parseInternalUrl("agent://4812@desk"), context)).rejects.toThrow("Read timed out.");
	await expect(handler.resolve(parseInternalUrl("agent://1@mini"), context)).rejects.toThrow("workstation mini");
});

it("sends a write to agent://<pid>@<workstation>/<id> through the mesh, to that agent of that session", async () => {
	const sent: Array<[PeerAddress, string, string]> = [];
	pairWithDesk({
		send: async (to, from, body) => {
			sent.push([to, from, body]);
			return { to: "4812@desk/Worker", outcome: "woken" };
		},
	});
	const registry = AgentRegistry.global();
	registry.register({ id: "Main", displayName: "Main", kind: "main", session: null });
	const session = { settings: context.settings, agentRegistry: registry, getAgentId: () => "Main", taskDepth: 0 };

	const result = await handler.write(parseInternalUrl("agent://4812@desk/Worker"), "status?", {
		session,
	} as never);
	expect(sent).toEqual([[{ pid: 4812, station: "desk", id: "Worker" }, "Main", "status?"]]);
	expect(result.isError).toBe(false);
	expect(result.details).toMatchObject({ message: { to: "4812@desk/Worker", toLabel: "Clone/Worker @desk" } });
});
