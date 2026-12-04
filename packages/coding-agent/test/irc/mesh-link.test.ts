/**
 * The session side of the mesh (`AgentMesh`) on one paired workstation, against raw sessions on
 * another (see test/fixtures/mesh-workstations.ts): what it lists, sends, reads and answers.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "bun:test";
import type { VcsGitRepo } from "@oh-my-pi/pi-natives";
import * as vcs from "@oh-my-pi/pi-natives/vcs";
import { Settings } from "../../src/config/settings";
import { IrcBus } from "../../src/irc/bus";
import type { IrcMessage } from "../../src/irc/irc-types";
import { AgentMesh } from "../../src/irc/mesh-link";
import { formatPeerAddress, parsePeerAddress } from "../../src/irc/mesh-protocol";
import { AgentRegistry } from "../../src/registry/agent-registry";
import type { AgentSession } from "../../src/session/agent-session";
import type { AgentSessionHandle } from "../../src/session/agent-session-handle";
import { MeshLab, type RawSession, settle, type Workstation } from "../fixtures/mesh-workstations";

describe("AgentMesh across paired workstations", () => {
	let lab: MeshLab;
	let len: Workstation;
	let desk: Workstation;
	let mesh: AgentMesh;
	/** On desk: a session in a clone of this project that happens to have this process's pid, and one elsewhere. */
	let clone: RawSession;
	let elsewhere: RawSession;
	/** What reached this session's main agent. */
	let inbox: IrcMessage[];

	beforeEach(async () => {
		lab = new MeshLab();
		len = await lab.workstation("len");
		desk = await lab.workstation("desk");
		vi.spyOn(vcs, "git").mockReturnValue({
			remoteUrl: async () => "git@github.com:me/app.git",
		} as unknown as VcsGitRepo);
		inbox = [];
		AgentRegistry.global().register({
			id: "Main",
			displayName: "Main",
			kind: "main",
			status: "idle",
			session: {
				messages: [{ role: "assistant", content: [{ type: "text", text: "All tests pass." }] }],
				deliverIrcMessage: async (message: IrcMessage) => {
					inbox.push(message);
					return "woken";
				},
			} as unknown as AgentSessionHandle,
		});
		const session = {
			sessionManager: {
				onSessionNameChanged: () => () => {},
				onLocationChanged: () => () => {},
				getSessionFile: () => undefined,
				getSessionId: () => "session-len",
				getCwd: () => process.cwd(),
				getSessionName: () => "Fix login",
			},
			registerSessionChangeCallback: () => () => {},
			settings: Settings.isolated({}),
		} as unknown as AgentSession;
		mesh = new AgentMesh(process.cwd(), session, async () => len.daemon);
		clone = await desk.session(process.pid, "Write docs", { project: "C:\\src\\app", repo: "github.com/me/app" });
		elsewhere = await desk.session(4242, "Other repo", { repo: "github.com/me/other" });
		await settle(
			() => mesh.peers({ allProjects: true }).length === 2 && clone.roster.length === 3,
			"the rosters crossed",
		);
	});

	afterEach(async () => {
		mesh.stop();
		await lab.dispose();
		AgentRegistry.resetGlobalForTests();
		IrcBus.resetGlobalForTests();
		vi.restoreAllMocks();
	});

	const addresses = (allProjects: boolean): string[] =>
		mesh
			.peers({ allProjects })
			.map(peer => formatPeerAddress({ pid: peer.pid, station: peer.station?.name }))
			.sort();

	it("counts a session on another workstation as this project's when it works on the same repository", () => {
		// Its path differs and its pid is this process's own: neither hides it, nor makes it this session.
		expect(addresses(false)).toEqual([`${process.pid}@desk`]);
		expect(addresses(true)).toEqual([`4242@desk`, `${process.pid}@desk`].sort());
		expect(clone.roster).toContain(`${process.pid}@len Fix login`);
	});

	it("sends to <pid>@<workstation> and reports the recipient's receipt under that address", async () => {
		const sent = mesh.send({ pid: 4242, station: "desk", id: "Worker" }, "Main", "status?");
		const delivery = await elsewhere.next("deliver");
		expect(delivery).toMatchObject({ fromPid: process.pid, fromStation: len.station, to: "Worker", body: "status?" });
		elsewhere.send({ t: "receipt", id: delivery.id, receipt: { to: "Worker", outcome: "woken" } });
		expect(await sent).toEqual({ to: "4242@desk/Worker", outcome: "woken" });

		const nowhere = await mesh.send({ pid: 4242, station: "mini" }, "Main", "anyone?");
		expect(nowhere).toMatchObject({ to: "4242@mini", outcome: "failed" });
	});

	it("hands a message from another workstation to the local agent under an address a reply reaches", async () => {
		elsewhere.send({
			t: "send",
			id: "m1",
			toPid: process.pid,
			toStation: len.station.id,
			to: "Main",
			from: "Worker",
			body: "ping",
		});
		expect((await elsewhere.next("receipt")).receipt).toEqual({ to: "Main", outcome: "woken" });
		expect(inbox).toHaveLength(1);
		expect(inbox[0]).toMatchObject({ from: "4242@desk/Worker", fromLabel: "Other repo/Worker @desk", body: "ping" });

		// `agent://<from>` is where the agent is told to answer: it has to name that sender.
		const reply = mesh.send(parsePeerAddress(inbox[0]!.from)!, "Main", "pong");
		expect(await elsewhere.next("deliver")).toMatchObject({ to: "Worker", body: "pong" });
		mesh.stop();
		expect((await reply).outcome).toBe("failed");
	});

	it("reads an agent of a session on another workstation by asking that session", async () => {
		const read = mesh.read({ pid: 4242, station: "desk", id: "Worker" }, ["report"]);
		const asked = await elsewhere.next("read");
		expect(asked).toMatchObject({ agent: "Worker", segments: ["report"] });
		const result = { ok: true, content: "done", contentType: "text/markdown" } as const;
		elsewhere.send({ t: "read-result", id: asked.id, result });
		expect(await read).toEqual(result);

		// A session on this machine is read from its files, never through the mesh.
		expect(await mesh.read({ pid: 4242 }, [])).toMatchObject({ ok: false });
	});

	it("answers a read from another workstation with what its own agent:// read resolves", async () => {
		const ask = (id: string, agent?: string): void =>
			elsewhere.send({
				t: "read",
				id,
				toStation: len.station.id,
				toPid: process.pid,
				...(agent ? { agent } : {}),
				segments: [],
			});

		ask("main");
		const main = (await elsewhere.next("read-result")).result;
		expect(main.ok && main.content).toContain("All tests pass.");

		// Another instance's address is not an agent of this session: it is not read on the asker's behalf.
		ask("proxy", "4242");
		const proxied = (await elsewhere.next("read-result")).result;
		expect(!proxied.ok && proxied.error).toContain("Not an agent of this instance");
	});
});
