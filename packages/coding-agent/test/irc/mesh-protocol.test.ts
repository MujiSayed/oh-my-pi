import { describe, expect, it } from "bun:test";
import { formatPeerAddress, type PeerAddress, parsePeerAddress } from "../../src/irc/mesh-protocol";

describe("mesh peer addresses", () => {
	// An address that fails to parse is taken for a local agent id, so each form has to land on the right side.
	it.each<[string, PeerAddress, string]>([
		["4812", { pid: 4812 }, "4812"],
		["4812/Parent.Child", { pid: 4812, id: "Parent.Child" }, "4812/Parent.Child"],
		["4812@desk", { pid: 4812, station: "desk" }, "4812@desk"],
		// Workstation labels are lowercase; what a person types is folded, the agent id is not.
		["4812@Desk-2/Worker", { pid: 4812, station: "desk-2", id: "Worker" }, "4812@desk-2/Worker"],
	])("reads %s as an instance address and writes it back canonically", (text, address, canonical) => {
		expect(parsePeerAddress(text)).toEqual(address);
		expect(formatPeerAddress(address)).toBe(canonical);
	});

	it.each(["Worker", "Worker@desk", "4812@", "4812@-desk", "4812@desk/", "4812@de sk", `4812@${"a".repeat(33)}`])(
		"leaves %s to the local agent registry",
		text => {
			expect(parsePeerAddress(text)).toBeUndefined();
		},
	);
});
