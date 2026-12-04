/**
 * A daemon whose one module unit runs in this process behind in-memory
 * tunnels, for module contract tests: every `attach` is one simulated
 * process's tunnel. Real-daemon cases use `daemon-harness.ts` instead.
 */
import type { DaemonModule, ModuleClient, ModuleContext, ModuleTunnel, ModuleUnit } from "../../src/daemon/module";
import type { DaemonTunnel, DaemonWelcome, OpenRequest, OpenResult, UnitSnapshot } from "../../src/daemon/protocol";

const CLIENT: ModuleClient = { connectionId: "opener", pid: process.pid, build: "test" };
const SNAPSHOT = { id: "local-unit" } as UnitSnapshot;

/** One macrotask: every queued tunnel delivery and its continuations have run. */
export const delivered = (): Promise<void> => Bun.sleep(0);

/** An in-memory tunnel to `unit`; returns the client's end. */
function attachTunnel(unit: ModuleUnit, client: ModuleClient): DaemonTunnel {
	const encoder = new TextEncoder();
	let toUnit: ((chunk: Uint8Array) => void) | undefined;
	let toClient: ((chunk: Uint8Array) => void) | undefined;
	let unitClosed: (() => void) | undefined;
	let clientClosed: ((reason: string | null) => void) | undefined;
	let open = true;
	const close = (): void => {
		if (!open) return;
		open = false;
		unitClosed?.();
		clientClosed?.(null);
	};
	// Asynchronous like a socket: a reply never arrives inside the send that caused it.
	const deliver = (sink: () => ((chunk: Uint8Array) => void) | undefined, data: string | Uint8Array): boolean => {
		const chunk = typeof data === "string" ? encoder.encode(data) : data;
		queueMicrotask(() => {
			if (open) sink()?.(chunk);
		});
		return true;
	};
	const unitEnd: ModuleTunnel = {
		client,
		send: data => deliver(() => toClient, data),
		drained: () => Promise.resolve(),
		start(onData, onClose) {
			toUnit = onData;
			unitClosed = onClose;
		},
		close,
	};
	void unit.attach(unitEnd, undefined);
	return {
		unit: SNAPSHOT,
		send: data => deliver(() => toUnit, data),
		drained: () => Promise.resolve(),
		start(onData, onClose) {
			toClient = onData;
			clientClosed = onClose;
		},
		close,
		ref() {},
		unref() {},
	};
}

/**
 * Serves `module`'s unit in this process; `open` starts a new unit once the last one was stopped.
 * Of the core services a module may use, it offers the state directory (when given one) and the
 * lookup of its own live unit; a module that needs the rest belongs behind `daemon-harness.ts`.
 */
export class LocalModuleDaemon {
	readonly welcome: DaemonWelcome;
	/** Client ends, in attach order. */
	readonly tunnels: DaemonTunnel[] = [];
	/** The live unit; a promise so concurrent opens share one. */
	#unit: Promise<ModuleUnit> | undefined;
	/** {@link #unit} once opened, for the module's own synchronous lookup. */
	#live: ModuleUnit | undefined;
	readonly #context: ModuleContext;

	constructor(
		readonly module: DaemonModule,
		stateDir?: string,
	) {
		this.welcome = {
			v: 1,
			daemon: { pid: process.pid, build: "test", startedAt: 0 },
			caps: { [module.kind]: module.version },
		};
		// Only the services named above; a module that reaches for another fails loudly on `undefined`.
		this.#context = { stateDir, unit: () => this.#live } as unknown as ModuleContext;
	}

	async open(request: OpenRequest): Promise<OpenResult> {
		const created = this.#unit === undefined;
		this.#unit ??= Promise.resolve(
			this.module.open(this.#context, {
				unitId: SNAPSHOT.id,
				scope: request.scope,
				key: request.key,
				params: undefined,
				client: CLIENT,
			}),
		);
		this.#live = await this.#unit;
		return { unit: SNAPSHOT, lease: `lease-${this.tunnels.length}`, created };
	}

	async release(): Promise<void> {}

	attach(): Promise<DaemonTunnel> {
		return this.attachAs(process.pid);
	}

	/** Attach as the simulated process `pid`, for modules that tell their clients apart by it. */
	async attachAs(pid: number): Promise<DaemonTunnel> {
		if (!this.#unit) throw new Error("attach before open");
		const tunnel = attachTunnel(await this.#unit, {
			connectionId: `tunnel-${this.tunnels.length}`,
			pid,
			build: "test",
		});
		this.tunnels.push(tunnel);
		return tunnel;
	}

	/** The module's `call` op, without naming a unit. */
	call<T>(method: string, params?: unknown): Promise<T> {
		if (!this.module.call) throw new Error(`module ${this.module.kind} serves no calls`);
		return this.module.call(this.#context, method, params, CLIENT, undefined) as Promise<T>;
	}

	onReconnect(): () => void {
		return () => {};
	}

	/** The daemon stops the unit (shutdown, upgrade): every tunnel closes. */
	async stop(): Promise<void> {
		const unit = this.#unit;
		this.#unit = undefined;
		this.#live = undefined;
		await (await unit)?.stop("test");
	}
}
