import type { Pool } from "pg";

/** A pool whose connections answer every statement with the rows `answer` returns, or its error */
export function mockPool(
	answer: () => unknown[] | Promise<unknown[]> = () => [],
	/** Told whether a connection is closed as it is given back */
	release: (isClosed?: boolean) => void = () => {},
): Pool {
	const client = {
		// Nothing listens there: where a cancel request goes
		host: "127.0.0.1",
		port: 1,
		connection: { stream: { destroy: () => {} } },
		query: async () => ({ rows: await answer() }),
		on: () => {},
		off: () => {},
		release,
	};
	const pool = {
		options: {},
		connect: async () => client,
		on: () => {},
		listenerCount: () => 1,
		listeners: () => [],
		end: async () => {},
	};
	return pool as unknown as Pool;
}
