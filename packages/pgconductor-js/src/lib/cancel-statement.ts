import type { Socket } from "node:net";
import pg, { type PoolClient } from "pg";

// What pg has, but its types leave out
type Backend = {
	processID: number;
	secretKey: number;
	ssl: pg.ClientConfig["ssl"];
	sslNegotiation: pg.ClientConfig["sslnegotiation"];
};
type CancelConnection = {
	stream: Socket;
	connect(portOrPath: number | string, host?: string): void;
	requestSsl(): void;
	cancel(processId: number, secretKey: number): void;
};

const TIMEOUT_MS = 5_000;

/**
 * Asks Postgres to cancel what `client` runs, over a connection of its own, as the protocol wants
 * it; pg can only do so without TLS. Best effort: nobody waits for it, and the statement may end
 * first. The request can also reach the client's next statement, so close the client.
 */
export function cancelStatement(client: PoolClient): void {
	const { processID, secretKey, ssl, sslNegotiation } = client as unknown as Backend;
	const connection = new pg.Connection({ ssl, sslNegotiation } as pg.ConnectionConfig);
	const { stream } = connection as unknown as CancelConnection;
	const request = connection as unknown as CancelConnection;
	const send = () => request.cancel(processID, secretKey);
	connection.on("error", () => stream.destroy());
	connection.on("sslconnect", send);
	connection.on("connect", () => {
		if (!ssl) send();
		// With `direct`, TLS starts by itself
		else if (sslNegotiation !== "direct") request.requestSsl();
	});
	stream.setTimeout(TIMEOUT_MS, () => stream.destroy());
	if (client.host.startsWith("/")) request.connect(`${client.host}/.s.PGSQL.${client.port}`);
	else request.connect(client.port, client.host);
}
