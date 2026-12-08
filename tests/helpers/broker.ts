import net from 'node:net';
import { Aedes, type AuthenticateError, type Client, type Subscription } from 'aedes';

/** A real MQTT broker (aedes) running in-process on a TCP port, for integration tests. */
export interface TestBroker {
  port: number;
  url: string;
  aedes: Aedes;
  subscribeEvents: Array<{ clientId: string; topics: string[] }>;
  connectedClients: string[];
  close(): Promise<void>;
}

export interface BrokerOptions {
  port?: number;
  /** When set, only these credentials are accepted. */
  credentials?: { username: string; password: string };
}

export async function startBroker(opts: BrokerOptions = {}): Promise<TestBroker> {
  const subscribeEvents: TestBroker['subscribeEvents'] = [];
  const connectedClients: string[] = [];
  const aedes = await Aedes.createBroker({
    authenticate: (_client: Client, username: Readonly<string | undefined>, password: Readonly<Buffer | undefined>, done) => {
      if (!opts.credentials) return done(null, true);
      const ok = username === opts.credentials.username && password?.toString() === opts.credentials.password;
      if (ok) return done(null, true);
      const err = new Error('Bad username or password') as AuthenticateError;
      err.returnCode = 4;
      return done(err, false);
    },
  });
  aedes.on('subscribe', (subs: Subscription[], client: Client) => {
    subscribeEvents.push({ clientId: client?.id, topics: subs.map((s) => s.topic) });
  });
  aedes.on('client', (client: Client) => connectedClients.push(client.id));
  const server = net.createServer(aedes.handle);
  const sockets = new Set<net.Socket>();
  server.on('connection', (s) => {
    sockets.add(s);
    s.on('close', () => sockets.delete(s));
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(opts.port ?? 0, '127.0.0.1', () => resolve());
  });
  const port = (server.address() as net.AddressInfo).port;
  return {
    port,
    url: `mqtt://127.0.0.1:${port}`,
    aedes,
    subscribeEvents,
    connectedClients,
    async close() {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await new Promise<void>((resolve) => aedes.close(() => resolve()));
    },
  };
}
