# CoCreate Send

`@cocreate/send` provides one payload-based communication API for CoCreate clients
and servers. It is initialized with the runtime object and delegates work to its
injected Socket or Fetch capabilities; it has no runtime-module dependencies and
does not access a browser global namespace.

```js
import Send from '@cocreate/send';
import { init } from '@cocreate/send';

server.send = await Send.init(server);
client.send = await init(client);

await server.send({ execute: 'db.object.read' });
await client.send({ execute: 'db.object.read' });
```

## Transport selection

Socket is the default transport. Configure the runtime with `transport: 'http'`
to select HTTP, or override the configured transport on an individual payload:

```js
await client.send({
  execute: 'db.object.read',
  transport: 'http'
});
```

Selection precedence is `payload.transport`, `runtime.config.transport`
(including `runtime.config.get('transport')`), the legacy `runtime.transport`
configuration value, then `'socket'`. Only `'socket'` and `'http'` are currently
supported. A preferred transport is used when available; otherwise Send checks
the other transport before delivery. It does not retry through another
transport after a delivery attempt fails.

Server-side Send resolves cluster, server, worker, client and awareness targets
from the injected DB and Socket capabilities, then delegates local WebSocket
delivery or outbound Socket connections to Socket. It groups and deduplicates
destinations, tracks visited routes, and resolves remote hostnames and worker
ports. Selector semantics are hierarchical: an omitted selector uses the
current routing scope, an empty string selects one eligible destination, a
scalar or populated array selects matching IDs, and an empty array selects all
eligible IDs.

HTTP sends a JSON `POST /` through `runtime.fetch` and uses the same server-side
destination resolution. It can target `payload.host`, `runtime.host`,
`runtime.hostname`, or injected runtime configuration. Client runtimes without
a configured host use the current origin. Bearer tokens, API keys and client
IDs are mapped to the headers consumed by the CoCreate HTTP execution pipeline.
Both transports return remote results when `response: true`.

HTTP transport returns the decoded response body and throws `SendError` for
non-success HTTP statuses. Socket transport returns the injected Socket
capability's result. Runtime capability errors are explicit.

## Routing integration

Client Send keeps infrastructure selectors on the payload and does not perform
privileged discovery. Resolving those selectors on receipt requires the
subsequent integration of Send with the existing Socket and HTTP/Server
execution paths; this package intentionally does not modify those modules.
Until then, client requests that need a specific HTTP destination must provide
a host resolving to that destination. DNS affinity, Socket connection
management and native Fetch behavior remain outside Send.

Provide Socket, Fetch, or both as runtime capabilities. Send resolves the
capabilities at each call, so they may become available after initialization.
This package does not modify existing consumers or runtime repositories.

## Development

```sh
npm test
npm run build
```

The package is not published to npm.
