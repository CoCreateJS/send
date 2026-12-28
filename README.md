# CoCreate Send

`@cocreate/send` is a unified transport orchestration and intelligent routing layer
for client-server and distributed infrastructure communication. It provides one
payload-based API that selects available transports, resolves destinations,
coordinates delivery and applies transport fallback.

Send is the decision-making layer, not a transport implementation. Socket owns
persistent bidirectional connections, server-initiated requests, events and
connection management. HTTP provides request-response communication through
Fetch. Send delegates to these capabilities rather than replacing them. Clients
can use HTTP for outgoing requests while retaining Socket for incoming events.

Send is initialized with a runtime object, has no runtime-module dependencies,
and does not require a browser global runtime namespace.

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

For ordinary requests, selection precedence is `payload.transport`, `runtime.config.transport`
(including `runtime.config.get('transport')`), then `'socket'`. Only `'socket'` and `'http'` are currently
supported. Server-side routing prefers HTTP for external clusters, with Socket
as the alternative. A preferred transport is used when available; otherwise Send checks
the other transport before delivery. It does not retry through another
transport after a delivery attempt fails.

Server-side Send resolves cluster, server, worker, client, native resource-holder
and logical client-subscription destinations from the injected DB and Socket
capabilities, then delegates local WebSocket delivery or outbound Socket
connections to Socket. It groups and deduplicates destinations, tracks visited
routes, and resolves remote hostnames and worker ports. Selector semantics are
hierarchical: an omitted selector uses the
current routing scope, an empty string selects one eligible destination, a
scalar or populated array selects matching IDs, and an empty array selects all
eligible IDs.

HTTP sends a JSON `POST /` through native browser Fetch on the client or
`runtime.fetch` on the server. Server-side routing uses the same destination
resolution for both transports. It can target `payload.host`, `runtime.host`,
`runtime.hostname`, or injected runtime configuration. Client runtimes without
a configured host use the current origin. Bearer tokens, API keys and client
IDs are mapped to the headers consumed by the CoCreate HTTP execution pipeline.
Server-side routed requests collect results when `response: true`; actual
response handling is delegated to the selected transport.

HTTP transport returns the decoded response body and throws `SendError` for
non-success HTTP statuses. Socket transport returns the injected Socket
capability's result. Runtime capability errors are explicit.

## Canonical Awareness discovery

The public discovery method is `server.send.getAwareness(payload)`. It always
queries native holders in `system / awareness / objects`; a caller cannot select
another Awareness collection. The query uses ordinary indexed `db.object.read`
with `limit: 0`, `send: false`, organization/host scope and exact matching of
the canonical logical address dimensions: `storage`, `database`, `array`, and
`object` for a Leaf UUID. Missing dimensions match `$exists: false`. Direct
queries can include explicit `clusterId`, `serverId`, or `workerId` filters;
when omitted, holder discovery is unrestricted. Worker 0 is an explicit value.

For DB envelopes, create operations discover the containing Sprout, reads
resolve the addressed Sprout or Leaf, and updates/deletes use resolved Leaf
UUIDs. Resolved upsert outcomes are sent as their actual create or update
operation; an unresolved raw upsert is not a resolved mutation. Awareness
objects mutations discover their containing Awareness Sprout. Discovery
failures are surfaced to the caller.

Logical client subscriptions are a separate internal query against
`system / awareness / clients`, using the same resource-address rules plus the
executing process identity. Send groups repeated records by `clientId`. Native
holders represent processes; client records represent logical subscriptions.
Equivalent native holder records are deduplicated by destination. A holder
without `workerId` routes to the server's base listener and stays workerless in
the destination envelope; `workerId: 0` remains explicit. Native holder fanout
excludes the source process and does not rediscover native holders at terminal
resolved destinations. Logical client delivery keeps its ordinary client
acknowledgement behavior.

## Routing integration

Client Send keeps infrastructure selectors on the payload and does not perform
privileged discovery. Resolving those selectors on receipt requires the
subsequent integration of Send with the existing Socket and HTTP/Server
execution paths; this package intentionally does not modify those modules.
Until then, client requests that need a specific HTTP destination must provide
a host resolving to that destination. DNS affinity, Socket connection
management and native Fetch behavior remain outside Send.

On the server, provide Socket, Fetch, or both as runtime capabilities. On the
client, native Fetch is available independently of the declarative CoCreate
Fetch module. Send resolves capabilities at each call, so they may become
available after initialization.

General-purpose outgoing calls use `client.send(payload)`. Socket-specific
subscriptions (`socket.on` and `socket.off`) and server-initiated client
requests remain Socket responsibilities. Plain HTTP does not provide an
unsolicited inbound message channel.

## Development

```sh
npm test
npm run build
```

The package is not published to npm.
