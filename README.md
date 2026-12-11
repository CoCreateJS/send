# CoCreate Send

`@cocreate/send` provides one payload-based communication API for CoCreate clients
and servers. It is initialized with the runtime object and delegates work to its
injected Socket or Fetch capabilities; it has no runtime-module dependencies and
does not access a browser global namespace.

```js
import Send from '@cocreate/send';

server.send = await Send.init(server);
client.send = await Send.init(client);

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

Selection precedence is `payload.transport`, `runtime.transport` or
`runtime.config.transport` (including `runtime.config.get('transport')`), then
`'socket'`. Only `'socket'` and `'http'` are currently supported.

Socket payloads are passed through to `runtime.socket.send` (or, on a server,
`runtime.socket.client.send`) without changing selectors. Existing Socket
capabilities retain routing, awareness, response and outbound-client behavior.
HTTP sends a JSON `POST /` through `runtime.fetch`; it can target
`payload.host`, `runtime.host`, `runtime.hostname`, or the injected runtime
configuration. Client runtimes without a configured host use the current origin.
Bearer tokens, API keys and client IDs are mapped to the headers consumed by the
CoCreate HTTP execution pipeline.

HTTP transport returns the decoded response body and throws `SendError` for
non-success HTTP statuses. Socket transport returns the injected Socket
capability's result. Runtime capability errors are explicit.

## Routing integration

Socket transport preserves existing routing semantics for `server`, `cluster`,
`worker`, `client` and `awareness` selectors by delegating to Socket. The current
HTTP handler accepts an execution payload and runs its native HTTP pipeline, but
does not provide equivalent distributed selector resolution or Socket's
awareness-based destination resolution. HTTP requests targeting a different
server therefore need a host that resolves to that server; full parity requires
future integration in the existing HTTP/Server/Socket modules. DNS affinity,
Socket connection management and native Fetch behavior remain outside Send.

Install and initialize Fetch and Socket on the runtime separately when the
selected transport needs them. This package does not modify existing consumers
or runtime repositories.

## Development

```sh
npm test
npm run build
```

The package is not published to npm.
