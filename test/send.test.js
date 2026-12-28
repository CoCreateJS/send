import assert from 'node:assert/strict';
import test from 'node:test';
import ClientSend, { init as initClientSend } from '../src/client.js';
import ServerSend, { init as initServerSend } from '../src/server.js';

const implementations = [
    ['client', ClientSend, initClientSend],
    ['server', ServerSend, initServerSend]
];

function jsonResponse(body, status = 200) {
    return new Response(JSON.stringify(body), {
        status,
        headers: { 'Content-Type': 'application/json' }
    });
}

function createRuntime({ destination, socketSend, fetch, configGet } = {}) {
    const queries = [];
    const runtime = {
        id: 'server-a',
        workerId: 1,
        clusterId: 'cluster-a',
        config: {
            get(key) {
                if (configGet) return configGet(key);
                if (key === 'manager.host') return 'cocreatejs.com';
                if (key === 'ports.workerBase') return 8000;
            }
        },
        db: {
            async execute(request) {
                queries.push(request);
                if (request.storage === 'system' && request.database === 'awareness')
                    return { success: true, object: [] };
                return { success: true, object: [destination || {
                    clientId: 'server-b',
                    serverId: 'server-b',
                    clusterId: 'cluster-b',
                    type: 'server',
                    active: true,
                    workers: [2]
                }] };
            }
        },
        socket: {
            organizations: new Map(),
            client: { send: socketSend }
        },
        fetch
    };
    return { runtime, queries };
}

function requestPayload(properties = {}) {
    return {
        organizationId: 'tenant-a',
        cluster: 'cluster-b',
        server: 'server-b',
        worker: 2,
        request: true,
        execute: 'db.object.read',
        ...properties
    };
}

for (const [environment, Send, namedInit] of implementations) {
    test(`${environment}: initializes with an injected runtime and routes through Socket`, async () => {
        let received;
        const socketClient = {
            async send(payload) {
                assert.equal(this, runtime.socket.client);
                received = payload;
                return { ...payload, response: true };
            }
        };
        const { runtime, queries } = createRuntime({ socketSend: socketClient.send });
        const send = await Send.init(runtime);
        const payload = requestPayload();

        assert.equal(typeof send, 'function');
        assert.equal((await send(payload)).response, true);
        assert.equal(received.execute, payload.execute);
        assert.equal(queries.length, 2);
        assert.equal(queries[0].array, 'objects');
        assert.equal(queries[1].array, 'clients');
        assert.ok(queries.every(query => query.organizationId === 'tenant-a'));
        assert.equal(Object.hasOwn(received, Symbol.for('@cocreate/send.socketDispatch')), false);
    });

    test(`${environment}: named init preserves Socket and Fetch method contexts`, async () => {
        let socketContext;
        let fetchContext;
        const socketClient = {
            async send() {
                socketContext = this;
                return 'socket';
            }
        };
        const { runtime } = createRuntime({
            socketSend: socketClient.send,
            fetch: async function () {
                fetchContext = this;
                return jsonResponse({ result: 'http' });
            }
        });
        assert.equal(Send.init, namedInit);
        assert.equal(await namedInit(runtime).then(send => send(requestPayload())), 'socket');
        assert.equal(socketContext, runtime.socket.client);

        const send = await Send.init(runtime);
        await send(requestPayload({ transport: 'http' }));
        assert.equal(fetchContext, runtime);
    });

    test(`${environment}: explicit HTTP routing uses injected Fetch and returns its response`, async () => {
        let request;
        const response = jsonResponse({ success: true, result: { value: 42 } });
        const { runtime } = createRuntime({
            fetch: async function (url, options) {
                assert.equal(this, runtime);
                request = { url, options };
                return response;
            }
        });
        const send = await Send.init(runtime);
        const result = await send(requestPayload({
            transport: 'http',
            token: 'session-token',
            apiKey: 'api-key'
        }));

        assert.equal(result, response);
        assert.equal(request.url, 'https://server-b.cocreatejs.com:8002/');
        assert.equal(request.options.method, 'POST');
        assert.equal(request.options.headers['Content-Type'], 'application/json');
        const sentPayload = JSON.parse(request.options.body);
        assert.equal(sentPayload.execute, 'db.object.read');
        assert.equal(sentPayload.token, 'session-token');
        assert.equal(sentPayload.apiKey, 'api-key');
    });

    test(`${environment}: payload transport selects HTTP; omitted transport uses Socket`, async () => {
        let socketCalls = 0;
        let fetchCalls = 0;
        const { runtime } = createRuntime({
            socketSend: async () => { socketCalls++; return 'socket'; },
            fetch: async () => { fetchCalls++; return jsonResponse({ result: 'http' }); }
        });
        const send = await Send.init(runtime);

        const httpResponse = await send(requestPayload({ transport: 'http' }));
        assert.equal(httpResponse.status, 200);
        assert.deepEqual(await httpResponse.json(), { result: 'http' });
        assert.equal(await send(requestPayload()), 'socket');
        assert.equal(socketCalls, 1);
        assert.equal(fetchCalls, 1);
    });

    test(`${environment}: selected transport failures do not fall back to another transport`, async () => {
        let socketCalls = 0;
        let fetchCalls = 0;
        const { runtime } = createRuntime({
            socketSend: async () => { socketCalls++; throw new Error('socket delivery failed'); },
            fetch: async () => { fetchCalls++; throw new Error('HTTP delivery failed'); }
        });
        const send = await Send.init(runtime);

        await assert.rejects(send(requestPayload()), /socket delivery failed/);
        await assert.rejects(send(requestPayload({ transport: 'http' })), /HTTP delivery failed/);
        assert.equal(socketCalls, 1);
        assert.equal(fetchCalls, 1);
    });

    test(`${environment}: runtime transport capabilities are used when the selected route executes`, async () => {
        const { runtime } = createRuntime();
        const send = await Send.init(runtime);
        await assert.rejects(send(requestPayload()), TypeError);

        runtime.socket.client.send = async () => 'socket-ready';
        assert.equal(await send(requestPayload()), 'socket-ready');

        await assert.rejects(send(requestPayload({ transport: 'http' })), TypeError);
        runtime.fetch = async () => jsonResponse({ result: 'http-ready' });
        const httpResponse = await send(requestPayload({ transport: 'http' }));
        assert.equal(httpResponse.status, 200);
        assert.deepEqual(await httpResponse.json(), { result: 'http-ready' });
    });

    if (environment === 'client') test('client: explicit client selector uses organization-scoped query results', async () => {
        let received;
        const destination = {
            clientId: 'client-1', serverId: 'server-b', clusterId: 'cluster-b',
            workerId: 2, workers: [2]
        };
        const { runtime, queries } = createRuntime({
            destination,
            socketSend: async payload => { received = payload; return payload; }
        });
        const send = await Send.init(runtime);

        await send(requestPayload({ client: 'client-1' }));

        const clientQuery = queries.find(query => query.array === 'clients');
        assert.equal(clientQuery.organizationId, 'tenant-a');
        assert.deepEqual(clientQuery.filter.query.clientId, 'client-1');
        assert.equal(received.client, 'client-1');
        assert.equal(received.server, 'server-b');
        assert.equal(received.cluster, 'cluster-b');
        assert.equal(received.worker, 2);
    });

    test(`${environment}: server Socket Client delivers to queried peer destinations`, async () => {
        let received;
        const socketClient = {
            async send(payload) {
                assert.equal(this, runtime.socket.client);
                received = payload;
                return 'delivered';
            }
        };
        const { runtime } = createRuntime({ socketSend: socketClient.send });
        const send = await Send.init(runtime);

        assert.equal(await send(requestPayload()), 'delivered');
        assert.equal(received.execute, 'db.object.read');
        assert.equal(received.host, 'server-b.cocreatejs.com:8002');
    });

    test(`${environment}: missing route capabilities and invalid payloads fail explicitly`, async () => {
        const { runtime } = createRuntime();
        const send = await Send.init(runtime);
        await assert.rejects(send(requestPayload()), TypeError);
        await assert.rejects(send(requestPayload({ transport: 'http' })), TypeError);
        await assert.rejects(send(null), /payload must be an object/);
        await assert.rejects(Send.init(null), /injected runtime object/);
    });
}

test('server: Config provides the peer hostname and Fetch response data passes through', async () => {
    let request;
    const { runtime, queries } = createRuntime({
        configGet: key => key === 'manager.host' ? 'cocreatejs.com' : key === 'ports.workerBase' ? 8000 : undefined,
        fetch: async (url, options) => {
            request = { url, options };
            return jsonResponse({ error: 'Operation is not authorized.' }, 403);
        }
    });
    const send = await ServerSend.init(runtime);

    const response = await send(requestPayload({ transport: 'http' }));
    assert.ok(queries.every(query => query.organizationId === 'tenant-a'));
    assert.equal(request.url, 'https://server-b.cocreatejs.com:8002/');
    assert.equal(response.status, 403);
    assert.deepEqual(await response.json(), { error: 'Operation is not authorized.' });
});
