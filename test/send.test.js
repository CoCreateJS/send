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

for (const [environment, Send, namedInit] of implementations) {
    test(`${environment}: initializes with an injected runtime and defaults to Socket`, async () => {
        let received;
        const runtime = {
            socket: {
                async send(payload) {
                    received = payload;
                    return { ...payload, response: true };
                }
            }
        };
        const send = await Send.init(runtime);
        const payload = { execute: 'db.object.read' };

        assert.equal(typeof send, 'function');
        assert.equal((await send(payload)).response, true);
        assert.equal(received.execute, payload.execute);
        assert.equal(Object.hasOwn(payload, Symbol.for('@cocreate/send.socketDispatch')), false);
    });

    test(`${environment}: Socket recursion marker is not serialized with the payload`, async () => {
        let received;
        const runtime = {
            socket: {
                async send(payload) {
                    received = payload;
                }
            }
        };
        const send = await Send.init(runtime);
        await send({ execute: 'db.object.read' });

        const marker = Symbol.for('@cocreate/send.socketDispatch');
        assert.equal(Object.getOwnPropertyDescriptor(received, marker).enumerable, false);
    });

    test(`${environment}: exposes named init and preserves runtime method context`, async () => {
        let socketContext;
        let fetchContext;
        const runtime = {
            socket: {
                async send() {
                    socketContext = this;
                    return 'socket';
                }
            },
            async fetch() {
                fetchContext = this;
                return jsonResponse({ result: 'http' });
            }
        };
        assert.equal(Send.init, namedInit);
        assert.equal(await namedInit(runtime).then(send => send({ execute: 'db.object.read' })), 'socket');
        assert.equal(socketContext, runtime.socket);

        const send = await Send.init(runtime);
        await send({ execute: 'db.object.read', transport: 'http', host: 'https://api.example.test' });
        assert.equal(fetchContext, runtime);
    });

    test(`${environment}: configured HTTP transport uses the injected Fetch and returns its response`, async () => {
        const expected = {
            execute: 'db.object.read',
            uuid: 'request-1',
            response: true,
            success: true,
            result: { value: 42 }
        };
        let request;
        const runtime = {
            config: {
                transport: 'http',
                ...(environment === 'server' && {
                    host: 'api.example.test',
                    ports: { https: 8443 }
                })
            },
            async fetch(url, options) {
                request = { url, options };
                return jsonResponse(expected);
            }
        };
        const send = await Send.init(runtime);
        const result = await send({
            execute: 'db.object.read',
            uuid: 'request-1',
            response: true,
            token: 'session-token',
            apiKey: 'api-key',
            clientId: 'client-1'
        });

        assert.deepEqual(result, expected);
        assert.equal(
            request.url,
            environment === 'server' ? 'https://api.example.test:8443/' : '/'
        );
        assert.equal(request.options.method, 'POST');
        assert.equal(request.options.headers.Authorization, 'Bearer session-token');
        assert.equal(request.options.headers['X-API-Key'], 'api-key');
        assert.equal(request.options.headers['X-CoCreate-Client-ID'], 'client-1');
        const sentPayload = JSON.parse(request.options.body);
        assert.equal(sentPayload.execute, 'db.object.read');
        assert.equal('token' in sentPayload, false);
        assert.equal('apiKey' in sentPayload, false);
    });

    test(`${environment}: payload transport overrides runtime configuration`, async () => {
        let socketCalls = 0;
        let fetchCalls = 0;
        const runtime = {
            transport: 'socket',
            socket: { async send() { socketCalls++; return 'socket'; } },
            async fetch() { fetchCalls++; return jsonResponse({ result: 'http' }); }
        };
        const send = await Send.init(runtime);

        assert.deepEqual(
            await send({ execute: 'db.object.read', transport: 'http', host: 'https://api.example.test' }),
            { result: 'http' }
        );
        assert.equal(socketCalls, 0);
        assert.equal(fetchCalls, 1);
    });

    test(`${environment}: falls back to the available transport before delivery`, async () => {
        let fetchCalls = 0;
        const fetchOnly = await Send.init({
            host: 'https://api.example.test',
            async fetch() {
                fetchCalls++;
                return jsonResponse({ result: 'http-fallback' });
            }
        });
        assert.deepEqual(
            await fetchOnly({ execute: 'db.object.read', transport: 'socket' }),
            { result: 'http-fallback' }
        );
        assert.equal(fetchCalls, 1);

        let socketCalls = 0;
        const socketOnly = await Send.init({
            socket: {
                async send() {
                    socketCalls++;
                    return 'socket-fallback';
                }
            }
        });
        assert.equal(
            await socketOnly({ execute: 'db.object.read', transport: 'http' }),
            'socket-fallback'
        );
        assert.equal(socketCalls, 1);
    });

    test(`${environment}: resolves runtime capabilities and transport preference at send time`, async () => {
        const runtime = {
            host: 'https://api.example.test',
            config: { transport: 'socket' }
        };
        const send = await Send.init(runtime);
        await assert.rejects(send({ execute: 'db.object.read' }), /available runtime/);

        let fetchCalls = 0;
        runtime.fetch = async function () {
            assert.equal(this, runtime);
            fetchCalls++;
            return jsonResponse({ result: 'http-fallback' });
        };
        assert.deepEqual(await send({ execute: 'db.object.read' }), { result: 'http-fallback' });
        assert.equal(fetchCalls, 1);

        runtime.config.transport = 'http';
        runtime.socket = {
            async send() {
                return 'socket-fallback';
            }
        };
        delete runtime.fetch;
        assert.equal(await send({ execute: 'db.object.read' }), 'socket-fallback');
    });

    test(`${environment}: does not retry through fallback after a delivery failure`, async () => {
        let socketCalls = 0;
        let fetchCalls = 0;
        const send = await Send.init({
            host: 'https://api.example.test',
            socket: {
                async send() {
                    socketCalls++;
                    throw new Error('socket delivery failed');
                }
            },
            async fetch() {
                fetchCalls++;
                throw new Error('HTTP delivery failed');
            }
        });

        await assert.rejects(send({ execute: 'db.object.read', transport: 'socket' }),
            /socket delivery failed/);
        await assert.rejects(send({ execute: 'db.object.read', transport: 'http' }),
            /HTTP delivery failed/);
        assert.equal(socketCalls, 1);
        assert.equal(fetchCalls, 1);
    });

    if (environment === 'client') test('client: Socket selector values pass through without normalization', async () => {
        const selectors = [undefined, '', 'server-1', [], ['server-1', 'server-2']];
        const received = [];
        const send = await Send.init({
            socket: { async send(payload) { received.push(payload); } }
        });

        for (const selector of selectors) {
            await send({
                execute: 'db.object.read',
                server: selector,
                cluster: selector,
                worker: selector,
                client: selector,
                awareness: selector
            });
        }

        for (const payload of received) {
            for (const key of ['server', 'cluster', 'worker', 'client', 'awareness']) {
                assert.deepEqual(payload[key], selectors[received.indexOf(payload)]);
            }
        }
    });

    test(`${environment}: server Socket Client is available as a delivery fallback`, async () => {
        let received;
        const socketClient = {
            async send(payload) {
                assert.equal(this, socketClient);
                received = payload;
                return 'delivered';
            }
        };
        const send = await Send.init({
            socket: { client: socketClient }
        });

        assert.equal(await send({ execute: 'db.object.read' }), 'delivered');
        assert.equal(received.execute, 'db.object.read');
    });

    test(`${environment}: missing capabilities and invalid payloads fail explicitly`, async () => {
        const send = await Send.init({});
        await assert.rejects(send({ execute: 'db.object.read' }), /available runtime/);
        await assert.rejects(
            send({ execute: 'db.object.read', transport: 'http' }),
            /available runtime/
        );
        await assert.rejects(send(null), /payload must be an object/);
        await assert.rejects(Send.init(null), /injected runtime object/);
    });

    test(`${environment}: Socket delegation back into Send is stopped`, async () => {
        let send;
        const runtime = {
            socket: {
                send(payload) {
                    return send(payload);
                }
            }
        };
        send = await Send.init(runtime);

        await assert.rejects(
            send({ execute: 'db.object.read' }),
            /delegated back to @cocreate\/send/
        );
    });
}

test('server: config getter selects HTTP and HTTP errors retain response data', async () => {
    const runtime = {
        config: {
            get(key) {
                return {
                    transport: 'http',
                    host: 'https://api.example.test'
                }[key];
            }
        },
        async fetch() {
            return jsonResponse({ error: 'Operation is not authorized.' }, 403);
        }
    };
    const send = await ServerSend.init(runtime);

    await assert.rejects(send({ execute: 'db.object.read' }), error => {
        assert.equal(error.name, 'SendError');
        assert.equal(error.response.status, 403);
        assert.deepEqual(error.response.data, { error: 'Operation is not authorized.' });
        return true;
    });
});
