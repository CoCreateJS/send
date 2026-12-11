import assert from 'node:assert/strict';
import test from 'node:test';
import ClientSend from '../src/client.js';
import ServerSend from '../src/server.js';
import { resolveDestinations, resolveEndpoint } from '../src/core/routing.js';

const serverRecords = [
    { clientId: 's1w0', type: 'server', active: true, serverId: 's1', clusterId: 'c1', workerId: 0, workerHttpsPort: 8000, host: 'example.test' },
    { clientId: 's1w1', type: 'server', active: true, serverId: 's1', clusterId: 'c1', workerId: 1, workerHttpsPort: 8001, host: 'example.test' },
    { clientId: 's2w0', type: 'server', active: true, serverId: 's2', clusterId: 'c1', workerId: 0, workerHttpsPort: 8000, host: 'example.test' },
    { clientId: 's2w1', type: 'server', active: true, serverId: 's2', clusterId: 'c1', workerId: 1, workerHttpsPort: 8001, host: 'example.test' },
    { clientId: 's3w0', type: 'server', active: true, serverId: 's3', clusterId: 'c2', workerId: 0, workerHttpsPort: 8000, host: 'example.test' },
    { clientId: 's3w1', type: 'server', active: true, serverId: 's3', clusterId: 'c2', workerId: 1, workerHttpsPort: 8001, host: 'example.test' }
];

function fixture({ records = serverRecords, awareness = [], transport = 'socket' } = {}) {
    const calls = [];
    const runtime = {
        id: 's1',
        workerId: 1,
        clusterId: 'c1',
        host: 'example.test',
        config: { transport, ports: { workerBase: 8000 } },
        db: {
            async execute(request, options) {
                calls.push({ request, options });
                return {
                    success: true,
                    object: request.array === 'awareness' ? awareness : records
                };
            }
        },
        socket: {
            serverId: 's1',
            workerId: 1,
            awareness: new Map(),
            organizations: new Map(),
            async send(payload) {
                calls.push({ socketPayload: payload });
                return { execute: payload.execute, response: true, result: 'local-result' };
            },
            client: {
                async send(payload) {
                    calls.push({ socketClientPayload: payload });
                    return { execute: payload.execute, response: true, result: 'remote-result' };
                }
            }
        },
        async fetch(url, options) {
            calls.push({ url, options });
            return new Response(JSON.stringify({
                execute: 'db.object.read',
                response: true,
                result: 'remote-result'
            }), { headers: { 'Content-Type': 'application/json' } });
        }
    };
    return {
        runtime,
        calls,
        send: (...args) => ServerSend.init(runtime).then(send => send(...args))
    };
}

test('server selector routing preserves scalar, empty-string and array selection semantics', async () => {
    const { runtime } = fixture();
    const scalar = await resolveDestinations(runtime, {
        organizationId: 'org',
        server: 's1',
        worker: 0
    });
    assert.deepEqual(scalar.map(({ serverId, workerId }) => [serverId, workerId]), [['s1', '0']]);

    const anyOne = await resolveDestinations(runtime, {
        organizationId: 'org',
        server: '',
        worker: ''
    });
    assert.deepEqual(anyOne.map(({ serverId, workerId }) => [serverId, workerId]), [['s1', '1']]);

    const allWorkers = await resolveDestinations(runtime, {
        organizationId: 'org',
        server: 's1',
        worker: []
    });
    assert.deepEqual(allWorkers.map(({ workerId }) => workerId), ['0', '1']);

    const hierarchical = await resolveDestinations(runtime, {
        organizationId: 'org',
        cluster: [],
        server: [],
        worker: ''
    });
    assert.deepEqual(hierarchical.map(({ clusterId, serverId, workerId }) =>
        [clusterId, serverId, workerId]), [
        ['c1', 's1', '1'],
        ['c1', 's2', '0'],
        ['c2', 's3', '0']
    ]);
});

test('populated selectors retain worker fanout on a single remote-server entry point', async () => {
    const { runtime } = fixture();
    const destinations = await resolveDestinations(runtime, {
        organizationId: 'org',
        cluster: 'c1',
        server: ['s1', 's2'],
        worker: [0, 1]
    });
    assert.deepEqual(destinations.map(({ serverId, workerId }) => [serverId, workerId]), [
        ['s1', '0'],
        ['s1', '1'],
        ['s2', '0']
    ]);
    assert.deepEqual(destinations.find(destination => destination.serverId === 's2').scope.worker, [0, 1]);
});

test('awareness is discovered from persisted DB awareness records and active clients', async () => {
    const records = [
        { clientId: 'remote-server', type: 'server', active: true, serverId: 's2', clusterId: 'c1', workerId: 2, workerHttpsPort: 8002, host: 'example.test' },
        { clientId: 'unaware-server', type: 'server', active: true, serverId: 's2', clusterId: 'c1', workerId: 1, workerHttpsPort: 8001, host: 'example.test' }
    ];
    const { runtime, calls } = fixture({
        records,
        awareness: [{ serverId: 's2', leafId: 'leaf-a', workers: [2] }]
    });
    const destinations = await resolveDestinations(runtime, {
        organizationId: 'org',
        awareness: ['leaf-a']
    });

    assert.deepEqual(destinations.map(({ serverId, workerId }) => [serverId, workerId]), [['s2', '2']]);
    assert.deepEqual(calls.map(call => call.request.array), ['awareness', 'clients']);
    assert.equal(calls.every(call => call.options.send === false), true);
});

test('local awareness recipients merge into the discovered destination group', async () => {
    const records = [{
        clientId: 's1w1',
        type: 'server',
        active: true,
        serverId: 's1',
        clusterId: 'c1',
        workerId: 1,
        workerHttpsPort: 8001,
        host: 'example.test'
    }];
    const { runtime } = fixture({
        records,
        awareness: [{ serverId: 's1', leafId: 'leaf-a', workers: [1] }]
    });
    const localSockets = new Map([['local-client', new Map([['socket-1', {}]])]]);
    runtime.socket.organizations.set('org', { clients: localSockets });
    runtime.socket.awareness.set('org', new Map([['leaf-a', new Set(['local-client'])]]));

    const destinations = await resolveDestinations(runtime, {
        organizationId: 'org',
        execute: 'db.object.update',
        awareness: ['leaf-a']
    });
    assert.equal(destinations.length, 1);
    assert.equal(destinations[0].local, true);
    assert.deepEqual(destinations[0].clientIds, ['s1w1', 'local-client']);
});

test('server routes the same logical destination through Socket and HTTP and returns remote results', async () => {
    for (const transport of ['socket', 'http']) {
        const { send, calls } = fixture({ transport });
        const payload = {
            execute: 'db.object.read',
            organizationId: 'org',
            server: 's2',
            worker: 0,
            response: true
        };
        const result = await send({ ...payload, transport });

        assert.deepEqual(result, {
            execute: 'db.object.read',
            response: true,
            result: 'remote-result'
        });
        if (transport === 'socket') {
            const routed = calls.find(call => call.socketClientPayload)?.socketClientPayload;
            assert.equal(routed.host, 'wss://s2.example.test:8000');
            assert.equal(routed.server, 's2');
            assert.equal(routed.worker, 0);
            assert.equal('transport' in routed, false);
        } else {
            const request = calls.find(call => call.url);
            assert.equal(request.url, 'https://s2.example.test:8000/');
            const routed = JSON.parse(request.options.body);
            assert.equal(routed.server, 's2');
            assert.equal(routed.worker, '0');
            assert.equal('transport' in routed, false);
        }
    }
});

test('HTTP resolves explicit server and worker arrays to the same destinations as Socket fanout', async () => {
    const payload = {
        execute: 'db.object.read',
        organizationId: 'org',
        server: ['s1', 's2'],
        worker: [0, 1]
    };
    const socket = fixture();
    await socket.send({ ...payload, transport: 'socket' });
    const socketTargets = new Set();
    for (const call of socket.calls) {
        const routed = call.socketPayload || call.socketClientPayload;
        if (!routed) continue;
        const workers = Array.isArray(routed.worker) ? routed.worker : [routed.worker];
        for (const worker of workers) socketTargets.add(`${routed.server}:${worker}`);
    }

    const http = fixture();
    await http.send({ ...payload, transport: 'http' });
    const httpTargets = new Set(http.calls.filter(call => call.url).map(call => {
        const routed = JSON.parse(call.options.body);
        return `${routed.server}:${routed.worker}`;
    }));

    assert.deepEqual([...httpTargets].sort(), ['s1:0', 's1:1', 's2:0', 's2:1']);
    assert.deepEqual([...socketTargets].sort(), [...httpTargets].sort());
});

test('server selector deliveries to the local worker use native Socket delivery', async () => {
    const records = [
        { clientId: 'server-self', type: 'server', active: true, serverId: 's1', clusterId: 'c1', workerId: 1, workerHttpsPort: 8001 },
        { clientId: 'local-client', active: true, serverId: 's1', clusterId: 'c1', workerId: 1 }
    ];
    const { send, calls } = fixture({ records });
    await send({
        execute: 'db.object.read',
        organizationId: 'org',
        server: 's1',
        worker: 1
    });

    const routed = calls.find(call => call.socketPayload)?.socketPayload;
    assert.deepEqual(routed.client, ['local-client', 'server-self']);
    assert.equal(routed.server, 's1');
    assert.equal(routed.worker, '1');
    assert.equal(calls.some(call => call.socketClientPayload), false);
});

test('missing DB destination discovery and DB errors fail explicitly', async () => {
    const noDb = await ServerSend.init({ id: 's1', socket: { send() {} } });
    await assert.rejects(noDb({ execute: 'db.object.read', organizationId: 'org', server: 's1' }),
        /runtime\.db\.execute/);

    const { runtime } = fixture();
    runtime.db.execute = async () => ({ success: false, error: ['database unavailable'] });
    const send = await ServerSend.init(runtime);
    await assert.rejects(send({ execute: 'db.object.read', organizationId: 'org', client: 'client-1' }),
        /database unavailable/);
});

test('client forwards selectors to the receiving runtime without infrastructure discovery', async () => {
    const sent = [];
    const client = {
        socket: {
            clientId: 'origin-client',
            async organizationId() { return 'org'; },
            async send(payload) {
                sent.push(payload);
                return { result: 'socket-response' };
            }
        },
        db: { execute() { assert.fail('client Send must not discover infrastructure'); } }
    };
    const send = await ClientSend.init(client);
    const payload = {
        execute: 'db.object.read',
        cluster: 'cluster-a',
        server: 'server-a',
        worker: 2,
        client: ['client-a', 'client-b'],
        awareness: ['leaf-a'],
        response: true
    };

    assert.deepEqual(await send(payload), { result: 'socket-response' });
    assert.equal(sent[0].organizationId, 'org');
    for (const key of ['cluster', 'server', 'worker', 'client', 'awareness']) {
        assert.deepEqual(sent[0][key], payload[key]);
    }
});

test('client HTTP preserves selectors in the request and delegates discovery to the server', async () => {
    let request;
    const client = {
        async fetch(url, options) {
            request = { url, options };
            return new Response('{"result":"http-response"}', {
                headers: { 'Content-Type': 'application/json' }
            });
        }
    };
    const send = await ClientSend.init(client);
    const payload = {
        execute: 'db.object.read',
        organizationId: 'org',
        cluster: 'cluster-a',
        server: 'server-a',
        worker: 2,
        client: ['client-a', 'client-b'],
        awareness: ['leaf-a'],
        transport: 'http',
        response: true
    };

    assert.deepEqual(await send(payload), { result: 'http-response' });
    assert.equal(request.url, '/');
    const routed = JSON.parse(request.options.body);
    for (const key of ['cluster', 'server', 'worker', 'client', 'awareness']) {
        assert.deepEqual(routed[key], payload[key]);
    }
});

test('destination endpoint resolution follows Socket host and worker-port conventions', () => {
    const { runtime } = fixture();
    assert.deepEqual(
        resolveEndpoint(runtime, { host: 'example.test' }, {
            serverId: 's2',
            workerId: 3,
            clusterId: 'c1',
            host: 'example.test',
            port: 8003
        }, 'http'),
        {
            address: 's2.example.test',
            port: 8003,
            key: 's2:3:s2.example.test:8003',
            socketHost: 'wss://s2.example.test:8003',
            httpUrl: 'https://s2.example.test:8003/',
            sameServer: false
        }
    );
    assert.equal(resolveEndpoint(runtime, {}, {
        serverId: 's1',
        workerId: 1,
        clusterId: 'c1',
        host: 'example.test',
        port: 8001
    }, 'socket').socketHost, 'wss://localhost:8001');
});
