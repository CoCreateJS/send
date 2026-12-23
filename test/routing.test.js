import assert from 'node:assert/strict';
import test from 'node:test';
import { createSend } from '../src/core.js';

function fixture(destination, { workerId = 1, managerHost = 'cocreatejs.com' } = {}) {
    destination.workers ||= [destination.workerId ?? 0];
    const sent = [];
    const environment = {
        id: 'server-a', workerId, clusterId: 'cluster-a', host: 'dev.cocreatejs.com',
        config: { get: key => key === 'manager.host' ? managerHost : key === 'ports.workerBase' ? 8000 : undefined },
        db: { execute: async () => ({ object: [destination] }) },
        socket: {
            organizations: new Map(),
            send: async (...args) => sent.push(['local', ...args]),
            request: async (...args) => sent.push(['local-request', ...args]),
            client: { send: async payload => { sent.push(['client', payload]); return payload; } }
        }
    };
    return { send: createSend(environment), sent, environment };
}

test('same-worker target reuses the local socket', async () => {
    const { send, sent, environment } = fixture({ clientId: 'server-a', serverId: 'server-a', workerId: 1 }, { workerId: 1 });
    const localSocket = { id: 'socket-a' };
    // Local organization socket lookup is the fast path for a same-worker target.
    environment.socket.organizations.set('org', { clients: new Map([['server-a', new Map([['socket-a', localSocket]])]]) });
    await send({ organizationId: 'org', server: 'server-a', worker: 1, socketId: 'socket-a', execute: 'db.object.read' });
    assert.equal(sent[0][0], 'local');
    assert.equal(sent[0][1][0], localSocket);
});

test('same-server worker routing uses localhost and the destination listener port', async () => {
    const { send, sent } = fixture({ clientId: 'server-a', serverId: 'server-a', workerId: 2 });
    await send({ organizationId: 'org', server: 'server-a', worker: 2, execute: 'db.object.read' });
    assert.equal(sent[0][1].host, 'localhost:8001');
});

test('remote routing uses server UUID under infrastructure host and preserves resolved scope', async () => {
    const { send, sent } = fixture({ clientId: 'server-b', serverId: 'server-b', workerId: 2, host: 'dev.org.example' });
    await send({ organizationId: 'org', server: 'server-b', worker: 2, storage: 'production', database: 'app', execute: 'db.object.read' });
    assert.equal(sent[0][1].host, 'server-b.cocreatejs.com:8001');
    assert.equal(sent[0][1].storage, 'production');
    assert.equal(sent[0][1].database, 'app');
});

test('combined empty selectors query every organization server and omit only the source worker', async () => {
    const { send, sent, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    const members = [
        { clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', type: 'server', active: true, workers: [1, 2] },
        { clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', type: 'server', active: true, workers: [1, 2] }
    ];
    let query;
    environment.db.execute = async request => { query = request.filter.query; return { success: true, object: members }; };

    await send({ organizationId: 'org', cluster: [], server: [], worker: [], request: true, execute: 'db.object.update' });

    assert.deepEqual(query, { active: true, type: 'server' });
    assert.deepEqual(sent.map(([, payload]) => payload.host), [
        'localhost:8001',
        'server-b.cocreatejs.com:8000',
        'server-b.cocreatejs.com:8001'
    ]);
    assert.ok(sent.every(([, payload]) => !Object.hasOwn(payload, 'awareness')));
});

test('terminal worker deliveries resolve selectors and preserve worker zero', async () => {
    const { send, sent } = fixture({
        clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workers: [0, 1, 2]
    });
    const input = {
        organizationId: 'org', cluster: 'cluster-b', server: 'server-b', worker: [0, 2],
        execute: 'db.object.update'
    };

    await send(input);

    assert.deepEqual(sent.map(([, payload]) => [payload.cluster, payload.server, payload.worker]), [
        ['cluster-b', 'server-b', 0],
        ['cluster-b', 'server-b', 2]
    ]);
    assert.deepEqual(input.worker, [0, 2]);
    assert.notEqual(sent[0][1], sent[1][1]);
});

test('server entry deliveries preserve unresolved worker selectors', async () => {
    const { send, sent, environment } = fixture({
        clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workers: [0, 1, 2]
    });
    environment.clusterId = 'cluster-b';
    environment.db.execute = async () => ({ object: [
        { clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workers: [0, 1, 2] },
        { clientId: 'server-c', serverId: 'server-c', clusterId: 'cluster-b', workers: [0, 1, 2] }
    ] });
    const workers = [0, 2];

    await send({
        organizationId: 'org', cluster: 'cluster-b', server: [], worker: workers,
        execute: 'db.object.update'
    });

    assert.deepEqual(sent.map(([, payload]) => [payload.cluster, payload.server, payload.worker]), [
        ['cluster-b', 'server-b', [0, 2]],
        ['cluster-b', 'server-c', [0, 2]]
    ]);
    assert.notEqual(sent[0][1].worker, sent[1][1].worker);
    assert.deepEqual(workers, [0, 2]);
});

test('cluster entry deliveries preserve unresolved server and worker selectors', async () => {
    const { send, sent, environment } = fixture({
        clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workers: [0, 1, 2]
    });
    environment.clusterId = 'cluster-b';
    environment.db.execute = async () => ({ object: [
        { clientId: 'server-c', serverId: 'server-c', clusterId: 'cluster-c', workers: [0, 1, 2] },
        { clientId: 'server-d', serverId: 'server-d', clusterId: 'cluster-c', workers: [0, 1, 2] },
        { clientId: 'server-e', serverId: 'server-e', clusterId: 'cluster-d', workers: [0, 1, 2] }
    ] });
    const input = { organizationId: 'org', cluster: [], server: [], worker: [0, 2], execute: 'db.object.update' };

    await send(input);

    assert.deepEqual(sent.map(([, payload]) => [payload.cluster, payload.server, payload.worker]), [
        ['cluster-c', [], [0, 2]],
        ['cluster-d', [], [0, 2]]
    ]);
    assert.deepEqual(input.cluster, []);
    assert.deepEqual(input.server, []);
    assert.deepEqual(input.worker, [0, 2]);
    assert.notEqual(sent[0][1].worker, sent[1][1].worker);
});
