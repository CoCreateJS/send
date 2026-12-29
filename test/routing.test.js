import assert from 'node:assert/strict';
import test from 'node:test';
import { createSend } from '../src/core.js';

function fixture(destination, { workerId = 1, managerHost = 'cocreatejs.com' } = {}) {
    destination.workers ||= [destination.workerId ?? 0];
    const sent = [];
    const environment = {
        id: 'server-a', workerId, clusterId: 'cluster-a', host: 'dev.cocreatejs.com',
        config: { get: key => key === 'manager.host' ? managerHost : key === 'ports.workerBase' ? 8000 : undefined },
        db: { execute: async request => request.storage === 'system' && request.database === 'awareness'
            ? { success: true, object: [] }
            : { success: true, object: [destination] } },
        socket: {
            organizations: new Map(),
            send: async (...args) => sent.push(['local', ...args]),
            request: async (...args) => sent.push(['local-request', ...args]),
            client: { send: async payload => { sent.push(['client', payload]); return payload; } }
        }
    };
    return { send: createSend(environment), sent, environment };
}

const updateObjects = (...uuids) => ({
    execute: 'db.object.update', storage: 'dev', database: 'app', array: 'contacts',
    $update: uuids.map(uuid => ({ uuid }))
});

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
    await send({ organizationId: 'org', server: 'server-a', worker: 2 });
    assert.equal(sent[0][1].host, 'localhost:8002');
});

test('queried local membership fans out across noncontiguous worker IDs', async () => {
    const { send, sent, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    environment.clusterId = 'cluster-a';
    environment.workerId = 2;
    let lookups = 0;
    environment.db.execute = async () => {
        lookups++;
        return { success: true, object: [{ clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', workers: [1, 3] }] };
    };

    await send({ organizationId: 'org', cluster: 'cluster-a', server: 'server-a', worker: [] });

    assert.equal(lookups, 1);
    assert.deepEqual(sent.map(([, payload]) => payload.worker), [1, 3]);
    assert.deepEqual(sent.map(([, payload]) => payload.host), ['localhost:8001', 'localhost:8003']);
});

test('populated and scalar worker selectors constrain queried membership', async () => {
    const { send, sent, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    environment.clusterId = 'cluster-a';
    environment.workerId = 1;
    let lookups = 0;
    environment.db.execute = async () => {
        lookups++;
        return { success: true, object: [{ clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', workers: [1, 3] }] };
    };

    await send({ organizationId: 'org', cluster: 'cluster-a', server: 'server-a', worker: [1, 3] });
    await send({ organizationId: 'org', cluster: 'cluster-a', server: 'server-a', worker: 3 });

    assert.equal(lookups, 2);
    assert.deepEqual(sent.map(([, payload]) => payload.worker), [3, 3]);
});

test('an absent queried membership record produces no synthesized local recipients', async () => {
    const { send, sent, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    environment.clusterId = 'cluster-a';
    environment.workerId = 1;
    environment.db.execute = async () => ({ success: true, object: [] });

    await send({ organizationId: 'org', cluster: 'cluster-a', server: 'server-a', worker: [] });

    assert.equal(sent.length, 0);
});

test('queried membership is the sole source of local worker IDs', async () => {
    const { send, sent, environment } = fixture({ clientId: 'server-a', serverId: 'server-a', workerId: 3 });
    environment.clusterId = 'cluster-a';
    environment.workerId = 3;
    let lookups = 0;
    environment.db.execute = async () => {
        lookups++;
        return { success: true, object: [{ clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', workers: [1, 3] }] };
    };

    await send({ organizationId: 'org', cluster: 'cluster-a', server: 'server-a', worker: [] });

    assert.equal(lookups, 1);
    assert.deepEqual(sent.map(([, payload]) => payload.worker), [1]);
});

test('each distribution uses its current organization-scoped membership query', async () => {
    const { send, sent, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    environment.clusterId = 'cluster-a';
    environment.workerId = 1;
    let queryCount = 0;
    environment.db.execute = async request => {
        assert.equal(request.organizationId, 'org');
        queryCount++;
        const workers = queryCount === 1 ? [2] : [4];
        return { success: true, object: [{ clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', workers }] };
    };

    await send({ organizationId: 'org', cluster: 'cluster-a', server: 'server-a', worker: [] });
    await send({ organizationId: 'org', cluster: 'cluster-a', server: 'server-a', worker: [] });

    assert.equal(queryCount, 2);
    assert.deepEqual(sent.map(([, payload]) => payload.worker), [2, 4]);
    assert.deepEqual(sent.map(([, payload]) => payload.host), ['localhost:8002', 'localhost:8004']);
});

test('remote routing uses server UUID under infrastructure host and preserves resolved scope', async () => {
    const { send, sent } = fixture({ clientId: 'server-b', serverId: 'server-b', workerId: 2, host: 'dev.org.example' });
    await send({ organizationId: 'org', server: 'server-b', worker: 2, storage: 'production', database: 'app', execute: 'db.object.read' });
    assert.equal(sent[0][1].host, 'server-b.cocreatejs.com:8002');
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

    await send({ organizationId: 'org', cluster: [], server: [], worker: [], request: true });

    assert.deepEqual(query, { active: true, type: 'server' });
    assert.deepEqual(sent.map(([, payload]) => payload.host), [
        'localhost:8001',
        'localhost:8002',
        'server-b.cocreatejs.com:8001',
        'server-b.cocreatejs.com:8002'
    ]);
    assert.ok(sent.every(([, payload]) => !Object.hasOwn(payload, 'awareness')));
});

test('terminal worker deliveries resolve selectors and preserve worker zero', async () => {
    const { send, sent } = fixture({
        clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workers: [0, 1, 2]
    });
    const input = {
        organizationId: 'org', cluster: 'cluster-b', server: 'server-b', worker: [0, 2]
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
    environment.db.execute = async () => ({ success: true, object: [
        { clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workers: [0, 1, 2] },
        { clientId: 'server-c', serverId: 'server-c', clusterId: 'cluster-b', workers: [0, 1, 2] }
    ] });
    const workers = [0, 2];

    await send({
        organizationId: 'org', cluster: 'cluster-b', server: [], worker: workers,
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
    environment.db.execute = async () => ({ success: true, object: [
        { clientId: 'server-c', serverId: 'server-c', clusterId: 'cluster-c', workers: [0, 1, 2] },
        { clientId: 'server-d', serverId: 'server-d', clusterId: 'cluster-c', workers: [0, 1, 2] },
        { clientId: 'server-e', serverId: 'server-e', clusterId: 'cluster-d', workers: [0, 1, 2] }
    ] });
    const input = { organizationId: 'org', cluster: [], server: [], worker: [0, 2] };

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

test('a cluster entry distributes once to its servers and skips its own worker', async () => {
    const { send, sent, environment } = fixture({
        clientId: 'server-entry', serverId: 'server-entry', clusterId: 'cluster-b', workers: [0, 1, 2]
    }, { workerId: 1 });
    environment.id = 'server-entry';
    environment.clusterId = 'cluster-b';
    environment.db.execute = async () => ({ success: true, object: [
        { clientId: 'server-entry', serverId: 'server-entry', clusterId: 'cluster-b', workers: [0, 1, 2] },
        { clientId: 'server-other', serverId: 'server-other', clusterId: 'cluster-b', workers: [0, 1, 2] }
    ] });

    await send({
        organizationId: 'org', cluster: 'cluster-b', server: [], worker: [],
        serverId: 'cluster-origin', workerId: 2
    });

    assert.deepEqual(sent.map(([, payload]) => [payload.server, payload.worker]), [
        ['server-entry', 0],
        ['server-entry', 2],
        ['server-other', []]
    ]);
    assert.equal(sent[2][1].host, 'server-other.cocreatejs.com:8000');
});

test('a resolved peer worker delivery terminates without sending again', async () => {
    let lookups = 0;
    const { send, sent, environment } = fixture({ clientId: 'server-a', serverId: 'server-a', workerId: 1 });
    environment.db.execute = async () => { lookups++; return { success: true, object: [] }; };

    await send({
        organizationId: 'org', cluster: 'cluster-a', server: 'server-a', worker: 1,
        serverId: 'server-b', workerId: 2, execute: 'db.object.update'
    });

    assert.equal(lookups, 0);
    assert.equal(sent.length, 0);
});

test('resolved destinations are terminal across servers with overlapping worker IDs and worker zero', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 1 }
    );
    environment.db.execute = async request => request.array === 'objects'
        ? { success: true, object: [
            { storage: 'dev', database: 'app', array: 'contacts', object: 'shared-resource', serverId: 'server-a', clusterId: 'cluster-a', workerId: 2 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'shared-resource', serverId: 'server-a', clusterId: 'cluster-a', workerId: 0 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'shared-resource', serverId: 'server-b', clusterId: 'cluster-b', workerId: 2 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'shared-resource', serverId: 'server-c', clusterId: 'cluster-c', workerId: 2 }
        ] }
        : { success: true, object: [] };

    await send({ organizationId: 'org', ...updateObjects('shared-resource'),
        cluster: [], server: [], worker: [] });

    assert.deepEqual(sent.map(([, payload]) => [payload.host, payload.cluster, payload.server, payload.worker]), [
        ['localhost:8002', 'cluster-a', 'server-a', 2],
        ['localhost:8000', 'cluster-a', 'server-a', 0],
        ['server-b.cocreatejs.com:8002', 'cluster-b', 'server-b', 2],
        ['server-c.cocreatejs.com:8002', 'cluster-c', 'server-c', 2]
    ]);

    for (const [, payload] of sent) {
        const destination = fixture({ clientId: payload.server, serverId: payload.server, workerId: payload.worker }, {
            workerId: payload.worker
        });
        destination.environment.id = payload.server;
        destination.environment.clusterId = payload.cluster;
        let lookups = 0;
        destination.environment.db.execute = async request => {
            lookups++;
            assert.equal(request.storage, 'system');
            assert.equal(request.database, 'awareness');
            assert.equal(request.array, 'objects');
            assert.deepEqual(request.filter.query.clientId, { $exists: true });
            return { success: true, object: [] };
        };
        await destination.send(payload);
        assert.equal(lookups, 1);
        assert.equal(destination.sent.length, 0);
    }
});

test('a fully resolved request response remains on the direct request path', async () => {
    const { send, sent, environment } = fixture({
        clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', workers: [1]
    }, { workerId: 1 });
    let lookups = 0;
    environment.db.execute = async () => {
        lookups++;
        return lookups === 1 ? { success: true, object: [] } : { success: true, object: [{
            clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', workers: [1]
        }] };
    };

    const result = await send({
        organizationId: 'org', cluster: 'cluster-a', server: 'server-a', worker: 1,
        serverId: 'server-b', workerId: 2, request: true, execute: 'db.object.read',
        storage: 'dev', database: 'app', array: 'contacts', object: 'contact-1'
    });

    assert.equal(lookups, 2);
    assert.equal(sent.length, 1);
    assert.equal(result.worker, 1);
});

test('Awareness recipients are delivered directly without worker expansion', async () => {
    const { send, sent, environment } = fixture({
        clientId: 'browser-b', serverId: 'server-a', clusterId: 'cluster-a', workerId: 1, workers: [1]
    });
    let discovery;
    let logicalDiscovery;
    const socket = { id: 'socket-b' };
    environment.socket.organizations.set('tenant-a', { clients: new Map([
        ['browser-b', new Map([['socket-b', socket]])]
    ]) });
    environment.db.execute = async request => {
        if (request.array === 'objects' && request.filter.query.clientId?.$exists === false) {
            discovery = request;
            return { success: true, object: [{ storage: 'dev', database: 'app', array: 'contacts', object: 'contact-1',
                serverId: 'server-a', clusterId: 'cluster-a', workerId: 1 }] };
        }
        if (request.array === 'objects' && request.filter.query.clientId?.$exists === true) {
            logicalDiscovery = request;
            return { success: true, object: [{
                storage: 'dev', database: 'app', array: 'contacts', object: 'contact-1',
                clientId: 'browser-b', serverId: 'server-a', clusterId: 'cluster-a', workerId: 1
            }] };
        }
        return { success: true, object: [] };
    };

    await send({ organizationId: 'tenant-a', ...updateObjects('contact-1') });

    assert.equal(discovery.organizationId, 'tenant-a');
    assert.equal(discovery.storage, 'system');
    assert.equal(discovery.database, 'awareness');
    assert.equal(discovery.array, 'objects');
    assert.deepEqual(discovery.filter.query, {
        storage: 'dev', database: 'app', array: 'contacts', object: { $in: ['contact-1'] },
        clientId: { $exists: false }
    });
    assert.equal(logicalDiscovery.array, 'objects');
    assert.deepEqual(logicalDiscovery.filter.query, {
        storage: 'dev', database: 'app', array: 'contacts', object: { $in: ['contact-1'] },
        clientId: { $exists: true }, clusterId: 'cluster-a', serverId: 'server-a', workerId: 1
    });
    assert.deepEqual(sent[0], ['local', [socket], {
        organizationId: 'tenant-a', ...updateObjects('contact-1'),
        clusterId: 'cluster-a', serverId: 'server-a', workerId: 1,
        cluster: 'cluster-a', server: 'server-a', worker: 1
    }]);
});

test('caller collection metadata cannot redirect native discovery and worker zero stays explicit', async () => {
    const { send, sent, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 }, { workerId: 0 });
    environment.id = 42;
    const queries = [];
    environment.db.execute = async request => {
        queries.push(request);
        if (request.array === 'objects') return { success: true, object: [{
            storage: 'dev', database: 'app', array: 'contacts',
            serverId: 'server-b', clusterId: 'cluster-b', workerId: 2
        }] };
        return { success: true, object: [] };
    };

    await send.getAwareness({ organizationId: 'org', storage: 'dev', database: 'app',
        array: 'contacts', object: 'contact-1', awarenessCollection: 'clients' });
    await send({
        organizationId: 'org', storage: 'dev', database: 'app', array: 'contacts',
        execute: 'db.object.update', $update: [{ uuid: 'contact-1', active: true }],
        awarenessCollection: 'clients'
    });

    const nativeQueries = queries.filter(request => request.array === 'objects' && request.filter.query.clientId?.$exists === false);
    const clientQuery = queries.find(request => request.array === 'objects' && request.filter.query.clientId?.$exists === true);
    assert.equal(nativeQueries.length, 2);
    assert.deepEqual(nativeQueries[0].filter.query, {
        storage: 'dev', database: 'app', array: 'contacts', object: 'contact-1', clientId: { $exists: false }
    });
    assert.deepEqual(nativeQueries[1].filter.query, {
        storage: 'dev', database: 'app', array: 'contacts', object: { $in: ['contact-1'] }, clientId: { $exists: false }
    });
    assert.ok(clientQuery);
    assert.deepEqual(clientQuery.filter.query, {
        storage: 'dev', database: 'app', array: 'contacts', object: { $in: ['contact-1'] },
        clientId: { $exists: true }, clusterId: 'cluster-a', serverId: '42', workerId: 0
    });
    assert.deepEqual(sent.map(([, payload]) => [payload.server, payload.worker]), [['server-b', 2]]);
});

test('public Awareness discovery uses exact canonical addresses at every supported depth', async () => {
    const { send, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    const addresses = [
        {},
        { storage: 'dev' },
        { storage: 'dev', database: 'app' },
        { storage: 'dev', database: 'app', array: 'contacts' },
        { object: 'root-leaf' },
        { storage: 'dev', object: 'storage-leaf' },
        { storage: 'dev', database: 'app', object: 'database-leaf' },
        { storage: 'dev', database: 'app', array: 'contacts', object: 'contact-1' }
    ];
    const queries = [];
    environment.db.execute = async (request, options) => {
        queries.push({ request, options });
        return { success: true, object: [request.filter.query] };
    };

    for (const address of addresses) {
        const result = await send.getAwareness({ organizationId: 'tenant-a', host: 'org.example', ...address });
        const query = Object.fromEntries(['storage', 'database', 'array', 'object'].map(key => [
            key, Object.hasOwn(address, key) ? address[key] : { $exists: false }
        ]));
        query.clientId = { $exists: false };
        assert.deepEqual(result, [query]);
    }

    assert.equal(queries.length, addresses.length);
    for (const { request, options } of queries) {
        assert.equal(request.execute, 'db.object.read');
        assert.equal(request.organizationId, 'tenant-a');
        assert.equal(request.host, 'org.example');
        assert.equal(request.storage, 'system');
        assert.equal(request.database, 'awareness');
        assert.equal(request.array, 'objects');
        assert.equal(request.filter.limit, 0);
        assert.deepEqual(options, { send: false });
        assert.equal(Object.hasOwn(request.filter.query, 'serverId'), false);
        assert.equal(Object.hasOwn(request.filter.query, 'clusterId'), false);
        assert.equal(Object.hasOwn(request.filter.query, 'workerId'), false);
        assert.deepEqual(request.filter.query.clientId, { $exists: false });
    }
});

test('public Awareness discovery applies explicit holder filters without broadening omitted filters', async () => {
    const { send, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    const queries = [];
    environment.db.execute = async request => {
        queries.push(request);
        return { success: true, object: [] };
    };

    await send.getAwareness({ organizationId: 'org', storage: 'dev', database: 'app', array: 'contacts' });
    await send.getAwareness({ organizationId: 'org', storage: 'dev', database: 'app', array: 'contacts',
        serverId: 'server-b', clusterId: 'cluster-b', workerId: 0 });
    await send.getAwareness({ organizationId: 'org', storage: 'dev', database: 'app', array: 'contacts',
        workerId: { $exists: false } });

    assert.equal(Object.hasOwn(queries[0].filter.query, 'serverId'), false);
    assert.equal(Object.hasOwn(queries[0].filter.query, 'clusterId'), false);
    assert.equal(Object.hasOwn(queries[0].filter.query, 'workerId'), false);
    assert.deepEqual(queries[0].filter.query.clientId, { $exists: false });
    assert.deepEqual(queries[1].filter.query, {
        storage: 'dev', database: 'app', array: 'contacts', object: { $exists: false },
        clusterId: 'cluster-b', serverId: 'server-b', workerId: 0, clientId: { $exists: false }
    });
    assert.deepEqual(queries[2].filter.query, {
        storage: 'dev', database: 'app', array: 'contacts', object: { $exists: false },
        workerId: { $exists: false }, clientId: { $exists: false }
    });
});

test('Awareness discovery interprets resolved CRUD outcomes and Awareness objects scope', async () => {
    const { send, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    const queries = [];
    environment.db.execute = async request => {
        queries.push(request);
        return { success: true, object: [] };
    };
    const discover = async payload => {
        const before = queries.length;
        await send.getAwareness({ organizationId: 'org', ...payload });
        return queries.slice(before).map(({ filter }) => filter.query);
    };

    assert.deepEqual(await discover({ execute: 'db.storage.create' }), [{
        storage: { $exists: false }, database: { $exists: false }, array: { $exists: false },
        object: { $exists: false }, clientId: { $exists: false }
    }]);
    assert.deepEqual(await discover({ execute: 'db.database.create', storage: 'dev' }), [{
        storage: 'dev', database: { $exists: false }, array: { $exists: false }, object: { $exists: false },
        clientId: { $exists: false }
    }]);
    assert.deepEqual(await discover({ execute: 'db.array.create', storage: 'dev', database: 'app' }), [{
        storage: 'dev', database: 'app', array: { $exists: false }, object: { $exists: false },
        clientId: { $exists: false }
    }]);
    assert.deepEqual(await discover({ execute: 'db.object.create', storage: 'dev', database: 'app', array: 'contacts',
        object: [{ uuid: 'create-a' }, { uuid: 'create-b' }] }), [{
        storage: 'dev', database: 'app', array: 'contacts', object: { $exists: false }, clientId: { $exists: false }
    }]);

    assert.deepEqual(await discover({ execute: 'db.object.update', storage: 'dev', database: 'app', array: 'contacts',
        object: [{ uuid: 'accepted-a' }, { uuid: 'accepted-b' }, { uuid: 'rejected-c' }],
        $update: [{ uuid: 'accepted-a' }, { uuid: 'accepted-b' }] }), [{
        storage: 'dev', database: 'app', array: 'contacts', object: { $in: ['accepted-a', 'accepted-b'] },
        clientId: { $exists: false }
    }]);
    assert.deepEqual(await discover({ execute: 'db.object.delete', storage: 'dev', database: 'app', array: 'contacts',
        object: [{ uuid: 'delete-a' }, { uuid: 'delete-b' }] }), [{
        storage: 'dev', database: 'app', array: 'contacts', object: { $in: ['delete-a', 'delete-b'] },
        clientId: { $exists: false }
    }]);

    for (const execute of ['db.object.create', 'db.object.update', 'db.object.delete']) {
        const query = (await discover({ execute, storage: 'system', database: 'awareness', array: 'objects',
            object: { uuid: 'registration-leaf' } }))[0];
        assert.deepEqual(query, {
            storage: 'system', database: 'awareness', array: 'objects', object: { $exists: false },
            clientId: { $exists: false }
        });
    }

    const beforeEmpty = queries.length;
    assert.deepEqual(await send.getAwareness({ organizationId: 'org', execute: 'db.object.update',
        storage: 'dev', database: 'app', array: 'contacts', $update: [] }), []);
    assert.equal(queries.length, beforeEmpty);
    await assert.rejects(send.getAwareness({ organizationId: 'org', execute: 'db.object.update', upsert: true,
        storage: 'dev', database: 'app', array: 'contacts', object: { uuid: 'unresolved-upsert' } }),
    /resolved upsert outcome/);
    assert.deepEqual(await send.getAwareness({ organizationId: 'org', execute: 'db.object.aggregate' }), []);
    assert.equal(queries.length, beforeEmpty);
});

test('Awareness discovery preserves DB query failures', async () => {
    const { send, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    const failure = { success: false, error: ['test discovery failure'] };
    environment.db.execute = async () => failure;

    await assert.rejects(send.getAwareness({ organizationId: 'org', storage: 'dev' }), error => {
        assert.equal(error.message, 'test discovery failure');
        assert.equal(error.result, failure);
        return true;
    });
});

test('missing process worker identity does not discover worker-zero subscriptions', async () => {
    const { send, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    environment.workerId = undefined;
    const queries = [];
    environment.db.execute = async request => { queries.push(request); return { success: true, object: [] }; };

    await send({ organizationId: 'org', storage: 'dev', database: 'app', array: 'contacts',
        execute: 'db.object.update', $update: [{ uuid: 'contact-1' }] });

    assert.deepEqual(queries.map(request => request.array), ['objects']);
});

test('canonical resource discovery is exclusive and empty holder results add no destinations', async () => {
    const { send, sent, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    const queries = [];
    environment.db.execute = async request => {
        queries.push(request);
        return { success: true, object: [] };
    };

    await send({ organizationId: 'org', ...updateObjects('leaf-unheld'), cluster: [], server: [], worker: [] });

    assert.equal(queries.length, 2);
    assert.ok(queries.every(request => request.storage === 'system' && request.database === 'awareness'));
    assert.deepEqual(new Set(queries.map(request => request.array)), new Set(['objects']));
    assert.equal(sent.length, 0);
});

test('ordinary reads without an attached selector use ordinary recipient discovery', async () => {
    for (const label of ['empty', 'null', 'undefined']) {
        const { send, sent, environment } = fixture({ clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workers: [2] });
        const queries = [];
        environment.db.execute = async request => {
            queries.push(request);
            return { success: true, object: [{
                clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b',
                type: 'server', active: true, workers: [2]
            }] };
        };

        await send({ organizationId: 'org', server: 'server-b', worker: [2], execute: `db.object.read.${label}` });

        assert.equal(queries.length, 1, `${label}: expected one ordinary membership query`);
        assert.equal(queries[0].storage, undefined, `${label}: unexpected Awareness scope`);
        assert.deepEqual(queries[0].filter.query, {
            active: true, type: 'server', clusterId: 'cluster-a', serverId: 'server-b', workers: { $in: [2] }
        });
        assert.equal(sent.length, 1, `${label}: ordinary recipient was not selected`);
    }
});

test('ordinary membership fanout uses queried workers and omits the source worker', async () => {
    const { send, sent, environment } = fixture({ clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', workers: [1, 2, 3] }, {
        workerId: 1
    });
    let discovery;
    environment.db.execute = async request => {
        discovery = request;
        if (request.storage === 'system') return { success: true, object: [] };
        return { success: true, object: [{
            clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a',
            type: 'server', active: true, workers: [1, 2, 3]
        }] };
    };

    await send({ organizationId: 'org', cluster: 'cluster-a', server: 'server-a', worker: [] });

    assert.equal(discovery.filter.query.type, 'server');
    assert.deepEqual(sent.map(([, payload]) => payload.worker), [2, 3]);
});

test('Awareness discovery groups repeated native registrations without querying membership', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 1 }
    );
    const queries = [];
    environment.db.execute = async request => {
        queries.push(request);
        if (request.array === 'objects') return { success: true, object: [
            { storage: 'dev', database: 'app', array: 'contacts', object: 'contact-1', serverId: 'server-a', clusterId: 'cluster-a', workerId: 2 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'contact-2', serverId: 'server-a', clusterId: 'cluster-a', workerId: 2 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'contact-1', serverId: 'server-b', clusterId: 'cluster-b', workerId: 3 }
        ] };
        return { success: true, object: [] };
    };

    await send({ organizationId: 'org', ...updateObjects('contact-1', 'contact-2') });

    assert.equal(queries.length, 2);
    assert.deepEqual(new Set(queries.map(request => request.array)), new Set(['objects']));
    assert.ok(queries.every(request => request.storage === 'system' && request.database === 'awareness'));
    assert.deepEqual(sent.map(([, payload]) => [payload.host, payload.worker]), [
        ['localhost:8002', 2],
        ['server-b.cocreatejs.com:8003', 3]
    ]);
});

test('duplicate server-level and worker holders produce one delivery per resolved process', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 1 }
    );
    environment.db.execute = async request => request.array === 'objects' ? { success: true, object: [
        { storage: 'dev', database: 'app', array: 'contacts', serverId: 'server-a', clusterId: 'cluster-a' },
        { storage: 'dev', database: 'app', array: 'contacts', serverId: 'server-a', clusterId: 'cluster-a' },
        { storage: 'dev', database: 'app', array: 'contacts', serverId: 'server-a', clusterId: 'cluster-a', workerId: 0 },
        { storage: 'dev', database: 'app', array: 'contacts', serverId: 'server-a', clusterId: 'cluster-a', workerId: 0 },
        { storage: 'dev', database: 'app', array: 'contacts', serverId: 'server-a', clusterId: 'cluster-a', workerId: 1 },
        { storage: 'dev', database: 'app', array: 'contacts', serverId: 'server-a', clusterId: 'cluster-a', workerId: 2 },
        { storage: 'dev', database: 'app', array: 'contacts', serverId: 'server-b', clusterId: 'cluster-b' },
        { storage: 'dev', database: 'app', array: 'contacts', serverId: 'server-b', clusterId: 'cluster-b' }
    ] } : { success: true, object: [] };

    await send({ organizationId: 'org', ...updateObjects('leaf-a') });

    assert.deepEqual(sent.map(([, payload]) => [payload.host, payload.worker]), [
        ['localhost:8000', undefined],
        ['localhost:8002', 2],
        ['server-b.cocreatejs.com:8000', undefined]
    ]);
    assert.equal(Object.hasOwn(sent[0][1], 'worker'), false);
    assert.equal(Object.hasOwn(sent[2][1], 'worker'), false);
});

test('multiple logical clients stay individually notified and native holders route other workers', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 1 }
    );
    const notifications = [];
    environment.socket.send = async (sockets, payload) => notifications.push({ sockets, payload });
    environment.socket.organizations.set('org', { clients: new Map([
        ['browser-one', new Map([['socket-one', { id: 'socket-one' }]])],
        ['browser-two', new Map([['socket-two', { id: 'socket-two' }]])]
    ]) });
    environment.db.execute = async request => {
        if (request.array === 'objects' && request.filter.query.clientId?.$exists === false) return { success: true, object: [
            { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', serverId: 'server-a', clusterId: 'cluster-a', workerId: 2 }
        ] };
        if (request.array === 'objects' && request.filter.query.clientId?.$exists === true) return { success: true, object: [
            { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', clientId: 'browser-one', serverId: 'server-a', clusterId: 'cluster-a', workerId: 1 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-b', clientId: 'browser-one', serverId: 'server-a', clusterId: 'cluster-a', workerId: 1 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', clientId: 'browser-two', serverId: 'server-a', clusterId: 'cluster-a', workerId: 1 }
        ] };
        return { success: true, object: [] };
    };

    await send({ organizationId: 'org', ...updateObjects('leaf-a') });

    assert.deepEqual(notifications.map(item => item.sockets.map(socket => socket.id)), [['socket-one'], ['socket-two']]);
    assert.deepEqual(sent.map(([, payload]) => [payload.host, payload.worker]), [['localhost:8002', 2]]);
});

test('originating client acknowledgement remains a narrow exception to Awareness discovery', async () => {
    const { send, sent, environment } = fixture({ clientId: 'unused', serverId: 'unused', workerId: 0 });
    const notifications = [];
    const logicalSockets = new Map([
        ['origin-client', new Map([['origin-socket', { id: 'origin-socket' }]])],
        ['other-client', new Map([['other-socket', { id: 'other-socket' }]])]
    ]);
    environment.socket.organizations.set('org', { clients: logicalSockets });
    const queries = [];
    environment.db.execute = async request => {
        queries.push(request);
        if (request.array === 'objects' && request.filter.query.clientId?.$exists === false) return { success: true, object: [] };
        if (request.array === 'objects' && request.filter.query.clientId?.$exists === true) return { success: true, object: [
            { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', clientId: 'other-client', serverId: 'server-a', clusterId: 'cluster-a', workerId: 1 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', clientId: 'origin-client', serverId: 'server-a', clusterId: 'cluster-a', workerId: 1 }
        ] };
        return { success: true, object: [] };
    };
    environment.socket.send = async (sockets, payload) => notifications.push({ sockets, payload });

    await send({ organizationId: 'org', clientId: 'origin-client', ...updateObjects('leaf-a') });

    assert.equal(queries.length, 2);
    assert.deepEqual(queries[0].filter.query, {
        storage: 'dev', database: 'app', array: 'contacts', object: { $in: ['leaf-a'] },
        clientId: { $exists: false }
    });
    assert.equal(queries[1].array, 'objects');
    assert.deepEqual(queries[1].filter.query.clientId, { $exists: true });
    assert.deepEqual(notifications.map(({ sockets }) => sockets[0].id), ['origin-socket', 'other-socket']);
});

test('native resource holders route workers without logical clients', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 1 }
    );
    environment.db.execute = async request => {
        if (request.array === 'objects') return { success: true, object: [
            { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', serverId: 'server-b', clusterId: 'cluster-b', workerId: 2 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', serverId: 'server-b', clusterId: 'cluster-b', workerId: 3 }
        ] };
        return { success: true, object: [] };
    };

    await send({ organizationId: 'org', ...updateObjects('leaf-a') });

    assert.deepEqual(sent.map(([, payload]) => [payload.host, payload.worker]), [
        ['server-b.cocreatejs.com:8002', 2],
        ['server-b.cocreatejs.com:8003', 3]
    ]);
});

test('native Awareness holders use compound destination grouping without local membership filtering', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 1 }
    );
    const ids = ['sprout-a', 'leaf-b'];
    const queries = [];
    environment.db.execute = async request => {
        queries.push(request);
        if (request.array === 'objects') return { success: true, object: [
            { storage: 'dev', database: 'app', array: 'contacts', object: 'sprout-a', serverId: 'server-a', clusterId: 'cluster-a', workerId: 1 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'sprout-a', serverId: 'server-a', clusterId: 'cluster-a', workerId: 2 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-b', serverId: 'server-a', clusterId: 'cluster-a', workerId: 2 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'sprout-a', serverId: 'server-a', clusterId: 'cluster-a', workerId: 0 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'sprout-a', serverId: 'server-b', clusterId: 'cluster-b', workerId: 3 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-b', serverId: 'server-b', clusterId: 'cluster-b', workerId: 3 },
            { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-b', serverId: 'server-b', clusterId: 'cluster-b', workerId: 4 }
        ] };
        return { success: true, object: [] };
    };

    await send({ organizationId: 'org', ...updateObjects(...ids) });

    assert.equal(queries.length, 2);
    const holderQuery = queries.find(request => request.array === 'objects');
    assert.deepEqual(holderQuery.filter.query, {
        storage: 'dev', database: 'app', array: 'contacts', object: { $in: ids },
        clientId: { $exists: false }
    });
    assert.deepEqual(sent.map(([, payload]) => [payload.host, payload.worker]), [
        ['localhost:8002', 2],
        ['localhost:8000', 0],
        ['server-b.cocreatejs.com:8003', 3],
        ['server-b.cocreatejs.com:8004', 4]
    ]);
    assert.ok(sent.every(([, payload]) => !Object.hasOwn(payload, 'native')));
    assert.ok(sent.every(([, payload]) => !Object.hasOwn(payload, 'awareness')));
});

test('Awareness holders exclude source and receiver but allow stale local worker identities to reach transport', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 2 }
    );
    environment.db.execute = async request => request.array === 'objects' ? { success: true, object: [
        { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', serverId: 'server-a', clusterId: 'cluster-a', workerId: 0 },
        { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', serverId: 'server-a', clusterId: 'cluster-a', workerId: 1 },
        { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', serverId: 'server-a', clusterId: 'cluster-a', workerId: 2 }
    ] } : { success: true, object: [] };

    await send({
        organizationId: 'org', ...updateObjects('leaf-a'), serverId: 'server-a', workerId: 1
    });

    assert.deepEqual(sent.map(([, payload]) => [payload.host, payload.worker]), [['localhost:8000', 0]]);
});

test('native Awareness holders respect explicit cluster, server, and worker selectors', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 1 }
    );
    environment.db.execute = async request => request.array === 'objects' ? { success: true, object: [
        { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', serverId: 'server-b', clusterId: 'cluster-b', workerId: 3 },
        { storage: 'dev', database: 'app', array: 'contacts', object: 'leaf-a', serverId: 'server-c', clusterId: 'cluster-c', workerId: 4 }
    ] } : { success: true, object: [] };

    await send({
        organizationId: 'org', ...updateObjects('leaf-a'), cluster: 'cluster-b', server: 'server-b', worker: [3]
    });

    assert.equal(sent.length, 1);
    assert.equal(sent[0][1].host, 'server-b.cocreatejs.com:8003');
    assert.equal(sent[0][1].worker, 3);
});

test('native Awareness transport keeps document fields and strips enumerable Leaf symbols', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 1 }
    );
    environment.db.execute = async request => request.array === 'objects' ? { success: true, object: [
        { storage: 'dev', database: 'app', array: 'contacts', object: 'org-leaf', serverId: 'server-a', clusterId: 'cluster-a', workerId: 2 }
    ] } : { success: true, object: [] };
    const internal = Symbol('leaf-internal');
    const document = { uuid: 'org-leaf', value: 7 };
    Object.defineProperty(document, internal, { value: true, enumerable: true });

    await send({ organizationId: 'org', ...updateObjects('org-leaf'), object: [document] });

    assert.deepEqual(sent[0][1].object, [{ uuid: 'org-leaf', value: 7 }]);
    assert.deepEqual(Object.getOwnPropertySymbols(sent[0][1].object[0]), []);
    assert.equal(document[internal], true);
});

test('request and response sends stay direct and aggregate recipient results', async () => {
    const { send, sent, environment } = fixture({
        clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workers: [0, 1, 2]
    });
    let discovery;
    const uuid = 'caller-generated-multi-request';
    environment.db.execute = async request => {
        discovery = request;
        if (request.storage === 'system') return { success: true, object: [] };
        return { success: true, object: [
            { clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', type: 'server', active: true, workers: [1, 2] },
            { clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', type: 'server', active: true, workers: [3, 6] }
        ] };
    };

    const result = await send({
        organizationId: 'tenant-a', cluster: [], server: [], worker: [], request: true,
        uuid, execute: 'db.object.read'
    });

    assert.equal(discovery.organizationId, 'tenant-a');
    assert.deepEqual(discovery.filter.query, { active: true, type: 'server' });
    assert.equal(sent.length, 4);
    assert.deepEqual(sent.map(([, payload]) => [payload.worker, payload.uuid]), [
        [1, uuid], [2, uuid], [3, uuid], [6, uuid]
    ]);
    assert.equal(result.length, 4);
    assert.ok(result.every(response => response.uuid === uuid));
});

test('peer Socket and HTTP sends forward the runtime API key', async () => {
    const { send, sent, environment } = fixture({
        clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workerId: 2
    });
    environment.apiKey = 'server-runtime-key';

    await send({ organizationId: 'tenant-a', server: 'server-b', worker: 2, execute: 'db.object.read' });
    assert.equal(sent[0][1].apiKey, 'server-runtime-key');

    let httpRequest;
    environment.fetch = async (url, options) => {
        httpRequest = { url, payload: JSON.parse(options.body) };
        return { ok: true };
    };
    await send({ organizationId: 'tenant-a', server: 'server-b', worker: 2, transport: 'http', execute: 'db.object.read' });
    assert.equal(httpRequest.url, 'https://server-b.cocreatejs.com:8002/');
    assert.equal(httpRequest.payload.apiKey, 'server-runtime-key');
});

test('peer Send preserves an explicitly supplied empty API key', async () => {
    const { send, sent, environment } = fixture({
        clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workerId: 2
    });
    environment.apiKey = 'server-runtime-key';

    await send({ organizationId: 'tenant-a', server: 'server-b', worker: 2, apiKey: '', execute: 'db.object.read' });

    assert.equal(Object.hasOwn(sent[0][1], 'apiKey'), true);
    assert.equal(sent[0][1].apiKey, '');
});

test('explicit client targeting and broadcast false remain scoped', async () => {
    const { send, sent, environment } = fixture({
        clientId: 'client-target', serverId: 'server-b', clusterId: 'cluster-b', workerId: 2, workers: [2]
    });
    const lookups = [];
    environment.db.execute = async request => {
        lookups.push(request);
        return { success: true, object: [{
            clientId: 'client-target', serverId: 'server-b', clusterId: 'cluster-b', workerId: 2, workers: [2]
        }] };
    };

    await send({ organizationId: 'tenant-a', client: 'client-target' });
    await send({ organizationId: 'tenant-b', broadcast: false, clientId: 'client-target', execute: 'db.object.update' });

    assert.equal(lookups[0].organizationId, 'tenant-a');
    assert.deepEqual(lookups[0].filter.query.clientId, 'client-target');
    assert.equal(lookups[1].organizationId, 'tenant-b');
    assert.deepEqual(lookups[1].filter.query, { active: true, clientId: 'client-target' });
    assert.equal(sent.length, 2);
});

test('ordinary organization fanout uses only queried membership records', async () => {
    for (const workers of [undefined, [1], [1, 2, 9]]) {
        const { send, sent, environment } = fixture(
            { clientId: 'unused', serverId: 'unused', workerId: 0 },
            { workerId: 1 }
        );
        environment.db.execute = async () => ({ success: true, object: [
            ...(workers ? [{ clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', workers }] : []),
            { clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workers: [3] }
        ] });
        await send({ organizationId: 'org', cluster: [], server: [], worker: [] });
        const local = workers?.filter(workerId => workerId !== 1).map(workerId => [`localhost:${8000 + workerId}`, workerId]) || [];
        assert.deepEqual(sent.map(([, payload]) => [payload.host, payload.worker]), [
            ...local,
            ['server-b.cocreatejs.com:8003', []]
        ]);
    }
});

test('runtime membership respects ordinary destination constraints', async () => {
    for (const [selectors, expected] of [
        [{ cluster: [], server: [], worker: [2] }, [2]],
        [{ cluster: [], server: [], worker: [9] }, []],
        [{ cluster: 'cluster-b', server: [], worker: [] }, []],
        [{ cluster: [], server: 'server-b', worker: [] }, []],
        [{ cluster: [], server: [], worker: [1] }, []]
    ]) {
        const { send, sent, environment } = fixture(
            { clientId: 'unused', serverId: 'unused', workerId: 0 },
            { workerId: 1 }
        );
        environment.db.execute = async request => {
            const query = request.filter.query;
            const selected = query.workers?.$in || [];
            const matches = (query.clusterId === undefined || query.clusterId === 'cluster-a') &&
                (query.serverId === undefined || query.serverId === 'server-a') &&
                (!selected.length || selected.some(workerId => [1, 2].includes(workerId)));
            return { success: true, object: matches ? [{
                clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', workers: [1, 2]
            }] : [] };
        };
        await send({ organizationId: 'org', ...selectors });
        assert.deepEqual(sent.map(([, payload]) => payload.worker), expected);
    }
});

test('queried zero-fork membership does not introduce a local self delivery', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 0 }
    );
    environment.db.execute = async () => ({ success: true, object: [{
        clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', workers: [0]
    }] });
    await send({ organizationId: 'org', cluster: [], server: [], worker: [] });
    assert.equal(sent.length, 0);
});

test('grouped cluster discovery preserves queried remote representatives', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 1 }
    );
    environment.db.execute = async request => {
        assert.deepEqual(request.filter.group, { key: 'clusterId', limit: 1 });
        return { success: true, object: [
            { clientId: 'server-a', serverId: 'server-a', clusterId: 'cluster-a', workers: [1] },
            { clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workers: [3] }
        ] };
    };
    await send({ organizationId: 'org', cluster: [] });
    assert.ok(sent.some(([, payload]) => payload.cluster === 'cluster-b'));
    assert.equal(sent.filter(([, payload]) => payload.cluster === 'cluster-b').length, 1);
});

test('empty canonical holder discovery never expands to runtime local membership', async () => {
    const { send, sent, environment } = fixture(
        { clientId: 'unused', serverId: 'unused', workerId: 0 },
        { workerId: 1 }
    );
    environment.db.execute = async () => ({ success: true, object: [] });
    await send({ organizationId: 'org', ...updateObjects('unheld'), cluster: [], server: [], worker: [] });
    assert.equal(sent.length, 0);
});
