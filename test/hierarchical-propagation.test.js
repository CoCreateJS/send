import assert from 'node:assert/strict';
import test from 'node:test';
import { createSend } from '../src/core.js';

function topology(clusters = 3, serversPerCluster = 3, workersPerServer = 3) {
    return Array.from({ length: clusters }, (_, clusterIndex) =>
        Array.from({ length: serversPerCluster }, (_, serverIndex) => ({
            clientId: `server-${clusterIndex}-${serverIndex}`,
            serverId: `server-${clusterIndex}-${serverIndex}`,
            clusterId: `cluster-${clusterIndex}`,
            type: 'server',
            active: true,
            workers: Array.from({ length: workersPerServer }, (_, index) => index + 1)
        }))
    ).flat();
}

function matches(actual, expected) {
    if (expected && typeof expected === 'object') {
        if ('$ne' in expected) return actual !== expected.$ne;
        if ('$in' in expected) return expected.$in.some(value =>
            Array.isArray(actual) ? actual.includes(value) : actual === value);
    }
    return actual === expected;
}

function createNetwork(records) {
    const servers = new Map();
    const executions = new Map();
    const deliveries = [];
    const pending = [];
    let discoveryQueries = 0;

    for (const server of records) {
        for (const workerId of server.workers) {
            const key = `${server.serverId}:${workerId}`;
            const environment = {
                id: server.serverId,
                workerId,
                clusterId: server.clusterId,
                config: {
                    get: key => key === 'workerIds' ? server.workers
                        : key === 'manager.host' ? 'cocreatejs.com'
                            : key === 'ports.workerBase' ? 8000 : undefined
                },
                db: {
                    execute: async request => {
                        discoveryQueries++;
                        return {
                            object: records.filter(record => Object.entries(request.filter.query)
                                .every(([field, value]) => matches(record[field], value)))
                        };
                    }
                },
                socket: {
                    organizations: new Map(),
                    send: async () => {},
                    request: async () => {},
                    client: {
                        send: payload => {
                            const [host, portValue] = payload.host.split(':');
                            const port = Number(portValue);
                            const destinationServerId = host === 'localhost'
                                ? environment.id
                                : host.slice(0, -'.cocreatejs.com'.length);
                            const destinationWorkerId = port - 8000 + 1;
                            const destination = `${destinationServerId}:${destinationWorkerId}`;
                            deliveries.push({ source: key, destination, payload });
                            executions.set(destination, (executions.get(destination) || 0) + 1);
                            const task = Promise.resolve().then(() => servers.get(destination)(payload));
                            pending.push(task);
                            return task;
                        }
                    }
                }
            };
            servers.set(key, createSend(environment));
        }
    }

    return {
        async settle(source, payload) {
            executions.set(source, (executions.get(source) || 0) + 1);
            await servers.get(source)(payload);
            let processed = 0;
            while (processed < pending.length) {
                if (processed > 1000) throw new Error('Propagation exceeded the delivery limit.');
                const batch = pending.slice(processed);
                processed = pending.length;
                await Promise.all(batch);
            }
        },
        deliveries,
        executions,
        get discoveryQueries() { return discoveryQueries; }
    };
}

test('three-cluster hierarchical propagation reaches each eligible worker once', async () => {
    const records = topology();
    const network = createNetwork(records);
    const source = 'server-0-0:1';
    const expected = new Set(records.flatMap(record => record.workers.map(worker => `${record.serverId}:${worker}`)));

    await network.settle(source, {
        organizationId: 'tenant-a', cluster: [], server: [], worker: [], execute: 'db.object.update'
    });

    assert.deepEqual(new Set(network.executions.keys()), expected);
    assert.equal(network.executions.size, 27);
    assert.ok([...network.executions.values()].every(count => count === 1));
    assert.equal(network.deliveries.length, 26);
    const clusterEntries = network.deliveries.filter(({ payload }) => Array.isArray(payload.server));
    const serverEntries = network.deliveries.filter(({ payload }) => !Array.isArray(payload.server) && Array.isArray(payload.worker));
    const workerDeliveries = network.deliveries.filter(({ payload }) => !Array.isArray(payload.worker));
    const crossCluster = network.deliveries.filter(({ source, destination }) =>
        source.split(':')[0].split('-')[1] !== destination.split(':')[0].split('-')[1]);
    const crossServer = network.deliveries.filter(({ source, destination }) =>
        source.split(':')[0] !== destination.split(':')[0]);
    assert.equal(clusterEntries.length, 2);
    assert.equal(serverEntries.length, 6);
    assert.equal(workerDeliveries.length, 18);
    assert.equal(crossCluster.length, 2);
    assert.equal(crossServer.length, 8);
    assert.equal(network.discoveryQueries, 3);
});

test('failed entry delivery does not simulate downstream execution', async t => {
    const calls = [];
    const errors = [];
    t.mock.method(console, 'error', error => errors.push(error));
    const environment = {
        id: 'server-a', workerId: 1, clusterId: 'cluster-a',
        config: { get: key => key === 'manager.host' ? 'cocreatejs.com' : undefined },
        db: { execute: async () => ({ object: [
            { clientId: 'server-b', serverId: 'server-b', clusterId: 'cluster-b', workers: [1, 2] },
            { clientId: 'server-c', serverId: 'server-c', clusterId: 'cluster-b', workers: [1, 2] }
        ] }) },
        socket: { organizations: new Map(), client: { send: async payload => {
            calls.push(payload);
            throw new Error('entry unavailable');
        } } }
    };
    const send = createSend(environment);
    await send({ organizationId: 'tenant-a', cluster: [], server: [], worker: [], execute: 'db.object.update' });
    await new Promise(resolve => setImmediate(resolve));

    assert.equal(calls.length, 1);
    assert.equal(errors.length, 1);
});
