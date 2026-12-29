export function createSend(environment) {
    if (!environment || typeof environment !== 'object') {
        throw new TypeError('Send.init requires an injected runtime object.');
    }

    const specified = target => target !== undefined;
    const all = target => Array.isArray(target) && target.length === 0;
    const targets = target => !specified(target) ? undefined
        : Array.isArray(target) ? target : [target];
    const predicate = target => Array.isArray(target) ? { $in: target } : target;
    const addressKeys = ['storage', 'database', 'array', 'object'];
    const holderKeys = ['clusterId', 'serverId', 'workerId'];
    const scopeDimensions = {
        storage: [], database: ['storage'], array: ['storage', 'database'],
        object: ['storage', 'database', 'array']
    };
    const dbOperation = payload => /^db\.(storage|database|array|object)\.(create|read|update|delete)$/.exec(payload?.execute ?? '');
    const idsFrom = value => {
        const records = Array.isArray(value) ? value : value && typeof value === 'object' ? [value] : [];
        return [...new Set(records.map(record => record?.uuid).filter(uuid => typeof uuid === 'string' && uuid))];
    };
    function scopeAddress(payload, resource) {
        const address = {};
        for (const key of scopeDimensions[resource]) {
            const value = key === 'array' && typeof payload.array === 'object'
                ? payload.array?.name : payload[key];
            if (value !== undefined) address[key] = value;
        }
        return address;
    }
    function readAddress(payload, resource) {
        const address = scopeAddress(payload, resource);
        if (resource !== 'object') {
            const value = payload[resource];
            const name = typeof value === 'string' ? value : value?.name;
            if (typeof name === 'string' && name) return { ...address, [resource]: name };
        }
        const filter = payload.filter?.query?.uuid;
        const filterIds = typeof filter === 'string' ? [filter]
            : typeof filter?.$eq === 'string' ? [filter.$eq]
                : Array.isArray(filter?.$in) ? filter.$in : [];
        const ids = [...new Set([...idsFrom(payload[resource]), ...filterIds]
            .filter(uuid => typeof uuid === 'string' && uuid))];
        if (ids.length) address.object = { $in: ids };
        return address;
    }
    async function queryAwareness(payload, logicalClients = false) {
        if (!payload || typeof payload !== 'object' || Array.isArray(payload))
            throw new TypeError('Awareness payload must be an object');

        let address;
        const match = dbOperation(payload);
        if (payload.execute !== undefined) {
            if (!match) return [];
            const [, resource, operation] = match;
            if (operation === 'create') address = scopeAddress(payload, resource);
            else if (operation === 'read') address = readAddress(payload, resource);
            else if (payload.upsert !== true && resource === 'object' && payload.storage === 'system' &&
                payload.database === 'awareness' &&
                (typeof payload.array === 'string' ? payload.array : payload.array?.name) === 'objects')
                address = scopeAddress(payload, resource);
            else {
                if (payload.upsert === true)
                    throw new Error('Awareness discovery requires a resolved upsert outcome');
                const records = operation === 'update' ? payload.$update ?? payload.object : payload.object;
                const ids = idsFrom(records);
                if (!ids.length) return [];
                address = { ...scopeAddress(payload, resource), object: { $in: ids } };
            }
        } else {
            address = Object.fromEntries(addressKeys
                .filter(key => Object.hasOwn(payload, key) && payload[key] !== undefined)
                .map(key => [key, payload[key]]));
        }

        const query = Object.fromEntries(addressKeys.map(key => [key,
            Object.hasOwn(address, key) ? address[key] : { $exists: false }
        ]));
        query.clientId = logicalClients ? { $exists: true } : { $exists: false };
        if (logicalClients && payload.execute !== undefined &&
            (environment.id == null || environment.workerId == null)) return [];
        const holder = payload.execute === undefined ? payload : logicalClients ? {
            clusterId: environment.clusterId ?? { $exists: false },
            serverId: String(environment.id),
            workerId: environment.workerId
        } : undefined;
        if (holder)
            for (const key of holderKeys)
                if (Object.hasOwn(holder, key) && holder[key] !== undefined) query[key] = holder[key];

        const result = await environment.db.execute({
            execute: 'db.object.read',
            organizationId: payload.organizationId,
            ...(payload.host === undefined ? {} : { host: payload.host }),
            storage: 'system', database: 'awareness', array: 'objects',
            filter: { query, limit: 0 }
        }, { send: false });
        if (!result?.success) {
            const error = new Error(result?.error?.join?.(', ') || 'Awareness query failed');
            error.result = result;
            throw error;
        }
        return Array.isArray(result.object) ? result.object : [];
    }
    async function getAwareness(payload = {}) {
        return queryAwareness(payload);
    }
    const matchesTarget = (target, value, numeric = false) => {
        if (target === undefined) return true;
        const matches = candidate => numeric
            ? Number(candidate) === Number(value)
            : String(candidate) === String(value);
        return Array.isArray(target) ? target.length === 0 || target.some(matches) : matches(target);
    }
    async function getClients(payload, { skipNativeHolders = false } = {}) {
        const {
            organizationId,
            clientId,
            broadcast,
            cluster: clusterTarget,
            server: serverTarget,
            worker: workerTarget,
            client: clientTarget
        } = payload;

        const query = {};
        let group;
        const match = dbOperation(payload);
        const mutation = match && match[2] !== 'read';
        const nativeHolders = broadcast === false || skipNativeHolders || !match
            ? [] : await getAwareness(payload);
        let logicalSubscriptions = false;

        if (broadcast === false) {
            if (!clientId) return { clients: [], nativeHolders };
            Object.assign(query, { active: true, clientId });
        } else if (mutation) {
            logicalSubscriptions = true;
        } else {
            query.active = true;
            if (![clusterTarget, serverTarget, workerTarget, clientTarget].some(specified)) {
                if (!clientId) return { clients: [], nativeHolders };
                query.clientId = clientId;
            } else {
                if (specified(clientTarget)) {
                    if (!all(clientTarget)) query.clientId = predicate(clientTarget);
                } else query.type = 'server';

                if (specified(clusterTarget)) {
                    if (all(clusterTarget)) {
                        if (!specified(serverTarget) && !specified(workerTarget) && !specified(clientTarget)) {
                            group = { key: 'clusterId', limit: 1 };
                        }
                    } else query.clusterId = predicate(clusterTarget);
                } else if (all(serverTarget) || specified(workerTarget)) {
                    query.clusterId = environment.clusterId;
                }

                if (specified(serverTarget) && !all(serverTarget)) query.serverId = predicate(serverTarget);
                else if (!specified(serverTarget) && specified(workerTarget)) query.serverId = environment.id;

                if (specified(workerTarget) && !all(workerTarget)) query.workers = { $in: targets(workerTarget) };
            }
        }

        let clients;
        if (logicalSubscriptions) {
            const records = await queryAwareness(payload, true);
            const byClient = new Map();
            for (const record of records)
                if (record.clientId && !byClient.has(record.clientId)) byClient.set(record.clientId, record);
            clients = [...byClient.values()];
        } else {
            const result = await environment.db.execute({
                execute: 'db.object.read',
                organizationId,
                array: 'clients',
                filter: { query, ...(group ? { group } : {}), limit: 0 }
            }, { send: false });
            clients = result.object || [];
        }
        if (!clientId) return { clients, nativeHolders, logicalSubscriptions };

        // The originating logical client receives one acknowledgement regardless of fan-out.
        const origin = clients.filter(client => client.clientId === clientId);
        if (broadcast !== false && !origin.length) {
            const result = await environment.db.execute({
                execute: 'db.object.read', organizationId, array: 'clients',
                filter: { query: { active: true, clientId }, limit: 0 }
            }, { send: false });
            origin.push(...(result.object || []));
        }
        const local = environment.workerId == null ? undefined : origin.find(client => client.serverId === environment.id &&
            (client.workerId != null
                ? Number(client.workerId) === Number(environment.workerId)
                : client.workers?.includes(environment.workerId)));
        const selected = local || origin[0];
        const recipients = clients.filter(client => client.clientId !== clientId);
        if (selected) recipients.unshift(selected);
        return { clients: recipients, nativeHolders, logicalSubscriptions };
    }

    function transportPayload(payload) {
        if (!dbOperation(payload) || !Array.isArray(payload.object)) return payload;
        return {
            ...payload,
            object: payload.object.map(object => object && typeof object === 'object'
                ? Object.fromEntries(Object.entries(object))
                : object)
        };
    }

    function resolvedDestination(payload, client, workerId = client.workerId) {
        const resolved = { ...payload, server: client.serverId };
        if (workerId === undefined) delete resolved.worker;
        else resolved.worker = workerId;
        if (client.clusterId == null) delete resolved.cluster;
        else resolved.cluster = client.clusterId;
        return resolved;
    }

    async function sendToClient(client, payload) {
        payload = transportPayload(payload);
        if (client.serverId === environment.id && environment.workerId != null &&
            Number(client.workerId ?? 0) === Number(environment.workerId)) {
            const sockets = environment.socket.organizations
                .get(payload.organizationId)?.clients.get(client.clientId);
            if (sockets) {
                const candidates = [...sockets.values()];
                const index = candidates.findIndex(socket => socket.id === payload.socketId);
                if (index > 0) candidates.unshift(candidates.splice(index, 1)[0]);
                return payload.request === true
                    ? environment.socket.request(candidates, payload)
                    : environment.socket.send(candidates, payload);
            }
        }

        const configuredInfrastructureHost = environment.config?.get?.('manager.host') ||
            environment.config?.manager?.host || environment.manager?.host;
        if (client.serverId !== environment.id && !configuredInfrastructureHost) {
            throw new Error('Infrastructure hostname is not configured for remote Send routing.');
        }
        const infrastructureHost = String(configuredInfrastructureHost || '')
            .replace(/^[a-z]+:\/\//i, '').replace(/\/$/, '').toLowerCase();
        const hostname = client.serverId === environment.id
            ? 'localhost'
            : `${client.serverId}.${infrastructureHost}`;
        const basePort = Number(environment.config?.get?.('ports.workerBase') ??
            environment.config?.get?.('ports')?.workerBase ?? environment.config?.ports?.workerBase ?? 8000);
        const workerId = Number(client.workerId ?? 0);
        const port = `:${basePort + Math.max(0, workerId)}`;

        payload.host = `${hostname}${port}`;
        payload.apiKey ??= environment.apiKey;
        if (payload.transport === 'http') {
            return environment.fetch(`https://${payload.host}/`, {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json'
                },
                body: JSON.stringify(payload)
            });
        }

        return environment.socket.client.send(payload);
    }

    async function send(payload) {
        if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
            throw new TypeError('Send payload must be an object.');
        }

        const incomingServerId = payload.serverId;
        const incomingWorkerId = payload.workerId;
        const localWorker = environment.workerId;
        const receivedFromPeer = environment.id != null && incomingServerId != null &&
            (String(incomingServerId) !== String(environment.id) ||
                Number(incomingWorkerId ?? 0) !== Number(localWorker));
        const hierarchical = payload.broadcast !== false && payload.request !== true &&
            !dbOperation(payload) && !specified(payload.client);
        const resolvedWorker = payload.worker !== undefined && !Array.isArray(payload.worker) &&
            (!Array.isArray(payload.cluster) && (!specified(payload.cluster) || payload.cluster === environment.clusterId)) &&
            (!Array.isArray(payload.server) && (!specified(payload.server) || payload.server === environment.id)) &&
            Number(payload.worker) === Number(localWorker);
        const resolvedServer = payload.worker === undefined && payload.server !== undefined &&
            !Array.isArray(payload.server) &&
            (!Array.isArray(payload.cluster) && (!specified(payload.cluster) || payload.cluster === environment.clusterId)) &&
            payload.server === environment.id;
        const terminalNativeDelivery = receivedFromPeer && (resolvedWorker || resolvedServer) && payload.request !== true;
        const [, , operation] = dbOperation(payload) ?? [];
        const terminalLogicalDelivery = terminalNativeDelivery && payload.broadcast !== false &&
            operation !== undefined && operation !== 'read';
        if (terminalNativeDelivery && !terminalLogicalDelivery) return;

        payload = {
            ...payload,
            clusterId: environment.clusterId,
            serverId: environment.id,
            workerId: environment.workerId
        };

        const discovered = await getClients(payload, { skipNativeHolders: terminalLogicalDelivery });
        const logicalClients = discovered.clients;
        const nativeHolders = discovered.nativeHolders;
        const serverDestinations = new Map();
        const sourceServerId = receivedFromPeer ? incomingServerId : environment.id;
        const sourceWorkerId = Number(receivedFromPeer ? incomingWorkerId ?? 0 : localWorker);
        const addServerDestination = (serverId, clusterId, workerId) => {
            const hasWorker = workerId !== undefined && workerId !== null;
            if (hasWorker) workerId = Number(workerId);
            if (serverId == null || (hasWorker && !Number.isSafeInteger(workerId)) ||
                !matchesTarget(payload.cluster, clusterId) ||
                !matchesTarget(payload.server, serverId) ||
                !matchesTarget(payload.worker, hasWorker ? workerId : undefined, true)) return;
            const resolvedWorkerId = workerId ?? 0;
            if ((String(serverId) === String(environment.id) && resolvedWorkerId === Number(localWorker)) ||
                (receivedFromPeer && String(serverId) === String(sourceServerId) && resolvedWorkerId === sourceWorkerId)) return;
            const key = JSON.stringify([clusterId ?? null, String(serverId), resolvedWorkerId]);
            if (!serverDestinations.has(key)) serverDestinations.set(key, {
                clientId: serverId,
                serverId,
                clusterId,
                workerId: hasWorker ? workerId : undefined,
                type: 'server',
                nativeHolder: true,
            });
        };
        for (const holder of nativeHolders) {
            addServerDestination(holder.serverId, holder.clusterId, holder.workerId);
        }
        const clients = [...logicalClients, ...serverDestinations.values()];
        const workerTargets = targets(payload.worker);
        const requests = [];
        const resolveCluster = hierarchical && Array.isArray(payload.cluster);
        const resolveServer = hierarchical && Array.isArray(payload.server);
        const clusters = new Set();
        const servers = new Set();
        for (const client of clients) {
            if (client.nativeHolder) {
                const delivery = sendToClient(client, resolvedDestination(payload, client));
                if (payload.request === true) requests.push(delivery);
                else delivery.catch(console.error);
                continue;
            }
            if (discovered.logicalSubscriptions && client.workerId != null) {
                const delivery = sendToClient(client, resolvedDestination(payload, client));
                if (payload.request === true) requests.push(delivery);
                else delivery.catch(console.error);
                continue;
            }
            const origin = client.clientId === payload.clientId;
            const workers = client.workers.filter(id => origin || !workerTargets?.length || workerTargets.includes(id));
            const selected = origin
                ? [client.serverId === environment.id && workers.includes(localWorker) ? localWorker : workers[0]].filter(id => id !== undefined)
                : workerTargets === undefined ? workers.slice(0, 1) : workers;
            const remoteCluster = resolveCluster && !origin && client.clusterId !== environment.clusterId;
            if (remoteCluster && clusters.has(client.clusterId)) continue;
            const remoteServer = resolveServer && !origin && !remoteCluster && client.serverId !== environment.id;
            if (remoteServer && servers.has(client.serverId)) continue;
            const outgoing = { ...payload };
            if (hierarchical && !origin) {
                if (resolveCluster || resolveServer) outgoing.cluster = client.clusterId;
                if (resolveServer && !remoteCluster) outgoing.server = client.serverId;
            }
            const entryDestinations = remoteCluster || remoteServer ? selected.slice(0, 1) : selected;
            const remaining = hierarchical && (receivedFromPeer || resolveCluster || resolveServer || Array.isArray(payload.worker))
                ? entryDestinations.filter(workerId =>
                    !(!origin && client.serverId === environment.id && Number(workerId) === Number(localWorker)) &&
                    !(String(client.serverId) === String(incomingServerId) &&
                        receivedFromPeer && Number(workerId) === Number(incomingWorkerId ?? 0)))
                : entryDestinations;
            for (const workerId of remaining) {
                if (remoteCluster) clusters.add(client.clusterId);
                if (remoteServer) servers.add(client.serverId);
                const terminal = !remoteCluster && !remoteServer;
                const deliveryPayload = terminal
                    ? resolvedDestination(outgoing, client, workerId)
                    : {
                        ...outgoing,
                        ...(Array.isArray(outgoing.cluster) && { cluster: [...outgoing.cluster] }),
                        ...(Array.isArray(outgoing.server) && { server: [...outgoing.server] }),
                        ...(Array.isArray(outgoing.worker) && { worker: [...outgoing.worker] })
                    };
                const delivery = sendToClient({ ...client, workerId }, deliveryPayload);
                if (payload.request === true) requests.push(delivery);
                else delivery.catch(console.error);
            }
        }
        if (payload.request === true) {
            const results = await Promise.all(requests);
            return results.length === 1 ? results[0] : results;
        }
    };
    send.getAwareness = getAwareness;
    return send;
}
