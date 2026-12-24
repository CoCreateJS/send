export function createSend(environment) {
    if (!environment || typeof environment !== 'object') {
        throw new TypeError('Send.init requires an injected runtime object.');
    }

    const specified = target => target !== undefined;
    const all = target => Array.isArray(target) && target.length === 0;
    const targets = target => !specified(target) ? undefined
        : Array.isArray(target) ? target : [target];
    const predicate = target => Array.isArray(target) ? { $in: target } : target;
    const matchesTarget = (target, value, numeric = false) => {
        if (target === undefined) return true;
        const matches = candidate => numeric
            ? Number(candidate) === Number(value)
            : String(candidate) === String(value);
        return Array.isArray(target) ? target.length === 0 || target.some(matches) : matches(target);
    }
    function localWorkerIds(target) {
        if (target !== undefined && !Array.isArray(target)) return [target];
        if (Array.isArray(target) && target.length) return target;
        const workerIds = environment.config?.get?.('workerIds');
        return Array.isArray(workerIds) ? [...workerIds] : undefined;
    }
    async function getClients(payload) {
        const {
            organizationId,
            clientId,
            broadcast,
            awareness,
            cluster: clusterTarget,
            server: serverTarget,
            worker: workerTarget,
            client: clientTarget
        } = payload;

        const query = {};
        let group;

        if (broadcast === false) {
            if (!clientId) return [];
            Object.assign(query, { active: true, clientId });
        } else if (awareness?.length) {
            query.resourceId = { $in: awareness };
            query.serverId = environment.id;
            query.workerId = environment.workerId ?? 0;
            group = { key: 'clientId', limit: 1 };
        } else {
            query.active = true;
            if (![clusterTarget, serverTarget, workerTarget, clientTarget].some(specified)) {
                if (!clientId) return [];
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

        const result = await environment.db.execute({
            execute: 'db.object.read',
            organizationId,
            ...(broadcast !== false && awareness?.length
                ? { storage: 'system', database: 'awareness' }
                : {}),
            array: 'clients',
            filter: {
                query,
                ...(group ? { group } : {}),
                limit: 0
            }
        }, { send: false });

        const clients = result.object || [];
        if (!clientId) return clients;

        // The originating logical client receives one acknowledgement regardless of fan-out.
        const origin = clients.filter(client => client.clientId === clientId);
        if (broadcast !== false && !origin.length) {
            const result = await environment.db.execute({
                execute: 'db.object.read', organizationId, array: 'clients',
                filter: { query: { active: true, clientId }, limit: 0 }
            }, { send: false });
            origin.push(...(result.object || []));
        }
        const local = origin.find(client => client.serverId === environment.id &&
            client.workers?.includes(environment.workerId ?? 0));
        const selected = local || origin[0];
        const recipients = clients.filter(client => client.clientId !== clientId);
        if (selected) recipients.unshift(selected);
        return recipients;
    }

    async function getNativeHolders(payload) {
        if (payload.broadcast === false || !payload.awareness?.length) return [];
        const result = await environment.db.execute({
            execute: 'db.object.read',
            organizationId: payload.organizationId,
            storage: 'system',
            database: 'awareness',
            array: 'leaf',
            filter: {
                query: { resourceId: { $in: payload.awareness }, kind: 'leaf' },
                limit: 0
            }
        }, { send: false });
        return result.object || [];
    }

    async function getServerInstances(payload) {
        if (payload.broadcast === false || !payload.awareness?.length) return [];
        const query = { active: true, type: 'server' };
        if (specified(payload.cluster)) {
            if (!all(payload.cluster)) query.clusterId = predicate(payload.cluster);
        } else if (all(payload.server) || specified(payload.worker)) {
            query.clusterId = environment.clusterId;
        }
        if (specified(payload.server) && !all(payload.server)) query.serverId = predicate(payload.server);
        else if (!specified(payload.server) && specified(payload.worker)) query.serverId = environment.id;
        if (specified(payload.worker) && !all(payload.worker)) query.workers = { $in: targets(payload.worker) };

        const result = await environment.db.execute({
            execute: 'db.object.read',
            organizationId: payload.organizationId,
            array: 'clients',
            filter: { query, limit: 0 }
        }, { send: false });
        return result.object || [];
    }

    function transportPayload(payload) {
        if (!payload.awareness?.length || !Array.isArray(payload.object)) return payload;
        return {
            ...payload,
            object: payload.object.map(object => object && typeof object === 'object'
                ? Object.fromEntries(Object.entries(object))
                : object)
        };
    }

    async function sendToClient(client, payload) {
        payload = transportPayload(payload);
        if (client.serverId === environment.id &&
            Number(client.workerId ?? 0) === Number(environment.workerId ?? 0)) {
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
        const port = `:${basePort + Math.max(0, workerId - 1)}`;

        payload.host = `${hostname}${port}`;
        payload.apiKey = payload.apiKey || environment.apiKey;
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

    return async function send(payload) {
        if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
            throw new TypeError('Send payload must be an object.');
        }

        const incomingServerId = payload.serverId;
        const incomingWorkerId = payload.workerId;
        const localWorker = environment.workerId ?? 0;
        const receivedFromPeer = environment.id != null && incomingServerId != null &&
            (String(incomingServerId) !== String(environment.id) ||
                Number(incomingWorkerId ?? 0) !== Number(localWorker));
        const hierarchical = payload.broadcast !== false && payload.request !== true &&
            !payload.awareness?.length && !specified(payload.client);
        const resolvedWorker = payload.worker !== undefined && !Array.isArray(payload.worker) &&
            (!Array.isArray(payload.cluster) && (!specified(payload.cluster) || payload.cluster === environment.clusterId)) &&
            (!Array.isArray(payload.server) && (!specified(payload.server) || payload.server === environment.id)) &&
            Number(payload.worker) === Number(localWorker);
        if (hierarchical && receivedFromPeer && resolvedWorker) return;

        payload = {
            ...payload,
            clusterId: environment.clusterId,
            serverId: environment.id,
            workerId: environment.workerId
        };

        const localServer = payload.cluster === environment.clusterId && payload.server === environment.id;
        const localWorkers = hierarchical && localServer ? localWorkerIds(payload.worker) : undefined;
        const logicalClients = localWorkers === undefined
            ? await getClients(payload)
            : localWorkers.length ? [{
                clientId: environment.id,
                serverId: environment.id,
                clusterId: environment.clusterId,
                type: 'server',
                workers: localWorkers
            }] : [];
        const nativeHolders = await getNativeHolders(payload);
        const serverInstances = await getServerInstances(payload);
        const serverDestinations = new Map();
        const sourceServerId = receivedFromPeer ? incomingServerId : environment.id;
        const sourceWorkerId = Number(receivedFromPeer ? incomingWorkerId ?? 0 : localWorker);
        const addServerDestination = (serverId, clusterId, workerId) => {
            workerId = Number(workerId ?? 0);
            if (serverId == null || !Number.isSafeInteger(workerId) ||
                !matchesTarget(payload.cluster, clusterId) ||
                !matchesTarget(payload.server, serverId) ||
                !matchesTarget(payload.worker, workerId, true)) return;
            if ((String(serverId) === String(environment.id) && workerId === Number(localWorker)) ||
                (receivedFromPeer && String(serverId) === String(sourceServerId) && workerId === sourceWorkerId)) return;
            if (String(serverId) === String(environment.id)) {
                const memberIds = localWorkerIds();
                if (Array.isArray(memberIds) && !memberIds.some(id => Number(id) === workerId)) return;
            }
            const key = JSON.stringify([clusterId ?? null, String(serverId), workerId]);
            if (!serverDestinations.has(key)) serverDestinations.set(key, {
                clientId: serverId,
                serverId,
                clusterId,
                workerId,
                workers: [workerId],
                type: 'server',
            });
        };
        for (const server of serverInstances) {
            const workers = Array.isArray(server.workers) ? server.workers : [server.workerId ?? server.clientInfo?.workerId ?? 0];
            for (const workerId of workers) addServerDestination(server.serverId, server.clusterId, workerId);
        }
        for (const holder of nativeHolders) {
            if (!payload.awareness.includes(holder.resourceId)) continue;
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
            if (payload.broadcast !== false && payload.awareness?.length && client.workerId != null) {
                const delivery = sendToClient(client, { ...payload, worker: client.workerId });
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
                const deliveryPayload = {
                    ...outgoing,
                    ...(Array.isArray(outgoing.cluster) && { cluster: [...outgoing.cluster] }),
                    ...(Array.isArray(outgoing.server) && { server: [...outgoing.server] }),
                    ...(Array.isArray(outgoing.worker) && { worker: [...outgoing.worker] }),
                    ...(terminal && {
                        worker: workerId
                    }),
                    ...(terminal && hierarchical && { cluster: client.clusterId, server: client.serverId })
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
}
