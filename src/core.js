export function createSend(environment) {
    if (!environment || typeof environment !== 'object') {
        throw new TypeError('Send.init requires an injected runtime object.');
    }

    const specified = target => target !== undefined;
    const all = target => Array.isArray(target) && target.length === 0;
    const targets = target => !specified(target) ? undefined
        : Array.isArray(target) ? target : [target];
    const predicate = target => Array.isArray(target) ? { $in: target } : target;
    const allOrganizationWorkers = ({ cluster, server, worker }) =>
        all(cluster) && all(server) && all(worker);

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
            query.active = true;
            query.clientId = clientId;
        } else if (awareness?.length) {
            query.resourceId = { $in: awareness };
            group = { key: 'clientId', limit: 1 };
        } else {
            query.active = true;
            if (![clusterTarget, serverTarget, workerTarget, clientTarget].some(specified)) {
                if (!clientId) return [];
                query.clientId = clientId;
            } else {

            if (specified(clientTarget)) {
                if (!all(clientTarget)) query.clientId = predicate(clientTarget);
            } else {
                query.type = 'server';
            }

            if (specified(clusterTarget)) {
                if (!all(clusterTarget)) query.clusterId = predicate(clusterTarget);
                else if (!allOrganizationWorkers(payload)) query.clusterId = { $ne: environment.clusterId };
                if (!specified(serverTarget) && !specified(workerTarget) && !specified(clientTarget)) {
                    group = { key: 'clusterId', limit: 1 };
                }
            } else if (all(serverTarget) || (!specified(serverTarget) && specified(workerTarget))) {
                query.clusterId = environment.clusterId;
            }

            if (specified(serverTarget) && !all(serverTarget)) {
                query.serverId = predicate(serverTarget);
            } else if (!specified(serverTarget) && specified(workerTarget) && !specified(clusterTarget)) {
                query.serverId = environment.id;
            }

            if (specified(workerTarget)) {
                if (!all(workerTarget)) {
                    query.workers = { $in: targets(workerTarget) };
                }
            }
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

    async function sendToClient(client, payload) {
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
        if (payload.transport === 'http') {
            payload.apiKey = payload.apiKey || environment.apiKey;
            return environment.fetch(`https://${payload.host}/`, {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json'
                },
                body: JSON.stringify(payload)
            });
        }

        payload.apiKey = payload.apiKey || environment.apiKey;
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
        const resolvedWorker = payload.worker !== undefined && !Array.isArray(payload.worker) &&
            (!Array.isArray(payload.cluster) && (!specified(payload.cluster) || payload.cluster === environment.clusterId)) &&
            (!Array.isArray(payload.server) && (!specified(payload.server) || payload.server === environment.id)) &&
            Number(payload.worker) === Number(localWorker);
        if (receivedFromPeer && resolvedWorker) return;

        payload = {
            ...payload,
            clusterId: environment.clusterId,
            serverId: environment.id,
            workerId: environment.workerId
        };

        const clients = await getClients(payload);
        const workerTargets = targets(payload.worker);
        const requests = [];
        const hierarchical = payload.broadcast !== false && payload.request !== true &&
            !payload.awareness?.length && !specified(payload.client);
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
            const localWorker = environment.workerId ?? 0;
            const selected = origin
                ? [client.serverId === environment.id && workers.includes(localWorker) ? localWorker : workers[0]].filter(id => id !== undefined)
                : workerTargets === undefined ? workers.slice(0, 1) : workers;
            const remoteCluster = resolveCluster && !origin && client.clusterId !== environment.clusterId;
            if (remoteCluster && clusters.has(client.clusterId)) continue;
            const remoteServer = resolveServer && !origin && !remoteCluster && client.serverId !== environment.id;
            if (remoteServer && servers.has(client.serverId)) continue;
            const destinations = allOrganizationWorkers(payload)
                ? selected.filter(workerId => origin || client.serverId !== environment.id ||
                    Number(workerId) !== Number(localWorker))
                : selected;
            const outgoing = { ...payload };
            if (hierarchical && !origin) {
                if (resolveCluster || resolveServer) outgoing.cluster = client.clusterId;
                if (resolveServer && !remoteCluster) outgoing.server = client.serverId;
            }
            const entryDestinations = remoteCluster || remoteServer ? destinations.slice(0, 1) : destinations;
            const remaining = receivedFromPeer
                ? entryDestinations.filter(workerId =>
                    !(client.serverId === environment.id && Number(workerId) === Number(localWorker)) &&
                    !(String(client.serverId) === String(incomingServerId) &&
                        Number(workerId) === Number(incomingWorkerId ?? 0)))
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
