export function createSend(environment) {
    if (!environment || typeof environment !== 'object') {
        throw new TypeError('Send.init requires an injected runtime object.');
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

        const predicate = target => Array.isArray(target)
            ? { $in: target }
            : target;
        const specified = target => target !== undefined;
        const all = target => Array.isArray(target) && target.length === 0;
        const allOrganizationWorkers = all(clusterTarget) && all(serverTarget) && all(workerTarget);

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
                else if (!allOrganizationWorkers) query.clusterId = { $ne: environment.clusterId };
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
                    query.workers = { $in: Array.isArray(workerTarget) ? workerTarget : [workerTarget] };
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

        payload = {
            ...payload,
            clusterId: environment.clusterId,
            serverId: environment.id,
            workerId: environment.workerId
        };

        const clients = await getClients(payload);
        const targets = payload.worker === undefined ? undefined
            : Array.isArray(payload.worker) ? payload.worker : [payload.worker];
        const allOrganizationWorkers = Array.isArray(payload.cluster) && payload.cluster.length === 0 &&
            Array.isArray(payload.server) && payload.server.length === 0 &&
            Array.isArray(payload.worker) && payload.worker.length === 0;
        const requests = [];
        for (const client of clients) {
            if (payload.broadcast !== false && payload.awareness?.length && client.workerId != null) {
                const delivery = sendToClient(client, { ...payload });
                if (payload.request === true) requests.push(delivery);
                else delivery.catch(console.error);
                continue;
            }
            const origin = client.clientId === payload.clientId;
            const workers = client.workers.filter(id => origin || !targets?.length || targets.includes(id));
            const localWorker = environment.workerId ?? 0;
            const selected = origin
                ? [client.serverId === environment.id && workers.includes(localWorker) ? localWorker : workers[0]].filter(id => id !== undefined)
                : targets === undefined ? workers.slice(0, 1) : workers;
            const destinations = allOrganizationWorkers
                ? selected.filter(workerId => origin || client.serverId !== environment.id ||
                    Number(workerId) !== Number(localWorker))
                : selected;
            for (const workerId of destinations) {
                const delivery = sendToClient({ ...client, workerId }, { ...payload });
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
