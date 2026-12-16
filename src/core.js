export function createSend(environment) {
    if (!environment || typeof environment !== 'object') {
        throw new TypeError('Send.init requires an injected runtime object.');
    }

    async function getClients(payload) {
        const {
            organizationId,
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

        if (awareness?.length) {
            query.resourceId = { $in: awareness };
        } else {
            query.active = true;
            if (![clusterTarget, serverTarget, workerTarget, clientTarget].some(specified)) return [];

            if (specified(clientTarget)) {
                if (!all(clientTarget)) query.clientId = predicate(clientTarget);
            } else {
                query.type = 'server';
            }

            if (specified(clusterTarget)) {
                query.clusterId = all(clusterTarget)
                    ? { $ne: environment.clusterId }
                    : predicate(clusterTarget);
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

        const result = await environment.db.execute({
            execute: 'db.object.read',
            organizationId,
            ...(awareness?.length
                ? { storage: 'system', database: 'awareness' }
                : {}),
            array: 'clients',
            filter: {
                query,
                ...(group ? { group } : {}),
                limit: 0
            }
        }, { send: false });

        return result.object || [];
    }

    async function sendToClient(client, payload) {
        if (client.serverId === environment.id &&
            client.workerId === (environment.workerId ?? 0)) {
            const sockets = environment.socket.organizations
                .get(payload.organizationId)?.clients.get(client.clientId);
            if (sockets) {
                const candidates = [...sockets.values()];
                const index = candidates.findIndex(socket => socket.id === payload.socketId);
                if (index > 0) candidates.unshift(candidates.splice(index, 1)[0]);
                return environment.socket.send(candidates, payload);
            }
        }

        const hostname = client.serverId === environment.id
            ? 'localhost'
            : `${client.serverId}.${client.host || environment.host}`;
        const port = client.workerId != null
            ? `:${8000 + Number(client.workerId)}`
            : '';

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

        return environment.socket.client.send(payload);
    }

    return async function send(payload) {
        if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
            throw new TypeError('Send payload must be an object.');
        }

        if (payload.broadcast === false) return

        const clients = await getClients(payload);
        const targets = payload.worker === undefined ? undefined
            : Array.isArray(payload.worker) ? payload.worker : [payload.worker];
        for (const client of clients) {
            const workers = client.workers.filter(id => !targets?.length || targets.includes(id));
            const selected = targets === undefined ? workers.slice(0, 1) : workers;
            for (const workerId of selected) {
                sendToClient({ ...client, workerId }, { ...payload }).catch(console.error);
            }
        }
    };
}
