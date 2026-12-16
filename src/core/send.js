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

        if (awareness?.length) {
            query.resourceId = { $in: awareness };
        } else {
            for (const [key, target] of Object.entries({
                clusterId: clusterTarget,
                serverId: serverTarget,
                workerId: workerTarget,
                clientId: clientTarget
            })) {
                if (target !== undefined && target !== '') {
                    query[key] = Array.isArray(target) ? { $in: target } : target;
                }
            }
            if (!Object.keys(query).length) return [];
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
                limit: 0
            }
        }, { send: false });

        return result.object || [];
    }

    async function sendToClient(client, payload) {
        if (
            environment.socket.client.has(client.clientId, payload.organizationId) ||
            client.type !== 'server'
        ) {
            return environment.socket.send(client.clientId, payload);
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
        for (const client of clients) {
            sendToClient(client, { ...payload }).catch(console.error);
        }
    };
}
