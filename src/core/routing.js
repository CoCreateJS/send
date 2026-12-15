export const targetValues = value => value === undefined ? [] : Array.isArray(value) ? value : [value];

export const matchesTarget = (target, value) =>
    target === undefined || target === '' ||
    Array.isArray(target) && target.length === 0 ||
    value != null && targetValues(target).some(candidate => String(candidate) === String(value));

export const hasRoutingSelectors = payload =>
    ['cluster', 'server', 'worker', 'client'].some(key => payload[key] !== undefined) ||
    payload.success !== false && !payload.error &&
    /\.(create|update|delete)$/.test(payload.execute || '') &&
    Array.isArray(payload.awareness) && payload.awareness.length > 0;

const rowsFrom = result => [result?.object, result?.data, result].find(Array.isArray) || [];
const errorsInResult = result => Array.isArray(result?.error) ? result.error.length : result?.error;

function configValue(runtime, key) {
    const config = runtime.config;
    const path = key.split('.');
    let value = config;
    for (const part of path) value = value?.[part];
    if (value !== undefined) return value;
    return typeof config?.get === 'function' ? config.get(key) : undefined;
}

function workerIds(record) {
    const ids = new Set();
    if (record?.workerId != null) ids.add(String(record.workerId));
    for (const [key, value] of Object.entries(record?.workers || {})) {
        if (value === false || value?.active === false) continue;
        let id = value?.workerId;
        if (id == null && key.startsWith('worker-')) {
            try {
                const encoded = key.slice(7);
                const decoded = globalThis.Buffer?.from(encoded, 'base64url').toString() ??
                    globalThis.atob?.(encoded.replace(/-/g, '+').replace(/_/g, '/'));
                id = JSON.parse(decoded)[1];
            } catch {}
        }
        if (id != null) ids.add(String(id));
        else if (key.startsWith('worker-')) ids.add('0');
    }
    return [...ids];
}

function queryError(array, result) {
    if (!result || result.success === false || errorsInResult(result)) {
        const detail = Array.isArray(result?.error) ? result.error.join(', ') : result?.error;
        throw new Error(detail || `Unable to discover Send destinations in '${array}'.`);
    }
}

function localAwarenessDestinations(runtime, data, awarenessSupplied) {
    if (!awarenessSupplied || !/\.(create|update|delete)$/.test(data.execute || '')) return [];

    const socket = runtime.socket;
    const organization = socket?.organizations?.get(data.organizationId);
    const recipients = new Set();
    const byReference = socket?.awareness?.get(data.organizationId);
    for (const reference of data.awareness) {
        for (const clientId of byReference?.get(reference) || []) recipients.add(clientId);
    }

    const serverId = runtime.id ?? socket?.serverId;
    const workerId = runtime.workerId ?? socket?.workerId ?? 0;
    const clusterId = runtime.clusterId ?? runtime.cluster_id;
    const clientIds = [...recipients].filter(clientId =>
        organization?.clients?.get(clientId)?.size &&
        matchesTarget(data.client, clientId) &&
        matchesTarget(data.server, serverId) &&
        matchesTarget(data.worker, workerId) &&
        matchesTarget(data.cluster, clusterId));
    if (!clientIds.length || serverId == null) return [];

    return [{
        clientId: clientIds[0],
        clientIds,
        serverId,
        workerId: String(workerId),
        clusterId,
        host: data.host || runtime.host,
        port: runtime.workerHttpsPort ??
            Number(configValue(runtime, 'ports.workerBase') ?? 8000) + Number(workerId),
        local: true,
        scope: {}
    }];
}

export async function resolveDestinations(runtime, input, { direct = false } = {}) {
    let data = { ...input };
    const socket = runtime.socket;
    const serverId = runtime.id ?? socket?.serverId;
    const workerId = runtime.workerId ?? socket?.workerId;
    const currentCluster = runtime.clusterId ?? runtime.cluster_id;

    for (const field of ['server', 'worker']) {
        const values = targetValues(data[field]);
        if (!values.some(value => typeof value === 'string' && value.includes('$'))) continue;
        if (typeof runtime.evaluate !== 'function') continue;
        const event = data.execute;
        const node = new Proxy(Object(event), {
            get(target, key) {
                const value = target[key];
                return typeof value === 'function' ? value.bind(event) : value;
            }
        });
        const resolved = [];
        for (const value of values) {
            const result = typeof value === 'string' && value.includes('$')
                ? await runtime.evaluate({ executeAST: value, node, payload: data })
                : value;
            resolved.push(...targetValues(result));
        }
        data[field] = Array.isArray(data[field]) ? [...new Set(resolved.map(String))] : resolved[0];
    }

    const clientTarget = data.client;
    const awarenessSupplied = data.success !== false && !data.error &&
        /\.(create|update|delete)$/.test(data.execute || '') &&
        Array.isArray(data.awareness) && data.awareness.length > 0;
    const scoped = awarenessSupplied || clientTarget !== undefined;
    if (!hasRoutingSelectors(data)) return [];

    const organizationId = data.organizationId ?? runtime.organizationId;
    if (!organizationId) {
        throw new Error('Send routing requires an organizationId.');
    }
    if (typeof runtime.db?.execute !== 'function') {
        throw new Error('Send destination discovery requires runtime.db.execute.');
    }

    const scope = { organizationId, host: data.host || runtime.host };
    let awarenessRoutes;
    if (awarenessSupplied) {
        awarenessRoutes = new Set();
        const query = { resourceId: { $in: [...new Set(data.awareness)] } };
        for (const array of ['root', 'leaf']) {
            const result = await runtime.db.execute({
                execute: 'db.object.read',
                organizationId,
                storage: 'system',
                database: 'awareness',
                array,
                filter: { query, limit: 0 }
            }, { send: false });
            queryError(array, result);
            for (const entry of rowsFrom(result)) {
                if (!entry?.serverId) continue;
                const workers = Array.isArray(entry.workers) ? entry.workers : [];
                if (!workers.length) awarenessRoutes.add(`${entry.serverId}:*`);
                for (const worker of workers) awarenessRoutes.add(`${entry.serverId}:${worker}`);
            }
        }
    }

    const query = { active: true };
    if (clientTarget !== undefined && clientTarget !== '' &&
        !(Array.isArray(clientTarget) && !clientTarget.length)) {
        query.clientId = { $in: targetValues(clientTarget) };
    }
    const result = await runtime.db.execute({
        execute: 'db.object.read',
        array: 'clients',
        ...scope,
        filter: { query, limit: 0 }
    }, { send: false });
    queryError('clients', result);

    const records = [];
    for (const record of rowsFrom(result)) {
        if (record?.active !== true && record?.active !== 'true') continue;
        const clientId = record.clientId ?? record.uuid;
        if (clientTarget !== undefined && !matchesTarget(clientTarget, clientId)) continue;
        const recordServerId = record.serverId ?? record.clientInfo?.serverId;
        if (!recordServerId) continue;
        const clusterId = record.clusterId ?? record.clientInfo?.clusterId ?? currentCluster;
        const ids = workerIds(record);
        if (!ids.length && record.workerId != null) ids.push(String(record.workerId));
        for (const id of ids) {
            if (awarenessRoutes &&
                !awarenessRoutes.has(`${recordServerId}:${id}`) &&
                !awarenessRoutes.has(`${recordServerId}:*`)) continue;
            const external = String(clusterId ?? '') !== String(currentCluster ?? '');
            if (!external && data.server !== undefined && !matchesTarget(data.server, recordServerId)) continue;
            if (!external && String(recordServerId) === String(serverId) && data.worker !== undefined && !matchesTarget(data.worker, id)) continue;
            if (data.cluster !== undefined && !matchesTarget(data.cluster, clusterId)) continue;
            records.push({
                clientId,
                serverId: recordServerId,
                workerId: id,
                clusterId,
                type: record.type,
                host: record.host || record.clientInfo?.host || scope.host,
                port: Number(record.workerHttpsPort ?? record.clientInfo?.workerHttpsPort ??
                    Number(configValue(runtime, 'ports.workerBase') ?? 8000) + Number(id))
            });
        }
    }

    records.sort((a, b) =>
        String(a.clusterId).localeCompare(String(b.clusterId)) ||
        String(a.serverId).localeCompare(String(b.serverId)) ||
        Number(a.workerId) - Number(b.workerId) ||
        String(a.clientId).localeCompare(String(b.clientId)));
    const visitedRoutes = new Set([
        ...(Array.isArray(data._sendRoute) ? data._sendRoute : []),
        ...(Array.isArray(data._socketRoute) ? data._socketRoute : [])
    ]);

    const select = (items, key, selector, defaultOne, preferred) => {
        const groups = new Map();
        for (const item of items) {
            const value = String(item[key]);
            if (!groups.has(value)) groups.set(value, []);
            groups.get(value).push(item);
        }
        if (selector === undefined) {
            if (!defaultOne) return items;
            const wanted = preferred != null && groups.has(String(preferred))
                ? String(preferred)
                : groups.keys().next().value;
            return wanted == null ? [] : groups.get(wanted);
        }
        if (selector === '') {
            const wanted = preferred != null && groups.has(String(preferred))
                ? String(preferred)
                : groups.keys().next().value;
            return wanted == null ? [] : groups.get(wanted);
        }
        if (Array.isArray(selector) && selector.length === 0) return items;
        return items.filter(item => matchesTarget(selector, item[key]));
    };

    let candidates = records;
    if (data.cluster === undefined && !scoped) {
        candidates = candidates.filter(item =>
            String(item.clusterId ?? '') === String(currentCluster ?? ''));
    } else if (data.cluster === '') {
        candidates = select(candidates, 'clusterId', '', false, currentCluster);
    }
    candidates = select(candidates, 'clusterId', data.cluster,
        data.cluster === undefined && !scoped, currentCluster);

    const destinations = new Map();
    const byCluster = new Map();
    for (const item of candidates) {
        const key = String(item.clusterId ?? '');
        if (!byCluster.has(key)) byCluster.set(key, []);
        byCluster.get(key).push(item);
    }

    for (const clusterItems of byCluster.values()) {
        const externalCluster = String(clusterItems[0]?.clusterId ?? '') !== String(currentCluster ?? '');
        let selected = clusterItems;
        if (externalCluster) {
            selected = select(selected, 'serverId',
                direct && data.server !== undefined ? data.server : '', false);
        } else if (!scoped) selected = select(selected, 'serverId', data.server, true, serverId);
        else if (data.server !== undefined) selected = select(selected, 'serverId', data.server, false);
        if (clientTarget !== undefined) selected = select(selected, 'clientId', clientTarget, false);

        const serverGroups = new Map();
        for (const item of selected) {
            const key = String(item.serverId);
            if (!serverGroups.has(key)) serverGroups.set(key, []);
            serverGroups.get(key).push(item);
        }
        for (const serverItems of serverGroups.values()) {
            const remoteServer = String(serverItems[0]?.serverId) !== String(serverId);
            const delegateWorkerSelection = !direct && (externalCluster || remoteServer);
            const selectedWorkers = delegateWorkerSelection
                ? select(serverItems, 'workerId', '', false)
                : !scoped
                    ? select(serverItems, 'workerId', data.worker, true,
                        serverId === serverItems[0]?.serverId ? workerId ?? 0 : undefined)
                    : data.worker !== undefined
                        ? select(serverItems, 'workerId', data.worker, false)
                        : serverItems;
            const workerGroups = new Map();
            for (const item of selectedWorkers) {
                const key = String(item.workerId);
                if (!workerGroups.has(key)) workerGroups.set(key, []);
                workerGroups.get(key).push(item);
            }
            for (const workerItems of workerGroups.values()) {
                const representative = workerItems.find(item => item.type === 'server') || workerItems[0];
                if (!representative) continue;
                const routeKey = `${representative.clusterId ?? ''}:${representative.serverId}:${representative.workerId}`;
                const localWorker = String(representative.serverId) === String(serverId) &&
                    String(representative.workerId) === String(workerId ?? 0);
                if (visitedRoutes.has(routeKey) && !localWorker) continue;
                const scopeSelectors = {};
                if (direct) {
                    scopeSelectors.cluster = representative.clusterId;
                    scopeSelectors.server = representative.serverId;
                    scopeSelectors.worker = representative.workerId;
                    if (clientTarget !== undefined) scopeSelectors.client = Array.isArray(clientTarget)
                        ? [...clientTarget] : clientTarget;
                    if (awarenessSupplied) scopeSelectors.awareness = [...data.awareness];
                } else if (externalCluster) {
                    scopeSelectors.cluster = representative.clusterId;
                    if (data.server !== undefined) scopeSelectors.server = Array.isArray(data.server)
                        ? [...data.server] : data.server;
                    if (data.worker !== undefined) scopeSelectors.worker = Array.isArray(data.worker)
                        ? [...data.worker] : data.worker;
                    if (clientTarget !== undefined) scopeSelectors.client = Array.isArray(clientTarget)
                        ? [...clientTarget] : clientTarget;
                    if (awarenessSupplied) scopeSelectors.awareness = [...data.awareness];
                } else if (String(representative.serverId) !== String(serverId)) {
                    scopeSelectors.cluster = representative.clusterId;
                    scopeSelectors.server = representative.serverId;
                    if (data.worker !== undefined) scopeSelectors.worker = Array.isArray(data.worker)
                        ? [...data.worker] : data.worker;
                    if (clientTarget !== undefined) scopeSelectors.client = Array.isArray(clientTarget)
                        ? [...clientTarget] : clientTarget;
                    if (awarenessSupplied) scopeSelectors.awareness = [...data.awareness];
                } else if (!localWorker) {
                    scopeSelectors.cluster = representative.clusterId;
                    scopeSelectors.server = representative.serverId;
                    scopeSelectors.worker = representative.workerId;
                    if (clientTarget !== undefined) scopeSelectors.client = data.client;
                    if (awarenessSupplied) scopeSelectors.awareness = data.awareness;
                }

                const endpointKey = localWorker
                    ? `local:${representative.clusterId}:${representative.serverId}:${representative.workerId}`
                    : `${representative.clusterId}:${representative.serverId}:${representative.workerId}`;
                const destination = {
                    ...representative,
                    local: localWorker,
                    scope: scopeSelectors,
                    clientIds: workerItems.map(item => item.clientId).filter(Boolean)
                };
                const previous = destinations.get(endpointKey);
                if (!previous) destinations.set(endpointKey, destination);
                else previous.clientIds = [...new Set([...previous.clientIds, ...destination.clientIds])];
            }
        }
    }

    for (const destination of localAwarenessDestinations(runtime, { ...data, organizationId }, awarenessSupplied)) {
        const key = `local:${destination.clusterId}:${destination.serverId}:${destination.workerId}`;
        const previous = destinations.get(key);
        if (!previous) destinations.set(key, destination);
        else previous.clientIds = [...new Set([...previous.clientIds, ...destination.clientIds])];
    }

    return [...destinations.values()];
}

function hostName(value) {
    if (typeof value !== 'string' || !value.trim()) return '';
    const host = value.split(',')[0].trim();
    try {
        return new URL(/^[a-z][a-z\d+.-]*:\/\//i.test(host) ? host : `https://${host}`).hostname;
    } catch {
        return '';
    }
}

export function resolveEndpoint(runtime, data, destination, transport) {
    const runtimeServerId = runtime.id ?? runtime.socket?.serverId;
    const baseHost = hostName(destination.host || data.host || runtime.host ||
        configValue(runtime, 'host') || runtime.hostname);
    if (!baseHost) throw new Error(`Cannot resolve the host for server '${destination.serverId}'.`);
    const sameServer = String(destination.serverId) === String(runtimeServerId);
    const address = sameServer ? 'localhost' : `${destination.serverId}.${baseHost}`;
    const port = Number(destination.port);
    if (!Number.isInteger(port) || port < 1 || port > 65535) {
        throw new Error(`Cannot resolve a valid port for server '${destination.serverId}' worker '${destination.workerId}'.`);
    }

    const requested = String(data.protocol || String(data.host || '').split(':')[0] || '').toLowerCase();
    const socketProtocol = requested === 'ws' || requested === 'http' ? 'ws' : 'wss';
    const httpProtocol = requested === 'http' || requested === 'ws' ? 'http' : 'https';
    return {
        address,
        port,
        key: `${destination.serverId}:${destination.workerId}:${address}:${port}`,
        socketHost: `${socketProtocol}://${address}:${port}`,
        httpUrl: `${httpProtocol}://${address}:${port}/`,
        sameServer
    };
}
