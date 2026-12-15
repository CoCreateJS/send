import {
    hasRoutingSelectors,
    hasAwarenessRouting,
    getClients,
    resolveEndpoint
} from './routing.js';

const socketDispatch = Symbol.for('@cocreate/send.socketDispatch');
const sendDispatcher = Symbol.for('@cocreate/send.dispatcher');
const transports = new Set(['socket', 'http']);

function configValue(runtime, key) {
    const config = runtime.config;
    if (config?.[key] !== undefined) return config[key];
    return typeof config?.get === 'function' ? config.get(key) : undefined;
}

function preferredTransport(payload, runtime) {
    const transport = payload.transport ?? configValue(runtime, 'transport') ??
        'socket';
    if (!transports.has(transport)) {
        throw new TypeError(`Unsupported Send transport '${transport}'. Expected 'socket' or 'http'.`);
    }
    return transport;
}

function hasSocketCapability(runtime, destination) {
    const socket = runtime.socket;
    const available = send => typeof send === 'function' && !send[sendDispatcher];
    if (destination?.local === true) return available(socket?.send);
    if (destination?.local === false) return available(socket?.client?.send);
    return available(socket?.send) || available(socket?.client?.send);
}

function selectTransport(payload, runtime, destination, environment = 'server') {
    const configured = preferredTransport(payload, runtime);
    const externalCluster = destination && String(destination.clusterId ?? '') !==
        String(runtime.clusterId ?? runtime.cluster_id ?? '');
    const preferred = externalCluster ? 'http' : configured;
    const available = {
        socket: hasSocketCapability(runtime, destination),
        http: typeof runtime.fetch === 'function'
    };
    if (available[preferred]) return preferred;
    const fallback = preferred === 'socket' ? 'http' : 'socket';
    if (available[fallback]) return fallback;
    throw new Error('Send requires an available runtime.socket.send, runtime.socket.client.send, or runtime.fetch capability.');
}

function getSocketSender(runtime, outbound = false) {
    const socket = runtime.socket;
    if (outbound && typeof socket?.client?.send === 'function' &&
        !socket.client.send[sendDispatcher]) {
        return { owner: socket.client, send: socket.client.send };
    }
    if (typeof socket?.send === 'function' && !socket.send[sendDispatcher]) {
        return { owner: socket, send: socket.send };
    }
    if (typeof socket?.client?.send === 'function' && !socket.client.send[sendDispatcher]) {
        return { owner: socket.client, send: socket.client.send };
    }
    throw new Error('Socket transport requires runtime.socket.send or runtime.socket.client.send.');
}

function toHttpProtocol(value, fallback = 'https') {
    const protocol = String(value || fallback).replace(/:$/, '').toLowerCase();
    if (protocol === 'ws') return 'http';
    if (protocol === 'wss') return 'https';
    if (protocol === 'http' || protocol === 'https') return protocol;
    throw new TypeError(`Unsupported HTTP transport protocol '${protocol}'.`);
}

function httpEndpoint(runtime, payload, environment) {
    const host = payload.host || runtime.host || runtime.hostname ||
        configValue(runtime, 'host') || configValue(runtime, 'hostname');
    if (!host) {
        if (environment === 'client') return '/';
        throw new Error('HTTP transport requires runtime.host, runtime.config.host, or payload.host.');
    }
    if (typeof host !== 'string') throw new TypeError('HTTP transport host must be a string.');

    let url;
    if (/^wss?:\/\//i.test(host)) {
        url = new URL(host.replace(/^wss?:/i, scheme => scheme.toLowerCase() === 'wss:' ? 'https:' : 'http:'));
    } else if (/^https?:\/\//i.test(host)) {
        url = new URL(host);
    } else {
        url = new URL(`${toHttpProtocol(payload.protocol || configValue(runtime, 'protocol'))}://${host}`);
    }
    if (url.protocol !== 'http:' && url.protocol !== 'https:') {
        throw new TypeError(`Unsupported HTTP transport protocol '${url.protocol}'.`);
    }

    const ports = configValue(runtime, 'ports');
    const configuredPort = ports?.[url.protocol === 'https:' ? 'https' : 'http'];
    if (!url.port && Number.isInteger(Number(configuredPort)) &&
        Number(configuredPort) > 0 && Number(configuredPort) <= 65535) {
        url.port = String(configuredPort);
    }
    url.pathname = '/';
    url.search = '';
    url.hash = '';
    return url.toString();
}

async function readResponse(response) {
    if (!response || typeof response.text !== 'function') {
        throw new TypeError('The Fetch capability must return a native Response-like object.');
    }
    const contentType = response.headers?.get?.('content-type') || '';
    const text = await response.text();
    if (!text) return undefined;
    if (!/json/i.test(contentType)) return text;
    try {
        return JSON.parse(text);
    } catch {
        return text;
    }
}

async function sendHttp(runtime, payload, environment, endpoint) {
    if (typeof runtime.fetch !== 'function') {
        throw new Error('HTTP transport requires an available Fetch capability.');
    }
    const headers = {
        Accept: 'application/json',
        'Content-Type': 'application/json'
    };
    if (payload.token) headers.Authorization = `Bearer ${payload.token}`;
    const url = endpoint || httpEndpoint(runtime, payload, environment);
    let apiKey = payload.apiKey;
    if (!apiKey && environment === 'server' && runtime.apiKey && runtime.host &&
        payload.organizationId === runtime.organizationId) {
        const base = new URL(/^[a-z]+:\/\//i.test(runtime.host) ? runtime.host : `https://${runtime.host}`);
        const target = new URL(url);
        if (target.protocol === 'https:' && (target.hostname === base.hostname ||
            target.hostname.endsWith('.' + base.hostname))) apiKey = runtime.apiKey;
    }
    if (apiKey) headers['X-API-Key'] = apiKey;
    if (payload.clientId) headers['X-CoCreate-Client-ID'] = payload.clientId;

    const requestPayload = { ...payload };
    delete requestPayload.token;
    delete requestPayload.apiKey;
    delete requestPayload.transport;
    delete requestPayload._sendRoute;

    const response = await runtime.fetch.call(runtime, url, {
        ...(apiKey && environment === 'server' ? { redirect: 'error' } : {}),
        method: 'POST',
        headers,
        body: JSON.stringify(requestPayload)
    });
    const data = await readResponse(response);
    if (response.ok === false) {
        const error = new Error(data?.error ||
            `HTTP request failed (${response.status} ${response.statusText || ''}).`.trim());
        error.name = 'SendError';
        error.response = {
            status: response.status,
            statusText: response.statusText,
            headers: response.headers,
            url: response.url,
            data
        };
        throw error;
    }
    return data;
}

function addRouteMarkers(payload, runtime, destination) {
    const serverId = runtime.id ?? runtime.socket?.serverId;
    const workerId = runtime.workerId ?? runtime.socket?.workerId ?? 0;
    const clusterId = runtime.clusterId ?? runtime.cluster_id ?? '';
    const source = serverId == null ? [] : [`${clusterId}:${serverId}:${workerId}`];
    const target = [`${destination.clusterId ?? ''}:${destination.serverId}:${destination.workerId}`];
    const routes = [...new Set([
        ...(Array.isArray(payload._sendRoute) ? payload._sendRoute : []),
        ...(Array.isArray(payload._socketRoute) ? payload._socketRoute : []),
        ...source,
        ...target
    ])];
    return {
        ...payload,
        ...destination.scope,
        _sendRoute: routes,
        _socketRoute: routes
    };
}

async function dispatchSocket(runtime, payload, { outbound = false, response = false, options = {} } = {}) {
    const sender = getSocketSender(runtime, outbound);
    if (sender.send[sendDispatcher]) {
        throw new Error('Socket transport cannot delegate to the @cocreate/send dispatcher.');
    }
    const socketPayload = { ...payload };
    Object.defineProperty(socketPayload, socketDispatch, { value: true });
    if (response && typeof runtime.socket?.request === 'function' && !outbound) {
        return runtime.socket.request(socketPayload, options);
    }
    return sender.send.call(sender.owner, socketPayload, options);
}

async function preparePayload(runtime, payload, environment) {
    const prepared = { ...payload };
    const socket = runtime.socket;
    if (prepared.organizationId == null) {
        if (runtime.organizationId != null) prepared.organizationId = runtime.organizationId;
        else if (environment === 'client' && typeof socket?.organizationId === 'function') {
            prepared.organizationId = await socket.organizationId();
        }
    }
    if (prepared.clientId == null && socket?.clientId != null) prepared.clientId = socket.clientId;
    if (prepared.userId == null && socket?.userId != null) prepared.userId = socket.userId;
    if (environment === 'client' && prepared.apiKey == null && socket?.apiKey != null) prepared.apiKey = socket.apiKey;
    if (prepared.host == null && (socket?.host || runtime.host)) prepared.host = socket?.host || runtime.host;
    return prepared;
}

function responseListener(runtime, payload) {
    if (!payload.uuid || typeof runtime.responseListeners?.get !== 'function') return;
    const respond = runtime.responseListeners.get(payload.uuid);
    return typeof respond === 'function' ? { respond } : undefined;
}

function socketResponse(runtime, payload) {
    const sockets = runtime.socket?.sockets;
    return payload.response === true && payload.socketId &&
        typeof sockets?.has === 'function' && sockets.has(payload.socketId);
}

async function sendClient(runtime, payload, transport, options) {
    if (transport === 'http') return sendHttp(runtime, payload, 'client');
    return dispatchSocket(runtime, payload, {
        response: payload.response === true,
        options
    });
}

async function sendServer(runtime, payload, transport, options) {
    // --- POST-EXECUTION METADATA LOGGING ---
    if (
        !payload.error && // Only log successful operations
        payload.success !== false &&
        payload.log !== false &&
        payload.log !== "false" &&
        payload.array !== "activities" &&
        !payload.execute?.endsWith(".read") &&
        payload.execute !== "updateUserStatus" &&
        payload.execute !== "userStatus" &&
        payload.execute !== "crdt" &&
        payload.execute !== "cursor"
    ) {
        let logPayload = {
            execute: payload.execute,
            organizationId: payload.organizationId,
            userId: payload.userId,
            timestamp: new Date().toISOString()
        };

        if (payload.array) logPayload.array = payload.array;

        if (payload.object) {
            if (Array.isArray(payload.object)) {
                const skeletonArray = [];
                for (const item of payload.object) {
                    if (item && item.uuid) skeletonArray.push({ uuid: item.uuid });
                }
                if (skeletonArray.length > 0) logPayload.object = skeletonArray;
            } else if (payload.object.uuid) {
                logPayload.object = { uuid: payload.object.uuid };
            }
        }

        void runtime.db?.execute({
            execute: "db.object.create",
            host: payload.host,
            array: "activities",
            log: false,
            object: logPayload,
            organizationId: payload.organizationId
        });
    }

    runtime.socket?.registerAwareness?.(payload);
    if (!hasRoutingSelectors(payload)) {
        if (transport === 'http') return sendHttp(runtime, payload, 'server');
        return dispatchSocket(runtime, payload, {
            response: payload.response === true,
            options
        });
    }

    const clients = await getClients(runtime, payload);
    if (!clients.length) {
        if (hasAwarenessRouting(payload) && payload.response !== true) return;
        throw new Error('No eligible Send clients matched the routing selectors.');
    }

    const responses = [];
    for (const client of clients) {
        let response;
        if (runtime.socket?.client?.has(client.clientId, payload.organizationId)) {
            const routed = { ...payload, client: [client.clientId] };
            delete routed.awareness;
            delete routed.transport;
            response = await dispatchSocket(runtime, routed, {
                response: payload.response === true,
                options
            });
        } else if (client.type === 'server') {
            const deliveryTransport = selectTransport(payload, runtime, { ...client, local: false });
            const endpoint = resolveEndpoint(runtime, payload, client, deliveryTransport);
            const routed = addRouteMarkers(payload, runtime, client);
            routed.cluster = client.clusterId;
            routed.server = client.serverId;
            routed.worker = client.workerId;
            routed.host = endpoint.socketHost;
            delete routed.transport;
            if (deliveryTransport === 'http') {
                response = await sendHttp(runtime, routed, 'server', endpoint.httpUrl);
            } else {
                response = await dispatchSocket(runtime, routed, {
                    outbound: true,
                    response: payload.response === true,
                    options
                });
            }
        } else continue;
        if (payload.response === true) responses.push(response);
    }

    if (payload.response !== true) return undefined;
    const result = responses.length === 1 ? responses[0] : responses;
    if (payload.socketId) {
        const responsePayload = result && typeof result === 'object'
            ? { ...payload, ...result, uuid: payload.uuid, response: true }
            : { ...payload, result, response: true };
        delete responsePayload.transport;
        await dispatchSocket(runtime, responsePayload, { options });
    }
    return result;
}

export function createSend(runtime, environment) {
    if (!runtime || typeof runtime !== 'object') {
        throw new TypeError('Send.init requires an injected runtime object.');
    }

    const send = async (payload, options = {}) => {
        if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
            throw new TypeError('Send payload must be an object.');
        }
        if (payload[socketDispatch]) {
            throw new Error('Socket transport delegated back to @cocreate/send.');
        }

        const prepared = await preparePayload(runtime, payload, environment);
        const pendingHttpResponse = environment === 'server' && responseListener(runtime, prepared);
        if (pendingHttpResponse) return pendingHttpResponse.respond(prepared);

        if (environment === 'server' && socketResponse(runtime, prepared)) {
            return dispatchSocket(runtime, prepared, { options });
        }

        const transport = selectTransport(prepared, runtime, undefined, environment);
        return environment === 'server'
            ? sendServer(runtime, prepared, transport, options)
            : sendClient(runtime, prepared, transport, options);
    };
    Object.defineProperty(send, sendDispatcher, { value: true });
    return send;
}
