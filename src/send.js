const socketDispatch = Symbol.for('@cocreate/send.socketDispatch');
const sendDispatcher = Symbol.for('@cocreate/send.dispatcher');
const transports = new Set(['socket', 'http']);

function configValue(runtime, key) {
    const config = runtime.config;
    if (config?.[key] !== undefined) return config[key];
    return typeof config?.get === 'function' ? config.get(key) : undefined;
}

function selectTransport(payload, runtime) {
    const transport = payload.transport ?? runtime.transport ?? configValue(runtime, 'transport') ?? 'socket';
    if (!transports.has(transport)) {
        throw new TypeError(`Unsupported Send transport '${transport}'. Expected 'socket' or 'http'.`);
    }
    return transport;
}

function getSocketSender(runtime) {
    const socket = runtime.socket;
    if (typeof socket?.send === 'function') return { owner: socket, send: socket.send };
    if (typeof socket?.client?.send === 'function') {
        return { owner: socket.client, send: socket.client.send };
    }
    throw new Error('Socket transport requires runtime.socket.send or runtime.socket.client.send.');
}

function httpEndpoint(runtime, payload, environment) {
    const config = runtime.config;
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
        const configuredProtocol = payload.protocol || configValue(runtime, 'protocol') || 'https';
        const protocol = configuredProtocol === 'ws' ? 'http' : configuredProtocol === 'wss' ? 'https' : configuredProtocol;
        if (protocol !== 'http' && protocol !== 'https') {
            throw new TypeError(`Unsupported HTTP transport protocol '${protocol}'.`);
        }
        url = new URL(`${protocol}://${host}`);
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

async function sendHttp(runtime, payload, environment) {
    if (typeof runtime.fetch !== 'function') {
        throw new Error('HTTP transport requires the injected runtime.fetch capability.');
    }

    const headers = {
        Accept: 'application/json',
        'Content-Type': 'application/json'
    };
    if (payload.token) headers.Authorization = `Bearer ${payload.token}`;
    if (payload.apiKey) headers['X-API-Key'] = payload.apiKey;
    if (payload.clientId) headers['X-CoCreate-Client-ID'] = payload.clientId;

    const requestPayload = { ...payload };
    delete requestPayload.token;
    delete requestPayload.apiKey;

    const response = await runtime.fetch.call(runtime, httpEndpoint(runtime, payload, environment), {
        method: 'POST',
        headers,
        body: JSON.stringify(requestPayload)
    });
    const data = await readResponse(response);
    if (response.ok === false) {
        const error = new Error(data?.error || `HTTP request failed (${response.status} ${response.statusText || ''}).`.trim());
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

export function createSend(runtime, environment) {
    if (!runtime || typeof runtime !== 'object') {
        throw new TypeError('Send.init requires an injected runtime object.');
    }

    const send = async payload => {
        if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
            throw new TypeError('Send payload must be an object.');
        }
        if (payload[socketDispatch]) {
            throw new Error('Socket transport delegated back to @cocreate/send.');
        }

        if (selectTransport(payload, runtime) === 'http') {
            return sendHttp(runtime, payload, environment);
        }

        const sender = getSocketSender(runtime);
        if (sender.send[sendDispatcher]) {
            throw new Error('Socket transport cannot delegate to the @cocreate/send dispatcher.');
        }
        const socketPayload = { ...payload, [socketDispatch]: true };
        return sender.send.call(sender.owner, socketPayload);
    };
    Object.defineProperty(send, sendDispatcher, { value: true });
    return send;
}
