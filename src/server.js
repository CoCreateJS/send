import { createSend } from './core/send.js';

export async function init(server) {
    return createSend(server, 'server');
}

const Send = { init };

export { Send };
export default Send;
