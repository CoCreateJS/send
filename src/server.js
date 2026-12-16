import { createSend } from './core/send.js';

export async function init(server) {
    return createSend(server);
}

const Send = { init };

export { Send };
export default Send;
