import { createSend } from './core.js';

export async function init(client) {
    return createSend(client);
}

const Send = { init };

export { Send };
export default Send;
