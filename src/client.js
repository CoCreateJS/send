import { createSend } from './core/send.js';

export async function init() {
    return createSend(window.CoCreate, 'client');
}

const Send = { init };

export { Send };
export default Send;
