import { createSend } from './core/send.js';

const Send = {
    async init(client) {
        return createSend(client, 'client');
    }
};

export default Send;
