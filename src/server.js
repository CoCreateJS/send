import { createSend } from './core/send.js';

const Send = {
    async init(server) {
        return createSend(server, 'server');
    }
};

export default Send;
