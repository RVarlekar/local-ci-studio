import { EventEmitter } from 'node:events';

// One in-process bus. The engine emits, the SSE endpoint forwards to browsers.
export const bus = new EventEmitter();
bus.setMaxListeners(200);
