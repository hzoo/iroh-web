import { createEndpoint, preload } from "./wasm.js";
export const Endpoint = {
    create: (options) => createEndpoint(options),
    preload,
};
export * from "./net.js";
