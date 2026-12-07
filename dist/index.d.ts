import type { Endpoint as EndpointType, EndpointOptions } from "./types.js";
import { preload } from "./wasm.js";
export type Endpoint = EndpointType;
export declare const Endpoint: {
    create: (options?: EndpointOptions) => Promise<EndpointType>;
    preload: typeof preload;
};
export type { BiStream, CloseInfo, Connection, EndpointOptions, RecvStream, SendStream, TransportOptions, WasmSource, } from "./types.js";
export * from "./net.js";
