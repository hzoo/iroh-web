import type { Endpoint, EndpointOptions, WasmSource } from "./types.js";
/** Preloads the Wasm module; pass `source` if the `.wasm` cannot be fetched relative to this module. */
export declare function preload(source?: WasmSource): Promise<void>;
export declare function createEndpoint(options?: EndpointOptions): Promise<Endpoint>;
