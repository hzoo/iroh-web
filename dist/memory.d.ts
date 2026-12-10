import type { Endpoint, EndpointOptions } from "./types.js";
export interface MemoryNetwork {
    endpoint(options?: EndpointOptions): Endpoint;
}
export declare function memoryNetwork(): MemoryNetwork;
export declare function memoryPair(alpn: string): [Endpoint, Endpoint];
