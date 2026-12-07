import type { Endpoint as EndpointType, EndpointOptions } from "./types.js";
import { createEndpoint, preload } from "./wasm.js";

export type Endpoint = EndpointType;
export const Endpoint = {
  create: (options?: EndpointOptions): Promise<EndpointType> => createEndpoint(options),
  preload,
};

export type {
  BiStream,
  CloseInfo,
  Connection,
  EndpointOptions,
  RecvStream,
  SendStream,
  TransportOptions,
  WasmSource,
} from "./types.js";
export * from "./net.js";
