/* tslint:disable */
/* eslint-disable */
/**
 * The `ReadableStreamType` enum.
 *
 * *This API requires the following crate features to be activated: `ReadableStreamType`*
 */

export type ReadableStreamType = "bytes";

export class Connection {
    private constructor();
    free(): void;
    [Symbol.dispose](): void;
    acceptBi(): Promise<Array<any>>;
    acceptUni(): Promise<RecvStream>;
    close(code: number, reason: string): void;
    closed(): Promise<any>;
    openBi(): Promise<Array<any>>;
    openUni(): Promise<SendStream>;
    readonly alpn: string;
    readonly isClosed: boolean;
    readonly remoteId: string;
}

export class Endpoint {
    private constructor();
    free(): void;
    [Symbol.dispose](): void;
    accept(): Promise<Connection | undefined>;
    close(): Promise<void>;
    connect(target: string, alpn: string): Promise<Connection>;
    static create(options: any): Promise<Endpoint>;
    online(): Promise<void>;
    ticket(): string;
    readonly id: string;
}

export class IntoUnderlyingByteSource {
    private constructor();
    free(): void;
    [Symbol.dispose](): void;
    cancel(): void;
    pull(controller: ReadableByteStreamController): Promise<any>;
    start(controller: ReadableByteStreamController): void;
    readonly autoAllocateChunkSize: number;
    readonly type: ReadableStreamType;
}

export class IntoUnderlyingSink {
    private constructor();
    free(): void;
    [Symbol.dispose](): void;
    abort(reason: any): Promise<any>;
    close(): Promise<any>;
    write(chunk: any): Promise<any>;
}

export class IntoUnderlyingSource {
    private constructor();
    free(): void;
    [Symbol.dispose](): void;
    cancel(): void;
    pull(controller: ReadableStreamDefaultController): Promise<any>;
}

export class RecvStream {
    private constructor();
    free(): void;
    [Symbol.dispose](): void;
    readExact(len: number): Promise<Uint8Array | undefined>;
    read(max: number): Promise<Uint8Array | undefined>;
    stop(code: number): void;
}

export class SendStream {
    private constructor();
    free(): void;
    [Symbol.dispose](): void;
    finish(): Promise<void>;
    reset(code: number): void;
    setPriority(priority: number): void;
    write(bytes: Uint8Array): Promise<void>;
}

export function start(): void;

export type InitInput = RequestInfo | URL | Response | BufferSource | WebAssembly.Module;

export interface InitOutput {
    readonly memory: WebAssembly.Memory;
    readonly __wbg_connection_free: (a: number, b: number) => void;
    readonly __wbg_endpoint_free: (a: number, b: number) => void;
    readonly __wbg_intounderlyingbytesource_free: (a: number, b: number) => void;
    readonly __wbg_intounderlyingsink_free: (a: number, b: number) => void;
    readonly __wbg_intounderlyingsource_free: (a: number, b: number) => void;
    readonly __wbg_recvstream_free: (a: number, b: number) => void;
    readonly __wbg_sendstream_free: (a: number, b: number) => void;
    readonly connection_acceptBi: (a: number) => number;
    readonly connection_acceptUni: (a: number) => number;
    readonly connection_alpn: (a: number, b: number) => void;
    readonly connection_close: (a: number, b: number, c: number, d: number) => void;
    readonly connection_closed: (a: number) => number;
    readonly connection_isClosed: (a: number) => number;
    readonly connection_openBi: (a: number) => number;
    readonly connection_openUni: (a: number) => number;
    readonly connection_remoteId: (a: number, b: number) => void;
    readonly endpoint_accept: (a: number) => number;
    readonly endpoint_close: (a: number) => number;
    readonly endpoint_connect: (a: number, b: number, c: number, d: number, e: number) => number;
    readonly endpoint_create: (a: number) => number;
    readonly endpoint_id: (a: number, b: number) => void;
    readonly endpoint_online: (a: number) => number;
    readonly endpoint_ticket: (a: number, b: number) => void;
    readonly intounderlyingbytesource_autoAllocateChunkSize: (a: number) => number;
    readonly intounderlyingbytesource_cancel: (a: number) => void;
    readonly intounderlyingbytesource_pull: (a: number, b: number) => number;
    readonly intounderlyingbytesource_start: (a: number, b: number) => void;
    readonly intounderlyingbytesource_type: (a: number) => number;
    readonly ring_core_0_17_14__bn_mul_mont: (a: number, b: number, c: number, d: number, e: number, f: number) => void;
    readonly intounderlyingsink_abort: (a: number, b: number) => number;
    readonly intounderlyingsink_close: (a: number) => number;
    readonly intounderlyingsink_write: (a: number, b: number) => number;
    readonly intounderlyingsource_cancel: (a: number) => void;
    readonly intounderlyingsource_pull: (a: number, b: number) => number;
    readonly recvstream_read: (a: number, b: number) => number;
    readonly recvstream_readExact: (a: number, b: number) => number;
    readonly recvstream_stop: (a: number, b: number) => void;
    readonly sendstream_finish: (a: number) => number;
    readonly sendstream_reset: (a: number, b: number) => void;
    readonly sendstream_setPriority: (a: number, b: number) => void;
    readonly sendstream_write: (a: number, b: number, c: number) => number;
    readonly start: () => void;
    readonly __wasm_bindgen_func_elem_4245: (a: number, b: number, c: number, d: number) => void;
    readonly __wasm_bindgen_func_elem_4307: (a: number, b: number, c: number, d: number) => void;
    readonly __wasm_bindgen_func_elem_3281: (a: number, b: number, c: number) => void;
    readonly __wasm_bindgen_func_elem_3281_37: (a: number, b: number, c: number) => void;
    readonly __wasm_bindgen_func_elem_3281_38: (a: number, b: number, c: number) => void;
    readonly __wasm_bindgen_func_elem_5432: (a: number, b: number) => void;
    readonly __wasm_bindgen_func_elem_6652: (a: number, b: number) => void;
    readonly __wbindgen_export: (a: number, b: number) => number;
    readonly __wbindgen_export2: (a: number, b: number, c: number, d: number) => number;
    readonly __wbindgen_export3: (a: number) => void;
    readonly __wbindgen_export4: (a: number, b: number, c: number) => void;
    readonly __wbindgen_export5: (a: number, b: number) => void;
    readonly __wbindgen_add_to_stack_pointer: (a: number) => number;
    readonly __wbindgen_start: () => void;
}

export type SyncInitInput = BufferSource | WebAssembly.Module;

/**
 * Instantiates the given `module`, which can either be bytes or
 * a precompiled `WebAssembly.Module`.
 *
 * @param {{ module: SyncInitInput }} module - Passing `SyncInitInput` directly is deprecated.
 *
 * @returns {InitOutput}
 */
export function initSync(module: { module: SyncInitInput } | SyncInitInput): InitOutput;

/**
 * If `module_or_path` is {RequestInfo} or {URL}, makes a request and
 * for everything else, calls `WebAssembly.instantiate` directly.
 *
 * @param {{ module_or_path: InitInput | Promise<InitInput> }} module_or_path - Passing `InitInput` directly is deprecated.
 *
 * @returns {Promise<InitOutput>}
 */
export default function __wbg_init (module_or_path?: { module_or_path: InitInput | Promise<InitInput> } | InitInput | Promise<InitInput>): Promise<InitOutput>;
