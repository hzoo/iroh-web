import type { BiStream, Connection, Endpoint, RecvStream, SendStream } from "./types.js";
type KeyStorage = Pick<Storage, "getItem" | "setItem">;
/**
 * Loads or generates a 32-byte hex-encoded secret key under `name`.
 * Use `sessionStorage` for accepting endpoints so multiple tabs do not share one `EndpointId`
 * (two tabs with the same key contend on the relay and the older tab stops receiving).
 */
export declare function loadOrCreateKey(storage: KeyStorage, name: string): Uint8Array;
export declare class TimeoutError extends Error {
    name: string;
}
export interface DialOptions {
    /** Per-attempt timeout in ms, including `online()` (default 10000). */
    timeoutMs?: number;
    /** Number of dial attempts (default 3). */
    attempts?: number;
    signal?: AbortSignal;
}
export declare function dial(endpoint: Endpoint, target: string, alpn: string, { timeoutMs, attempts, signal }?: DialOptions): Promise<Connection>;
export interface Pool {
    /** Runs `work` on a pooled connection to `target`, retrying once on a fresh connection if a reused one had closed. */
    use<T>(target: string, alpn: string, work: (connection: Connection) => T | Promise<T>, options?: DialOptions): Promise<T>;
    close(): void;
}
/** Connection pool that closes idle connections after `idleMs` (default 60000). */
export declare function pool(endpoint: Endpoint, { idleMs }?: {
    idleMs?: number;
}): Pool;
export declare const MAX_FRAME: number;
export declare function writeFrame(send: SendStream, payload: Uint8Array): Promise<void>;
export declare function readFrame(recv: RecvStream, maxLength?: number): Promise<Uint8Array | undefined>;
export declare function frames(recv: RecvStream, maxLength?: number): AsyncIterableIterator<Uint8Array>;
export declare const encodeJson: (value: unknown) => Uint8Array;
export declare const decodeJson: <T = unknown>(bytes: Uint8Array) => T;
export interface Messages<In, Out> extends AsyncIterable<In> {
    send(message: Out): Promise<void>;
    finish(): Promise<void>;
}
export declare function messages<In = unknown, Out = In>(stream: BiStream, maxLength?: number): Messages<In, Out>;
export interface RequestOptions {
    attachment?: Uint8Array;
    /** Timeout in ms covering stream open, send, and reply (default 30000). */
    timeoutMs?: number;
    maxReplyLength?: number;
    signal?: AbortSignal;
}
export declare class RequestTimeoutError extends TimeoutError {
    readonly sent: boolean;
    name: string;
    /** `true` if the full request and FIN were sent before timing out, so the peer may still process it. */
    constructor(sent: boolean, timeoutMs: number);
}
export declare function request<Reply = unknown>(connection: Connection, body: unknown, { attachment, timeoutMs, maxReplyLength, signal }?: RequestOptions): Promise<Reply>;
export type Handler = (body: any, attachment: Uint8Array | undefined, connection: Connection) => unknown;
export interface ServeOptions {
    maxBodyLength?: number;
    maxAttachmentLength?: number;
    /** Maximum concurrent in-flight request handlers per connection (default 16). */
    maxConcurrent?: number;
    onError?: (error: unknown) => void;
}
export declare function serveConnection(connection: Connection, handler: Handler, { maxBodyLength, maxAttachmentLength, maxConcurrent, onError }?: ServeOptions): Promise<void>;
export {};
