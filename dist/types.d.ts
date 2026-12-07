export type WasmSource = RequestInfo | URL | Response | BufferSource | WebAssembly.Module;
export interface TransportOptions {
    maxBidiStreams?: number;
    maxUniStreams?: number;
    idleTimeoutMs?: number;
    sendWindow?: number;
    streamReceiveWindow?: number;
    receiveWindow?: number;
}
export interface EndpointOptions {
    /** 32-byte Ed25519 secret key; omit to generate an ephemeral identity. */
    secretKey?: Uint8Array;
    /** ALPNs this endpoint accepts; omit for a dial-only endpoint. */
    alpns?: string[];
    /** Custom relay URLs; omit to use n0's default public relays. */
    relays?: string[];
    transport?: TransportOptions;
}
export interface CloseInfo {
    kind: "peer" | "local" | "timeout" | "error";
    code?: number;
    reason: string;
}
export interface Endpoint {
    readonly id: string;
    online(): Promise<void>;
    /** Waits for `online()` and returns a shareable EndpointTicket string. */
    ticket(): Promise<string>;
    /** `target` may be an EndpointTicket or a bare EndpointId. */
    connect(target: string, alpn: string): Promise<Connection>;
    incoming(): AsyncIterableIterator<Connection>;
    close(): Promise<void>;
}
export interface BiStream {
    send: SendStream;
    recv: RecvStream;
}
export interface Connection {
    readonly remoteId: string;
    readonly alpn: string;
    readonly isClosed: boolean;
    openBi(): Promise<BiStream>;
    acceptBi(): Promise<BiStream>;
    openUni(): Promise<SendStream>;
    acceptUni(): Promise<RecvStream>;
    close(code?: number, reason?: string): void;
    readonly closed: Promise<CloseInfo>;
}
export interface SendStream {
    write(bytes: Uint8Array): Promise<void>;
    finish(): Promise<void>;
    reset(code?: number): void;
    setPriority(priority: number): void;
}
export interface RecvStream {
    /** Reads up to `max` bytes (default 65536), or `undefined` at clean EOF. */
    read(max?: number): Promise<Uint8Array | undefined>;
    /** Reads exactly `length` bytes, or `undefined` on clean EOF before the first byte. */
    readExact(length: number): Promise<Uint8Array | undefined>;
    stop(code?: number): void;
}
