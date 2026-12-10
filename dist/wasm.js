let loading;
function assertU32(value, name, min = 0) {
    if (!Number.isInteger(value) || value < min || value > 0xffff_ffff) {
        throw new RangeError(`${name} must be an integer between ${min} and 4294967295`);
    }
    return value;
}
function load(source) {
    if (!loading) {
        const promise = import("./wasm/iroh_web.js").then(async (wasm) => {
            await (source !== undefined ? wasm.default({ module_or_path: source }) : wasm.default());
            return wasm;
        });
        promise.catch(() => {
            if (loading === promise)
                loading = undefined;
        });
        loading = promise;
    }
    return loading;
}
/** Preloads the Wasm module; pass `source` if the `.wasm` cannot be fetched relative to this module. */
export function preload(source) {
    return load(source).then(() => { });
}
export async function createEndpoint(options = {}) {
    const wasm = await load();
    const raw = await wasm.Endpoint.create({
        ...options.transport,
        secretKey: options.secretKey,
        alpns: options.alpns,
        relays: options.relays,
    });
    return wrapEndpoint(raw);
}
function wrapEndpoint(raw) {
    return {
        id: raw.id,
        online: () => raw.online(),
        ticket: async () => {
            await raw.online();
            return raw.ticket();
        },
        connect: async (target, alpn) => wrapConnection(await raw.connect(target, alpn)),
        async *incoming() {
            for (;;) {
                const connection = await raw.accept();
                if (!connection)
                    return;
                yield wrapConnection(connection);
            }
        },
        close: () => raw.close(),
    };
}
function wrapConnection(raw) {
    const bi = ([send, recv]) => ({
        send: wrapSend(send),
        recv: wrapRecv(recv),
    });
    let closed;
    return {
        remoteId: raw.remoteId,
        alpn: raw.alpn,
        get isClosed() {
            return raw.isClosed;
        },
        openBi: async () => bi((await raw.openBi())),
        acceptBi: async () => bi((await raw.acceptBi())),
        openUni: async () => wrapSend(await raw.openUni()),
        acceptUni: async () => wrapRecv(await raw.acceptUni()),
        close: (code = 0, reason = "") => raw.close(assertU32(code, "code"), reason),
        get closed() {
            return (closed ??= raw.closed());
        },
    };
}
function wrapSend(raw) {
    return {
        write: (bytes) => raw.write(bytes),
        finish: () => raw.finish(),
        reset: (code = 0) => raw.reset(assertU32(code, "code")),
        setPriority: (priority) => {
            if (!Number.isInteger(priority) || priority < -0x8000_0000 || priority > 0x7fff_ffff) {
                throw new RangeError("priority must be a 32-bit signed integer");
            }
            raw.setPriority(priority);
        },
    };
}
function wrapRecv(raw) {
    return {
        read: (max = 65536) => raw.read(assertU32(max, "max", 1)),
        readExact: (length) => raw.readExact(assertU32(length, "length")),
        stop: (code = 0) => raw.stop(assertU32(code, "code")),
    };
}
