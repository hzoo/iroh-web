const MAX_BACKOFF_MS = 30_000;
const SENT_REQUEST = Symbol("iroh-web.requestSent");
function markRequestSent(error) {
    if (typeof error === "object" && error !== null) {
        error[SENT_REQUEST] = true;
        return error;
    }
    const wrapped = new Error(String(error));
    wrapped[SENT_REQUEST] = true;
    return wrapped;
}
function isSentRequestError(error) {
    return ((error instanceof RequestTimeoutError && error.sent) ||
        (typeof error === "object" && error !== null && error[SENT_REQUEST] === true));
}
function assertU32(value, name, min = 0) {
    if (!Number.isInteger(value) || value < min || value > 0xffff_ffff) {
        throw new RangeError(`${name} must be an integer between ${min} and 4294967295`);
    }
    return value;
}
/**
 * Loads or generates a 32-byte hex-encoded secret key under `name`.
 * Use `sessionStorage` for accepting endpoints so multiple tabs do not share one `EndpointId`
 * (two tabs with the same key contend on the relay and the older tab stops receiving).
 */
export function loadOrCreateKey(storage, name) {
    const saved = storage.getItem(name);
    if (saved && /^[0-9a-f]{64}$/i.test(saved)) {
        return Uint8Array.from(saved.match(/../g), (byte) => parseInt(byte, 16));
    }
    const key = crypto.getRandomValues(new Uint8Array(32));
    storage.setItem(name, Array.from(key, (byte) => byte.toString(16).padStart(2, "0")).join(""));
    return key;
}
export class TimeoutError extends Error {
    name = "TimeoutError";
}
function sleep(ms, signal) {
    return new Promise((resolve, reject) => {
        if (signal?.aborted)
            return reject(signal.reason);
        const onAbort = () => {
            clearTimeout(timer);
            reject(signal.reason);
        };
        const timer = setTimeout(() => {
            signal?.removeEventListener("abort", onAbort);
            resolve();
        }, ms);
        signal?.addEventListener("abort", onAbort, { once: true });
    });
}
function raceAbort(promise, signal) {
    if (!signal)
        return promise;
    if (signal.aborted)
        return Promise.reject(signal.reason);
    return new Promise((resolve, reject) => {
        const onAbort = () => reject(signal.reason);
        signal.addEventListener("abort", onAbort, { once: true });
        promise.then((value) => {
            signal.removeEventListener("abort", onAbort);
            resolve(value);
        }, (error) => {
            signal.removeEventListener("abort", onAbort);
            reject(error);
        });
    });
}
export async function dial(endpoint, target, alpn, { timeoutMs = 10_000, attempts = 3, signal } = {}) {
    if (!Number.isInteger(attempts) || attempts < 1) {
        throw new RangeError("attempts must be a positive integer");
    }
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
        throw new RangeError("timeoutMs must be a non-negative finite number");
    }
    let lastError;
    for (let attempt = 0; attempt < attempts; attempt++) {
        if (attempt)
            await sleep(Math.min(250 * 2 ** Math.min(attempt - 1, 10), MAX_BACKOFF_MS), signal);
        signal?.throwIfAborted();
        let abandoned = false;
        const connecting = Promise.resolve()
            .then(() => endpoint.online())
            .then(() => {
            if (abandoned)
                throw new Error("abandoned");
            return endpoint.connect(target, alpn);
        });
        let timer;
        let abort;
        const gaveUp = new Promise((_, reject) => {
            timer = setTimeout(() => reject(new TimeoutError(`connecting timed out after ${timeoutMs} ms`)), timeoutMs);
            abort = () => reject(signal.reason);
            signal?.addEventListener("abort", abort, { once: true });
        });
        try {
            return await Promise.race([connecting, gaveUp]);
        }
        catch (error) {
            abandoned = true;
            lastError = error;
            connecting.then((late) => late.close(0, "abandoned"), () => { });
            if (signal?.aborted)
                throw error;
        }
        finally {
            clearTimeout(timer);
            if (abort)
                signal?.removeEventListener("abort", abort);
        }
    }
    throw lastError;
}
/** Connection pool that closes idle connections after `idleMs` (default 60000). */
export function pool(endpoint, { idleMs = 60_000 } = {}) {
    if (!Number.isFinite(idleMs) || idleMs < 0) {
        throw new RangeError("idleMs must be a non-negative finite number");
    }
    const entries = new Map();
    let poolClosed = false;
    const forget = (key, entry) => {
        clearTimeout(entry.timer);
        if (entries.get(key) === entry)
            entries.delete(key);
    };
    const isEntryClosed = async (entry, connection) => {
        if (connection?.isClosed || entry.closed)
            return true;
        await Promise.resolve();
        return Boolean(connection?.isClosed || entry.closed);
    };
    return {
        async use(target, alpn, work, options) {
            const key = JSON.stringify([alpn, target]);
            for (let retried = false;; retried = true) {
                if (poolClosed)
                    throw new Error("pool closed");
                options?.signal?.throwIfAborted();
                let entry = entries.get(key);
                if (entry && (entry.closed || entry.resolved?.isClosed)) {
                    forget(key, entry);
                    entry = undefined;
                }
                if (!entry) {
                    const dialAbort = new AbortController();
                    const fresh = {
                        connection: dial(endpoint, target, alpn, {
                            timeoutMs: options?.timeoutMs,
                            attempts: options?.attempts,
                            signal: dialAbort.signal,
                        }),
                        dialAbort,
                        users: 0,
                        ready: false,
                        used: false,
                        closed: false,
                    };
                    entry = fresh;
                    entries.set(key, fresh);
                    fresh.connection.then((connection) => {
                        fresh.resolved = connection;
                        fresh.ready = true;
                        connection.closed.then(() => {
                            fresh.closed = true;
                            forget(key, fresh);
                        });
                    }, () => {
                        fresh.closed = true;
                        forget(key, fresh);
                    });
                }
                const current = entry;
                const reused = current.ready;
                clearTimeout(current.timer);
                current.users++;
                let connection;
                try {
                    connection = await raceAbort(current.connection, options?.signal);
                    current.used = true;
                    return await work(connection);
                }
                catch (error) {
                    if (poolClosed ||
                        !reused ||
                        retried ||
                        options?.signal?.aborted ||
                        isSentRequestError(error) ||
                        !(await isEntryClosed(current, connection))) {
                        throw error;
                    }
                    forget(key, current);
                }
                finally {
                    if (--current.users === 0 && entries.get(key) === current) {
                        if (!current.used) {
                            forget(key, current);
                            current.dialAbort.abort(new Error("dial cancelled"));
                            if (current.resolved)
                                current.resolved.close(0, "cancelled");
                            else
                                current.connection.then((late) => late.close(0, "cancelled"), () => { });
                        }
                        else {
                            current.timer = setTimeout(() => {
                                forget(key, current);
                                if (current.resolved)
                                    current.resolved.close(0, "idle");
                                else
                                    current.connection.then((idle) => idle.close(0, "idle"), () => { });
                            }, idleMs);
                        }
                    }
                }
            }
        },
        close() {
            poolClosed = true;
            for (const entry of entries.values()) {
                clearTimeout(entry.timer);
                entry.closed = true;
                entry.dialAbort.abort(new Error("pool closed"));
                if (entry.resolved)
                    entry.resolved.close(0, "closed");
                else
                    entry.connection.then((connection) => connection.close(0, "closed"), () => { });
            }
            entries.clear();
        },
    };
}
export const MAX_FRAME = 16 * 1024 * 1024;
export async function writeFrame(send, payload) {
    assertU32(payload.length, "payload.length");
    const frame = new Uint8Array(4 + payload.length);
    new DataView(frame.buffer).setUint32(0, payload.length);
    frame.set(payload, 4);
    await send.write(frame);
}
export async function readFrame(recv, maxLength = MAX_FRAME) {
    assertU32(maxLength, "maxLength");
    const header = await recv.readExact(4);
    if (!header)
        return undefined;
    const length = new DataView(header.buffer, header.byteOffset).getUint32(0);
    if (length > maxLength) {
        recv.stop(1);
        throw new Error(`frame of ${length} bytes exceeds the ${maxLength} byte limit`);
    }
    if (length === 0)
        return new Uint8Array(0);
    const payload = await recv.readExact(length);
    if (!payload)
        throw new Error("stream ended mid-frame");
    return payload;
}
export async function* frames(recv, maxLength = MAX_FRAME) {
    assertU32(maxLength, "maxLength");
    for (;;) {
        const frame = await readFrame(recv, maxLength);
        if (!frame)
            return;
        yield frame;
    }
}
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });
export const encodeJson = (value) => {
    const json = JSON.stringify(value);
    if (json === undefined)
        throw new TypeError("value is not JSON-serializable");
    return encoder.encode(json);
};
export const decodeJson = (bytes) => JSON.parse(decoder.decode(bytes));
export function messages(stream, maxLength = MAX_FRAME) {
    assertU32(maxLength, "maxLength");
    return {
        send: (message) => writeFrame(stream.send, encodeJson(message)),
        finish: () => stream.send.finish(),
        async *[Symbol.asyncIterator]() {
            for await (const frame of frames(stream.recv, maxLength))
                yield decodeJson(frame);
        },
    };
}
export class RequestTimeoutError extends TimeoutError {
    sent;
    name = "RequestTimeoutError";
    /** `true` if the full request and FIN were sent before timing out, so the peer may still process it. */
    constructor(sent, timeoutMs) {
        super(`no reply after ${timeoutMs} ms`);
        this.sent = sent;
    }
}
export async function request(connection, body, { attachment, timeoutMs = 30_000, maxReplyLength = MAX_FRAME, signal } = {}) {
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
        throw new RangeError("timeoutMs must be a non-negative finite number");
    }
    assertU32(maxReplyLength, "maxReplyLength");
    signal?.throwIfAborted();
    const bodyBytes = encodeJson(body);
    let sent = false;
    let timedOut = false;
    let stream;
    let rejectOpen;
    const openInterrupt = new Promise((_, reject) => (rejectOpen = reject));
    const interrupt = (reason, isTimeout) => {
        if (isTimeout)
            timedOut = true;
        if (stream) {
            if (!sent)
                stream.send.reset(1);
            stream.recv.stop(1);
        }
        else {
            rejectOpen?.(reason);
        }
    };
    const onAbort = signal ? () => interrupt(signal.reason, false) : undefined;
    if (onAbort)
        signal.addEventListener("abort", onAbort, { once: true });
    const timer = setTimeout(() => interrupt(new RequestTimeoutError(false, timeoutMs), true), timeoutMs);
    try {
        const opening = connection.openBi();
        try {
            stream = await Promise.race([opening, openInterrupt]);
        }
        catch (error) {
            opening.then(({ send, recv }) => {
                send.reset(1);
                recv.stop(1);
            }, () => { });
            throw error;
        }
        const { send, recv } = stream;
        if (timedOut)
            throw new RequestTimeoutError(false, timeoutMs);
        if (signal?.aborted)
            throw signal.reason;
        await writeFrame(send, bodyBytes);
        if (attachment)
            await writeFrame(send, attachment);
        await send.finish();
        sent = true;
        const reply = await readFrame(recv, maxReplyLength);
        if (!reply)
            throw new Error("peer closed the request without replying");
        recv.stop(0);
        return decodeJson(reply);
    }
    catch (error) {
        if (stream) {
            if (!sent)
                stream.send.reset(1);
            stream.recv.stop(1);
        }
        if (timedOut)
            throw new RequestTimeoutError(sent, timeoutMs);
        if (signal?.aborted)
            throw signal.reason;
        throw sent ? markRequestSent(error) : error;
    }
    finally {
        clearTimeout(timer);
        if (onAbort)
            signal?.removeEventListener("abort", onAbort);
    }
}
export async function serveConnection(connection, handler, { maxBodyLength = MAX_FRAME, maxAttachmentLength = MAX_FRAME, maxConcurrent = 16, onError } = {}) {
    assertU32(maxBodyLength, "maxBodyLength");
    assertU32(maxAttachmentLength, "maxAttachmentLength");
    assertU32(maxConcurrent, "maxConcurrent", 1);
    let inFlight = 0;
    let resumeAccept;
    for (;;) {
        if (inFlight >= maxConcurrent) {
            await new Promise((resolve) => (resumeAccept = resolve));
        }
        let stream;
        try {
            stream = await connection.acceptBi();
        }
        catch {
            return;
        }
        inFlight++;
        void (async ({ send, recv }) => {
            try {
                const body = await readFrame(recv, maxBodyLength);
                if (!body) {
                    send.reset(1);
                    return;
                }
                const attachment = await readFrame(recv, maxAttachmentLength);
                recv.stop(0);
                const reply = encodeJson(await handler(decodeJson(body), attachment, connection));
                await writeFrame(send, reply);
                await send.finish();
            }
            catch (error) {
                send.reset(1);
                recv.stop(1);
                onError?.(error);
            }
            finally {
                inFlight--;
                if (resumeAccept && inFlight < maxConcurrent) {
                    const wake = resumeAccept;
                    resumeAccept = undefined;
                    wake();
                }
            }
        })(stream);
    }
}
