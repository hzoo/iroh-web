import type {
  BiStream,
  CloseInfo,
  Connection,
  Endpoint,
  EndpointOptions,
  RecvStream,
  SendStream,
} from "./types.js";

function assertU32(value: number, name: string, min = 0): number {
  if (!Number.isInteger(value) || value < min || value > 0xffff_ffff) {
    throw new RangeError(`${name} must be an integer between ${min} and 4294967295`);
  }
  return value;
}

class Queue<T> {
  private items: T[] = [];
  private waiters: { resolve: (item: T) => void; reject: (error: Error) => void }[] = [];
  private error?: Error;

  push(item: T) {
    const waiter = this.waiters.shift();
    if (waiter) waiter.resolve(item);
    else this.items.push(item);
  }

  next(): Promise<T> {
    if (this.items.length) return Promise.resolve(this.items.shift()!);
    if (this.error) return Promise.reject(this.error);
    return new Promise((resolve, reject) => this.waiters.push({ resolve, reject }));
  }

  fail(error: Error) {
    this.error ??= error;
    for (const waiter of this.waiters.splice(0)) waiter.reject(error);
  }
}

class Pipe {
  private chunks: Uint8Array[] = [];
  private headOffset = 0;
  private bufferedLen = 0;
  private state: "open" | "finished" | Error = "open";
  private stopped = false;
  private sendFinished = false;
  private waiters: (() => void)[] = [];

  constructor(private readonly onDone?: () => void) {}

  private change() {
    for (const wake of this.waiters.splice(0)) wake();
  }

  private done() {
    this.onDone?.();
  }

  private clearBuffer() {
    this.chunks.length = 0;
    this.headOffset = 0;
    this.bufferedLen = 0;
  }

  private drain(max: number): Uint8Array {
    const size = Math.min(max, this.bufferedLen);
    const first = this.chunks[0]!;
    const avail = first.length - this.headOffset;
    if (size <= avail) {
      const slice = first.slice(this.headOffset, this.headOffset + size);
      this.headOffset += size;
      this.bufferedLen -= size;
      if (this.headOffset === first.length) {
        this.chunks.shift();
        this.headOffset = 0;
      }
      return slice;
    }
    const out = new Uint8Array(size);
    let written = 0;
    while (written < size) {
      const head = this.chunks[0]!;
      const take = Math.min(size - written, head.length - this.headOffset);
      out.set(head.subarray(this.headOffset, this.headOffset + take), written);
      written += take;
      this.headOffset += take;
      this.bufferedLen -= take;
      if (this.headOffset === head.length) {
        this.chunks.shift();
        this.headOffset = 0;
      }
    }
    return out;
  }

  fail(error: Error, force = false) {
    if (this.state === "open" || (force && this.state === "finished")) {
      this.state = error;
      this.done();
    }
    this.change();
  }

  readonly send: SendStream = {
    write: async (bytes) => {
      if (this.state !== "open") throw this.state instanceof Error ? this.state : new Error("stream finished");
      if (bytes.length > 0) {
        this.chunks.push(bytes.slice());
        this.bufferedLen += bytes.length;
      }
      this.change();
    },
    finish: async () => {
      if (this.sendFinished) throw new Error("stream finished");
      if (this.state === "open") {
        this.state = "finished";
        this.sendFinished = true;
        this.change();
        return;
      }
      // Matches noq::SendStream::finish(), which treats a peer-stopped stream as Ok(()).
      if (this.stopped) {
        this.sendFinished = true;
        return;
      }
      throw this.state instanceof Error ? this.state : new Error("stream finished");
    },
    reset: (code = 0) => {
      assertU32(code, "code");
      this.stopped = false;
      this.clearBuffer();
      this.fail(new Error("stream reset by peer"), true);
    },
    setPriority: () => {},
  };

  private async take(length: number, exact: boolean): Promise<Uint8Array | undefined> {
    for (;;) {
      if (this.state instanceof Error) throw this.state;
      if (this.bufferedLen >= (exact ? length : 1)) {
        return this.drain(length);
      }
      if (this.state === "finished") {
        this.done();
        if (this.bufferedLen) throw new Error("stream ended mid-read");
        return undefined;
      }
      await new Promise<void>((resolve) => this.waiters.push(resolve));
    }
  }

  readonly recv: RecvStream = {
    read: (max = 65536) => this.take(assertU32(max, "max", 1), false),
    readExact: (length) => {
      const n = assertU32(length, "length");
      if (this.state instanceof Error) return Promise.reject(this.state);
      return n === 0 ? Promise.resolve(new Uint8Array(0)) : this.take(n, true);
    },
    stop: (code = 0) => {
      assertU32(code, "code");
      if (!(this.state instanceof Error)) this.stopped = true;
      this.fail(new Error("stream stopped by peer"), true);
    },
  };
}

class Side implements Connection {
  peer!: Side;
  readonly bi = new Queue<BiStream>();
  readonly uni = new Queue<RecvStream>();
  readonly pipes = new Set<Pipe>();
  readonly closed: Promise<CloseInfo>;
  private resolveClosed!: (info: CloseInfo) => void;
  private open = true;

  constructor(
    readonly remoteId: string,
    readonly alpn: string,
    private readonly onClose?: () => void,
  ) {
    this.closed = new Promise((resolve) => (this.resolveClosed = resolve));
  }

  get isClosed(): boolean {
    return !this.open;
  }

  private pipe(): Pipe {
    if (!this.open) throw new Error("connection closed");
    const pipe = new Pipe(() => this.pipes.delete(pipe));
    this.pipes.add(pipe);
    return pipe;
  }

  async openBi(): Promise<BiStream> {
    const out = this.pipe();
    const back = this.pipe();
    this.peer.bi.push({ send: back.send, recv: out.recv });
    return { send: out.send, recv: back.recv };
  }

  acceptBi(): Promise<BiStream> {
    return this.bi.next();
  }

  async openUni(): Promise<SendStream> {
    const out = this.pipe();
    this.peer.uni.push(out.recv);
    return out.send;
  }

  acceptUni(): Promise<RecvStream> {
    return this.uni.next();
  }

  close(code = 0, reason = "") {
    assertU32(code, "code");
    this.end({ kind: "local", reason: "" });
    this.peer.end({ kind: "peer", code, reason });
  }

  private end(info: CloseInfo) {
    if (!this.open) return;
    this.open = false;
    this.onClose?.();
    const error = new Error("connection closed");
    for (const pipe of this.pipes) pipe.fail(error);
    this.pipes.clear();
    this.bi.fail(error);
    this.uni.fail(error);
    this.resolveClosed(info);
  }
}

class MemoryEndpoint implements Endpoint {
  readonly accepted = new Queue<Connection>();
  readonly connections = new Set<Side>();
  open = true;

  constructor(
    private readonly network: Map<string, MemoryEndpoint>,
    readonly id: string,
    readonly alpns: string[],
  ) {}

  async online() {
    if (!this.open) throw new Error("endpoint closed");
  }

  async ticket() {
    await this.online();
    return `memory:${this.id}`;
  }

  async connect(target: string, alpn: string): Promise<Connection> {
    const remote = this.network.get(target.replace(/^memory:/, ""));
    if (!this.open) throw new Error("endpoint closed");
    if (!remote?.open) throw new Error("peer unreachable");
    if (!remote.alpns.includes(alpn)) throw new Error("peer does not accept this protocol");
    const here = new Side(remote.id, alpn, () => this.connections.delete(here));
    const there = new Side(this.id, alpn, () => remote.connections.delete(there));
    here.peer = there;
    there.peer = here;
    this.connections.add(here);
    remote.connections.add(there);
    remote.accepted.push(there);
    return here;
  }

  async *incoming(): AsyncIterableIterator<Connection> {
    for (;;) {
      try {
        yield await this.accepted.next();
      } catch {
        return;
      }
    }
  }

  async close() {
    this.open = false;
    this.network.delete(this.id);
    for (const connection of [...this.connections]) connection.close(0, "endpoint closed");
    this.accepted.fail(new Error("endpoint closed"));
  }
}

export interface MemoryNetwork {
  endpoint(options?: EndpointOptions): Endpoint;
}

export function memoryNetwork(): MemoryNetwork {
  const endpoints = new Map<string, MemoryEndpoint>();
  let count = 0;
  return {
    endpoint(options = {}) {
      const id = options.secretKey
        ? Array.from(options.secretKey, (byte) => byte.toString(16).padStart(2, "0")).join("")
        : `endpoint-${++count}`;
      const endpoint = new MemoryEndpoint(endpoints, id, options.alpns ?? []);
      endpoints.set(id, endpoint);
      return endpoint;
    },
  };
}

export function memoryPair(alpn: string): [Endpoint, Endpoint] {
  const network = memoryNetwork();
  return [network.endpoint({ alpns: [alpn] }), network.endpoint({ alpns: [alpn] })];
}
