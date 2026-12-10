import { expect, test } from "bun:test";
import { memoryNetwork, memoryPair } from "./memory.js";
import {
  dial,
  encodeJson,
  frames,
  loadOrCreateKey,
  messages,
  pool,
  readFrame,
  request,
  RequestTimeoutError,
  serveConnection,
  TimeoutError,
  writeFrame,
} from "./net.js";
import type { Connection, Endpoint } from "./types.js";

const ALPN = "test/echo/1";
const bytes = (...values: number[]) => new Uint8Array(values);

async function connected(): Promise<{ a: Endpoint; b: Endpoint; out: Connection; in: Connection }> {
  const [a, b] = memoryPair(ALPN);
  const accepting = b.incoming().next();
  const out = await a.connect(await b.ticket(), ALPN);
  return { a, b, out, in: (await accepting).value };
}

test("frames arrive whole and in order, however the bytes were chunked", async () => {
  const { out, in: incoming } = await connected();
  const send = await out.openUni();
  const recv = await incoming.acceptUni();

  await writeFrame(send, bytes(1, 2, 3));
  await writeFrame(send, bytes());
  // A frame dribbled out a byte at a time must still be read as one frame.
  for (const byte of [0, 0, 0, 2, 9, 8]) await send.write(bytes(byte));
  await send.finish();

  const got: number[][] = [];
  for await (const frame of frames(recv)) got.push([...frame]);
  expect(got).toEqual([[1, 2, 3], [], [9, 8]]);
});

test("an oversized frame is refused instead of buffered", async () => {
  const { out, in: incoming } = await connected();
  const send = await out.openUni();
  const recv = await incoming.acceptUni();
  await writeFrame(send, new Uint8Array(100));
  await expect(readFrame(recv, 99)).rejects.toThrow("exceeds");
});

test("a stream cut off mid-frame is an error, not a clean end", async () => {
  const { out, in: incoming } = await connected();
  const send = await out.openUni();
  const recv = await incoming.acceptUni();
  await send.write(bytes(0, 0, 0, 5, 1, 2));
  await send.finish();
  await expect(readFrame(recv)).rejects.toThrow();
});

test("JSON messages flow both ways on one stream", async () => {
  const { out, in: incoming } = await connected();
  const guest = messages<{ n: number }>(await out.openBi());
  await guest.send({ n: 1 });
  const host = messages<{ n: number }>(await incoming.acceptBi());

  const hostIterator = host[Symbol.asyncIterator]();
  expect((await hostIterator.next()).value).toEqual({ n: 1 });
  await host.send({ n: 2 });
  await host.finish();

  const received = [];
  for await (const message of guest) received.push(message);
  expect(received).toEqual([{ n: 2 }]);
});

test("request delivers the JSON and the raw attachment, and returns the reply", async () => {
  const [client, server] = memoryPair(ALPN);
  void server.incoming().next().then(({ value }) =>
    serveConnection(value, (body, attachment) => ({ echo: body.text, size: attachment?.length ?? null })),
  );
  const connection = await dial(client, server.id, ALPN);

  expect(await request(connection, { text: "hi" }, { attachment: new Uint8Array(70_000) })).toEqual({
    echo: "hi",
    size: 70_000,
  });
  expect(await request(connection, { text: "again" })).toEqual({ echo: "again", size: null });
});

test("request fails when the peer goes away without replying", async () => {
  const { out, in: incoming } = await connected();
  const pending = request(out, { text: "hi" });
  await incoming.acceptBi();
  incoming.close(7, "bye");
  await expect(pending).rejects.toThrow();
  expect(await out.closed).toEqual({ kind: "peer", code: 7, reason: "bye" });
});

test("a request that times out after it went out in full says so", async () => {
  const { out, in: incoming } = await connected();
  // The peer accepts the stream and reads the request, but never answers.
  void incoming.acceptBi().then(({ recv }) => readFrame(recv));
  const unanswered: unknown = await request(out, { text: "hi" }, { timeoutMs: 20 }).catch((error) => error);
  expect(unanswered).toBeInstanceOf(RequestTimeoutError);
  expect((unanswered as RequestTimeoutError).sent).toBe(true);
});

test("dial retries until the peer shows up", async () => {
  const network = memoryNetwork();
  const client = network.endpoint();
  const key = new Uint8Array(32).fill(7);
  const id = "07".repeat(32);
  setTimeout(() => network.endpoint({ secretKey: key, alpns: [ALPN] }), 100);

  const connection = await dial(client, id, ALPN, { attempts: 5 });
  expect(connection.remoteId).toBe(id);
});

test("dial gives up after its attempts", async () => {
  const client = memoryNetwork().endpoint();
  await expect(dial(client, "nobody", ALPN, { attempts: 2 })).rejects.toThrow("unreachable");
});

test("dial times out when connecting hangs, and stops when aborted", async () => {
  const [client] = memoryPair(ALPN);
  const hanging: Endpoint = { ...client, online: () => new Promise(() => {}), connect: client.connect };
  await expect(dial(hanging, "x", ALPN, { attempts: 1, timeoutMs: 20 })).rejects.toBeInstanceOf(TimeoutError);

  const controller = new AbortController();
  const aborted = dial(hanging, "x", ALPN, { signal: controller.signal });
  controller.abort(new Error("cancelled"));
  await expect(aborted).rejects.toThrow("cancelled");
});

test("pool reuses a live connection and redials after it closes", async () => {
  const [client, server] = memoryPair(ALPN);
  const connections = pool(client);
  const use = () => connections.use(server.id, ALPN, (connection) => connection);
  const first = await use();
  expect(await use()).toBe(first);

  first.close();
  await first.closed;
  expect(await use()).not.toBe(first);
});

test("pool repeats work once when a reused connection turns out to be dead", async () => {
  const [client, server] = memoryPair(ALPN);
  const connections = pool(client);
  const first = await connections.use(server.id, ALPN, (connection) => connection);
  const tried: Connection[] = [];
  const work = (connection: Connection) => {
    tried.push(connection);
    if (connection === first) {
      connection.close();
      throw new Error("connection lost");
    }
    return "done";
  };
  expect(await connections.use(server.id, ALPN, work)).toBe("done");
  expect(tried).toHaveLength(2);

  // A failure on a connection that is still up is the work's own, and so is one on a fresh connection.
  const failing = () => connections.use(server.id, ALPN, () => Promise.reject(new Error("refused")));
  await expect(failing()).rejects.toThrow("refused");
  tried.length = 0;
  await expect(connections.use(server.id, ALPN, (connection) => {
    tried.push(connection);
    throw new Error("refused");
  })).rejects.toThrow("refused");
  expect(tried).toHaveLength(1);
});

test("pool closes a connection once it is idle, never while work is using it", async () => {
  const [client, server] = memoryPair(ALPN);
  const connections = pool(client, { idleMs: 20 });
  let closed = false;
  const connection = await connections.use(server.id, ALPN, async (connection) => {
    void connection.closed.then(() => (closed = true));
    await new Promise((resolve) => setTimeout(resolve, 60));
    expect(closed).toBe(false);
    return connection;
  });
  expect((await connection.closed).kind).toBe("local");
});

test("loadOrCreateKey keeps the same identity across loads", () => {
  const stored = new Map<string, string>();
  const storage = { getItem: (key: string) => stored.get(key) ?? null, setItem: (key: string, value: string) => void stored.set(key, value) };
  const first = loadOrCreateKey(storage, "key");
  expect(first).toHaveLength(32);
  expect(loadOrCreateKey(storage, "key")).toEqual(first);
  expect(loadOrCreateKey(storage, "other")).not.toEqual(first);
});

test("dial does not call connect after timing out while waiting to come online", async () => {
  const [client, server] = memoryPair(ALPN);
  let resolveOnline!: () => void;
  let connectCalls = 0;
  const slow: Endpoint = {
    ...client,
    online: () => new Promise<void>((resolve) => (resolveOnline = resolve)),
    connect: (target, alpn) => {
      connectCalls++;
      return client.connect(target, alpn);
    },
  };
  await expect(dial(slow, server.id, ALPN, { attempts: 1, timeoutMs: 10 })).rejects.toBeInstanceOf(TimeoutError);
  resolveOnline();
  await Promise.resolve();
  expect(connectCalls).toBe(0);
});

test("pool isolates abort signals and does not falsely retry concurrent fresh callers", async () => {
  const [client, server] = memoryPair(ALPN);
  let releaseConnect!: () => void;
  const gated: Endpoint = {
    ...client,
    online: () => client.online(),
    connect: async (target, alpn) => {
      await new Promise<void>((resolve) => (releaseConnect = resolve));
      return client.connect(target, alpn);
    },
  };
  const connections = pool(gated);

  const abortA = new AbortController();
  const callerA = connections.use(server.id, ALPN, () => "a", { signal: abortA.signal });
  let callerBRuns = 0;
  const callerB = connections.use(server.id, ALPN, (connection) => {
    callerBRuns++;
    connection.close();
    throw new Error("boom");
  });

  abortA.abort(new Error("cancelled A"));
  await expect(callerA).rejects.toThrow("cancelled A");
  releaseConnect();
  await expect(callerB).rejects.toThrow("boom");
  expect(callerBRuns).toBe(1);
  connections.close();
});

test("request times out if openBi hangs and cleans up late streams", async () => {
  const { out } = await connected();
  let resetCalled = false;
  let stopCalled = false;
  let resolveOpen!: (stream: Awaited<ReturnType<Connection["openBi"]>>) => void;
  const stuck: Connection = {
    ...out,
    openBi: () => new Promise((resolve) => (resolveOpen = resolve)),
  };

  const error: unknown = await request(stuck, { text: "hi" }, { timeoutMs: 15 }).catch((e) => e);
  expect(error).toBeInstanceOf(RequestTimeoutError);
  expect((error as RequestTimeoutError).sent).toBe(false);

  const late = await out.openBi();
  resolveOpen({
    send: { ...late.send, reset: () => (resetCalled = true) },
    recv: { ...late.recv, stop: () => (stopCalled = true) },
  });
  await Promise.resolve();
  expect(resetCalled).toBe(true);
  expect(stopCalled).toBe(true);
});

test("memory pipe reset after finish still fails unread buffered data", async () => {
  const { out, in: incoming } = await connected();
  const send = await out.openUni();
  const recv = await incoming.acceptUni();
  await send.write(bytes(1, 2, 3));
  await send.finish();
  send.reset(1);
  await expect(recv.read()).rejects.toThrow("reset");
});

test("pool.close during in-flight reused work does not retry or resurrect the pool", async () => {
  const [client, server] = memoryPair(ALPN);
  let connects = 0;
  const counting: Endpoint = {
    ...client,
    online: () => client.online(),
    connect: (target, alpn) => {
      connects++;
      return client.connect(target, alpn);
    },
  };
  const connections = pool(counting);
  await connections.use(server.id, ALPN, () => "warm");
  expect(connects).toBe(1);

  let workRuns = 0;
  await expect(
    connections.use(server.id, ALPN, async (connection) => {
      workRuns++;
      connections.close();
      await connection.openBi();
    }),
  ).rejects.toThrow();
  expect(workRuns).toBe(1);
  expect(connects).toBe(1);
  await expect(connections.use(server.id, ALPN, () => "after-close")).rejects.toThrow("pool closed");
});

test("pool closes a connection if the sole caller aborts right as dial resolves", async () => {
  const [client, server] = memoryPair(ALPN);
  let resolveConnect!: (c: Connection) => void;
  let notifyStarted!: () => void;
  const connectStarted = new Promise<void>((resolve) => (notifyStarted = resolve));
  const gated: Endpoint = {
    ...client,
    online: () => client.online(),
    connect: () => {
      notifyStarted();
      return new Promise<Connection>((resolve) => (resolveConnect = resolve));
    },
  };
  const connections = pool(gated);
  const controller = new AbortController();
  const pending = connections.use(server.id, ALPN, () => "ok", { signal: controller.signal });
  await connectStarted;
  const realConn = await client.connect(server.id, ALPN);
  resolveConnect(realConn);
  controller.abort(new Error("too late"));
  await expect(pending).rejects.toThrow("too late");
  expect((await realConn.closed).kind).toBe("local");
});

test("request timeout after send completes does not reset the send half, and signal aborts cleanly", async () => {
  const { out, in: incoming } = await connected();
  const received = incoming.acceptBi().then(async ({ recv }) => {
    await new Promise((resolve) => setTimeout(resolve, 35));
    return readFrame(recv);
  });
  const err: unknown = await request(out, { ok: true }, { timeoutMs: 15 }).catch((e) => e);
  expect(err).toBeInstanceOf(RequestTimeoutError);
  expect((err as RequestTimeoutError).sent).toBe(true);
  // Peer still gets the full body that was finished before timeout.
  expect(await received).toBeDefined();

  const controller = new AbortController();
  void incoming.acceptBi();
  const aborted = request(out, { ok: true }, { signal: controller.signal });
  controller.abort(new Error("stop request"));
  await expect(aborted).rejects.toThrow("stop request");
});

test("serveConnection and request release streams across many requests and empty streams", async () => {
  const { out, in: incoming } = await connected();
  const errors: unknown[] = [];
  void serveConnection(
    incoming,
    (body, attachment) => ({ i: body.i, n: attachment?.length ?? 0 }),
    { maxBodyLength: 1024, maxAttachmentLength: 4096, onError: (error) => errors.push(error) },
  );

  // Empty stream should be reset instead of leaking.
  const empty = await out.openBi();
  await empty.send.finish();
  await expect(empty.recv.read()).rejects.toThrow();

  for (let i = 0; i < 120; i++) {
    const reply = await request<{ i: number; n: number }>(out, { i }, { attachment: new Uint8Array(64) });
    expect(reply).toEqual({ i, n: 64 });
  }
  expect(errors).toHaveLength(0);
});

test("input validation rejects non-JSON, NaN limits, bad attempts, and invalid read sizes", async () => {
  expect(() => encodeJson(undefined)).toThrow(TypeError);
  const { out, in: incoming } = await connected();
  const send = await out.openUni();
  const recv = await incoming.acceptUni();
  await expect(readFrame(recv, Number.NaN)).rejects.toThrow(RangeError);
  expect(() => recv.read(0)).toThrow(RangeError);
  expect(() => recv.readExact(-1)).toThrow(RangeError);
  await expect(dial(memoryNetwork().endpoint(), "x", ALPN, { attempts: Number.NaN })).rejects.toThrow(RangeError);
  await send.finish();
  await expect(send.finish()).rejects.toThrow("finished");

  const [ep] = memoryPair(ALPN);
  await ep.close();
  await expect(ep.online()).rejects.toThrow("closed");
  await expect(ep.ticket()).rejects.toThrow("closed");
});

test("memory send.finish succeeds after peer recv.stop, while write and second finish still reject", async () => {
  const { out, in: incoming } = await connected();
  const send = await out.openUni();
  const recv = await incoming.acceptUni();
  await send.write(bytes(1, 2));
  expect(await recv.readExact(2)).toEqual(bytes(1, 2));
  recv.stop(0);
  await expect(send.write(bytes(3))).rejects.toThrow("stopped");
  await send.finish();
  await expect(send.finish()).rejects.toThrow("finished");
});

test("pool evicts a synchronously closed connection before invoking work", async () => {
  const [client, server] = memoryPair(ALPN);
  const connections = pool(client);
  const first = await connections.use(server.id, ALPN, (connection) => connection);

  // Close synchronously and immediately call pool.use before microtasks run.
  first.close();
  const seen: Connection[] = [];
  const second = await connections.use(server.id, ALPN, (connection) => {
    seen.push(connection);
    return connection;
  });
  expect(seen).toHaveLength(1);
  expect(second).not.toBe(first);
  connections.close();
});

test("pool does not retry a request whose full payload and FIN were already sent", async () => {
  const [client, server] = memoryPair(ALPN);
  let handled = 0;
  void (async () => {
    for await (const incoming of server.incoming()) {
      const { recv } = await incoming.acceptBi();
      await readFrame(recv);
      handled++;
      // Peer received the request, then dropped the connection before replying.
      incoming.close(1, "crashed after running");
    }
  })();

  const connections = pool(client);
  // Warm the pooled connection first so `reused === true`.
  const warmConn = await connections.use(server.id, ALPN, (c) => c);
  expect(warmConn.isClosed).toBe(false);

  await expect(
    connections.use(server.id, ALPN, (connection) => request(connection, { op: "charge" })),
  ).rejects.toThrow();
  expect(handled).toBe(1);
  connections.close();
});

test("serveConnection bounds concurrent in-flight handlers to maxConcurrent", async () => {
  const { out, in: incoming } = await connected();
  let active = 0;
  let peak = 0;
  const gates: Array<() => void> = [];
  void serveConnection(
    incoming,
    async (body) => {
      active++;
      peak = Math.max(peak, active);
      await new Promise<void>((resolve) => gates.push(resolve));
      active--;
      return { id: body.id };
    },
    { maxConcurrent: 2 },
  );

  const pending = [0, 1, 2, 3].map((id) => request<{ id: number }>(out, { id }));
  // Wait for the first two handlers to enter.
  for (let i = 0; i < 20 && gates.length < 2; i++) {
    await new Promise((r) => setTimeout(r, 5));
  }
  expect(active).toBe(2);
  expect(peak).toBe(2);

  while (gates.length > 0 || active > 0) {
    gates.shift()?.();
    await new Promise((r) => setTimeout(r, 5));
  }
  const replies = await Promise.all(pending);
  expect(replies.map((r) => r.id)).toEqual([0, 1, 2, 3]);
  expect(peak).toBe(2);
});
