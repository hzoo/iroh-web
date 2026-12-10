# iroh-web

Prebuilt [Iroh](https://www.iroh.computer) Wasm transport for browsers so JS apps can talk to Iroh peers (native or browser, including Safari) without compiling Rust. Browser endpoints connect over relays (n0's public relays by default) and remain end-to-end encrypted.

## Install

```jsonc
// package.json
"iroh-web": "git+https://github.com/hzoo/iroh-web.git#v0.1.0"
```

With Vite, exclude `iroh-web` from `optimizeDeps` so the `.wasm` file stays next to the JS loader:

```js
optimizeDeps: { exclude: ["iroh-web"] }
```

If a bundler or CSP prevents loading the `.wasm` relative to the module, pass a URL, `Response`, `ArrayBuffer`, or `WebAssembly.Module` to `Endpoint.preload(source)` before calling `Endpoint.create()`.

## Usage

```ts
import { Endpoint, dial, loadOrCreateKey, messages, request } from "iroh-web";

const endpoint = await Endpoint.create({
  // Use sessionStorage per tab for accepting endpoints; sharing a localStorage key across tabs
  // makes both tabs claim the same EndpointId on the relay and evicts the older tab.
  secretKey: loadOrCreateKey(sessionStorage, "my-app-key"),
  alpns: ["my-app/chat/1"],
  // relays: ["https://relay.example.com"],
});

const connection = await dial(endpoint, ticket, "my-app/chat/1");

const reply = await request(connection, { type: "print", text: "hi" }, { attachment: photoBytes });

const channel = messages(await connection.openBi());
await channel.send({ type: "hello" });
for await (const message of channel) console.log(message);

for await (const incoming of endpoint.incoming()) {
  // incoming.acceptBi(), incoming.acceptUni(), ...
}
```

The package exports the raw transport (`Endpoint`, `Connection`, `SendStream`, `RecvStream`) plus a small set of optional helpers: `dial`, `pool`, `frames` / `readFrame` / `writeFrame`, `encodeJson` / `decodeJson`, `messages`, `request` / `serveConnection`, and `loadOrCreateKey`. See [`ts/types.ts`](ts/types.ts) and [`ts/net.ts`](ts/net.ts) for signatures and options.

When talking to a native peer using the framing or request helpers:

- Frames are a 4-byte big-endian length prefix followed by the payload (`MAX_FRAME` defaults to 16 MiB).
- `messages` sends one UTF-8 JSON frame per message.
- `request` uses one bidirectional stream per call: a JSON frame, an optional raw attachment frame, then `finish()`; the server replies with one JSON frame.

### In-memory testing

`iroh-web/testing` provides an in-memory transport implementing the same interfaces for tests without Wasm or a browser:

```ts
import { memoryPair, memoryNetwork } from "iroh-web/testing";

const [a, b] = memoryPair("my-app/chat/1");
```

## Development

- `bun test ts` runs the TypeScript tests against the in-memory transport.
- `scripts/build.sh` builds the Rust Wasm binary and TypeScript output into `dist/` (requires Rust with `wasm32-unknown-unknown`, `wasm-bindgen-cli` 0.2.129, `wasm-opt`, and `brew install llvm` on macOS).
- `bun e2e/run.ts` runs the browser self-test in headless Chromium against n0's relays (`bun e2e/run.ts --serve` serves the page for manual Safari / iOS Simulator testing).

Bumping `version` in `package.json` and pushing to `main` triggers CI to build, test, and publish the built package to the `release` branch under tag `v<version>`.

## Safari relay patch

`vendor/iroh-base` vendors `iroh-base` 1.4.1 with a patch in `src/relay_url.rs` that strips trailing dots from relay hostnames, because WebKit rejects TLS certificates for hostnames ending in `.` and n0's default relays include one ([iroh#4519](https://github.com/n0-computer/iroh/issues/4519)).

When bumping Iroh, replace `vendor/iroh-base`, reapply the patch (`iroh-web patch`), and run:

```bash
CARGO_TARGET_DIR=target cargo test --manifest-path vendor/iroh-base/Cargo.toml --target <host-triple> --lib relay_url
```

Remove `vendor/iroh-base` and `[patch.crates-io]` in `Cargo.toml` once upstream fixes the WebKit issue. Because n0's public relays are for development and hobby use and may drop older Iroh versions, rebuild on new Iroh releases or configure your own `relays`.

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
