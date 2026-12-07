// Runs the self-test page against the real relay.
//   bun e2e/run.ts            headless Chromium, exits 0/1 (what CI runs)
//   bun e2e/run.ts --serve    just serve it; open the printed URL in Safari,
//                             a phone or the iOS Simulator. Exits after one result.
import { file, serve } from "bun";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
let report!: (result: { ok: boolean; error?: string; agent: string; log: string }) => void;
const reported = new Promise<Parameters<typeof report>[0]>((resolve) => (report = resolve));

const serveOnly = process.argv.includes("--serve");
const server = serve({
  port: Number(process.env.PORT ?? 0),
  hostname: serveOnly ? "0.0.0.0" : "127.0.0.1",
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/result") {
      report(await request.json());
      return new Response("ok");
    }
    const path = pathname.endsWith("/") ? pathname + "index.html" : pathname;
    if (path.includes("..")) return new Response("no", { status: 400 });
    const found = file(join(root, path.slice(1)));
    return (await found.exists()) ? new Response(found) : new Response("not found", { status: 404 });
  },
});
const url = `http://localhost:${server.port}/e2e/`;

let browser: { close(): Promise<void> } | undefined;
let ok = false;
try {
  if (serveOnly) {
    console.log(`open ${url}`);
  } else {
    const { chromium } = await import("playwright");
    const launched = await chromium.launch({ executablePath: process.env.CHROME });
    browser = launched;
    const page = await launched.newPage();
    page.on("console", (message) => console.log(`[page] ${message.text()}`));
    page.on("pageerror", (error) => report({ ok: false, error: error.message, agent: "chromium", log: "" }));
    page.on("crash", () => report({ ok: false, error: "page crashed", agent: "chromium", log: "" }));
    await page.goto(url);
  }

  const deadline = serveOnly
    ? null
    : new Promise<never>((_, reject) => setTimeout(() => reject(new Error("e2e runner timed out after 90 s")), 90_000));
  const result = deadline ? await Promise.race([reported, deadline]) : await reported;
  console.log(result.agent);
  console.log(result.log.trimEnd());
  console.log(result.ok ? "PASS" : `FAIL: ${result.error}`);
  ok = result.ok;
} finally {
  await browser?.close();
  await server.stop(true);
}
process.exit(ok ? 0 : 1);
