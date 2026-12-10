// Runs the graph page's own script in jsdom (no real browser, no pixels) and
// checks what it writes into the page:
//   1. recording mode: docs/index.html with docs/recording.json and no server
//   2. live mode: the page served by a running lobby, and the "Join" button
//      opening a real WebSocket player connection.
// Usage: node check.mjs <path to a built lobby binary>
import { JSDOM, VirtualConsole } from "jsdom";
import { readFileSync } from "node:fs";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import path from "node:path";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
let passed = 0, failed = 0;
const check = (ok, what) => { ok ? passed++ : failed++; console.log((ok ? "  pass  " : "  FAIL  ") + what); };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function stubCanvas(window, counts) {
  window.HTMLCanvasElement.prototype.getContext = function () {
    const id = this.id;
    const noop = () => {};
    return new Proxy({}, {
      get(_, prop) {
        if (prop === "lineTo") return () => { counts[id] = (counts[id] || 0) + 1; };
        if (prop === "measureText") return () => ({ width: 20 });
        return noop;
      },
      set() { return true; },
    });
  };
}

function makeDom(html, url, fetchImpl, counts) {
  const errors = [];
  const vc = new VirtualConsole();
  vc.on("jsdomError", (e) => errors.push(e.message));
  const dom = new JSDOM(html, {
    url, runScripts: "dangerously", pretendToBeVisual: true, virtualConsole: vc,
    beforeParse(window) { window.fetch = fetchImpl; stubCanvas(window, counts); },
  });
  return { dom, errors };
}

async function recordingMode() {
  console.log("recording mode (docs/index.html + docs/recording.json, no server)");
  const html = readFileSync(path.join(root, "docs/index.html"), "utf8");
  const rec = readFileSync(path.join(root, "docs/recording.json"), "utf8");
  const samples = JSON.parse(rec).samples;
  const peak = samples.reduce((m, s) => Math.max(m, s.conns), 0);
  const fakeFetch = async (u) => {
    if (String(u).includes("recording.json")) return new Response(rec, { status: 200 });
    return new Response("not found", { status: 404 });
  };
  const counts = {};
  const { dom, errors } = makeDom(html, "https://example.test/100k/", fakeFetch, counts);
  await sleep(500);
  const $ = (id) => dom.window.document.getElementById(id).textContent;
  check($("mode") === "recording", `the page says it shows a recording (says "${$("mode")}")`);
  check($("t-peak") === peak.toLocaleString("en-US"), `"Most at once" shows ${peak.toLocaleString("en-US")} (shows "${$("t-peak")}")`);
  check(/^\d+\.\d KB$/.test($("t-per")), `"Memory per connection" shows a KB figure ("${$("t-per")}")`);
  check(/ms$/.test($("t-p99")), `"Round trip p99" shows a time ("${$("t-p99")}")`);
  for (const c of ["c-conns", "c-mem", "c-lat", "c-msgs"]) check((counts[c] || 0) > 10, `chart ${c} draws its lines (${counts[c] || 0} segments)`);
  check(dom.window.document.getElementById("you").hidden, "the Join panel is hidden without a server");
  check(errors.length === 0, `no script errors (${errors.join("; ") || "none"})`);
  dom.window.close();
}

async function liveMode(bin) {
  console.log("live mode (page served by a running lobby)");
  const srv = spawn(bin, ["-addr", ":18090", "-dash", "127.0.0.1:18091"], { stdio: "ignore" });
  try {
    const base = "http://127.0.0.1:18091/";
    let html = null;
    for (let i = 0; i < 50 && html === null; i++) {
      try { html = await (await fetch(base)).text(); } catch { await sleep(200); }
    }
    check(html !== null && html.includes("<title>100k"), "the lobby serves the page");
    const realFetch = (u, o) => fetch(new URL(String(u), base), o);
    const counts = {};
    const { dom, errors } = makeDom(html, base, realFetch, counts);
    const doc = dom.window.document;
    await sleep(2500);
    check(doc.getElementById("mode").textContent === "live", `the page says live ("${doc.getElementById("mode").textContent}")`);
    check(!doc.getElementById("you").hidden, "the Join panel is shown");
    doc.getElementById("join").click();
    let state = "";
    for (let i = 0; i < 30; i++) {
      await sleep(100);
      state = doc.getElementById("you-state").textContent;
      if (/You are player \d+ in room \d+/.test(state)) break;
    }
    check(/You are player \d+ in room \d+/.test(state), `pressing Join seats the page as a player ("${state}")`);
    await sleep(2300);
    const stats = await (await fetch(base + "stats")).json();
    check(stats.sample.conns === 1, `the server counts the page as 1 open connection (counts ${stats.sample.conns})`);
    check(doc.getElementById("t-conns").textContent === "1", `the tile shows 1 open connection ("${doc.getElementById("t-conns").textContent}")`);
    check(/Your round trip: [\d.]+ ms/.test(doc.getElementById("you-state").textContent), "the page shows its own measured round trip");
    doc.getElementById("say").value = "hola";
    doc.getElementById("send").click();
    check(doc.getElementById("log").textContent.includes("you: hola"), "a chat line can be sent");
    doc.getElementById("join").click(); // leave
    await sleep(1500);
    const after = await (await fetch(base + "stats")).json();
    check(after.sample.conns === 0, `after Leave the server counts 0 connections (counts ${after.sample.conns})`);
    check(errors.length === 0, `no script errors (${errors.join("; ") || "none"})`);
    dom.window.close();
  } finally {
    srv.kill("SIGTERM");
  }
}

await recordingMode();
if (process.argv[2]) await liveMode(process.argv[2]);
console.log(`\n${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
