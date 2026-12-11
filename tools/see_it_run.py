"""Checks everything a visitor is told, against the real thing.

    python tools/see_it_run.py                                   tests, 4,000-player checks, the page in Chrome
    python tools/see_it_run.py --full                            the same, plus 100,000 players in one process
    python tools/see_it_run.py https://lukascs.github.io/100k/   only the published page

1. In Docker (golang:1.25-bookworm): go vet, the tests with the race detector, cmd/check with 4,000 players in one
   process and with 6,000 players through 3 processes on one port.
2. With --full: cmd/check with 100,000 players held 60 seconds by ONE server process, in a container limited to
   4 CPUs with an open-file limit of 300,000 (about 2.5 minutes). The numbers are printed, not saved.
3. The page in Chrome, recording mode: docs/ served as a static site, the tiles show the recording's peak, all four
   charts are painted (pixels read back from each canvas), the Join panel is hidden.
4. The page in Chrome, live mode: the lobby runs in Docker, the page it serves is opened, Join seats the tab as a
   player in a room, a chat line is sent, Leave brings the server back to 0 connections.

Needs Docker, Playwright and an installed Chrome. Exit code 1 when a check fails.
"""
import functools
import http.server
import json
import pathlib
import re
import subprocess
import sys
import threading
import time
import urllib.request

from playwright.sync_api import sync_playwright

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.stdout.reconfigure(encoding="utf-8", errors="replace")
GO = "golang:1.25-bookworm"
LIVE = "onehundredk-see-it-run"
results = []


def check(name, good, detail=""):
    results.append(bool(good))
    print(("ok   " if good else "FAIL ") + name, detail, flush=True)


def go(script, *extra, timeout=1200):
    ran = subprocess.run(["docker", "run", "--rm", *extra, "-v", f"{ROOT}:/src", "-w", "/src", "-e", "GOFLAGS=-buildvcs=false",
                          GO, "sh", "-c", script], capture_output=True, timeout=timeout)
    return ran.returncode, ran.stdout.decode("utf-8", "replace") + ran.stderr.decode("utf-8", "replace")


def summary(said):
    found = re.search(r"^measured: .*$", said, re.M)
    return found.group(0) if found else ""


def go_checks(full):
    code, said = go("go version && go vet ./... && go test -race -count=1 ./...")
    tests = len(re.findall(r"^ok\s", said, re.M))
    check("go vet and the tests with the race detector pass", code == 0, f"{tests} packages, {said.splitlines()[0] if said else ''}")
    if code:
        print(said[-2500:])
    code, said = go("go run ./cmd/check -n 4000")
    check("cmd/check, 4,000 players, one process: 12 checks", code == 0 and "12 passed, 0 failed" in said, summary(said))
    if code:
        print(said[-2500:])
    code, said = go("go run ./cmd/check -n 6000 -server-procs 3 -load-procs 2 -src-count 2")
    check("cmd/check, 6,000 players through 3 processes on one port", code == 0 and ", 0 failed" in said, summary(said))
    if code:
        print(said[-2500:])
    if not full:
        return
    code, said = go("go run ./cmd/check -n 100000 -server-procs 1 -load-procs 1 -src-count 4 -ping 10s -hold 60s",
                    "--cpus=4", "--ulimit", "nofile=300000:300000", "--sysctl", "net.ipv4.ip_local_port_range=1024 65535",
                    timeout=1500)
    check("cmd/check, 100,000 players held 60 s by ONE server process", code == 0 and "12 passed, 0 failed" in said, summary(said))
    if code:
        print(said[-3000:])


class Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


PAINTED = """id => { const c = document.getElementById(id); const d = c.getContext('2d').getImageData(0, 0, c.width, c.height).data;
  let n = 0; for (let i = 3; i < d.length; i += 4) if (d[i] > 0) n++; return n; }"""


def recording_mode(page, url):
    page.goto(url)
    page.wait_for_function("document.getElementById('mode').textContent === 'recording' && document.getElementById('t-peak').textContent !== ''")
    page.wait_for_timeout(800)
    rec = json.loads((ROOT / "docs" / "recording.json").read_text(encoding="utf-8")) if not url.startswith("https") else \
        json.loads(urllib.request.urlopen(url.rstrip("/") + "/recording.json", timeout=30).read())
    peak = max(s["conns"] for s in rec["samples"])
    check("the page says it shows a recording", page.text_content("#mode") == "recording")
    check(f"'Most at once' shows the recording's peak of {peak:,}", page.text_content("#t-peak") == f"{peak:,}", page.text_content("#t-peak"))
    check("memory per connection and round trip p99 are shown",
          re.fullmatch(r"\d+\.\d KB", page.text_content("#t-per") or "") and (page.text_content("#t-p99") or "").endswith("ms"),
          f"{page.text_content('#t-per')}, p99 {page.text_content('#t-p99')}")
    painted = {c: page.evaluate(PAINTED, c) for c in ("c-conns", "c-mem", "c-lat", "c-msgs")}
    check("all four charts are painted in Chrome", all(v > 500 for v in painted.values()), str(painted))
    check("the Join panel is hidden without a server", page.locator("#you").is_hidden())
    if not url.startswith("https"):
        page.screenshot(path=ROOT / "docs" / "graph.png", full_page=True)


def live_mode(page):
    subprocess.run(["docker", "rm", "-f", LIVE], capture_output=True, timeout=60)
    started = subprocess.run(["docker", "run", "-d", "--name", LIVE, "-p", "127.0.0.1:18090:18090", "-p", "127.0.0.1:18091:18091",
                              "-v", f"{ROOT}:/src", "-w", "/src", "-e", "GOFLAGS=-buildvcs=false", GO,
                              "go", "run", "./cmd/lobby", "-addr", ":18090", "-dash", ":18091"], capture_output=True, timeout=300)
    if started.returncode:
        check("the lobby starts in Docker", False, started.stderr.decode(errors="replace")[-300:])
        return
    try:
        stats = None
        for _ in range(240):
            try:
                stats = json.loads(urllib.request.urlopen("http://127.0.0.1:18091/stats", timeout=2).read())
                break
            except OSError:
                time.sleep(0.5)
        check("the lobby starts in Docker and serves /stats", stats is not None)
        if stats is None:
            return
        page.goto("http://127.0.0.1:18091/")
        page.wait_for_function("document.getElementById('mode').textContent === 'live'")
        check("the page served by the lobby says live and shows the Join panel", page.locator("#you").is_visible())
        page.click("#join")
        page.wait_for_function("/You are player \\d+ in room \\d+/.test(document.getElementById('you-state').textContent)", timeout=10000)
        page.wait_for_function("/Your round trip: [\\d.]+ ms/.test(document.getElementById('you-state').textContent)", timeout=15000)
        conns = json.loads(urllib.request.urlopen("http://127.0.0.1:18091/stats", timeout=5).read())["sample"]["conns"]
        check("Join seats the Chrome tab as a player with its own round trip, and the server counts 1 connection",
              conns == 1, page.text_content("#you-state").strip()[:120])
        page.fill("#say", "hola")
        page.click("#send")
        page.wait_for_function("document.getElementById('log').textContent.includes('you: hola')", timeout=5000)
        check("a chat line is sent", True)
        page.click("#join")
        after = None
        for _ in range(40):
            after = json.loads(urllib.request.urlopen("http://127.0.0.1:18091/stats", timeout=5).read())["sample"]["conns"]
            if after == 0:
                break
            time.sleep(0.25)
        check("after Leave the server counts 0 connections", after == 0, f"counts {after}")
    finally:
        subprocess.run(["docker", "rm", "-f", LIVE], capture_output=True, timeout=60)


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    url = args[0] if args else None
    static = None
    if not url:
        go_checks("--full" in sys.argv)
        static = http.server.ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Quiet, directory=str(ROOT / "docs")))
        threading.Thread(target=static.serve_forever, daemon=True).start()
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(channel="chrome", headless=True)
            page = browser.new_page(viewport={"width": 1300, "height": 900})
            problems = []
            page.on("pageerror", lambda e: problems.append(str(e)))
            recording_mode(page, url or f"http://127.0.0.1:{static.server_address[1]}/")
            if not url:
                live_mode(page)
            check("no script errors", not problems, "; ".join(problems))
            browser.close()
    finally:
        if static:
            static.shutdown()
    print(sum(results), "of", len(results))
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
