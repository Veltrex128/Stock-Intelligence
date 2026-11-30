#!/usr/bin/env python3
"""
Stock Intelligence - local runner. Opens the site at http://localhost:8765 with a Runner tab.

Three stages run at the same time, each on a different company:

  1. DOWNLOAD  NSE filings for the company -> work/pdfs/<SYM>/, text pulled out with pypdf
               (stays up to "download ahead" companies in front of the reader)
  2. READ      Antigravity (agy, Google AI Pro) turns ALL of the company's new documents into
               notes in ONE request -> data/notes/<SYM>/  ... then the PDFs are deleted
  3. WRITE     Claude (Pro) writes the report; Codex (ChatGPT) when Claude is out
               -> data/reports/<SYM>.json, data/index.json

When a plan's limit is hit the stage waits (default 20 min) and tries again, so a long run
just keeps going. Nothing goes to GitHub until you press Publish (or turn on auto-publish).

Run:  bash local/run.sh        (or: .venv/bin/python pipeline/app.py)
"""
import datetime as dt, json, os, queue, re, shutil, subprocess, sys, threading, time, traceback
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lens
from lens import load, dump, now_iso, log as _plain_log

ROOT, DATA = lens.ROOT, lens.DATA
WORK = os.path.join(ROOT, "work")
CFG_PATH = os.path.join(WORK, "app_settings.json")
PORT = int(os.environ.get("LENS_PORT", "8765"))
os.environ["LENS_LOCAL"] = "1"

WRITE_THREADS = {"n": 1}
DEFAULTS = {"agyModel": "", "agyEffort": "low", "writers": "split", "readers": "agy",
            "ahead": 10, "readers_parallel": 2, "autoPublishEvery": 0, "cooldownMin": 20, "scope": "due", "symbols": "", "sector": ""}

LOCK = threading.RLock()
LOG = []          # last lines for the dashboard
ROWS = {}         # sym -> row shown in the table
STAGE = {k: {"sym": "", "what": "idle", "since": 0, "done": 0, "waitUntil": 0} for k in ("download", "read", "write")}
RUN = {"state": "stopped", "startedAt": 0, "plan": [], "doneTimes": [], "published": "", "lastPublishCount": 0, "error": ""}
STOP = threading.Event()
GO = threading.Event()      # set = running, clear = paused
THREADS = []

def log(msg):
    line = time.strftime("%H:%M:%S ") + str(msg)
    print(line, flush=True)
    with LOCK:
        LOG.append(line)
        del LOG[:-400]

lens.log = log  # lens's own messages show up in the dashboard too

def cfg():
    c = dict(DEFAULTS)
    c.update(load(CFG_PATH, {}))
    return c

def apply_env(c):
    os.environ["LENS_AGY_MODEL"] = c.get("agyModel", "")
    os.environ["LENS_AGY_EFFORT"] = c.get("agyEffort", "low")
    os.environ["LENS_READERS"] = c.get("readers") or "agy"
    w = c.get("writers") or "claude,codex"
    os.environ["LENS_WRITERS"] = "claude,codex" if w == "split" else w  # split uses both, see start()

def row(sym, **kw):
    with LOCK:
        r = ROWS.setdefault(sym, {"sym": sym, "stage": "queued", "docs": 0, "new": 0, "engine": "", "msg": "", "t": 0})
        r.update(kw)
        r["t"] = time.time()
        return r

SLOTS = {}  # reader thread -> (sym, what, waitUntil): several companies can be read at once

def stage(name, sym="", what="idle", wait=0):
    with LOCK:
        if name == "read" and threading.current_thread().name.startswith("reader"):
            SLOTS[threading.current_thread().name] = (sym, what, wait)
            busy = [v for v in SLOTS.values() if v[0]]
            waits = [v[2] for v in SLOTS.values() if v[2]]
            if busy:
                sym = ", ".join(v[0] for v in busy)
                what = busy[0][1] if len(busy) == 1 else f"{len(busy)} companies being read at once"
                wait = 0
            elif waits:
                what, wait = "plan limit reached, waiting", min(waits)
            else:
                sym, what = "", sorted({v[1] for v in SLOTS.values()})[0] if SLOTS else what
        STAGE[name].update(sym=sym, what=what, since=time.time(), waitUntil=wait)

# ----------------------------------------------------------------- shared state helpers
STATE = {}
def save_state():
    with LOCK:
        dump(os.path.join(DATA, "state.json"), STATE)

def universe():
    return load(os.path.join(DATA, "universe.json"), [])

def plan(c):
    """Which companies this run covers, in order."""
    uni = universe()
    if c.get("symbols"):
        return [s.strip().upper() for s in c["symbols"].split(",") if s.strip()]
    syms = [s for s, i in uni if not c.get("sector") or i.lower() == c["sector"].lower()]
    if c.get("scope") == "all":
        return syms
    syms.sort(key=lambda s: STATE.get(s, {}).get("checked", ""))
    days = float(os.environ.get("LENS_RECHECK_DAYS", "7"))
    cutoff = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days)).isoformat(timespec="seconds")
    return [s for s in syms if STATE.get(s, {}).get("checked", "") < cutoff]

def unwritten():
    """Companies whose newest notes are not in their report yet (e.g. a run stopped between reading and
    writing). Compares the filings the report was built from with the ones it would use now."""
    out = []
    ndir = os.path.join(DATA, "notes")
    for sym, _ in universe():
        if not os.path.isdir(os.path.join(ndir, lens.sym_dir(sym))):
            continue
        use = lens.pick_notes(lens.load_notes(sym))[0]
        if not use:
            continue
        r = load(os.path.join(DATA, "reports", lens.sym_dir(sym) + ".json"), None)
        have = {d.get("url") for d in (r or {}).get("docsUsed", [])}
        if not r or any(n.get("url") not in have for n in use):
            out.append(sym)
    return out

def waiting_pause(name, what):
    """Paused or stopping? Returns False when the stage should exit."""
    while not GO.is_set():
        if STOP.is_set():
            return False
        stage(name, "", "paused")
        time.sleep(0.5)
    return not STOP.is_set()

def cooldown(name, router, why):
    mins = float(cfg().get("cooldownMin", 20))
    until = time.time() + mins * 60
    log(f"{name}: {why[:200]} - waiting {mins:.0f} min, then trying again")
    stage(name, "", "plan limit reached, waiting", until)
    while time.time() < until:
        if STOP.is_set():
            return False
        time.sleep(1)
    router.revive()
    return True

# ----------------------------------------------------------------- stage 1: download
def downloader(todo, to_read):
    nse = lens.NSE()
    today = dt.date.today()
    inds = dict(universe())
    for sym in todo:
        if not waiting_pause("download", ""):
            break
        ind = inds.get(sym, "")
        stage("download", sym, "asking NSE for filings")
        row(sym, stage="downloading", msg="")
        st = STATE.setdefault(sym, {"seen": {}, "fails": {}})
        ndir = os.path.join(DATA, "notes", lens.sym_dir(sym))
        try:
            items = lens.discover(nse, sym, today)
        except Exception as e:
            row(sym, stage="failed", msg=f"NSE: {e}"[:200])
            log(f"{sym}: NSE lookup failed: {e}")
            continue
        with LOCK:
            for k, f in list(st["seen"].items()):
                n = load(os.path.join(ndir, f), None) if f else None
                if not n or n.get("v") != lens.NOTE_VERSION:
                    st["seen"].pop(k, None)
        new = [d for d in items if d["key"] not in st["seen"] and st["fails"].get(d["key"], 0) < 3]
        row(sym, docs=len(items), new=len(new))
        pdir = os.path.join(WORK, "pdfs", lens.sym_dir(sym))
        got = []
        for j, d in enumerate(new, 1):
            if STOP.is_set():
                break
            stage("download", sym, f"downloading {d['kind']} {d.get('q', '')} ({j}/{len(new)})")
            try:
                os.makedirs(pdir, exist_ok=True)
                blob = nse.pdf(d["url"], d["ref"])
                f = os.path.join(pdir, lens.hashlib.md5(d["key"].encode()).hexdigest()[:10] + ".pdf")
                with open(f, "wb") as fh:
                    fh.write(blob)
                pages = lens.pdf_pages(blob)
                del blob
                got.append({**d, "text": lens.doc_text(pages, d["kind"]), "pdf": f})
            except Exception as e:
                with LOCK:
                    st["fails"][d["key"]] = st["fails"].get(d["key"], 0) + 1
                log(f"{sym}: could not get {d['kind']} {d['url'][-50:]}: {e}")
        if STOP.is_set():
            shutil.rmtree(pdir, ignore_errors=True)
            break
        dump(os.path.join(WORK, "text", lens.sym_dir(sym) + ".json"), {"sym": sym, "ind": ind, "docs": got})
        row(sym, stage="downloaded" if got else "checking", msg=f"{len(got)} new file(s)")
        with LOCK:
            STAGE["download"]["done"] += 1
        # waits here when the reader is "ahead" companies behind
        while not STOP.is_set():
            try:
                to_read.put(sym, timeout=1)
                break
            except queue.Full:
                stage("download", "", f"{to_read.qsize()} companies ready, waiting for the reader")
    stage("download", "", "all downloaded" if not STOP.is_set() else "stopped")
    while not STOP.is_set():
        try:
            to_read.put(None, timeout=1)
            break
        except queue.Full:
            pass

# ----------------------------------------------------------------- stage 2: read
def save_note(sym, d, note):
    ndir = os.path.join(DATA, "notes", lens.sym_dir(sym))
    fname = f'{d["filed"]}_{d["kind"]}_{lens.hashlib.md5(d["key"].encode()).hexdigest()[:8]}.json'
    dump(os.path.join(ndir, fname), {"v": lens.NOTE_VERSION, "key": d["key"], "kind": d["kind"], "q": d.get("q", ""),
                                     "filed": d["filed"], "url": d["url"], "note": note})
    with LOCK:
        STATE[sym]["seen"][d["key"]] = fname

def read_company(sym, ind, docs, router):
    """All documents in one request; anything missing is read one by one. Raises lens.Unavailable on limits."""
    todo = [d for d in docs if len(d["text"]) >= 300]
    for d in docs:
        if len(d["text"]) < 300:
            save_note(sym, d, {"summary": "No readable text (scanned PDF)."})
    if not todo:
        return
    left = list(todo)
    if len(todo) > 1:
        stage("read", sym, f"Antigravity reading {len(todo)} documents in one request")
        try:
            out = router.json(lens.company_read_prompt(sym, ind, todo), 8192)
            notes = out.get("notes") if isinstance(out, dict) else None
            if isinstance(notes, list):
                byi = {}
                for k, n in enumerate(notes, 1):
                    if isinstance(n, dict):
                        byi[int(n.pop("doc", k) or k)] = n
                for k, d in enumerate(todo, 1):
                    if isinstance(byi.get(k), dict) and byi[k].get("summary"):
                        save_note(sym, d, byi[k])
                        left.remove(d)
        except lens.Unavailable:
            raise
        except Exception as e:
            log(f"{sym}: combined read failed ({str(e)[:120]}); reading one by one")
    for j, d in enumerate(left, 1):
        stage("read", sym, f"reading {d['kind']} {d.get('q', '')} on its own ({j}/{len(left)})")
        try:
            save_note(sym, d, router.json(lens.note_prompt(sym, ind, d, d["text"]), 2048))
        except lens.Unavailable:
            raise
        except Exception as e:
            with LOCK:
                STATE[sym]["fails"][d["key"]] = STATE[sym]["fails"].get(d["key"], 0) + 1
            log(f"{sym}: {d['kind']} unreadable: {str(e)[:150]}")

def reader(to_read, to_write):
    router = lens.Router(None)
    while True:
        try:
            sym = to_read.get(timeout=1)
        except queue.Empty:
            if STOP.is_set():
                break
            stage("read", "", "waiting for downloads")
            continue
        if sym is None:
            to_read.put(None)  # let the other readers see the end too
            break
        tpath = os.path.join(WORK, "text", lens.sym_dir(sym) + ".json")
        job = load(tpath, {"docs": [], "ind": ""})
        row(sym, stage="reading")
        while True:
            if not waiting_pause("read", sym):
                return
            try:
                if job["docs"]:
                    read_company(sym, job.get("ind", ""), job["docs"], router)
                break
            except lens.Unavailable as e:
                job["docs"] = [d for d in job["docs"] if d["key"] not in STATE[sym]["seen"]]
                if not cooldown("read", router, str(e)):
                    return
        shutil.rmtree(os.path.join(WORK, "pdfs", lens.sym_dir(sym)), ignore_errors=True)  # PDFs no longer needed
        try:
            os.remove(tpath)
        except OSError:
            pass
        with LOCK:
            STATE[sym]["checked"] = now_iso()
            STAGE["read"]["done"] += 1
        save_state()
        row(sym, stage="read", msg=f"{len(job['docs'])} document(s) read, PDFs deleted")
        to_write.put((sym, len(job["docs"])))
        stage("read", "", "waiting for downloads")
    stage("read", "", "finished" if not STOP.is_set() else "stopped")

# ----------------------------------------------------------------- stage 3: write
def writer(to_write, total, order=None):
    """order: which writers this thread prefers, e.g. ["claude", "codex"]. None = the Runner's writers setting."""
    router = lens.Router(None)
    inds = dict(universe())
    while True:
        try:
            item = to_write.get(timeout=1)
        except queue.Empty:
            if STOP.is_set():
                break
            stage("write", "", "waiting for notes")
            continue
        if item is None:
            break
        sym, new = item
        rpath = os.path.join(DATA, "reports", lens.sym_dir(sym) + ".json")
        old = load(rpath, None)
        use = lens.pick_notes(lens.load_notes(sym))[0]
        if not use:
            row(sym, stage="done", msg="no readable filings")
            finish(sym)
            continue
        if not new and old and old.get("recipe") == lens.RECIPE:
            row(sym, stage="done", msg="no new filings, report kept", engine=old.get("engine", ""))
            finish(sym)
            continue
        if old and str(old.get("engine", "")).startswith("claude") and lens.qnum(lens.qtext_max(use)) <= lens.qnum(old.get("quarter", "")):
            row(sym, stage="done", msg="Claude report kept (no newer quarter)", engine=old.get("engine", ""))
            finish(sym)
            continue
        row(sym, stage="writing")
        while True:
            if not waiting_pause("write", sym):
                return
            names = order or router.writers
            stage("write", sym, "writing with " + (", ".join(n for n in names if router.eng[n].ok) or "?"))
            try:
                res = lens.write_report(sym, inds.get(sym, ""), router, old, order=order)
                r = load(rpath, {})
                row(sym, stage="done", msg=res, engine=r.get("engine", ""))
                break
            except lens.Unavailable as e:
                if not cooldown("write", router, str(e)):
                    return
            except Exception as e:
                row(sym, stage="failed", msg=str(e)[:200])
                log(f"{sym}: report failed: {e}")
                break
        finish(sym)
    stage("write", "", "finished" if not STOP.is_set() else "stopped")

def finish(sym):
    with LOCK:
        STAGE["write"]["done"] += 1
        RUN["doneTimes"].append(time.time())
        lens.write_index(universe())
        st = load(os.path.join(DATA, "status.json"), {})
        st.update({"lastRun": now_iso(), "analysed": len(load(os.path.join(DATA, "index.json"), [])), "universe": len(universe()),
                   "neverChecked": sum(1 for s, _ in universe() if not STATE.get(s, {}).get("checked")),
                   "local": {"active": True, "heartbeat": now_iso()}, "stopReason": "running"})
        dump(os.path.join(DATA, "status.json"), st)
    every = int(cfg().get("autoPublishEvery") or 0)
    if every and STAGE["write"]["done"] - RUN["lastPublishCount"] >= every:
        publish()

# ----------------------------------------------------------------- run control
def start():
    global THREADS, STATE
    with LOCK:
        if RUN["state"] == "paused" and not STOP.is_set():
            GO.set()
            RUN["state"] = "running"
            return
        if RUN["state"] == "running" or any(t.is_alive() for t in THREADS):
            return  # still running or still stopping
        c = cfg()
        apply_env(c)
        STATE = load(os.path.join(DATA, "state.json"), {})
        lens.CLAUDE = lens.ClaudeWriter()
        todo = plan(c)
        sel = {x.strip().upper() for x in (c.get("symbols") or "").split(",") if x.strip()}
        pending = [x for x in unwritten() if not sel or x in sel]  # read earlier but report not written yet
        todo = pending + [x for x in todo if x not in pending]
        RUN.update(state="running", startedAt=time.time(), plan=todo, doneTimes=[], error="")
        ROWS.clear()
        for k in STAGE:
            STAGE[k].update(done=0, sym="", what="starting")
        for s in todo:
            row(s)
        for s in pending:
            row(s, stage="read", msg="read earlier, report still to write")
        # companies downloaded earlier but never read: read them first
        STOP.clear()
        GO.set()
    log(f"Run started: {len(todo)} companies")
    to_read = queue.Queue(maxsize=max(1, int(c.get("ahead") or 10)))
    if int(c.get("readers_parallel") or 1) > 1:
        log(f"Reading {int(c.get('readers_parallel'))} companies at a time")
    to_write = queue.Queue()
    for s in pending:
        to_write.put((s, 1))
    if pending:
        log(f"{len(pending)} companies were read earlier but not written yet; writing them first")
    leftovers = [f[:-5] for f in os.listdir(os.path.join(WORK, "text"))] if os.path.isdir(os.path.join(WORK, "text")) else []
    def dl():
        try:
            for s in leftovers:
                sym = load(os.path.join(WORK, "text", s + ".json"), {}).get("sym")
                if sym and sym in todo:
                    to_read.put(sym)
            downloader([s for s in todo if lens.sym_dir(s) not in leftovers and s not in pending], to_read)
        except Exception as e:
            RUN["error"] = f"download: {e}"
            log(traceback.format_exc())
            to_read.put(None)
    def rd():
        n = max(1, min(4, int(c.get("readers_parallel") or 1)))
        def one():
            try:
                reader(to_read, to_write)
            except Exception as e:
                RUN["error"] = f"read: {e}"
                log(traceback.format_exc())
        SLOTS.clear()
        ts = [threading.Thread(target=one, name=f"reader-{k + 1}", daemon=True) for k in range(n)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        for _ in range(WRITE_THREADS.get("n", 1)):  # one end marker per writer thread
            to_write.put(None)
    split = (c.get("writers") or "") == "split"
    WRITE_THREADS["n"] = 2 if split else 1
    def wr_one(order):
        def run():
            try:
                writer(to_write, len(todo), order=order)
            except Exception as e:
                RUN["error"] = f"write: {e}"
                log(traceback.format_exc())
        return run
    wr_list = [wr_one(["claude", "codex"]), wr_one(["codex", "claude"])] if split else [wr_one(None)]
    if split:
        log("Writing: ChatGPT and Claude at the same time, each company goes to whichever is free")
    def supervise(ts):
        for t in ts:
            t.start()
        for t in ts:  # the run only counts as stopped once every worker has really finished
            t.join()
        with LOCK:
            RUN["state"] = "stopped"
            SLOTS.clear()
            for k in STAGE:
                STAGE[k].update(sym="", what="stopped" if STOP.is_set() else "finished", waitUntil=0)
            st = load(os.path.join(DATA, "status.json"), {})
            st["local"] = {"active": False, "heartbeat": now_iso()}
            st["stopReason"] = "stopped" if STOP.is_set() else "finished"
            dump(os.path.join(DATA, "status.json"), st)
        save_state()
        log("Run finished." if not STOP.is_set() else "Run stopped.")
    ts = [threading.Thread(target=f, daemon=True) for f in (dl, rd)] + [threading.Thread(target=f, daemon=True) for f in wr_list]
    THREADS = [threading.Thread(target=supervise, args=(ts,), daemon=True)]
    THREADS[0].start()

def pause():
    GO.clear()
    RUN["state"] = "paused"
    log("Paused (finishes the step it is on).")

def stop():
    STOP.set()
    GO.set()
    if RUN["state"] != "stopped":
        RUN["state"] = "stopping"
    log("Stopping after the current step...")

def git(*a):
    r = subprocess.run(["git", *a], cwd=ROOT, capture_output=True, text=True)
    return r.returncode, (r.stdout + r.stderr).strip()

def publish():
    with LOCK:
        save_state()
        git("add", "data")
        if git("diff", "--cached", "--quiet")[0] == 0:
            RUN["published"] = time.strftime("%H:%M") + " - nothing new to publish"
            return RUN["published"]
        git("commit", "-m", f"Research: local run, {STAGE['write']['done']} companies done")
        msg = "?"
        for _ in range(3):
            c1, m1 = git("pull", "--rebase", "-X", "theirs")
            c2, m2 = git("push") if c1 == 0 else (1, m1)
            if c2 == 0:
                msg = time.strftime("%H:%M") + " - published to GitHub"
                RUN["lastPublishCount"] = STAGE["write"]["done"]
                break
            msg = "publish failed: " + (m2 or m1)[-300:]
            time.sleep(3)
        RUN["published"] = msg
        log(msg)
        return msg

def reset():
    """Fresh start: move today's notes/reports/state into work/archive-<time>/ (nothing is deleted)."""
    if RUN["state"] != "stopped":
        return "Stop the run first."
    dest = os.path.join(WORK, "archive-" + time.strftime("%Y%m%d-%H%M%S"))
    os.makedirs(dest, exist_ok=True)
    for n in ("notes", "reports", "state.json", "index.json", "status.json"):
        p = os.path.join(DATA, n)
        if os.path.exists(p):
            shutil.move(p, os.path.join(dest, n))
    os.makedirs(os.path.join(DATA, "reports"), exist_ok=True)
    dump(os.path.join(DATA, "index.json"), [])
    shutil.rmtree(os.path.join(WORK, "text"), ignore_errors=True)
    shutil.rmtree(os.path.join(WORK, "pdfs"), ignore_errors=True)
    global STATE
    STATE = {}
    ROWS.clear()
    log(f"Fresh start: old data moved to {dest}")
    return "Old data moved to " + os.path.relpath(dest, ROOT)

def engines():
    import shutil as sh
    out = {}
    for b in ("agy", "claude", "codex"):
        p = sh.which(b)
        out[b] = {"installed": bool(p)}
    return out

def test_engines():
    """Send each tool a tiny request so login problems show up before a long run."""
    apply_env(cfg())
    lens.CLAUDE = lens.ClaudeWriter()
    r = lens.Router(None)
    res = {}
    for n in ("agy", "claude", "codex"):
        e = r.eng.get(n)
        if not e or not e.ok:
            res[n] = "not installed"
            continue
        t = time.time()
        try:
            out = e.ask('Return only this JSON object and nothing else: {"ok": true}')
            res[n] = f"ok ({time.time() - t:.0f}s)" if out.get("ok") else f"answered, but oddly: {str(out)[:80]}"
        except Exception as x:
            res[n] = f"problem: {str(x)[:200]}"
    log("Engine test: " + ", ".join(f"{k}: {v}" for k, v in res.items()))
    return res

def agy_models():
    import shutil as sh
    if not sh.which("agy"):
        return {"models": [], "raw": "agy not installed"}
    try:
        r = subprocess.run(["agy", "models"], capture_output=True, text=True, timeout=40, cwd=WORK)
        raw = (r.stdout or r.stderr or "").strip()
    except Exception as e:
        return {"models": [], "raw": str(e)}
    models = []
    for line in raw.splitlines():
        m = re.search(r"\b([a-z][a-z0-9]*(?:[-.][a-z0-9]+)+)\b", line)
        if m and m.group(1) not in models:
            models.append(m.group(1))
    return {"models": models, "raw": raw[:3000]}

def snapshot():
    with LOCK:
        done = [r for r in ROWS.values() if r["stage"] == "done"]
        n = len(RUN["plan"])
        times = RUN["doneTimes"][-15:]
        rate = (len(times) - 1) / (times[-1] - times[0]) if len(times) >= 3 and times[-1] > times[0] else 0
        left = n - STAGE["write"]["done"]
        return {"run": {k: RUN[k] for k in ("state", "startedAt", "published", "error")}, "total": n,
                "done": STAGE["write"]["done"], "failed": sum(1 for r in ROWS.values() if r["stage"] == "failed"),
                "etaMin": round(left / rate / 60) if rate else None, "perHour": round(rate * 3600, 1) if rate else None,
                "stages": STAGE, "rows": sorted(ROWS.values(), key=lambda r: -r["t"])[:800], "log": LOG[-120:],
                "settings": cfg(), "engines": engines(), "now": time.time(),
                "analysed": len(load(os.path.join(DATA, "index.json"), [])), "universe": len(universe())}

# ----------------------------------------------------------------- web
class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json"):
        b = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        p = self.path.split("?")[0]
        if p in ("/runner", "/runner/"):
            with open(os.path.join(ROOT, "local", "dashboard.html"), "rb") as f:
                return self._send(200, f.read(), "text/html; charset=utf-8")
        if p == "/api/state":
            return self._send(200, snapshot())
        if p == "/api/universe":
            rep = {x["symbol"]: x.get("engine", "") for x in load(os.path.join(DATA, "index.json"), [])}
            return self._send(200, [{"s": sym, "i": ind, "done": sym in rep, "eng": rep.get(sym, ""),
                                     "checked": STATE.get(sym, {}).get("checked", "")} for sym, ind in universe()])
        if p == "/api/models":
            return self._send(200, agy_models())
        # the Stock Intelligence site itself, with the local data (also under /site/ for old links)
        rel = p[len("/site"):] if p.startswith("/site/") else p
        rel = os.path.normpath(rel.lstrip("/") or "index.html")
        if rel in ("", "."):
            rel = "index.html"
        full = os.path.join(ROOT, rel)
        if full.startswith(ROOT + os.sep) and (rel == "index.html" or rel.startswith("data" + os.sep)) and os.path.isfile(full):
            ctype = "text/html; charset=utf-8" if rel.endswith(".html") else "application/json"
            with open(full, "rb") as f:
                return self._send(200, f.read(), ctype)
        self._send(404, {"error": "not found"})

    def do_POST(self):
        p = self.path.split("?")[0]
        body = {}
        n = int(self.headers.get("Content-Length") or 0)
        if n:
            try:
                body = json.loads(self.rfile.read(n))
            except ValueError:
                pass
        if self.headers.get("Origin") not in (None, f"http://localhost:{PORT}", f"http://127.0.0.1:{PORT}"):
            return self._send(403, {"error": "forbidden"})
        try:
            if p == "/api/start":
                start()
            elif p == "/api/pause":
                pause()
            elif p == "/api/stop":
                stop()
            elif p == "/api/publish":
                return self._send(200, {"msg": publish()})
            elif p == "/api/reset":
                return self._send(200, {"msg": reset()})
            elif p == "/api/test":
                return self._send(200, test_engines())
            elif p == "/api/settings":
                c = cfg()
                for k in DEFAULTS:
                    if k in body:
                        c[k] = body[k]
                dump(CFG_PATH, c)
                apply_env(c)
            else:
                return self._send(404, {"error": "unknown"})
        except Exception as e:
            return self._send(500, {"error": str(e)})
        self._send(200, snapshot())

def main():
    os.makedirs(WORK, exist_ok=True)
    apply_env(cfg())
    global STATE
    STATE = load(os.path.join(DATA, "state.json"), {})
    srv = ThreadingHTTPServer(("127.0.0.1", PORT), H)
    log(f"Stock Intelligence: http://localhost:{PORT}  (Runner tab: http://localhost:{PORT}/#runner)")
    if "--start" in sys.argv:
        start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        stop()
        time.sleep(1)
        save_state()

if __name__ == "__main__":
    main()
