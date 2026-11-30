#!/usr/bin/env python3
"""
Company Lens pipeline - runs on GitHub Actions, no computer needed.

For each Nifty Total Market company it:
  1. asks NSE which filings exist and picks a lean set: the last 3 annual reports,
     the latest 2 investor presentations and the latest 2 con-call transcripts
  2. downloads only filings it has not seen before, reads the text (pypdf), keeps the
     useful parts (annual reports: chairman's letter, overview, MD&A, segment note)
  3. asks a free Google model (Gemma via the Gemini API) to turn each document into a
     structured note  -> data/notes/<SYMBOL>/*.json
  4. when a company has new notes, rebuilds its report -> data/reports/<SYMBOL>.json
  5. keeps data/index.json (one line per analysed company) and data/status.json

Companies never processed go first, then the ones checked longest ago, so the first
runs back-fill everything and later runs simply look for new filings.

NSE access follows the recipe documented by github.com/pritam-patil/concall-intelligence
(SOURCES.md, ingest/src/ingest/nse_fetch.py and period.py).

Env: GEMINI_API_KEY (required), GEMINI_MODEL (optional), LENS_TPM (tokens/min, default 14000)
Run: python pipeline/lens.py --minutes 320            # time budget for this run
     python pipeline/lens.py --symbols AZAD,DIXON      # just these
"""
import argparse, datetime as dt, gzip, hashlib, http.cookiejar, io, json, os, re, sys, time
import urllib.error, urllib.parse, urllib.request, zipfile, zlib
from collections import deque

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data")
RECIPE = "lean-v2"
NOTE_VERSION = 3
CAPS = {"annual": 3, "presentation": 2, "transcript": 2, "press": 1}

def now_iso():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")

def load(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return default

def dump(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, path)

def log(*a):
    print(*a, flush=True)

# =============================================================== NSE
WWW = "https://www.nseindia.com"
PRIME = WWW + "/companies-listing/corporate-filings-announcements"
AR_REFERER = WWW + "/companies-listing/corporate-filings-annual-reports"
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
PACE = 1.5

class NSE:
    def __init__(self):
        self.op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        self.op.addheaders = [("User-Agent", UA), ("Accept-Language", "en-US,en;q=0.9"), ("Connection", "keep-alive")]
        self.prime()

    def prime(self):
        try:
            self._get(PRIME, {"Accept": "text/html,*/*;q=0.8", "Accept-Encoding": "gzip, deflate"})
        except Exception as e:
            log(f"  (priming NSE session failed: {e})")
        time.sleep(PACE)

    def _get(self, url, headers, timeout=60):
        with self.op.open(urllib.request.Request(url, headers=headers), timeout=timeout) as r:
            body, enc, ctype = r.read(), (r.headers.get("Content-Encoding") or "").lower(), r.headers.get("Content-Type", "")
        if enc == "gzip":
            body = gzip.decompress(body)
        elif enc == "deflate":
            try:
                body = zlib.decompress(body)
            except zlib.error:
                body = zlib.decompress(body, -zlib.MAX_WBITS)
        return body, ctype

    def api(self, url, params, referer):
        full, last = url + "?" + urllib.parse.urlencode(params), "?"
        for attempt in (1, 2, 3):
            try:
                body, _ = self._get(full, {"Accept": "application/json", "Accept-Encoding": "gzip, deflate", "Referer": referer})
                if not body.strip():
                    raise ValueError("empty body (session cookie did not take)")
                j = json.loads(body)
                time.sleep(PACE)
                return j if isinstance(j, list) else (j.get("data") or j.get("rows") or [])
            except (urllib.error.URLError, ValueError, OSError) as e:
                last = str(e)
                time.sleep(PACE * 2 * attempt)
                self.prime()
        raise RuntimeError(last)

    def pdf(self, url, referer):
        last = "?"
        for attempt in (1, 2):
            try:
                body, ctype = self._get(url, {"Accept": "application/pdf,*/*", "Accept-Encoding": "gzip, deflate", "Referer": referer}, timeout=180)
                if body[:2] == b"PK":
                    with zipfile.ZipFile(io.BytesIO(body)) as z:
                        names = sorted((n for n in z.namelist() if n.lower().endswith(".pdf")), key=lambda n: -z.getinfo(n).file_size)
                        if not names:
                            raise ValueError("zip without a PDF")
                        body = z.read(names[0])
                if body[:4] != b"%PDF" and not ctype.startswith("application/pdf"):
                    raise ValueError(f"not a PDF ({ctype!r}); probably NSE's bot page")
                time.sleep(PACE)
                return body
            except (urllib.error.URLError, ValueError, OSError) as e:
                last = str(e)
                time.sleep(PACE * 2)
                self.prime()
        raise RuntimeError(last)

# ---- quarter of a filing
MONTHS = {m: i for i, m in enumerate("jan feb mar apr may jun jul aug sep oct nov dec".split(), 1)}
EXPLICIT = re.compile(r"(?:(?<![A-Za-z0-9])|(?<=[a-z]))Q([1-4])\s*[-/_]?\s*FY\s*'?((?:\d{4}|\d{2})(?:\s*[-/]\s*\d{2,4})?)(?!\d)", re.I)
ENDED = re.compile(r"quarter\s+(?:and\s+\w+\s+)?ended\s+(?:on\s+)?(?:(?P<m1>[A-Za-z]{3,9})\.?\s+(?P<d1>\d{1,2})|(?P<d2>\d{1,2})(?:st|nd|rd|th)?\s+(?P<m2>[A-Za-z]{3,9}))[,\s]+(?P<y>\d{4})", re.I)
STAMP = re.compile(r"(?<!\d)(\d{2})(\d{2})(\d{4})\d{6}(?!\d)")

def fy_end(raw):
    tail = [p for p in re.split(r"[-/\s]+", raw.strip()) if p][-1]
    return int(tail) if len(tail) == 4 else 2000 + int(tail)

def label_for_end(end):
    q = {6: 1, 9: 2, 12: 3, 3: 4}[end.month]
    return f"Q{q} FY{(end.year + 1 if end.month >= 4 else end.year) % 100:02d}"

def quarter_of(text, filed):
    m = EXPLICIT.search(text)
    if m:
        return f"Q{m.group(1)} FY{fy_end(m.group(2)) % 100:02d}"
    m = ENDED.search(text)
    if m:
        mon = MONTHS.get((m.group("m1") or m.group("m2") or "").lower()[:3])
        if mon in (3, 6, 9, 12):
            try:
                return label_for_end(dt.date(int(m.group("y")), mon, int(m.group("d1") or m.group("d2"))))
            except ValueError:
                pass
    if filed:
        c = filed - dt.timedelta(days=10)
        ends = [e for e in (dt.date(c.year, 3, 31), dt.date(c.year, 6, 30), dt.date(c.year, 9, 30), dt.date(c.year, 12, 31)) if e <= c]
        return label_for_end(ends[-1] if ends else dt.date(c.year - 1, 12, 31))
    return ""

def qnum(label):
    m = re.match(r"Q([1-4]) FY(\d{2})", label or "")
    if m:
        return (2000 + int(m.group(2))) * 4 + int(m.group(1))
    m = re.match(r"FY(\d{2})", label or "")
    return (2000 + int(m.group(1))) * 4 + 4 if m else 0

def filed_date(row, url):
    for d, m, y in STAMP.findall(url.split("?")[0].rsplit("/", 1)[-1]):
        try:
            return dt.date(int(y), int(m), int(d))
        except ValueError:
            continue
    for k in ("sort_date", "an_dt", "dt"):
        v = str(row.get(k) or "").strip()
        for fmt in ("%Y-%m-%d %H:%M:%S", "%d-%b-%Y %H:%M:%S", "%d-%b-%Y", "%Y-%m-%d"):
            try:
                return dt.datetime.strptime(v, fmt).date()
            except ValueError:
                pass
    return None

def kind_of(row):
    t = f"{row.get('desc', '')} {row.get('attchmntText', '')}".lower()
    if "transcript" in t:
        return "transcript"
    if "investor presentation" in t or ("presentation" in t and ("analyst" in t or "investor" in t or "earnings" in t)):
        return "presentation"
    if "press release" in t and ("result" in t or "financial" in t):
        return "press"
    return None

def discover(nse, sym, today):
    """The lean set of filings for a company, newest first: list of dicts."""
    out = []
    frm = today - dt.timedelta(days=400)
    rows = nse.api(WWW + "/api/corporate-announcements", {"index": "equities", "symbol": sym,
                   "from_date": frm.strftime("%d-%m-%Y"), "to_date": today.strftime("%d-%m-%Y")}, PRIME)
    found = []
    for r in rows:
        k, url = kind_of(r), str(r.get("attchmntFile") or "")
        if not k or not url.startswith("https://") or not url.lower().split("?")[0].endswith((".pdf", ".zip")):
            continue
        seq = str(r.get("seq_id") or "").strip()
        filed = filed_date(r, url) or today
        found.append({"key": f"seq:{seq}" if seq.isdigit() else url, "kind": k, "url": url, "filed": filed.isoformat(),
                      "q": quarter_of(f"{r.get('desc', '')} {r.get('attchmntText', '')} {url}", filed), "ref": PRIME})
    found.sort(key=lambda x: x["filed"], reverse=True)
    seen = {}
    for it in found:
        got = seen.setdefault(it["kind"], [])
        if it["q"] in got or len(got) >= CAPS.get(it["kind"], 0):
            continue
        got.append(it["q"])
        out.append(it)
    ars = nse.api(WWW + "/api/annual-reports", {"index": "equities", "symbol": sym}, AR_REFERER)
    byyear = {}
    for r in sorted(ars, key=lambda r: str(r.get("toYr") or ""), reverse=True):
        url = str(r.get("fileName") or "")
        if url.startswith("https://"):
            byyear.setdefault(str(r.get("toYr") or url), r)
    for r in list(byyear.values())[: CAPS["annual"]]:
        yr = str(r.get("toYr") or "")
        out.append({"key": r["fileName"], "kind": "annual", "url": r["fileName"], "ref": AR_REFERER,
                    "filed": f"{yr}-08-31" if yr.isdigit() else today.isoformat(),
                    "q": f"FY{int(yr) % 100:02d}" if yr.isdigit() else ""})
    return out

# =============================================================== documents
KEY = re.compile(r"guidance|outlook|expect|target|capex|capital expenditure|capacity|order ?book|order inflow|backlog|"
                 r"launch|new product|introduc|discontinu|exit|divest|segment|vertical|margin|ebitda|revenue|turnover|"
                 r"growth|volume|market share|export|customer|client|acqui|merger|plant|facility|demand|pricing|"
                 r"raw material|working capital|debt|dividend|headwind|tailwind|risk|competit|pli|subsidiar|"
                 r"joint venture|partnership|profit|crore|cr\b|%", re.I)
AR_KEEP = re.compile(r"management(?:'|’)?s? discussion|md\s*&\s*a\b|chairman|managing director(?:'|’)?s|\bceo(?:'|’)?s? message|message from|letter to (?:the )?shareholders|"
                     r"business overview|company overview|corporate overview|about (?:us|the company)|who we are|our (?:business|products|presence|journey|portfolio|strategy)|"
                     r"key highlights|performance highlights|financial highlights|financial performance|key financial|year at a glance|operational highlights|industry (?:overview|structure)|"
                     r"opportunities and threats|risks and concerns|outlook", re.I)
AR_STOP = re.compile(r"corporate governance|independent auditor|auditor(?:'|’)?s report|business responsibility|sustainability report|brsr|notice of (?:the )?annual|"
                     r"annexure|secretarial audit|form aoc|nomination and remuneration|dividend distribution policy|statement of profit|balance sheet as at|"
                     r"cash flow statement|statement of changes in equity|board(?:'|’)?s report|directors(?:'|’)? report", re.I)
AR_SEG = re.compile(r"segment (?:information|reporting|revenue)|operating segments", re.I)

def pdf_pages(data):
    from pypdf import PdfReader
    pages = []
    for p in PdfReader(io.BytesIO(data)).pages:
        try:
            # NUL characters from some PDFs cannot be passed on a command line (Antigravity fails on them)
            pages.append(re.sub(r"\s+", " ", (p.extract_text() or "").replace("\x00", "")))
        except Exception:
            pages.append("")
    return pages

PL = re.compile(r"statement of profit and loss", re.I)

def annual_sections(pages):
    """(narrative text, profit-and-loss text). The P&L pages (standalone and consolidated,
    current and previous year) give the exact yearly numbers; the narrative gives the story."""
    keep, pl, on = [], [], False
    for i, p in enumerate(pages):
        head = p[:400]
        if PL.search(head) and len(pl) < 2 and re.search(r"revenue from operations", p, re.I):
            pl.append(f"[p{i + 1}] {p}")
        if AR_STOP.search(head):
            on = False
        if AR_KEEP.search(head):
            on = True
        if on or AR_SEG.search(p):
            keep.append(f"[p{i + 1}] {p}")
    text = " ".join(keep)
    return (text if len(text) > 3000 else " ".join(pages)), " ".join(pl)

def condense(text, budget):
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) <= budget:
        return text
    sents = re.split(r"(?<=[.!?])\s+(?=[A-Z0-9\"'(])", text)
    chunks = [" ".join(sents[i:i + 3]) for i in range(0, len(sents), 3)]
    scored = sorted(((len(KEY.findall(c)) / (1 + len(c) / 400), i) for i, c in enumerate(chunks)), reverse=True)
    keep, used = set(), 0
    for _, i in scored:
        if used + len(chunks[i]) > budget:
            continue
        keep.add(i)
        used += len(chunks[i]) + 1
    return " ".join(chunks[i] for i in sorted(keep))

# =============================================================== Gemini API (free tier)
API = "https://generativelanguage.googleapis.com/v1beta"

class AI:
    """Gemini API client that spreads work over the free models available to the key.
    If a model is busy (503/500) or rate-limited it moves straight to the next one, and
    comes back to it after a cool-down, instead of waiting minutes on one model."""
    def __init__(self, key, model=None, tpm=14000):
        self.key, self.tpm = key, tpm
        self.models, self.report_models = self.pick(model)
        self.model = self.models[0]
        self.cool = {}      # model -> time until which it is skipped
        self.dead = set()   # models out of daily quota for this run
        self.win = {}       # model -> deque of (time, tokens)
        self.calls = self.tokens = 0
        self.last_ok = time.time()
        self.stall = float(os.environ.get("LENS_STALL_MIN", "20")) * 60

    def _req(self, method, path, body=None, timeout=240):
        req = urllib.request.Request(API + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json", "x-goog-api-key": self.key})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read())

    def pick(self, wanted):
        try:
            models = [m["name"].split("/", 1)[1] for m in self._req("GET", "/models?pageSize=1000").get("models", [])
                      if "generateContent" in m.get("supportedGenerationMethods", [])]
        except urllib.error.HTTPError as e:
            sys.exit(f"Gemini API key rejected ({e.code}): check the GEMINI_API_KEY secret. {e.read()[:300]!r}")
        def gemma(n):
            m = re.match(r"gemma-(\d+)(?:n)?-(\d+)b-it$", n)
            return (int(m.group(1)), int(m.group(2))) if m and int(m.group(2)) >= 12 else None
        def lite(n):
            m = re.match(r"gemini-(\d+(?:\.\d+)?)-flash-lite(?:-latest)?$", n)
            return float(m.group(1)) if m else None
        def flash(n):
            m = re.match(r"gemini-(\d+(?:\.\d+)?)-flash(?:-latest)?$", n)
            return float(m.group(1)) if m else None
        rw = os.environ.get("LENS_REPORT_MODEL", "").strip()
        report = []
        if rw == "auto":
            report = sorted((n for n in models if flash(n) is not None), key=flash, reverse=True)[:2]
        elif rw:
            report = [rw] if rw in models else []
        if report:
            log("Report-writing models: " + ", ".join(report))
        order = sorted((n for n in models if gemma(n)), key=gemma, reverse=True)
        order += sorted((n for n in models if lite(n) is not None), key=lite, reverse=True)
        if wanted:
            order = [wanted] + [n for n in order if n != wanted] if wanted in models else order
        if not order:
            sys.exit("No suitable free model is available to this API key. Set GEMINI_MODEL to a model from AI Studio.")
        log("Models, in order of use: " + ", ".join(order))
        return order, report

    def _limit(self, m):
        return self.tpm if m.startswith("gemma") else 200000

    def _ready(self, m, est):
        t = time.time()
        w = self.win.setdefault(m, deque())
        while w and t - w[0][0] > 60:
            w.popleft()
        return sum(k for _, k in w) + est <= self._limit(m) and len(w) < 25

    def _choose(self, est, prefer=()):
        while True:
            live = [m for m in list(prefer) + [x for x in self.models if x not in prefer] if m not in self.dead]
            if not live:
                raise DailyLimit("every model is out of today's free quota")
            if time.time() - self.last_ok > self.stall:
                raise DailyLimit(f"no model has answered for {self.stall / 60:.0f} minutes (busy or out of quota)")
            t = time.time()
            for m in live:
                if self.cool.get(m, 0) <= t and self._ready(m, est):
                    return m
            time.sleep(3)

    def json(self, prompt, max_out=4096, report=False):
        prefer = self.report_models if report else ()
        if prefer:
            max_out = max(max_out, 8192)  # leave room for the model's thinking
        est = len(prompt) // 3 + max_out // 2
        last = None
        for attempt in range(8):
            m = self._choose(est, prefer)
            gemini = m.startswith("gemini")
            body = {"contents": [{"role": "user", "parts": [{"text": prompt}]}],
                    "generationConfig": {"temperature": 0.2, "maxOutputTokens": max_out, **({"responseMimeType": "application/json"} if gemini else {})}}
            try:
                out = self._req("POST", f"/models/{m}:generateContent", body)
                used = int(out.get("usageMetadata", {}).get("totalTokenCount") or est)
                self.win[m].append((time.time(), used))
                self.calls += 1
                self.tokens += used
                self.model = m
                self.last_ok = time.time()
                txt = "".join(p.get("text", "") for p in (out.get("candidates") or [{}])[0].get("content", {}).get("parts", []))
                txt = re.sub(r"^```(?:json)?|```$", "", txt.strip(), flags=re.M)
                a, b = txt.find("{"), txt.rfind("}")
                return json.loads(txt[a:b + 1])
            except urllib.error.HTTPError as e:
                msg = e.read().decode("utf8", "replace")
                self.win[m].append((time.time(), est))
                last = f"{m}: HTTP {e.code}"
                if e.code == 429 and ("PerDay" in msg or "per day" in msg.lower()):
                    self.dead.add(m)
                    log(f"      {m} is out of today's quota; switching")
                elif e.code in (429, 500, 502, 503, 504):
                    mm = re.search(r'"retryDelay":\s*"(\d+)', msg)
                    self.cool[m] = time.time() + (int(mm.group(1)) if mm else (90 if e.code == 429 else 300))
                    log(f"      {m} busy ({e.code}); trying another model")
                elif e.code == 400 and len(prompt) > 8000:
                    prompt = prompt[: int(len(prompt) * 0.7)]
                elif e.code in (400, 404) and len(self.models) > 1:
                    self.dead.add(m)
                    log(f"      {m} rejected the request ({e.code}); dropping it")
                else:
                    raise RuntimeError(f"Gemini API {e.code}: {msg[:300]}")
            except (ValueError, urllib.error.URLError, TimeoutError, OSError) as e:
                last = f"{m}: {e}"
                if isinstance(e, ValueError):
                    prompt = prompt + "\n\nReturn ONLY the JSON object, nothing else."
                else:
                    self.cool[m] = time.time() + 120
        if last and ("HTTP 429" in last or "HTTP 5" in last):
            raise Unavailable(f"models busy ({last})")
        raise RuntimeError(f"no model gave usable JSON ({last})")

class DailyLimit(Exception):
    pass

class Unavailable(Exception):
    """No model could take the request (busy / out of quota) - not the document's fault."""
    pass

# =============================================================== Claude (your Pro plan, via Claude Code)
class ClaudeWriter:
    """Writes reports with Claude through Claude Code (`claude -p`), authenticated with the
    CLAUDE_CODE_OAUTH_TOKEN from `claude setup-token`. This uses your Claude plan's normal
    usage limits, so it is capped per run (LENS_CLAUDE_MAX companies) and steps aside for the
    rest of the run as soon as a limit or error shows up."""
    def __init__(self):
        import shutil
        tok = os.environ.get("CLAUDE_CODE_OAUTH_TOKEN", "")
        if tok:  # a token copied from a wrapped terminal line can contain line breaks or spaces
            os.environ["CLAUDE_CODE_OAUTH_TOKEN"] = re.sub(r"\s+", "", tok)
        self.bin = shutil.which("claude")
        self.local = os.environ.get("LENS_LOCAL") == "1"
        self.ok = bool(self.bin and (os.environ.get("CLAUDE_CODE_OAUTH_TOKEN") or self.local))
        self.model = os.environ.get("LENS_CLAUDE_MODEL", "sonnet")
        self.max = int(os.environ.get("LENS_CLAUDE_MAX", "100000" if os.environ.get("LENS_LOCAL") == "1" else "20"))
        self.used = 0          # companies written this run
        self.calls = 0
        self.minimal = False   # fall back to fewer CLI flags if the full set is rejected
        if os.environ.get("CLAUDE_CODE_OAUTH_TOKEN") and not self.bin:
            log("CLAUDE_CODE_OAUTH_TOKEN is set but the claude CLI is missing; using Google models for writing.")
        if self.ok:
            log(f"Claude ({self.model}) writes reports for up to {self.max} companies this run.")

    def can_take(self):
        return self.ok and self.used < self.max

    def _run(self, prompt):
        import subprocess
        sysmsg = ("You are an Indian equity research analyst producing JSON for a research database. "
                  "Answer with ONLY the JSON object requested in the input. No tools, no markdown, no commentary.")
        full = ["--model", self.model, "--output-format", "json", "--max-turns", "1", "--system-prompt", sysmsg,
                "--disallowedTools", "Bash,Edit,Write,Read,WebFetch,WebSearch,Glob,Grep,Task,NotebookEdit,TodoWrite"]
        args = [self.bin, "-p", "Follow the instructions in the input exactly and return only the JSON object."] + \
               (["--model", self.model, "--output-format", "json"] if self.minimal else full)
        r = subprocess.run(args, input=prompt, capture_output=True, text=True, timeout=420, cwd="/tmp")
        return r.returncode, r.stdout, r.stderr

    def json(self, prompt):
        code, out, err = self._run(prompt)
        if code != 0 and not self.minimal and re.search(r"unknown option|unrecognized|invalid option", err + out, re.I):
            self.minimal = True
            code, out, err = self._run(prompt)
        text = out
        try:
            env = json.loads(out)
            if isinstance(env, dict):
                if env.get("is_error") or env.get("subtype", "success") != "success":
                    raise RuntimeError(str(env.get("result") or env.get("subtype"))[:300])
                text = env.get("result", "")
        except ValueError:
            pass
        low = (text + " " + err).lower()
        if code != 0 or "usage limit" in low or "limit reached" in low or "rate limit" in low or "invalid api key" in low \
                or "please run /login" in low or "oauth" in low and "error" in low:
            raise RuntimeError(f"claude exited {code}: {(err or text)[:300]}")
        t = re.sub(r"^```(?:json)?|```$", "", text.strip(), flags=re.M)
        a, b = t.find("{"), t.rfind("}")
        self.calls += 1
        return json.loads(t[a:b + 1])

    def write(self, pa, pb):
        """Both report parts, or None (then the caller uses the Google models)."""
        if not self.can_take():
            return None
        try:
            a = self.json(pa)
            b = self.json(pb)
            self.used += 1
            return a, b
        except Exception as e:
            self.ok = False
            log(f"      Claude unavailable for the rest of this run ({e}); Google models write instead")
            return None

CLAUDE = None

# =============================================================== other subscription CLIs (local runs)
class Limit(Exception):
    """An engine hit its plan's usage limit; it sits out the rest of the run."""

LIMIT_RE = re.compile(r"usage limit|rate.?limit|quota|resource.?exhausted|limit reached|too many requests|\b429\b|"
                      r"please (?:run /login|log ?in|sign ?in)|not (?:logged|signed) in|unauthori[sz]ed|\b401\b", re.I)

def _jsonish(text):
    t = re.sub(r"^```(?:json)?|```$", "", (text or "").strip(), flags=re.M)
    a, b = t.find("{"), t.rfind("}")
    if a < 0 or b <= a:
        raise ValueError("no JSON object in the answer")
    return json.loads(t[a:b + 1])

class CLIEngine:
    """One subscription CLI run as `<tool> <prompt>` in an empty folder, no tools, answer = one JSON object."""
    name = "?"
    def __init__(self, binname, env_model):
        import shutil
        self.bin = shutil.which(binname)
        self.model = os.environ.get(env_model, "").strip()
        self.ok = bool(self.bin)
        self.calls = 0
        self.cwd = os.path.join(ROOT, "work", "cli")

    def _call(self, args, prompt_stdin=None, timeout=600):
        import subprocess
        os.makedirs(self.cwd, exist_ok=True)
        r = subprocess.run(args, input=prompt_stdin, capture_output=True, text=True, timeout=timeout, cwd=self.cwd)
        return r.returncode, r.stdout or "", r.stderr or ""

    def ask(self, prompt):
        code, text, err = self.run(prompt)
        if code != 0 or not text.strip():
            if LIMIT_RE.search(err + " " + text):
                raise Limit(f"{self.name}: {(err or text).strip()[-200:]}")
            raise RuntimeError(f"{self.name} exited {code}: {(err or text).strip()[-200:]}")
        try:
            out = _jsonish(text)
        except ValueError:
            if LIMIT_RE.search(text[:400]):
                raise Limit(f"{self.name}: {text.strip()[:200]}")
            raise
        self.calls += 1
        return out

class CodexCLI(CLIEngine):
    """ChatGPT plan via the Codex CLI (`codex login` once on this computer)."""
    name = "codex"
    def __init__(self):
        super().__init__("codex", "LENS_CODEX_MODEL")
        import shlex
        self.extra = shlex.split(os.environ.get("LENS_CODEX_ARGS", ""))
        self.basic = False

    def run(self, prompt):
        import threading
        outf = os.path.join(self.cwd, f"codex_last_{threading.get_ident()}.txt")  # one per thread
        os.makedirs(self.cwd, exist_ok=True)
        if os.path.exists(outf):
            os.remove(outf)
        args = [self.bin, "exec", "--skip-git-repo-check", "--sandbox", "read-only", "-o", outf]
        if not self.basic:
            args += ["--ephemeral", "--color", "never"]
        args += (["-m", self.model] if self.model else []) + self.extra + ["-"]
        code, out, err = self._call(args, prompt)
        if code != 0 and not self.basic and re.search(r"unexpected argument|unknown option|unrecognized", err, re.I):
            self.basic = True
            return self.run(prompt)
        text = open(outf).read() if os.path.exists(outf) else out
        return code, text, err

class AgyCLI(CLIEngine):
    """Google AI Pro via Antigravity CLI (`agy` once interactively to sign in). Gemini CLI no longer
    serves AI Pro accounts (since 18 Jun 2026). Always runs sandboxed; skipped if --sandbox is refused."""
    name = "agy"
    def __init__(self):
        super().__init__("agy", "LENS_AGY_MODEL")

    def run(self, prompt):
        self.model = os.environ.get("LENS_AGY_MODEL", "").strip()
        effort = os.environ.get("LENS_AGY_EFFORT", "low").strip()
        args = [self.bin, "-p", prompt, "--output-format", "json", "--sandbox"] + (["--model", self.model] if self.model else [])
        if effort and not getattr(self, "no_effort", False):
            args += ["--effort", effort]
        code, out, err = self._call(args, timeout=900)
        if code != 0 and re.search(r"unknown (?:flag|option).*effort|effort.*(?:unknown|invalid)", err, re.I):
            self.no_effort = True
            return self.run(prompt)
        if code != 0 and re.search(r"unknown (?:flag|option).*sandbox|sandbox.*(?:unknown|not supported)", err, re.I):
            self.ok = False
            self.broken = True
            raise Limit("agy does not support --sandbox here, so it is not used")
        try:
            env = json.loads(out)
            if isinstance(env, dict) and "response" in env:
                if env.get("error"):
                    err += " " + json.dumps(env["error"])[:300]
                out = env.get("response") or ""
        except ValueError:
            pass
        return code, out, err

class ClaudeEngine:
    name = "claude"
    def __init__(self, w):
        self.w = w
    @property
    def ok(self):
        return bool(self.w and self.w.can_take())
    @property
    def calls(self):
        return self.w.calls if self.w else 0
    def ask(self, prompt):
        try:
            return self.w.json(prompt)
        except RuntimeError as e:
            if LIMIT_RE.search(str(e)) or "exited" in str(e):
                raise Limit(f"claude: {e}")
            raise

class APIEngine:
    """The Gemini API key (free tier), as before."""
    name = "api"
    def __init__(self, ai):
        self.ai, self.ok = ai, ai is not None
    @property
    def calls(self):
        return self.ai.calls if self.ai else 0
    def ask(self, prompt, max_out=4096, report=False):
        try:
            return self.ai.json(prompt, max_out, report=report)
        except (DailyLimit, Unavailable) as e:
            raise Limit(f"api: {e}")

class Router:
    """Sends each job to the first engine in its list that still has room:
    LENS_READERS for reading filings, LENS_WRITERS for writing reports."""
    def __init__(self, api_ai):
        local = os.environ.get("LENS_LOCAL") == "1"
        self.eng = {"claude": ClaudeEngine(CLAUDE), "api": APIEngine(api_ai)}
        if local:
            self.eng["codex"], self.eng["agy"] = CodexCLI(), AgyCLI()
        dr, dw = ("agy", "claude,codex") if local else ("api", "claude,api")
        names = lambda v, d: [n.strip() for n in (os.environ.get(v) or d).split(",") if n.strip() in self.eng]
        self.readers, self.writers = names("LENS_READERS", dr), names("LENS_WRITERS", dw)
        self.fails = {}
        self.model = "?"
        self.api = api_ai
        avail = lambda L: ", ".join(n for n in L if self.eng[n].ok) or "none"
        log(f"Reading filings with: {avail(self.readers)} | writing reports with: {avail(self.writers)}")

    @property
    def calls(self):
        return sum(e.calls for e in self.eng.values())
    @property
    def tokens(self):
        return self.api.tokens if self.api else 0
    def usage(self):
        return {n: e.calls for n, e in self.eng.items() if e.calls}

    def _ask(self, name, prompt, max_out, report):
        e = self.eng[name]
        return e.ask(prompt, max_out, report) if name == "api" else e.ask(prompt)

    def _label(self, name):
        if name == "api":
            return "google:" + self.api.model
        if name == "claude":
            return "claude:" + CLAUDE.model
        m = self.eng[name].model
        return name + (":" + m if m else "")

    def _try(self, order, fn):
        last = None
        for n in order:
            e = self.eng[n]
            while e.ok:
                try:
                    out = fn(n)
                    self.fails[n] = 0
                    self.model = self._label(n)
                    return out
                except Limit as x:
                    if n != "claude":
                        e.ok = False
                    elif CLAUDE:
                        CLAUDE.ok = False
                    log(f"      {n} is out for this run ({str(x)[:160]}); next engine")
                    last = str(x)
                except Exception as x:  # bad JSON, crash, timeout: retry once, then give up on this engine for the run
                    self.fails[n] = self.fails.get(n, 0) + 1
                    last = f"{n}: {x}"
                    log(f"      {n} failed ({str(x)[:160]})")
                    if self.fails[n] >= 3:
                        if n == "claude" and CLAUDE:
                            CLAUDE.ok = False
                        else:
                            e.ok = False
                        log(f"      {n} failed 3 times in a row; not used for the rest of this run")
                    break
        if any(self.eng[n].ok for n in order):
            raise RuntimeError(f"no usable answer ({last})")  # the document's problem, not the engines'
        raise Unavailable(f"no engine could take the job ({last})")

    def revive(self):
        """Give engines that hit a limit another chance (plan limits reset every few hours)."""
        for n, e in self.eng.items():
            if n == "claude":
                if CLAUDE and CLAUDE.bin:
                    CLAUDE.ok = True
            elif n == "api":
                e.ok = e.ai is not None
            elif not getattr(e, "broken", False):
                e.ok = bool(e.bin)
        self.fails = {}

    def json(self, prompt, max_out=4096, report=False):
        return self._try(self.writers if report else self.readers, lambda n: self._ask(n, prompt, max_out, report))

    def pair(self, pa, pb, only=None):
        """Both report parts from the same engine. Returns (a, b, label)."""
        def both(n):
            a = self._ask(n, pa, 4096, True)
            b = self._ask(n, pb, 4096, True)
            if n == "claude":
                CLAUDE.used += 1
            return a, b
        a, b = self._try(only or self.writers, both)
        return a, b, self.model

# =============================================================== prompts
NOTE_SHAPE = ('{"summary":"2-3 sentences","business":"what the company does","plants":"plants, capacity","numbers":[{"metric":"","value":"","period":""}],'
              '"segments":[{"name":"","comment":""}],"guidance":[{"item":"","target":""}],"launches":[""],"exits":[""],"capex":"","orderBook":"",'
              '"demand":"","margins":"","customers":[""],"competitors":[""],"suppliers":[""],"partners":[""],"risks":[""],"themes":[""]}')
FOCUS = {"annual": "This is an ANNUAL REPORT (profit and loss statement plus narrative). In numbers, give Revenue from operations, EBITDA (or operating profit) "
                   "and Profit after tax for BOTH the current and the previous fiscal year shown, each converted to ₹ crore, with period like FY26 and say "
                   "standalone or consolidated (prefer consolidated). Then capture what the business does, segments and products, plants and capacity, customers, "
                   "suppliers, the industry, launches, exits, capex and risks.",
         "presentation": "This is an INVESTOR PRESENTATION: capture segment revenue split, KPIs, order book, capacity, strategy and numbers.",
         "transcript": "This is an EARNINGS-CALL TRANSCRIPT: capture what management said about demand, guidance, margins, capex, launches, "
                       "customers and risks, including answers to analysts' questions.",
         "press": "This is a RESULTS PRESS RELEASE: capture revenue, EBITDA, PAT, margins and growth, with periods, plus highlights."}
PART_A = ('{"symbol":"","name":"full company name","sector":"sector · industry","oneLiner":"what the company does, under 25 words","asOfQuarter":"",'
          '"kpis":[{"label":"","value":"","sub":""}],"model":{"summary":"3-4 sentences","howMoney":"","customers":"","moat":""},'
          '"segments":[{"name":"","offerings":"products and services","sharePct":0,"trend":"up|flat|down","note":""}],'
          '"valueChain":[{"stage":"","what":"","role":"in-house|partner|outsourced|not present","players":""}],'
          '"ecosystem":{"suppliers":[""],"customers":[""],"competitors":[{"name":"","note":""}],"partners":[""],"regulators":[""]},'
          '"tags":[{"t":"2-4 words","kind":"pos|neu|neg"}]}')
PART_B = ('{"asOfQuarter":"","years":[{"fy":"FY24","revenue":null,"ebitda":null,"pat":null,"ebitdaMargin":null,"highlights":[""]}],'
          '"shifts":[{"from":"","to":"","why":""}],"launched":[{"fy":"","item":"","detail":""}],"exited":[{"fy":"","item":"","detail":""}],'
          '"winners":[{"item":"","why":""}],"laggards":[{"item":"","why":""}],"concall":[{"theme":"","said":"","status":"new|recurring|faded"}],'
          '"guidance":[{"item":"","target":"","delivery":"met|missed|pending|n/a"}],"capital":{"capex":"","balanceSheet":"","dividends":"","mna":""},'
          '"watch":[{"metric":"","why":""}],"risks":[{"risk":"","sev":"high|med|low"}],"bull":"","bear":"","basis":"","confidence":"high|medium|low"}')
RULES = ("Use ONLY the information given. Indian fiscal years (Apr-Mar). Express ALL money in ₹ crore (Cr): convert ₹ million by dividing by 10, ₹ lakh by dividing by 100, ₹ billion by multiplying by 100; write values like '₹1,256 Cr'. Be specific: name products, plants, customers, "
         "competitors. Use null for unknown numbers and empty strings or lists when not stated; never invent figures. "
         "Respond with ONLY one valid JSON object, no markdown.")

def note_prompt(sym, ind, d, text):
    text = (text or "").replace("\x00", "")
    return (f"You extract facts from filings of Indian listed companies. {RULES}\n\nCompany: {sym} ({ind}). Document: {d['kind']}, "
            f"period {d.get('q') or 'unknown'}, filed {d['filed']}.\n{FOCUS.get(d['kind'], '')}\n\nJSON shape:\n{NOTE_SHAPE}\n\nTEXT:\n{text}")

def company_read_prompt(sym, ind, docs):
    docs = [{**d, "text": (d.get("text") or "").replace("\x00", "")} for d in docs]
    """One request that turns all of a company's new documents into notes (saves the per-request overhead)."""
    parts = []
    for i, d in enumerate(docs, 1):
        parts.append(f"=== DOCUMENT {i}: {d['kind']}, period {d.get('q') or 'unknown'}, filed {d['filed']} ===\n"
                     f"{FOCUS.get(d['kind'], '')}\nTEXT:\n{d['text']}")
    return (f"You extract facts from filings of Indian listed companies. {RULES}\n\nCompany: {sym} ({ind}). Below are {len(docs)} documents. "
            f"Make one note per document, in the same order, each in this shape:\n{NOTE_SHAPE}\n\n"
            f'Answer with ONE JSON object: {{"notes":[{{"doc":1, ...note...}}, {{"doc":2, ...}}]}} with exactly {len(docs)} notes.\n\n'
            + "\n\n".join(parts))

def doc_text(pages, kind):
    if kind == "annual":
        story, pl = annual_sections(pages)
        return (("PROFIT AND LOSS STATEMENT (amounts as printed; note the unit, e.g. ₹ lakh / million / crore): " + pl[:5000] + "\n\nNARRATIVE: ") if pl else "") + condense(story, 12000)
    return condense(" ".join(pages), 10000)

def report_prompts(sym, ind, q, data, n):
    head = (f"You are an Indian equity research analyst. Build a company report from research notes extracted from the company's own filings. "
            f"{RULES}\n\nCompany: {sym} (NSE), industry {ind}. Latest quarter covered: {q}.\n")
    a = head + ("Write PART 1, the business overview: 4-6 kpis from the notes, every business segment with its products, 5-7 value-chain "
                "stages from raw material to end customer with the company's role in each, the ecosystem, and 6-8 short theme/risk tags.\n\n"
                f"JSON shape:\n{PART_A}\n\nNOTES:\n{data}")
    b = head + ("Write PART 2: how the company changed over the last 3 fiscal years (compare the annual-report notes year by year). years oldest "
                "first (₹ Cr; take each fiscal year's revenue, EBITDA and PAT from the annual-report and results notes for that year, and from prior-year comparatives they quote; null only if truly absent), products launched and exited with the year, what works best and worst, recurring "
                "con-call themes (new/recurring/faded), guidance vs delivery, capital allocation, KPIs to watch, risks, bull and bear case. "
                f"basis: say it was built by an AI model from {n} filings.\n\nJSON shape:\n{PART_B}\n\nNOTES:\n{data}")
    return a, b

def compact(notes, budget):
    notes = sorted(notes, key=lambda c: (qnum(c.get("q", "")), c.get("filed", "")), reverse=True)
    rows = [{"doc": f'{c["kind"]} {c.get("q", "")} filed {c.get("filed", "")}', **{k: v for k, v in (c.get("note") or {}).items() if v}} for c in notes]
    for drop in ([], ["suppliers", "partners"], ["themes", "customers", "competitors"], ["numbers"]):
        for r in rows[4:]:
            for k in drop:
                if not (k == "numbers" and r.get("doc", "").startswith("annual")):
                    r.pop(k, None)
        s = json.dumps(rows, ensure_ascii=False)
        if len(s) <= budget:
            return s
    s = json.dumps(rows, ensure_ascii=False)
    return s[:budget]

def qtext_max(notes):
    qs = [qnum(c.get("q", "")) for c in notes if c["kind"] != "annual"] or [qnum(c.get("q", "")) for c in notes]
    n = max(qs or [0])
    if not n:
        return ""
    fy = (n - 1) // 4
    return f"Q{n - fy * 4} FY{fy % 100:02d}"

# =============================================================== yearly financials (no AI)
def _num(v):
    if isinstance(v, (int, float)):
        return float(v)
    m = re.search(r"-?[\d,]+(?:\.\d+)?", str(v or ""))
    if not m:
        return None
    x = float(m.group(0).replace(",", ""))
    t = str(v).lower()
    if "lakh" in t:
        x /= 100
    elif "million" in t or re.search(r"\bmn\b", t):
        x /= 10
    elif "billion" in t or re.search(r"\bbn\b", t):
        x *= 100
    return x

METRIC = [("revenue", re.compile(r"revenue from operations|net sales|total revenue|^revenue|turnover", re.I)),
          ("revenue2", re.compile(r"total income", re.I)),
          ("ebitda", re.compile(r"ebitda|operating profit", re.I)),
          ("pat", re.compile(r"profit after tax|\bpat\b|net profit|profit for the (?:year|period)", re.I))]

def build_years(notes):
    """FY -> {revenue, ebitda, pat, ebitdaMargin} from the numbers in annual-report notes
    (each report gives the current and the previous year). Consolidated wins over standalone;
    the most recent report wins for a year it restates."""
    best = {}
    for c in sorted((c for c in notes if c["kind"] == "annual"), key=lambda c: c.get("filed", "")):
        for x in (c.get("note") or {}).get("numbers") or []:
            label, period = f'{x.get("metric", "")} {x.get("period", "")}', str(x.get("period", ""))
            fy = re.search(r"FY\s*'?(\d{2,4})", period, re.I) or re.search(r"FY\s*'?(\d{2,4})", label, re.I)
            if not fy:
                continue
            y = int(fy.group(1)) % 100
            val = _num(x.get("value"))
            if val is None or val <= 0 and "pat" not in label.lower():
                continue
            cons = 2 if "consolidated" in label.lower() else (0 if "standalone" in label.lower() else 1)
            for key, rx in METRIC:
                if rx.search(str(x.get("metric", ""))):
                    k = "revenue" if key == "revenue2" else key
                    clean = 0 if (key == "ebitda" and re.search(r"before|pbt|tax", str(x.get("metric", "")), re.I)) else 1
                    rank = (clean, cons, 0 if key == "revenue2" else 1, c.get("filed", ""))
                    slot = best.setdefault(f"FY{y:02d}", {})
                    if k not in slot or rank >= slot[k][1]:
                        slot[k] = (val, rank)
                    break
    out = {}
    for fy, d in best.items():
        r = {k: round(v[0], 1) for k, v in d.items()}
        if r.get("revenue") and r.get("ebitda"):
            r["ebitdaMargin"] = round(r["ebitda"] / r["revenue"] * 100, 1)
        out[fy] = r
    return out

def merge_years(model_years, notes):
    found = build_years(notes)
    if not found:
        return model_years or []
    fys = sorted(found, key=lambda f: int(f[2:]))[-3:]
    by = {str(y.get("fy", "")).replace(" ", "").upper(): y for y in (model_years or [])}
    rows = []
    for fy in fys:
        y = dict(by.get(fy, {"fy": fy, "highlights": []}))
        y["fy"] = fy
        for k in ("revenue", "ebitda", "pat", "ebitdaMargin"):
            if found[fy].get(k) is not None:
                y[k] = found[fy][k]
            elif not isinstance(y.get(k), (int, float)) or y.get(k) == 0:
                y[k] = _num(y.get(k)) or None
        rows.append(y)
    extra = [y for k, y in by.items() if k not in fys and not re.match(r"FY\d{2}$", k)]  # e.g. H1 FY27
    return rows + extra

def repair_reports():
    """Refill yearly financials of saved reports from their notes (free, no AI calls)."""
    fixed = 0
    for f in os.listdir(os.path.join(DATA, "reports")) if os.path.isdir(os.path.join(DATA, "reports")) else []:
        path = os.path.join(DATA, "reports", f)
        r = load(path, None)
        if not r or r.get("engine") == "claude":
            continue
        ndir = os.path.join(DATA, "notes", f[:-5])
        notes = [load(os.path.join(ndir, n), None) for n in sorted(os.listdir(ndir))] if os.path.isdir(ndir) else []
        notes = [n for n in notes if n and n.get("v") == NOTE_VERSION]
        new = merge_years((r.get("b") or {}).get("years"), notes)
        if new and new != (r.get("b") or {}).get("years"):
            r.setdefault("b", {})["years"] = new
            dump(path, r)
            fixed += 1
    if fixed:
        log(f"Filled yearly financials in {fixed} saved report(s)")

# =============================================================== per company
def safe(s):
    return re.sub(r"[^A-Za-z0-9._-]+", "_", s)[:80] or hashlib.md5(s.encode()).hexdigest()

def sym_dir(sym):
    return safe(sym.replace("&", "_and_"))

def process(sym, ind, nse, ai, state, today, force=False):
    """Downloads go to work/pdfs/<SYMBOL>/ and are deleted when the company is done."""
    import shutil
    pdir = os.path.join(ROOT, "work", "pdfs", sym_dir(sym))
    try:
        return _process(sym, ind, nse, ai, state, today, force, pdir)
    finally:
        shutil.rmtree(pdir, ignore_errors=True)

def _process(sym, ind, nse, ai, state, today, force, pdir):
    st = state.setdefault(sym, {"seen": {}, "fails": {}})
    ndir = os.path.join(DATA, "notes", sym_dir(sym))
    items = discover(nse, sym, today)
    for k, f in list(st["seen"].items()):  # notes written by an older version are re-read
        n = load(os.path.join(ndir, f), None) if f else None
        if not n or n.get("v") != NOTE_VERSION:
            st["seen"].pop(k, None)
    new = 0
    for d in items:
        if d["key"] in st["seen"] or st["fails"].get(d["key"], 0) >= 3:
            continue
        try:
            os.makedirs(pdir, exist_ok=True)
            fpdf = os.path.join(pdir, hashlib.md5(d["key"].encode()).hexdigest()[:10] + ".pdf")
            blob = nse.pdf(d["url"], d["ref"])
            with open(fpdf, "wb") as fh:
                fh.write(blob)
            del blob
            with open(fpdf, "rb") as fh:
                pages = pdf_pages(fh.read())
            if d["kind"] == "annual":
                story, pl = annual_sections(pages)
                text = (("PROFIT AND LOSS STATEMENT (amounts as printed; note the unit, e.g. ₹ lakh / million / crore): " + pl[:5000] + "\n\nNARRATIVE: ") if pl else "") + condense(story, 12000)
            else:
                text = condense(" ".join(pages), 10000)
            note = {"summary": "No readable text (scanned PDF)."} if len(text) < 300 else ai.json(note_prompt(sym, ind, d, text), 2048)
            fname = f'{d["filed"]}_{d["kind"]}_{hashlib.md5(d["key"].encode()).hexdigest()[:8]}.json'
            dump(os.path.join(ndir, fname), {"v": NOTE_VERSION, "key": d["key"], "kind": d["kind"], "q": d.get("q", ""),
                                             "filed": d["filed"], "url": d["url"], "note": note})
            st["seen"][d["key"]] = fname
            new += 1
            log(f"    + {d['kind']} {d.get('q', '')} ({d['filed']})")
        except (DailyLimit, Unavailable):
            raise
        except Exception as e:
            st["fails"][d["key"]] = st["fails"].get(d["key"], 0) + 1
            log(f"    ! {d['kind']} {d['url'][-60:]}: {e}")
    st["checked"] = now_iso()
    old = load(os.path.join(DATA, "reports", sym_dir(sym) + ".json"), None)
    if not new and old and old.get("recipe") == RECIPE and not force:
        return "no new filings"
    if old and str(old.get("engine", "")).startswith("claude") and not force:
        q = qtext_max(pick_notes(load_notes(sym))[0])
        if qnum(q) <= qnum(old.get("quarter", "")):
            return "kept the Claude-written report (no newer quarter yet)"
    return write_report(sym, ind, ai, old)

def load_notes(sym):
    ndir = os.path.join(DATA, "notes", sym_dir(sym))
    notes = [load(os.path.join(ndir, f), None) for f in sorted(os.listdir(ndir))] if os.path.isdir(ndir) else []
    return [n for n in notes if n and n.get("v") == NOTE_VERSION]

def pick_notes(notes):
    """Latest notes per kind (one per quarter / year), plus all notes."""
    notes = sorted(notes, key=lambda c: c.get("filed", ""), reverse=True)
    use, got = [], {}
    for c in notes:
        g = got.setdefault(c["kind"], [])
        if c.get("q") in g or len(g) >= CAPS.get(c["kind"], 0):
            continue
        g.append(c.get("q"))
        use.append(c)
    return use, notes

def write_report(sym, ind, ai, old=None, claude_only=False, order=None):
    """Write the report from the saved notes. claude_only: skip (return None) unless Claude writes it."""
    use, notes = pick_notes(load_notes(sym))
    if not use:
        return "no readable filings"
    q = qtext_max(use)
    pa, pb = report_prompts(sym, ind, q, compact(use, 20000), len(use))
    try:
        a, b, engine = ai.pair(pa, pb, only=order or (["claude"] if claude_only else None))
    except Unavailable:
        if claude_only:
            return None
        raise
    a["symbol"] = sym
    b["years"] = merge_years(b.get("years"), notes)
    a["asOfQuarter"] = b["asOfQuarter"] = q or a.get("asOfQuarter", "")
    rep = {"symbol": sym, "industry": ind, "engine": engine, "notesModel": "google", "recipe": RECIPE, "savedAt": int(time.time() * 1000),
           "quarter": q, "docsUsed": [{"kind": c["kind"], "q": c.get("q", ""), "filed": c.get("filed", ""), "url": c.get("url", "")} for c in use],
           "a": a, "b": b}
    dump(os.path.join(DATA, "reports", sym_dir(sym) + ".json"), rep)
    return f"report saved, covers {q or '?'}" + (" (rewritten by Claude)" if claude_only else "")

def rewrite_old_reports(universe, ai, limit):
    """Rewrite reports a Google model wrote, using Claude and the saved notes (no downloads, no Google calls)."""
    inds = dict(universe)
    olds = []
    for sym, _ in universe:
        r = load(os.path.join(DATA, "reports", sym_dir(sym) + ".json"), None)
        if r and not str(r.get("engine", "")).startswith("claude") and load_notes(sym):
            olds.append((r.get("savedAt") or 0, sym))
    olds.sort()  # oldest first
    if not olds or limit <= 0 or not (CLAUDE and CLAUDE.can_take()):
        return 0, len(olds)
    log(f"Rewriting older reports with Claude: {len(olds)} waiting, up to {limit} this run")
    done = 0
    for _, sym in olds:
        if done >= limit or not CLAUDE.can_take():
            break
        log(f"[rewrite] {sym}")
        try:
            res = write_report(sym, inds.get(sym, ""), ai, claude_only=True)
        except Exception as e:
            log(f"    ! {e}")
            continue
        if res is None:
            break  # Claude hit its limit; the rest wait for the next run
        log(f"    {res}")
        if res.startswith("report saved"):
            done += 1
            write_index(universe)
            commit_push(f"Research: {sym} rewritten by Claude")
    return done, len(olds) - done

def write_index(universe):
    idx = []
    for sym, ind in universe:
        r = load(os.path.join(DATA, "reports", sym_dir(sym) + ".json"), None)
        if not r:
            continue
        a = r.get("a") or {}
        idx.append({"symbol": sym, "industry": ind, "name": a.get("name") or sym, "oneLiner": a.get("oneLiner", ""),
                    "quarter": r.get("quarter", ""), "qn": qnum(r.get("quarter", "")), "tags": (a.get("tags") or [])[:8],
                    "savedAt": r.get("savedAt"), "engine": r.get("engine", ""), "file": sym_dir(sym)})
    dump(os.path.join(DATA, "index.json"), idx)
    return len(idx)
    try:  # business themes for the Themes tab (free, no AI call)
        import themes as _themes
        _themes.build()
    except Exception as e:
        log(f"themes not rebuilt: {e}")


def commit_push(msg):
    """Save progress to GitHub after each company (only inside GitHub Actions)."""
    if os.environ.get("LENS_COMMIT") != "1":
        return
    if os.environ.get("LENS_LOCAL") == "1":  # tell the cloud runs a local run is busy
        stp = os.path.join(DATA, "status.json")
        st = load(stp, {})
        st["local"] = {"active": True, "heartbeat": now_iso()}
        dump(stp, st)
    import subprocess
    run = lambda *c: subprocess.run(c, cwd=ROOT, capture_output=True, text=True)
    run("git", "add", "data")
    if run("git", "diff", "--cached", "--quiet").returncode == 0:
        return
    run("git", "commit", "-m", msg)
    for _ in range(3):
        if run("git", "pull", "--rebase", "-X", "theirs").returncode == 0 and run("git", "push").returncode == 0:
            return
        time.sleep(5)
    log("    (could not push this update; it will be saved at the end of the run)")

def save_progress(universe, state, status, ai, done, errors, stop):
    dump(os.path.join(DATA, "state.json"), state)
    n = write_index(universe)
    status.update({"lastRun": now_iso(), "model": ai.model, "checkedThisRun": done, "aiCalls": ai.calls, "aiTokens": ai.tokens,
                   "claudeReportsThisRun": CLAUDE.used if CLAUDE else 0, "engineCalls": ai.usage(),
                   "analysed": n, "universe": len(universe), "neverChecked": sum(1 for s, _ in universe if not state.get(s, {}).get("checked")),
                   "stopReason": stop or "running", "recentErrors": (errors + status.get("recentErrors", []))[:25]})
    if os.environ.get("LENS_LOCAL") == "1":
        status["local"] = {"active": stop is None or stop == "", "heartbeat": now_iso()}
    dump(os.path.join(DATA, "status.json"), status)
    return n

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=320, help="stop starting new companies after this many minutes")
    ap.add_argument("--symbols", default="", help="comma separated symbols (default: whole universe, oldest-checked first)")
    ap.add_argument("--sector", default="", help="only this sector, e.g. Telecommunication")
    ap.add_argument("--force", action="store_true", help="rebuild reports even when nothing is new")
    ap.add_argument("--local", action="store_true", help="running on your own computer: use the Claude, Codex and Antigravity logins there")
    a = ap.parse_args()
    if a.local:
        os.environ["LENS_LOCAL"] = "1"
    local = os.environ.get("LENS_LOCAL") == "1"
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key and not local:
        sys.exit("GEMINI_API_KEY is not set (add it under Settings > Secrets and variables > Actions).")
    if not local:  # let a local run on your computer have the work to itself
        lo = (load(os.path.join(DATA, "status.json"), {}) or {}).get("local") or {}
        hrs = float(os.environ.get("LENS_SKIP_IF_LOCAL_HOURS", "3"))
        try:
            age = (dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(lo.get("heartbeat", ""))).total_seconds() / 3600
        except ValueError:
            age = 1e9
        if lo.get("active") and age < hrs:
            log(f"A run on your computer was active {age * 60:.0f} min ago; skipping this cloud run.")
            return
    t0, today = time.time(), dt.date.today()
    universe = load(os.path.join(DATA, "universe.json"), [])
    inds = dict(universe)
    state = load(os.path.join(DATA, "state.json"), {})
    if a.symbols:
        todo = [s.strip().upper() for s in a.symbols.split(",") if s.strip()]
    else:
        todo = [s for s, i in universe if not a.sector or i.lower() == a.sector.lower()]
        todo.sort(key=lambda s: state.get(s, {}).get("checked", ""))  # never checked first, then oldest
        # Companies already processed are re-checked for new filings only once a week
        # (LENS_RECHECK_DAYS); never-processed companies are always due.
        days = float(os.environ.get("LENS_RECHECK_DAYS", "7"))
        cutoff = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days)).isoformat(timespec="seconds")
        due = [s for s in todo if state.get(s, {}).get("checked", "") < cutoff or a.force]
        if not due:
            log(f"Nothing due: all {len(todo)} companies were checked within the last {days:g} days.")
        todo = due
    api = AI(key, os.environ.get("GEMINI_MODEL") or None, int(os.environ.get("LENS_TPM", "14000"))) if key else None
    log(f"{len(todo)} companies queued | budget {a.minutes:.0f} min")
    repair_reports()
    global CLAUDE
    CLAUDE = ClaudeWriter()
    ai = Router(api)
    if not any(ai.eng[n].ok for n in ai.readers):
        sys.exit("No engine can read filings: log in to agy / codex (or set GEMINI_API_KEY).")
    status = load(os.path.join(DATA, "status.json"), {})
    if local:
        commit_push("Local run started")
        status = load(os.path.join(DATA, "status.json"), {})
    rw_limit = int(os.environ.get("LENS_REWRITE_MAX", str(CLAUDE.max)))
    rewritten, waiting = rewrite_old_reports(universe, ai, rw_limit)
    status.update({"claudeRewritesThisRun": rewritten, "oldReportsWaiting": waiting})
    nse = NSE()
    done, errors, stop = 0, [], ""
    for i, sym in enumerate(todo, 1):
        if (time.time() - t0) / 60 > a.minutes:
            stop = "time budget reached"
            break
        log(f"[{i}/{len(todo)}] {sym}")
        before = state.get(sym, {}).get("checked")
        try:
            res = process(sym, inds.get(sym, ""), nse, ai, state, today, a.force)
        except (DailyLimit, Unavailable) as e:
            if before:
                state[sym]["checked"] = before
            else:
                state.get(sym, {}).pop("checked", None)
            stop = f"AI models unavailable: {e}"[:200]
            log(f"  stopping this run, {sym} will be retried next time: {e}")
            break
        except Exception as e:
            res = f"failed: {e}"
            errors.append({"symbol": sym, "error": str(e)[:300], "at": now_iso()})
            state.setdefault(sym, {"seen": {}, "fails": {}})["checked"] = now_iso()
        log(f"    {res}")
        done += 1
        if res.startswith("report saved") or i % 10 == 0:
            save_progress(universe, state, status, ai, done, errors, "")
            commit_push(f"Research: {sym} ({res})")
    n = save_progress(universe, state, status, ai, done, errors, stop or "finished")
    log(f"\nDone: {done} companies checked, {n} reports in total, {ai.calls} AI calls, {(time.time() - t0) / 60:.0f} min. {stop}")

if __name__ == "__main__":
    main()
