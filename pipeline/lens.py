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
NOTE_VERSION = 2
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
                     r"key highlights|performance highlights|financial highlights|year at a glance|operational highlights|industry (?:overview|structure)|"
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
            pages.append(re.sub(r"\s+", " ", p.extract_text() or ""))
        except Exception:
            pages.append("")
    return pages

def annual_sections(pages):
    keep, on = [], False
    for i, p in enumerate(pages):
        head = p[:400]
        if AR_STOP.search(head):
            on = False
        if AR_KEEP.search(head):
            on = True
        if on or AR_SEG.search(p):
            keep.append(f"[p{i + 1}] {p}")
    text = " ".join(keep)
    return text if len(text) > 3000 else " ".join(pages)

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
    def __init__(self, key, model=None, tpm=14000, rpm=25):
        self.key, self.tpm, self.rpm = key, tpm, rpm
        self.win = deque()  # (time, tokens)
        self.model = self.pick(model)
        self.calls = self.tokens = 0

    def _req(self, method, path, body=None, timeout=300):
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
        if wanted:
            if wanted in models:
                return wanted
            log(f"Model {wanted} not available; choosing automatically.")
        def score(n):
            m = re.match(r"gemma-(\d+)(?:n)?-(\d+)b-it$", n)
            return (int(m.group(1)), int(m.group(2))) if m else None
        gem = sorted((n for n in models if score(n)), key=score, reverse=True)
        if not gem:
            sys.exit("No Gemma model is available to this API key. Set GEMINI_MODEL to a model from AI Studio.")
        return gem[0]

    def _wait(self, est):
        while True:
            t = time.time()
            while self.win and t - self.win[0][0] > 60:
                self.win.popleft()
            used = sum(k for _, k in self.win)
            if used + est <= self.tpm and len(self.win) < self.rpm:
                return
            time.sleep(max(1.0, 61 - (t - self.win[0][0])) if self.win else 1.0)

    def json(self, prompt, max_out=4096):
        est = len(prompt) // 3 + max_out // 2
        gemini = self.model.startswith("gemini")
        body = {"contents": [{"role": "user", "parts": [{"text": prompt}]}],
                "generationConfig": {"temperature": 0.2, "maxOutputTokens": max_out, **({"responseMimeType": "application/json"} if gemini else {})}}
        last = None
        for attempt in range(5):
            self._wait(est)
            try:
                out = self._req("POST", f"/models/{self.model}:generateContent", body)
                used = int(out.get("usageMetadata", {}).get("totalTokenCount") or est)
                self.win.append((time.time(), used))
                self.calls += 1
                self.tokens += used
                txt = "".join(p.get("text", "") for p in (out.get("candidates") or [{}])[0].get("content", {}).get("parts", []))
                txt = re.sub(r"^```(?:json)?|```$", "", txt.strip(), flags=re.M)
                a, b = txt.find("{"), txt.rfind("}")
                return json.loads(txt[a:b + 1])
            except urllib.error.HTTPError as e:
                msg = e.read().decode("utf8", "replace")
                self.win.append((time.time(), est))
                if e.code == 429:
                    m = re.search(r'"retryDelay":\s*"(\d+)', msg)
                    if "PerDay" in msg or "per day" in msg.lower():
                        raise DailyLimit(msg[:300])
                    time.sleep(int(m.group(1)) + 2 if m else 30 * (attempt + 1))
                elif e.code in (500, 502, 503, 504):
                    time.sleep(20 * (attempt + 1))
                elif e.code == 400 and "token" in msg.lower() and len(prompt) > 8000:
                    prompt = prompt[: int(len(prompt) * 0.7)]
                    body["contents"][0]["parts"][0]["text"] = prompt
                else:
                    raise RuntimeError(f"Gemini API {e.code}: {msg[:300]}")
                last = f"HTTP {e.code}"
            except (ValueError, urllib.error.URLError, TimeoutError, OSError) as e:
                last = str(e)
                if isinstance(e, ValueError):
                    body["contents"][0]["parts"][0]["text"] = prompt + "\n\nReturn ONLY the JSON object, nothing else."
                time.sleep(5)
        raise RuntimeError(f"model gave no usable JSON ({last})")

class DailyLimit(Exception):
    pass

# =============================================================== prompts
NOTE_SHAPE = ('{"summary":"2-3 sentences","business":"what the company does","plants":"plants, capacity","numbers":[{"metric":"","value":"","period":""}],'
              '"segments":[{"name":"","comment":""}],"guidance":[{"item":"","target":""}],"launches":[""],"exits":[""],"capex":"","orderBook":"",'
              '"demand":"","margins":"","customers":[""],"competitors":[""],"suppliers":[""],"partners":[""],"risks":[""],"themes":[""]}')
FOCUS = {"annual": "This is the narrative part of an ANNUAL REPORT: capture what the business does, its segments and products, plants and capacity, "
                   "customers, suppliers, the industry, the year's revenue/EBITDA/PAT (numbers, with the fiscal year as period), launches, exits, capex and risks.",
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
PART_B = ('{"asOfQuarter":"","years":[{"fy":"FY24","revenue":0,"ebitda":0,"pat":0,"ebitdaMargin":0,"highlights":[""]}],'
          '"shifts":[{"from":"","to":"","why":""}],"launched":[{"fy":"","item":"","detail":""}],"exited":[{"fy":"","item":"","detail":""}],'
          '"winners":[{"item":"","why":""}],"laggards":[{"item":"","why":""}],"concall":[{"theme":"","said":"","status":"new|recurring|faded"}],'
          '"guidance":[{"item":"","target":"","delivery":"met|missed|pending|n/a"}],"capital":{"capex":"","balanceSheet":"","dividends":"","mna":""},'
          '"watch":[{"metric":"","why":""}],"risks":[{"risk":"","sev":"high|med|low"}],"bull":"","bear":"","basis":"","confidence":"high|medium|low"}')
RULES = ("Use ONLY the information given. Indian fiscal years (Apr-Mar), money in ₹ crore. Be specific: name products, plants, customers, "
         "competitors. Use null for unknown numbers and empty strings or lists when not stated; never invent figures. "
         "Respond with ONLY one valid JSON object, no markdown.")

def note_prompt(sym, ind, d, text):
    return (f"You extract facts from filings of Indian listed companies. {RULES}\n\nCompany: {sym} ({ind}). Document: {d['kind']}, "
            f"period {d.get('q') or 'unknown'}, filed {d['filed']}.\n{FOCUS.get(d['kind'], '')}\n\nJSON shape:\n{NOTE_SHAPE}\n\nTEXT:\n{text}")

def report_prompts(sym, ind, q, data, n):
    head = (f"You are an Indian equity research analyst. Build a company report from research notes extracted from the company's own filings. "
            f"{RULES}\n\nCompany: {sym} (NSE), industry {ind}. Latest quarter covered: {q}.\n")
    a = head + ("Write PART 1, the business overview: 4-6 kpis from the notes, every business segment with its products, 5-7 value-chain "
                "stages from raw material to end customer with the company's role in each, the ecosystem, and 6-8 short theme/risk tags.\n\n"
                f"JSON shape:\n{PART_A}\n\nNOTES:\n{data}")
    b = head + ("Write PART 2: how the company changed over the last 3 fiscal years (compare the annual-report notes year by year). years oldest "
                "first (₹ Cr, null if not in the notes), products launched and exited with the year, what works best and worst, recurring "
                "con-call themes (new/recurring/faded), guidance vs delivery, capital allocation, KPIs to watch, risks, bull and bear case. "
                f"basis: say it was built by an AI model from {n} filings.\n\nJSON shape:\n{PART_B}\n\nNOTES:\n{data}")
    return a, b

def compact(notes, budget):
    notes = sorted(notes, key=lambda c: (qnum(c.get("q", "")), c.get("filed", "")), reverse=True)
    rows = [{"doc": f'{c["kind"]} {c.get("q", "")} filed {c.get("filed", "")}', **{k: v for k, v in (c.get("note") or {}).items() if v}} for c in notes]
    for drop in ([], ["suppliers", "partners"], ["themes", "customers", "competitors"], ["numbers"]):
        for r in rows[4:]:
            for k in drop:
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

# =============================================================== per company
def safe(s):
    return re.sub(r"[^A-Za-z0-9._-]+", "_", s)[:80] or hashlib.md5(s.encode()).hexdigest()

def sym_dir(sym):
    return safe(sym.replace("&", "_and_"))

def process(sym, ind, nse, ai, state, today, force=False):
    st = state.setdefault(sym, {"seen": {}, "fails": {}})
    ndir = os.path.join(DATA, "notes", sym_dir(sym))
    items = discover(nse, sym, today)
    new = 0
    for d in items:
        if d["key"] in st["seen"] or st["fails"].get(d["key"], 0) >= 3:
            continue
        try:
            pages = pdf_pages(nse.pdf(d["url"], d["ref"]))
            raw = annual_sections(pages) if d["kind"] == "annual" else " ".join(pages)
            text = condense(raw, 26000 if d["kind"] == "annual" else 18000)
            note = {"summary": "No readable text (scanned PDF)."} if len(text) < 300 else ai.json(note_prompt(sym, ind, d, text), 2048)
            fname = f'{d["filed"]}_{d["kind"]}_{hashlib.md5(d["key"].encode()).hexdigest()[:8]}.json'
            dump(os.path.join(ndir, fname), {"v": NOTE_VERSION, "key": d["key"], "kind": d["kind"], "q": d.get("q", ""),
                                             "filed": d["filed"], "url": d["url"], "note": note})
            st["seen"][d["key"]] = fname
            new += 1
            log(f"    + {d['kind']} {d.get('q', '')} ({d['filed']})")
        except DailyLimit:
            raise
        except Exception as e:
            st["fails"][d["key"]] = st["fails"].get(d["key"], 0) + 1
            log(f"    ! {d['kind']} {d['url'][-60:]}: {e}")
    st["checked"] = now_iso()
    rpath = os.path.join(DATA, "reports", sym_dir(sym) + ".json")
    old = load(rpath, None)
    if not new and old and old.get("recipe") == RECIPE and not force:
        return "no new filings"
    notes = [load(os.path.join(ndir, f), None) for f in sorted(os.listdir(ndir))] if os.path.isdir(ndir) else []
    notes = [n for n in notes if n and n.get("v") == NOTE_VERSION]
    # latest per kind (one per quarter / year)
    notes.sort(key=lambda c: c.get("filed", ""), reverse=True)
    use, got = [], {}
    for c in notes:
        g = got.setdefault(c["kind"], [])
        if c.get("q") in g or len(g) >= CAPS.get(c["kind"], 0):
            continue
        g.append(c.get("q"))
        use.append(c)
    if not use:
        return "no readable filings"
    q = qtext_max(use)
    if old and old.get("engine") == "claude" and qnum(q) <= qnum(old.get("quarter", "")) and not force:
        return "kept the Claude-written report (no newer quarter yet)"
    pa, pb = report_prompts(sym, ind, q, compact(use, 30000), len(use))
    a = ai.json(pa, 4096)
    b = ai.json(pb, 4096)
    a["symbol"] = sym
    a["asOfQuarter"] = b["asOfQuarter"] = q or a.get("asOfQuarter", "")
    rep = {"symbol": sym, "industry": ind, "engine": "google:" + ai.model, "recipe": RECIPE, "savedAt": int(time.time() * 1000),
           "quarter": q, "docsUsed": [{"kind": c["kind"], "q": c.get("q", ""), "filed": c.get("filed", ""), "url": c.get("url", "")} for c in use],
           "a": a, "b": b}
    dump(rpath, rep)
    return f"report saved, covers {q or '?'}"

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

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=320, help="stop starting new companies after this many minutes")
    ap.add_argument("--symbols", default="", help="comma separated symbols (default: whole universe, oldest-checked first)")
    ap.add_argument("--sector", default="", help="only this sector, e.g. Telecommunication")
    ap.add_argument("--force", action="store_true", help="rebuild reports even when nothing is new")
    a = ap.parse_args()
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key:
        sys.exit("GEMINI_API_KEY is not set (add it under Settings > Secrets and variables > Actions).")
    t0, today = time.time(), dt.date.today()
    universe = load(os.path.join(DATA, "universe.json"), [])
    inds = dict(universe)
    state = load(os.path.join(DATA, "state.json"), {})
    if a.symbols:
        todo = [s.strip().upper() for s in a.symbols.split(",") if s.strip()]
    else:
        todo = [s for s, i in universe if not a.sector or i.lower() == a.sector.lower()]
        todo.sort(key=lambda s: state.get(s, {}).get("checked", ""))  # never checked first, then oldest
    ai = AI(key, os.environ.get("GEMINI_MODEL") or None, int(os.environ.get("LENS_TPM", "14000")))
    log(f"Model: {ai.model} | {len(todo)} companies queued | budget {a.minutes:.0f} min")
    nse = NSE()
    status = load(os.path.join(DATA, "status.json"), {})
    done, errors, stop = 0, [], ""
    for i, sym in enumerate(todo, 1):
        if (time.time() - t0) / 60 > a.minutes:
            stop = "time budget reached"
            break
        log(f"[{i}/{len(todo)}] {sym}")
        try:
            res = process(sym, inds.get(sym, ""), nse, ai, state, today, a.force)
        except DailyLimit as e:
            stop = "Gemini daily limit reached"
            log("  daily limit reached; stopping until tomorrow")
            break
        except Exception as e:
            res = f"failed: {e}"
            errors.append({"symbol": sym, "error": str(e)[:300], "at": now_iso()})
            state.setdefault(sym, {"seen": {}, "fails": {}})["checked"] = now_iso()
        log(f"    {res}")
        done += 1
        if i % 5 == 0:
            dump(os.path.join(DATA, "state.json"), state)
    dump(os.path.join(DATA, "state.json"), state)
    n = write_index(universe)
    status.update({"lastRun": now_iso(), "model": ai.model, "checkedThisRun": done, "aiCalls": ai.calls, "aiTokens": ai.tokens,
                   "analysed": n, "universe": len(universe), "neverChecked": sum(1 for s, _ in universe if not state.get(s, {}).get("checked")),
                   "stopReason": stop or "finished", "recentErrors": (errors + status.get("recentErrors", []))[:25]})
    dump(os.path.join(DATA, "status.json"), status)
    log(f"\nDone: {done} companies checked, {n} reports in total, {ai.calls} AI calls, {(time.time() - t0) / 60:.0f} min. {stop}")

if __name__ == "__main__":
    main()
