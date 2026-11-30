"""Business themes: groups companies by WHAT they sell, not by NSE sector.

Each analysed company's segment names are matched against the ordered rules below (first match wins).
Deterministic and free: no AI call. Companies with no matching segment fall back to their NSE industry.
Run:  python pipeline/themes.py   -> writes data/themes.json and prints what did not match (to tune rules).
"""
import json, os, re, sys, glob

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data")

# (theme, regex on the segment name, case-insensitive). Order matters: specific before general.
RULES = [
    ("Banking", r"bank|deposit|treasury|forex|wholesale banking|corporate banking|retail banking|inclusive banking|sme banking|interest income"),
    ("Insurance", r"insurance|abhi|absli|life insurance"),
    ("Asset & Wealth Management", r"asset management|mutual fund|wealth|private wealth|alternates|pms|broking|institutional equities|investment activities"),
    ("Housing Finance", r"housing finance|home loan|housing loan|mortgage|loan against property|lap\b|lease rental|quasi home|non-home loans|developer finance"),
    ("NBFC & Lending", r"lending|consumer lending|small business|msme loan|msme|digital unsecured|retail secured|retail assets|asset reconstruction|nbfc|loans?\b"),
    ("Fintech & Digital Payments", r"fintech|digital wealth|digital unsecured|transaction charges|visa|payments?\b"),
    ("Cement", r"cement"),
    ("Building Materials & Ready-mix", r"ready.?mix|rmx|roofing|plumbing|float glass|value-added building|decorative|building products|industrial salt"),
    ("Paints & Coatings", r"paint|coating|adhesive|decorative coatings"),
    ("Real Estate & Housing", r"real estate|residential|commercial real estate|township|urban infrastructure|housing|passive and real estate"),
    ("Roads & Infrastructure EPC", r"road|toll|hybrid annuity|\bham\b|epc|engineering & construction|construction|infrastructure"),
    ("Ports, Logistics & Airports", r"port|logistics|airport|marine|shipping|container|cargo|sez"),
    ("Railways & Metro", r"rail|metro|traction|railway"),
    ("Power Generation & Renewables", r"power generation|ipp|renewable|solar|wind|hydro|pumped storage|clean energy|power sector|new energy|power|green"),
    ("Power T&D & Transformers", r"transmission|transformer|power t&d|t&d|smart metering|cable|wires|conductor|switchgear|electrification|grid"),
    ("Energy Services (C&I)", r"energy solutions platform|c&i contracted|energy \(turbines\)|turbine"),
    ("Batteries & Energy Storage", r"battery|bess|lead-acid|energy storage|liquid cooling"),
    ("Oil, Gas & Fuel Retail", r"\boil\b|oil & gas|gas division|png|cng|lng|liquid division|terminalling|petroleum|fuel"),
    ("Coal & Mining", r"coal|mining|mineral|bentonite|copper|lignite"),
    ("Metals & Steel", r"metal|steel|aluminium|aluminum|zinc|iron|ferro|primary industry"),
    ("Specialty Chemicals", r"specialty chemical|performance (materials|chemicals)|life science chemicals|specialty ingredients|specialty absorbent|polymers|additives|dyes|pigments|fluoro|fluorinated|ethylamines|methylamines|carbon black|acetonitrile|bromine|xanthine|chemicals"),
    ("Agrochemicals & Fertilisers", r"agrochem|fertili|crop|agro\b|seed"),
    ("Agriculture & Farming", r"agriculture|farm|almond|plantation|dairy farm|meteorolog"),
    ("CDMO & API", r"cdmo|crdmo|cram|contract (and exclusive )?manufactur|bio-?processing|pharmaceutical intermediates|api\b|apis?\b|api and intermediates|core pharmaceutical"),
    ("Pharma Formulations & Generics", r"formulation|generic|pharma|branded|usa generics|international business|emerging brands"),
    ("Hospitals & Healthcare Services", r"hospital|healthcare services|healthco|apollo health|health & lifestyle|pharmacy|clinic|diagnostic services"),
    ("MedTech & Diagnostics", r"medtech|medical|diagnostic|device"),
    ("Animal Health & Aquaculture", r"animal|pet care|shrimp|aqua|feed"),
    ("Passenger & Commercial Vehicles", r"passenger vehicle|commercial vehicle|\bcv\b|lcv|m&hcv|truck|bus|light truck|sale of vehicles"),
    ("Two & Three-Wheelers / EV", r"two.?wheeler|three.?wheeler|motorcycle|e-mobility|electric vehicle|\bev\b|scooter"),
    ("Auto Components", r"auto(motive)?\b|automobile component|automotive glass|assemblies|industrial \(incl\. ev\)"),
    ("Defence & Aerospace", r"defen[cs]e|aerospace|missile|weapon|space|underwater|naval|outer-space"),
    ("Consumer Electronics & EMS", r"electronics|ems\b|mobile phone|consumer electronics|digital gadgets|iot|osat|pcb|semiconductor|smart"),
    ("Consumer Durables & Appliances", r"appliance|durable|fmeg|cooling|lighting|cooler|fan|kitchen|home appliance"),
    ("Capital Goods & Machinery", r"capital goods|machinery|heavy engineering|cranes|material handling|industrial|process automation|motion|power solutions|equipment|engineering"),
    ("FMCG & Foods", r"fmcg|food|foods|edible oil|non-foods|consumer\b|beverage|dairy|spice|snack|grocer"),
    ("Sugar & Alcohol", r"sugar|distill|alcohol|liquor|spirit"),
    ("Apparel, Retail & Lifestyle", r"apparel|retail|westside|pantaloons|lifestyle|luxury|fashion|footwear|textile|garment|general merchandise|wholesale"),
    ("Hospitality & Travel", r"hotel|hospitality|travel|resort"),
    ("Media & Entertainment", r"media|streaming|entertainment|sports|broadcast|film"),
    ("IT & Digital Services", r"it services|software|digital|cloud|data cent|digital infrastructure|technology|saas|digital services|digital & ecommerce|online"),
    ("Telecom", r"telecom|communication|broadband|tower"),
]

FALLBACK = {  # NSE industry -> theme, used when no segment matches
    "Financial Services": "NBFC & Lending", "Healthcare": "Pharma Formulations & Generics",
    "Capital Goods": "Capital Goods & Machinery", "Automobile and Auto Components": "Auto Components",
    "Chemicals": "Specialty Chemicals", "Consumer Durables": "Consumer Durables & Appliances",
    "Fast Moving Consumer Goods": "FMCG & Foods", "Information Technology": "IT & Digital Services",
    "Power": "Power Generation & Renewables", "Oil, Gas & Consumable Fuels": "Oil, Gas & Fuel Retail",
    "Metals & Mining": "Metals & Steel", "Construction": "Roads & Infrastructure EPC",
    "Realty": "Real Estate & Housing", "Telecommunication": "Telecom", "Consumer Services": "Hospitality & Travel",
    "Textiles": "Apparel, Retail & Lifestyle", "Services": "IT & Digital Services",
    "Construction Materials": "Cement", "Forest Materials": "Building Materials & Ready-mix",
    "Media, Entertainment & Publication": "Media & Entertainment",
}
OTHER = "Other / Unclassified"
PENDING = "Not yet analysed"  # shown separately; never guessed from the NSE sector
_compiled = [(t, re.compile(p, re.I)) for t, p in RULES]

def theme_of(segment_name):
    for t, rx in _compiled:
        if rx.search(segment_name or ""):
            return t
    return None

def classify(report, industry=""):
    """Themes for one company, most important first (the first segment counts most)."""
    found = []
    for s in (report.get("a", {}).get("segments") or []):
        name = s.get("name", "") if isinstance(s, dict) else str(s)
        t = theme_of(name)
        if t and t not in found:
            found.append(t)
    if not found:
        t = FALLBACK.get(industry)
        found = [t] if t else [OTHER]
    return found

def _num(v):
    try:
        return float(str(v).replace(",", ""))
    except (TypeError, ValueError):
        return None

def metrics(report):
    """Latest revenue (Rs crore), growth in the latest year and 3-year CAGR, from the 3-year table."""
    ys = [y for y in (report.get("b", {}).get("years") or []) if isinstance(y, dict)]
    rev = [(str(y.get("fy", "")), _num(y.get("revenue"))) for y in ys]
    rev = [(f, v) for f, v in rev if v and v > 0]
    rev.sort(key=lambda fv: fv[0])  # FY labels sort in time order
    if not rev:
        return {}
    out = {"revenueCr": round(rev[-1][1]), "fy": rev[-1][0]}
    if len(rev) >= 2:
        out["growth1y"] = round(100 * (rev[-1][1] / rev[-2][1] - 1), 1)
    if len(rev) >= 3 and rev[0][1] > 0:
        out["cagr"] = round(100 * ((rev[-1][1] / rev[0][1]) ** (1 / (len(rev) - 1)) - 1), 1)
    return out

def build():
    uni = dict(json.load(open(os.path.join(DATA, "universe.json"))))
    companies, unmatched = {}, {}
    for f in sorted(glob.glob(os.path.join(DATA, "reports", "*.json"))):
        r = json.load(open(f))
        sym = r.get("symbol") or os.path.basename(f)[:-5]
        for s in (r.get("a", {}).get("segments") or []):
            name = s.get("name", "") if isinstance(s, dict) else str(s)
            if theme_of(name) is None:
                unmatched[name] = unmatched.get(name, 0) + 1
        ts = classify(r, uni.get(sym, ""))
        companies[sym] = {"themes": ts, "primary": ts[0], "industry": uni.get(sym, ""), "name": r.get("a", {}).get("name", ""),
                          "oneLiner": r.get("a", {}).get("oneLiner", ""), "quarter": r.get("quarter", ""), **metrics(r)}
    for sym, ind in uni.items():  # not analysed yet: no guess from the sector
        if sym not in companies:
            companies[sym] = {"themes": [PENDING], "primary": PENDING, "industry": ind, "provisional": True, "name": ""}
    by = {}
    for sym, c in companies.items():
        by.setdefault(c["primary"], []).append(sym)
    themes = [{"name": t, "count": len(v), "companies": sorted(v)} for t, v in sorted(by.items(), key=lambda kv: -len(kv[1]))]
    out = {"themes": themes, "companies": companies, "rules": len(RULES),
           "analysed": sum(1 for c in companies.values() if not c.get("provisional")), "total": len(companies)}
    with open(os.path.join(DATA, "themes.json"), "w") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1)
    return out, unmatched

if __name__ == "__main__":
    out, unmatched = build()
    print(f"{len(out['companies'])} companies in {len(out['themes'])} themes")
    tops = sorted(unmatched.items(), key=lambda kv: -kv[1])
    print(f"{len(unmatched)} segment names matched no rule (most common first):")
    print(" | ".join(f"{n} ({c})" for n, c in tops[:60]))
    print("Top themes:", ", ".join(f"{t['name']} {t['count']}" for t in out["themes"][:12]))
