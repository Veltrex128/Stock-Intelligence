# Company Lens

Business research on all 751 **Nifty Total Market** companies, built automatically from their NSE filings.

**Open the app:** https://veltrex128.github.io/company-lens/

## How it works
1. A GitHub Action (`.github/workflows/update.yml`) runs `pipeline/lens.py`. Until every company has had its first pass it works every 6 hours; after that each company is checked for new filings **once a week**.
2. For each company it asks NSE for the lean set of filings: the last **3 annual reports**,
   latest **2 investor presentations** and latest **2 con-call transcripts**, and downloads only ones it has not seen.
3. A free Google model (Gemma, via the Gemini API free tier) turns each document into a structured note
   (`data/notes/`), and the notes into a company report (`data/reports/`).
4. `index.html` (GitHub Pages) shows the reports by sector and per company.

Companies never processed go first, so the first few days back-fill everything; after that each company is re-checked weekly and only new filings are processed.

## Settings
- Secret `GEMINI_API_KEY` (Settings → Secrets and variables → Actions): a free key from Google AI Studio.
- Optional variable `GEMINI_MODEL` to pin a model; otherwise the newest Gemma model available to the key is used.
- Run it now: Actions → *Update company research* → **Run workflow** (optionally a sector or symbols).

NSE access follows the recipe documented by [concall-intelligence](https://github.com/pritam-patil/concall-intelligence/blob/main/SOURCES.md).
AI-extracted research; not investment advice. Check figures against the linked filings.
