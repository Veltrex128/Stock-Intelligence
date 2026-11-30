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

## Running on your Mac (uses your Claude, ChatGPT and Google AI Pro plans)

```bash
bash local/setup.sh      # once: Python venv, claude + codex CLIs, checks for agy
bash local/run.sh        # opens the dashboard at http://localhost:8765 - press Start
```

The dashboard runs three stages at the same time, each on a different company:

1. **Download**: NSE filings go to `work/pdfs/<SYMBOL>/` and the text is pulled out (free). This stage stays up to *Download ahead* companies (default 10) in front of the reader.
2. **Read**: Antigravity (`agy`, Google AI Pro) reads all of a company's new documents in **one request** and turns them into notes in `data/notes/<SYMBOL>/`. That company's PDFs are then deleted.
3. **Write**: Claude (Pro) writes the report, or ChatGPT (Codex) when Claude is out. Reports go to `data/reports/<SYMBOL>.json`.

- **Plan limits:** when a plan's limit is hit, that stage waits (default 20 min) and tries again.
- **Stop and resume:** Stop keeps everything. The next Start carries on, beginning with any companies that were downloaded but not yet read.
- **Publishing:** nothing goes to GitHub until you press **Publish to GitHub**, or set *Auto-publish every N companies*. Use **Preview site** to see the website with your local data.
- **Fresh start:** moves the current notes and reports to `work/archive-<time>/`. Nothing is deleted.
- **Safety:** the AI tools run in an empty `work/cli` folder with no tools (Claude), a read-only sandbox (Codex) and `--sandbox` (agy). Your logins stay on your Mac.
