#!/bin/bash
# Run the research pipeline on your Mac and push results to GitHub.
#   bash local/run.sh            # up to 10 hours
#   bash local/run.sh 120        # up to 2 hours
#   bash local/run.sh 60 DIXON,TRENT
# PDFs are downloaded to work/pdfs/<SYMBOL>/ and deleted as soon as that company is done.
cd "$(dirname "$0")/.." || exit 1
[ -x .venv/bin/python ] || { echo "Run  bash local/setup.sh  first."; exit 1; }
MIN="${1:-600}"; SYMS="${2:-}"
git pull --rebase -X theirs -q || { echo "git pull failed - fix that first (see README)"; exit 1; }
export LENS_LOCAL=1 LENS_COMMIT=1
ARGS=(--local --minutes "$MIN"); [ -n "$SYMS" ] && ARGS+=(--symbols "$SYMS")
# caffeinate keeps the Mac awake while this runs (plug in the charger; don't close the lid)
caffeinate -i .venv/bin/python pipeline/lens.py "${ARGS[@]}"
git add data
git diff --cached --quiet || git commit -qm "Research: local run $(date '+%Y-%m-%d %H:%M')"
for i in 1 2 3; do git pull --rebase -X theirs -q && git push -q && break; sleep 5; done
echo "Saved to GitHub. The site updates in a minute or two."
