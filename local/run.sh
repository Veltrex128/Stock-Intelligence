#!/bin/bash
# Start Stock Intelligence on your Mac: the site with a Runner tab (http://localhost:8765/#runner).
#   bash local/run.sh          # opens the dashboard; press Start there
#   bash local/run.sh --start  # starts the run straight away
# Keep this Terminal window open while it runs. Ctrl-C stops it (progress is kept).
cd "$(dirname "$0")/.." || exit 1
[ -x .venv/bin/python ] || { echo "Run  bash local/setup.sh  first."; exit 1; }
export PATH="$HOME/.local/bin:$PATH"   # where agy installs itself
git pull --rebase -X theirs -q 2>/dev/null || echo "(could not pull from GitHub - carrying on with what is here)"
( sleep 2; open "http://localhost:8765/#runner" ) &
# caffeinate keeps the Mac awake while the runner is open (keep the charger in, lid open)
exec caffeinate -i .venv/bin/python pipeline/app.py "$@"
