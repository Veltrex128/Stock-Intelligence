#!/bin/bash
# One-time setup on your Mac. Run from the repo folder:  bash local/setup.sh
cd "$(dirname "$0")/.." || exit 1
ok() { printf "  \033[32m✓\033[0m %s\n" "$1"; }
no() { printf "  \033[31m✗\033[0m %s\n" "$1"; }

echo "1. Python"
if ! command -v python3 >/dev/null || ! python3 -c "import sys" 2>/dev/null; then
  no "python3 missing - run:  xcode-select --install   then run this script again"; exit 1
fi
python3 -m venv .venv && .venv/bin/pip install -q --upgrade pip && .venv/bin/pip install -q pypdf==5.1.0 && ok "Python + pypdf ready (.venv)"

echo "2. AI tools (you only need the ones you have plans for)"
if ! command -v npm >/dev/null; then
  no "Node.js missing - install the LTS version from https://nodejs.org, then run this script again"
else
  for p in @anthropic-ai/claude-code @openai/codex; do
    npm install -g "$p" >/dev/null 2>&1 || sudo npm install -g "$p" >/dev/null 2>&1
  done
fi
command -v claude >/dev/null && ok "claude installed" || no "claude not installed"
command -v codex  >/dev/null && ok "codex installed"  || no "codex not installed"
export PATH="$HOME/.local/bin:$PATH"
command -v agy    >/dev/null && ok "agy (Antigravity CLI) installed" || no "agy not installed - see https://antigravity.google/docs/cli (Installation & Auth)"

echo
echo "3. Log in once to each (pick your subscription account, not an API key):"
echo "     claude        then type /login, pick your Claude Pro account, then /exit"
echo "     codex login   pick 'Sign in with ChatGPT'"
echo "     agy           sign in with the Google account that has AI Pro, then exit"
echo
echo "Then open the dashboard with:   bash local/run.sh"
