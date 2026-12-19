#!/bin/bash
# The whole loop, live, on one laptop: a small shop service with steady traffic -> Vector -> fastlog; a bad deploy;
# the maintainer notices the new error, a coding agent fixes it, a pull request opens, Slack is told; merge, restart,
# the errors stop. Run inside WSL from the fastlog repo:
#
#     bash demo/run.sh [1|2]        # which breakage to deploy (default 2)
#
# DEMO_REHEARSE=1   stand-in agent, a local folder as "GitHub", made-up pull request address: no cost, nothing leaves
#                   this machine except the Slack messages
# DEMO_AUTO=1       do not wait for Enter between the steps
# DEMO_HOME         folder (on the Windows side, the agent is a Windows program) that holds the demo repo checkout
#                   and slack-webhook.txt (default /mnt/c/Users/ADMIN/Desktop/fastlog-trials)
# DEMO_GITHUB       the demo repo on GitHub (default black141312/fastlog-maintain-demo). Its main branch is reset to
#                   the tag demo-base and its open pull requests are closed at the start of every run.
#
# Everything this starts is stopped at the end, and the ClickHouse data (~/fastlog-ch, Linux side) is deleted.
exec 2>&1
N=${1:-2}
export PATH=$HOME/.local/bin:$HOME/.local/vector/bin:$PATH PYTHONDONTWRITEBYTECODE=1
export FASTLOGS_CLICKHOUSE_URL=http://127.0.0.1:8121
ROOT=$(cd "$(dirname "$0")/.." && pwd)
HOME_DIR=${DEMO_HOME:-/mnt/c/Users/ADMIN/Desktop/fastlog-trials}
GITHUB=${DEMO_GITHUB:-black141312/fastlog-maintain-demo}
T=/tmp/fastlogs-demo CH=$HOME/fastlog-ch
if [ -n "$DEMO_REHEARSE" ]; then REPO=$HOME_DIR/demo-shop-rehearsal; else REPO=$HOME_DIR/demo-shop; fi
G=git.exe
cd "$ROOT" && . ~/fastlog/.venv/bin/activate || exit 1
say() { echo; echo "=== $*"; }
pause() { [ -n "$DEMO_AUTO" ] && return; read -r -p ">>> $* Press Enter. " _; }

# ---------------------------------------------------------------- the demo repo, back to its starting point
if [ -n "$DEMO_REHEARSE" ]; then
  # ponytail: rebuilt from the bt trial folder every time; the "GitHub" side is a bare folder next to it
  rm -rf "$REPO" "$REPO-origin.git"
  cp -r "$HOME_DIR/bt" "$REPO" && cd "$REPO" && $G init -q -b main && $G add -A 2> /dev/null &&
    $G -c user.name=Shop -c user.email=shop@example.com commit -q -m "Shop service" && $G tag demo-base &&
    $G init -q --bare "../$(basename "$REPO")-origin.git" && $G remote add origin "../$(basename "$REPO")-origin.git" && $G push -q -u origin main || exit 1
  PUSH_GIT="git.exe" GH="python3 $T/gh.py"
else
  [ -d "$REPO" ] || (cd "$HOME_DIR" && gh.exe repo clone "$GITHUB" "$(basename "$REPO")" -- -c core.autocrlf=false) || exit 1
  cd "$REPO" && $G fetch -q --tags origin && $G rev-parse -q --verify demo-base > /dev/null || { echo "the demo repo has no demo-base tag: see demo/README.md"; exit 1; }
  for pr in $(gh.exe pr list --repo "$GITHUB" --state open --json number --jq '.[].number' | tr -d '\r'); do gh.exe pr close "$pr" --repo "$GITHUB" --delete-branch > /dev/null; done
  $G checkout -q main && $G reset -q --hard demo-base && $G clean -fdq && $G push -q -f origin main || exit 1
  for b in $($G branch --format='%(refname:short)' | tr -d '\r' | grep '^fix/'); do $G branch -q -D "$b"; done
  PUSH_GIT="git.exe -c credential.helper= -c 'credential.helper=!gh auth git-credential'" GH=gh.exe
fi
cd "$ROOT"

cleanup() {
  say "cleanup"
  kill $SVC $PIDS 2>/dev/null; sleep 3
  python cluster/make_cluster.py "$CH" destroy
  rm -rf $T
  ls -d "$CH" $T 2>&1
  pgrep -a clickhouse; pgrep -a fastlogs; pgrep -a vector; pgrep -af 'service.py|traffic.py|maintainer.py'; echo "(leftover processes listed above; none if blank)"
}
trap cleanup EXIT
[ -d "$CH" ] && python cluster/make_cluster.py "$CH" destroy
rm -rf $T; mkdir -p $T/logs $T/vector $T/meta
echo "print('https://example.test/rehearsal/pull/1')" > $T/gh.py
python cluster/make_cluster.py "$CH" 1 | tail -1

# ---------------------------------------------------------------- fastlog, the shipper, the service and its users
# No access token: the server listens on this machine only (127.0.0.1), for the length of the demo.
export FASTLOGS_PORT=8786 FASTLOGS_URL=http://127.0.0.1:8786
FASTLOGS_DATA=$T/meta FASTLOGS_ALERTS=0 ./fastlogs-rs/target/release/fastlogs > $T/server.log 2>&1 &
PIDS=$!
FASTLOGS_TOKEN= FASTLOGS_SERVICE=shop FASTLOGS_LOG_FILES="$T/logs/*.log" VECTOR_DATA_DIR=$T/vector vector -q --dangerously-allow-env-var-interpolation --config shipper/vector.yaml > $T/vector.log 2>&1 &
PIDS="$PIDS $!"
svc() { # (re)start the service on what is checked out
  [ -n "$SVC" ] && kill $SVC && sleep 0.5
  (cd "$REPO" && LOG_FILE=$T/logs/shop.log PORT=8790 exec python3 service.py 2>> $T/logs/shop.log) &
  SVC=$!
  sleep 1
}
since() { tail -n +$(($1 + 1)) $T/logs/shop.log | grep -c "$2"; }   # since <line> <text>: matching service log lines after that line
svc
python3 demo/traffic.py http://127.0.0.1:8790 &
PIDS="$PIDS $!"
# 4xx and silence incidents are off: the shop's users ask for a missing item on purpose, and one story is enough.
MAINTAIN_SERVICE=shop MAINTAIN_REPO="$REPO" MAINTAIN_DIR=$T/incidents MAINTAIN_EVERY=5 MAINTAIN_WINDOW=now-5m MAINTAIN_4XX_MIN=0 MAINTAIN_SILENCE=0 \
  MAINTAIN_PR=1 MAINTAIN_GIT="$PUSH_GIT" MAINTAIN_GH="$GH" MAINTAIN_WEBHOOK="$(cat "$HOME_DIR/slack-webhook.txt" 2>/dev/null)" \
  MAINTAIN_AGENT="bash $ROOT/demo/$([ -n "$DEMO_REHEARSE" ] && echo standin_agent.sh || echo agent.sh)" python maintain/maintainer.py > $T/maintainer.log 2>&1 &
PIDS="$PIDS $!"
sleep 15
say "1. Healthy: $(since 0 ' started') requests, $(since 0 ' ERROR ') errors so far. Logs: http://localhost:8786"
pause "Next: deploy a bad change."

# ---------------------------------------------------------------- the bad deploy
(cd "$REPO" && python3 "$ROOT/demo/break.py" "$N" && $G -c user.name=Shop -c user.email=shop@example.com commit -q -a -m "Tidy up request parsing" &&
  eval "$PUSH_GIT push -q origin main" && $G log --oneline -1 | cat) || exit 1
svc
T0=$(date +%s)
say "2. Deployed without running the tests. Waiting for fastlog to notice."
last=
while [ $(($(date +%s) - T0)) -lt 420 ]; do
  now=$(python -c "import json,os,sys; p=sys.argv[1]; s=list(json.load(open(p)).values()) if os.path.exists(p) else []; print((s[0]['status'] + ' ' + s[0].get('pr', '')).strip() if s else '')" $T/incidents/state.json 2>/dev/null)
  [ "$now" != "$last" ] && { echo "  +$(($(date +%s) - T0)) s: ${now:-nothing yet}"; last=$now; }
  case "$now" in ""|"agent running") sleep 2;; *) break;; esac
done
STATUS=$last
echo "  errors in the service log while broken: $(since 0 ' ERROR ')"
sed -n '/^## Summary/,$p' $T/incidents/*.result.md 2>/dev/null | head -30
case "$STATUS" in "pr opened"*) ;; *) say "No pull request (status: ${STATUS:-none}). Maintainer output:"; cat $T/maintainer.log; exit 1;; esac
PR=${STATUS##* }
say "3. Pull request: $PR   (and two messages in Slack)"
pause "Next: merge it and restart the service."

# ---------------------------------------------------------------- merge, restart, healthy again
if [ -n "$DEMO_REHEARSE" ]; then
  (cd "$REPO" && $G merge -q "$($G branch --format='%(refname:short)' | tr -d '\r' | grep -m1 '^fix/')") || exit 1
else
  gh.exe pr merge "$PR" --merge > /dev/null && (cd "$REPO" && eval "$PUSH_GIT pull -q --ff-only origin main") || exit 1
fi
L=$(wc -l < $T/logs/shop.log)
svc
sleep 20
say "4. After the fix: $(since $L ' started') requests, $(since $L ' ERROR ') errors in 20 s."
pause "Done. Next: stop everything and delete the demo data."
