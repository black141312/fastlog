#!/bin/bash
# The whole loop, live, on one laptop: a small shipment-tracking service with steady traffic -> Vector -> fastlog; a bad deploy;
# the maintainer notices the new error, a coding agent fixes it, a pull request opens, Slack is told; merge, restart,
# the errors stop. Run inside WSL from the fastlog repo:
#
#     bash demo/run.sh [1|2]        # which breakage to deploy: 1 = cash-on-delivery pincode checks crash (default),
#                                   # 2 = the rate card crashes for a partner's old integration
#
# The service is a small shipment-tracking API with made-up data (demo/service/), kept in the demo repo.
#
# DEMO_REHEARSE=1   stand-in agent, a local folder as "GitHub", made-up pull request address: no cost, nothing leaves
#                   this machine except the Slack messages
# DEMO_AUTO=1       do not wait for Enter between the steps
# DEMO_LIVE=1       stay up until Ctrl-C: logs keep flowing, a merged fix is deployed by itself, and each Enter
#                   (or each line written to $T/break, e.g. "echo 2 > /tmp/fastlogs-demo/break") deploys a bad change
# DEMO_HOLD=600     keep everything running this many seconds at the end, to look around in the fastlog UI
# DEMO_NO_SLACK=1   post nothing to Slack
# DEMO_STANDIN_COST a made-up cost in dollars for the stand-in agent's run, to rehearse the Costs tab (default 0).
#                   A real run reports its own cost. DEMO_PRICE_GB / DEMO_PRICE_MONTH / DEMO_HOSTING_COST: the example rates
# DEMO_HOME         folder (on the Windows side, the agent is a Windows program) that holds the demo repo checkout
#                   and slack-webhook.txt (default /mnt/c/Users/ADMIN/Desktop/fastlog-trials)
# Slack card with buttons: put the Slack app's bot token in slack-bot-token.txt and its signing secret in
#                   slack-signing-secret.txt in DEMO_HOME (channel: DEMO_SLACK_CHANNEL, default #fastlog-demo). The
#                   pull request is then merged by the Approve button on the card, not by this script, and the run
#                   ends when fastlog calls the incident resolved. Slack must reach this machine for the buttons:
#                   with cloudflared installed a tunnel is started and its address printed; set the Slack app's
#                   Interactivity "Request URL" to <address>/api/slack/actions. The server then asks for a token,
#                   which is printed for the UI.
# DEMO_GITHUB       the demo repo on GitHub (default black141312/fastlog-maintain-demo). Its main branch is reset to
#                   the tag demo-base and its open pull requests are closed at the start of every run.
#
# Everything this starts is stopped at the end, and the ClickHouse data (~/fastlog-ch, Linux side) is deleted.
exec 2>&1
N=${1:-1} SVCNAME=tracking-api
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
  cp -r "$HOME_DIR/bt" "$REPO" && cp "$ROOT"/demo/service/* "$REPO"/ && cd "$REPO" && $G init -q -b main && $G add -A 2> /dev/null &&
    $G -c user.name=Shop -c user.email=shop@example.com commit -q -m "Shipment tracking API" && $G tag demo-base &&
    $G init -q --bare "../$(basename "$REPO")-origin.git" && $G remote add origin "../$(basename "$REPO")-origin.git" && $G push -q -u origin main || exit 1
  PUSH_GIT="git.exe" GH="python3 $T/gh.py"
else
  [ -d "$REPO" ] || (cd "$HOME_DIR" && gh.exe repo clone "$GITHUB" "$(basename "$REPO")" -- -c core.autocrlf=false) || exit 1
  cd "$REPO" && $G fetch -q --tags origin && $G rev-parse -q --verify demo-base > /dev/null || { echo "the demo repo has no demo-base tag: see demo/README.md"; exit 1; }
  for pr in $(gh.exe pr list --repo "$GITHUB" --state open --json number --jq '.[].number' | tr -d '\r'); do gh.exe pr close "$pr" --repo "$GITHUB" --delete-branch > /dev/null; done
  PUSH_GIT="git.exe -c credential.helper= -c 'credential.helper=!gh auth git-credential'" GH=gh.exe
  $G checkout -q main && $G reset -q --hard demo-base && $G clean -fdq && eval "$PUSH_GIT push -q -f origin main" || exit 1
  for b in $($G branch --format='%(refname:short)' | tr -d '\r' | grep '^fix/'); do $G branch -q -D "$b"; done
  # a merged pull request leaves its branch on GitHub, and the same error gets the same branch name on the next run
  for b in $(eval "$PUSH_GIT ls-remote --heads origin 'fix/*'" | tr -d '\r' | sed 's|.*refs/heads/||'); do eval "$PUSH_GIT push -q origin --delete $b"; done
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
export FASTLOGS_PORT=8786 FASTLOGS_URL=http://127.0.0.1:8786 FASTLOGS_TOKEN=
BOT=$(cat "$HOME_DIR/slack-bot-token.txt" 2>/dev/null | tr -d '\r\n') SECRET=$(cat "$HOME_DIR/slack-signing-secret.txt" 2>/dev/null | tr -d '\r\n')
CARD=; [ -n "$BOT" ] && [ -n "$SECRET" ] && [ -z "$DEMO_REHEARSE" ] && CARD=1
if [ -n "$CARD" ]; then
  # Reachable from outside through the tunnel, so the server gets an access token for the length of the demo.
  export FASTLOGS_TOKEN=$(python -c "import secrets; print(secrets.token_hex(16))")
  export FASTLOGS_TOKENS=demo:$FASTLOGS_TOKEN FASTLOGS_SLACK_FORWARD=http://127.0.0.1:8787/
  export MAINTAIN_SLACK_TOKEN=$BOT MAINTAIN_SLACK_SECRET=$SECRET MAINTAIN_SLACK_CHANNEL=${DEMO_SLACK_CHANNEL:-#fastlog-demo} MAINTAIN_RESOLVE_AFTER=30
  if command -v cloudflared > /dev/null; then
    cloudflared tunnel --no-autoupdate --url http://127.0.0.1:8786 > $T/tunnel.log 2>&1 &
    PIDS=$!
    for _ in $(seq 40); do PUBLIC=$(grep -o 'https://[a-z0-9-]*\.trycloudflare\.com' $T/tunnel.log | head -1); [ -n "$PUBLIC" ] && break; sleep 0.5; done
    [ -n "$PUBLIC" ] || { echo "the tunnel did not start:"; tail -5 $T/tunnel.log; exit 1; }
    export MAINTAIN_PUBLIC_URL=$PUBLIC
    say "Public address: $PUBLIC   (token for the UI: $FASTLOGS_TOKEN)"
    echo "Slack app > Interactivity & Shortcuts > Request URL must be: $PUBLIC/api/slack/actions"
    pause "Set it now, then continue."
  else
    echo "cloudflared is not installed: the card is posted, but its buttons will not reach this machine."
  fi
fi
# Without the Slack card there is no access token: the server listens on this machine only (127.0.0.1).
# Example rates for the Costs tab (not a price list): per GB of logs, the fixed monthly fee, what this machine "costs" us.
export FASTLOGS_PRICE_GB=${DEMO_PRICE_GB:-0.50} FASTLOGS_PRICE_MONTH=${DEMO_PRICE_MONTH:-499} FASTLOGS_HOSTING_COST=${DEMO_HOSTING_COST:-120}
FASTLOGS_DATA=$T/meta FASTLOGS_ALERTS=0 ./fastlogs-rs/target/release/fastlogs > $T/server.log 2>&1 &
PIDS="$PIDS $!"
FASTLOGS_SERVICE=$SVCNAME FASTLOGS_LOG_FILES="$T/logs/*.log" VECTOR_DATA_DIR=$T/vector vector -q --dangerously-allow-env-var-interpolation --config shipper/vector.yaml > $T/vector.log 2>&1 &
PIDS="$PIDS $!"
svc() { # (re)start the service on what is checked out
  [ -n "$SVC" ] && kill $SVC && sleep 0.5
  (cd "$REPO" && LOG_FILE=$T/logs/$SVCNAME.log PORT=8790 exec python3 service.py 2>> $T/service.err) &   # crash printouts stay out of the shipped log: the service logs one ERROR line itself
  SVC=$!
  sleep 1
}
since() { tail -n +$(($1 + 1)) $T/logs/$SVCNAME.log | grep -c "$2"; }   # since <line> <text>: matching service log lines after that line
status() { python -c "import json,os,sys; p=sys.argv[1]; s=list(json.load(open(p)).values()) if os.path.exists(p) else []; print((s[0]['status'] + ' ' + s[0].get('pr', '')).strip() if s else '')" $T/incidents/state.json 2>/dev/null; }
svc
python3 demo/traffic.py http://127.0.0.1:8790 &
PIDS="$PIDS $!"
# 4xx and silence incidents are off: the callers ask for a missing shipment on purpose, and one story is enough.
MAINTAIN_SERVICE=$SVCNAME MAINTAIN_REPO="$REPO" MAINTAIN_DIR=$T/incidents MAINTAIN_EVERY=5 MAINTAIN_WINDOW=now-5m MAINTAIN_4XX_MIN=0 MAINTAIN_SILENCE=0 \
  MAINTAIN_PR=1 MAINTAIN_GIT="$PUSH_GIT" MAINTAIN_GH="$GH" MAINTAIN_WEBHOOK="$([ -z "$DEMO_NO_SLACK" ] && cat "$HOME_DIR/slack-webhook.txt" 2>/dev/null)" \
  MAINTAIN_AGENT="bash $ROOT/demo/$([ -n "$DEMO_REHEARSE" ] && echo standin_agent.sh || echo agent.sh)" python maintain/maintainer.py > $T/maintainer.log 2>&1 &
PIDS="$PIDS $!"
sleep 15
say "1. Healthy: $(since 0 ' started') requests, $(since 0 ' ERROR ') errors so far. Logs: http://localhost:8786"

if [ -n "$DEMO_LIVE" ]; then
  # ponytail: the "deploy" is this loop pulling main every 3 s and restarting the service; a real client has their own pipeline.
  say "Live. Site: http://localhost:8786 (tick Live on the Search tab). Enter, 1 or 2 = deploy a bad change. Ctrl-C = stop and clean up."
  HEAD0=$(cd "$REPO" && $G rev-parse main)
  while :; do
    n= go=
    if [ -t 0 ]; then read -r -t 3 n && go=1; else sleep 3; fi   # no terminal (started in the background): only the break file
    [ -s $T/break ] && { n=$(tr -dc 12 < $T/break); : > $T/break; go=1; }
    if [ -n "$go" ]; then
      (cd "$REPO" && $G checkout -q main && python3 "$ROOT/demo/break.py" "${n:-$N}" && $G -c user.name=Shop -c user.email=shop@example.com commit -q -a -m "Tidy up request parsing" &&
        eval "$PUSH_GIT push -q origin main" && echo "  $(date +%T) bad change deployed: $($G log --oneline -1 | cat)") || echo "  could not deploy that (already broken?)"
    elif [ -z "$DEMO_REHEARSE" ]; then   # the agent leaves the checkout on its fix branch; go back to main once it is done
      [[ "$(status)" =~ ^agent ]] || (cd "$REPO" && $G checkout -q main 2> /dev/null && eval "$PUSH_GIT pull -q --ff-only origin main" 2> /dev/null)
    elif [[ "$(status)" =~ ^pr\ opened ]]; then (cd "$REPO" && b=$($G branch --format='%(refname:short)' | tr -d '\r' | grep -m1 '^fix/') && $G checkout -q main && $G merge -q "$b" && $G branch -q -D "$b")   # rehearsal: merge the fix at once
    fi
    H=$(cd "$REPO" && $G rev-parse main)   # main only: the agent's unapproved fix branch is never deployed
    [ "$H" != "$HEAD0" ] && { HEAD0=$H; svc; echo "  $(date +%T) service restarted on $(cd "$REPO" && $G log --oneline -1 | cat)   incident: $(status)"; }
  done
fi
pause "Next: deploy a bad change."

# ---------------------------------------------------------------- the bad deploy
(cd "$REPO" && python3 "$ROOT/demo/break.py" "$N" && $G -c user.name=Shop -c user.email=shop@example.com commit -q -a -m "Tidy up request parsing" &&
  eval "$PUSH_GIT push -q origin main" && $G log --oneline -1 | cat) || exit 1
svc
T0=$(date +%s)
say "2. Deployed without running the tests. Waiting for fastlog to notice."
until_not() { # until_not <seconds> <regex of the statuses to wait through>: prints each change, leaves the last status in STATUS
  local last=- t=$(date +%s)
  while [ $(($(date +%s) - t)) -lt $1 ]; do
    STATUS=$(status)
    [ "$STATUS" != "$last" ] && { echo "  +$(($(date +%s) - T0)) s: ${STATUS:-nothing yet}"; last=$STATUS; }
    [[ "$STATUS" =~ $2 ]] || return 0
    sleep 2
  done
}
until_not 420 '^(agent running)?$'

echo "  errors in the service log while broken: $(since 0 ' ERROR ')"
sed -n '/^## Summary/,$p' $T/incidents/*.result.md 2>/dev/null | head -30
case "$STATUS" in "pr opened"*) ;; *) say "No pull request (status: ${STATUS:-none}). Maintainer output:"; cat $T/maintainer.log; exit 1;; esac
PR=${STATUS##* }
say "3. Pull request: $PR   (and in Slack)"
[ -z "$CARD" ] && pause "Next: merge it and restart the service."

# ---------------------------------------------------------------- merge, restart, healthy again
if [ -n "$CARD" ]; then
  echo ">>> Press Approve and merge on the Slack card."
  until_not 900 '^pr opened'
  case "$STATUS" in merged*) ;; *) say "Not merged (status: $STATUS)."; exit 1;; esac
  (cd "$REPO" && eval "$PUSH_GIT pull -q --ff-only origin main") || exit 1
elif [ -n "$DEMO_REHEARSE" ]; then
  (cd "$REPO" && $G merge -q "$($G branch --format='%(refname:short)' | tr -d '\r' | grep -m1 '^fix/')") || exit 1
else
  gh.exe pr merge "$PR" --merge > /dev/null && (cd "$REPO" && eval "$PUSH_GIT pull -q --ff-only origin main") || exit 1
fi
L=$(wc -l < $T/logs/$SVCNAME.log)
svc
sleep 20
say "4. After the fix: $(since $L ' started') requests, $(since $L ' ERROR ') errors in 20 s."
if [ -n "$CARD" ]; then
  until_not 240 '^merged'
  say "5. Incident status: $STATUS"
fi
[ -n "$DEMO_HOLD" ] && { say "Holding for $DEMO_HOLD s. Logs: http://localhost:8786"; sleep "$DEMO_HOLD"; }
pause "Done. Next: stop everything and delete the demo data."
