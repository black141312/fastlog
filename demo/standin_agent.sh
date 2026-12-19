#!/bin/bash
# Stand-in for the coding agent, for rehearsing the demo without paying for a model: it restores bottle.py from the
# demo-base tag on the incident's fix branch. It finds nothing itself; it only lets the rest of the loop be rehearsed.
iid=$(basename "$1" .md); iid=${iid#incident-}
git.exe checkout -q -b "fix/incident-$iid" && git.exe checkout -q demo-base -- bottle.py &&
  git.exe -c user.name=Stand-in -c user.email=standin@example.com commit -q -m "Fix incident $iid (stand-in agent: restored bottle.py)" || exit 1
# The same closing JSON line a real agent prints; DEMO_STANDIN_COST is a made-up cost for rehearsing the Costs page.
echo '{"result": "## Summary\nStand-in agent, no model: restored bottle.py to the last good version.", "total_cost_usd": '"${DEMO_STANDIN_COST:-0}"', "usage": {"input_tokens": 0, "output_tokens": 0}}'
