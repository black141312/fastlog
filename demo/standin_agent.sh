#!/bin/bash
# Stand-in for the coding agent, for rehearsing the demo without paying for a model: it restores bottle.py from the
# demo-base tag on the incident's fix branch. It finds nothing itself; it only lets the rest of the loop be rehearsed.
iid=$(basename "$1" .md); iid=${iid#incident-}
git.exe checkout -q -b "fix/incident-$iid" && git.exe checkout -q demo-base -- bottle.py &&
  git.exe -c user.name=Stand-in -c user.email=standin@example.com commit -q -m "Fix incident $iid (stand-in agent: restored bottle.py)" || exit 1
echo "## Summary"
echo "Stand-in agent, no model: restored bottle.py to the last good version."
