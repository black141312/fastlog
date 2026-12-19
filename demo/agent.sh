#!/bin/bash
# MAINTAIN_AGENT for the demo: Claude Code (Windows install, started from WSL) on the incident file, prompt on stdin.
# Each run costs money.
CLAUDE=${DEMO_CLAUDE:-/mnt/c/Users/ADMIN/AppData/Local/Microsoft/WinGet/Links/claude.exe}
{ cat "$1"; echo; echo "Run the tests with: python -m unittest discover -s test -t ."; } |
  "$CLAUDE" -p --allowedTools "Read,Edit,Write,Glob,Grep,Bash(git:*),Bash(python:*)" --max-turns 60 --output-format json   # JSON: the maintainer reads the answer and what the run cost from it
