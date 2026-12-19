# Live demo on one laptop

`bash demo/run.sh` (inside WSL, from the repo root) runs the whole loop in about three minutes: a small shop
service with steady traffic, a bad deploy, fastlog noticing the new error, a coding agent fixing it, a pull
request on GitHub, two Slack messages, then merge, restart and no more errors. It stops at each step until you
press Enter. The comment at the top of `run.sh` lists the settings.

- `DEMO_REHEARSE=1 bash demo/run.sh` rehearses everything but the model and GitHub, at no cost.
- The real run uses Claude Code (each run costs money), your `gh` login, and the repo named in `DEMO_GITHUB`.
  That repo needs a tag `demo-base` on a commit where the service is healthy; every run resets `main` to it
  with a forced push and closes the repo's open pull requests. Use a repo that exists only for the demo.
- Slack: put an incoming-webhook address in `slack-webhook.txt` in `DEMO_HOME`. Without the file no message is sent.
- What to say while waiting: the fix is written from the log lines alone, and the review of the pull request is
  part of the product. In one of our earlier runs the agent hid a crash instead of fixing its cause.
