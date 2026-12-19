# Live demo on one laptop

`bash demo/run.sh` (inside WSL, from the repo root) runs the whole loop in about three minutes: a small
shipment-tracking service (made-up data, `demo/service/`) with steady traffic, a bad deploy, fastlog noticing the new error, a coding agent fixing it, a pull
request on GitHub, two Slack messages, then merge, restart and no more errors. It stops at each step until you
press Enter. The comment at the top of `run.sh` lists the settings.

- `DEMO_REHEARSE=1 bash demo/run.sh` rehearses everything but the model and GitHub, at no cost.
- The real run uses Claude Code (each run costs money), your `gh` login, and the repo named in `DEMO_GITHUB`.
  That repo needs a tag `demo-base` on a commit where the service is healthy; every run resets `main` to it
  with a forced push and closes the repo's open pull requests. Use a repo that exists only for the demo.
- Slack: put an incoming-webhook address in `slack-webhook.txt` in `DEMO_HOME`. Without the file no message is sent.
- What to say while waiting: the fix is written from the log lines alone, and the review of the pull request is
  part of the product. In one of our earlier runs the agent hid a crash instead of fixing its cause.

## Live mode

`DEMO_LIVE=1 DEMO_AUTO=1 bash demo/run.sh` stays up until Ctrl-C. Logs keep flowing; tick **Live** on the site's Search
tab to watch them. Enter deploys a bad change (`2` then Enter for the other one), and a fix merged to `main` is deployed
by itself within a few seconds. Add `DEMO_REHEARSE=1 DEMO_NO_SLACK=1` to practise without a model or Slack.

The site's **Costs** tab shows the log volume and each fix attempt with what it cost, priced with example rates
(`DEMO_PRICE_GB`, `DEMO_PRICE_MONTH`, `DEMO_HOSTING_COST`; they are not a price list). A real run reports the agent's
own cost; in a rehearsal set `DEMO_STANDIN_COST=0.42` to give the stand-in a made-up one.
