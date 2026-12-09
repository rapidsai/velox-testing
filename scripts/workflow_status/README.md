# Nightly status reports

The nightly status workflow posts one concise summary per run: workflow result,
duration, pass counts, a run link, and an index of concise failure descriptions.
Each failure group gets a reply with the same title, an Explanation, Evidence,
and links to all affected Jobs. Suggested
fixes and related issues follow those core fields. The first ten groups appear
in the channel index; every group is included in the thread. Successful runs
post only a summary. Full job tables remain in the console and full report artifact.

Analysis uses inline code for identifiers and test names. Source references found
in job logs link to the repository and commit recorded by that variant's
`resolve-commits` job. References inside evidence blocks are listed as clickable
source links below the analysis. Missing or ambiguous provenance leaves a
reference unlinked, rather than guessing a repository or using the latest code.

## Slack setup

1. Give the notifier Slack app the `chat:write` bot scope, reinstall it if the
   scope changed, and invite it to `#swrapids-velox-cudf-nightly` (`C09KKD896EQ`).
2. Store its bot token as the repository Actions secret `SLACK_BOT_TOKEN`.
3. Set the repository Actions variable `SLACK_CHANNEL_ID` to `C09KKD896EQ`.
   Both nightly reports read their destination from this variable.

The sender uses `chat.postMessage` and the returned parent timestamp for all
replies. See [Slack's API documentation](https://docs.slack.dev/reference/methods/chat.postMessage/).
It disables link previews, splits replies at Slack's 50-block message limit,
paces messages, and honors rate-limit responses. Delivery errors fail the step;
the sender does not fall back after a partially delivered thread.

Until the bot token is configured, the existing `SLACK_WEBHOOK_NIGHTLY_STATUS_URL`
secret sends only the concise summary. The run link provides access to job details,
and full reports remain in the `nightly-reports` artifact. Incoming webhooks
[do not return a message timestamp](https://docs.slack.dev/messaging/sending-messages-using-incoming-webhooks/#posting-your-message-as-a-reply-in-a-thread),
so the existing webhook alone cannot create a new parent and its replies.

## Local use

```bash
python3 scripts/workflow_status/workflow_status.py --run-id RUN_ID \
  --repo rapidsai/velox-testing --output full-report.json \
  --slack-report slack-thread.json

# Set SLACK_BOT_TOKEN and SLACK_CHANNEL_ID in the environment first.
python3 scripts/workflow_status/lib/slack.py slack-thread.json
```

`--output` retains the original full Block Kit report format. `--slack-report`
exports a JSON object with a `parent` payload and a `replies` list, for artifact
inspection or deferred delivery. `--slack` sends this same report directly using
`SLACK_BOT_TOKEN` and `SLACK_CHANNEL_ID`, or sends the summary through
`SLACK_WEBHOOK_URL` when no bot token is available. Plain console output remains
the full report.

Run the offline regression suite with:

```bash
python3 -m unittest discover -s scripts/workflow_status/tests
```
