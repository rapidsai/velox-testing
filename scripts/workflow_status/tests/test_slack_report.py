# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import contextlib
import io
import json
import sys
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import workflow_status
from lib.ai import TokenTracker, analyze_block
from lib.config import Config
from lib.formatting import build_run_summary, format_failure_reply
from lib.slack import _post_message, build_report, send_report


def job(name, conclusion="success", status="completed"):
    return {"name": name, "conclusion": conclusion, "status": status, "databaseId": 123}


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.run = {
            "workflowName": "velox-nightly",
            "url": "https://github.com/rapidsai/velox-testing/actions/runs/1",
            "status": "completed",
            "conclusion": "failure",
            "number": 322,
            "startedAt": "2026-11-30T05:00:00Z",
            "updatedAt": "2026-11-30T07:33:25Z",
        }

    def test_success_summary_uses_native_slack_link_and_two_lines(self):
        run_url = "https://github.com/rapidsai/velox-testing/actions/runs/48233449273"
        run = {
            **self.run,
            "url": run_url,
            "databaseId": 48233449273,
            "conclusion": "success",
            "startedAt": "2026-12-09T05:00:00Z",
            "updatedAt": "2026-12-09T08:35:50Z",
        }
        summary = build_run_summary(run, [job("passed") for _ in range(37)], [])
        self.assertEqual(
            summary,
            f"velox-nightly <{run_url}|run 48233449273> succeeded in 3h 35m 50s.\n🟩 Pass: 37/37 (100%)",
        )
        section = build_report(summary, [])["parent"]["blocks"][0]["text"]
        self.assertEqual(section, {"type": "mrkdwn", "text": summary})
        self.assertNotIn("[run ", section["text"])
        self.assertNotIn("Details:", section["text"])

    def test_summary_bounds_failure_index_and_counts_states(self):
        groups = [[job("failed " + "x" * 500, "failure")] for _ in range(12)]
        jobs = [group[0] for group in groups] + [
            job("passed"),
            job("skipped", "skipped"),
            job("waiting", None, "queued"),
            job("cancelled", "cancelled"),
            job("timeout", "timed_out"),
        ]
        summary = build_run_summary(self.run, jobs, groups)
        for expected in ("12 failure", "Pass: 1/17 (6%)", "1 skipped", "1 in progress", "1 cancelled", "1 timed_out"):
            self.assertIn(expected, summary)
        self.assertIn("2 more groups", summary)
        self.assertLess(len(summary), 3000)
        self.assertNotIn("```", summary)

    def test_summary_and_reply_reuse_title_and_link_all_jobs(self):
        jobs = [job("cpu amd64", "failure"), {**job("cpu arm64", "failure"), "databaseId": 456}]
        title = "SharedArbitration concurrent test crashes with SIGSEGV"
        summary = build_run_summary(self.run, jobs, [jobs], [title])
        self.assertIn(f"velox-nightly <{self.run['url']}|run 1> failed in 2h 33m 25s.", summary)
        self.assertIn("🟥 Pass: 0/2 (0%)", summary)
        self.assertIn("AI failure analysis — workflow run #322", summary)
        self.assertIn("1 failure group covering 2 failed jobs.", summary)
        self.assertIn(f"1. {title} · 2 jobs", summary)
        reply = format_failure_reply(
            1, title, jobs, [("SIGSEGV", "The test crashed.", "Run ASAN.")], "", self.run["url"], True, True
        )
        self.assertIn(f"*1. {title}* — 2 jobs", reply)
        self.assertLess(reply.index("*Explanation:*"), reply.index("*Evidence:*"))
        self.assertLess(reply.index("*Evidence:*"), reply.index("*Jobs:*"))
        for job_id in (123, 456):
            self.assertIn(f"/job/{job_id}|", reply)

    @patch(
        "lib.ai._analyze_with_claude",
        return_value="TITLE:SharedArbitration crashes\nSTACKTRACE:SIGSEGV\nEND_STACKTRACE\nCAUSE:Test crashes\nFIX:Run ASAN",
    )
    def test_ai_returns_concise_failure_title(self, analyze):
        self.assertEqual(
            analyze_block("log", "job", "nightly", "", Config(), TokenTracker()),
            ("SIGSEGV", "Test crashes", "Run ASAN", "SharedArbitration crashes"),
        )

    def test_group_analysis_carries_ai_title_into_reply(self):
        with (
            patch.object(workflow_status, "extract_relevant_failures", return_value="SIGSEGV"),
            patch.object(workflow_status, "filter_log_for_job", return_value="SIGSEGV"),
            patch.object(workflow_status, "find_related_github_items", return_value=""),
            patch.object(
                workflow_status,
                "analyze_block",
                return_value=("SIGSEGV", "Test crashed", "Run ASAN", "Concurrent test crashes"),
            ),
        ):
            _, reply, title = workflow_status._process_failed_job(
                job("cpu", "failure"),
                1,
                "log",
                self.run["url"],
                "nightly",
                Config(),
                TokenTracker(),
                [job("cpu", "failure")],
            )
        self.assertEqual(title, "Concurrent test crashes")
        self.assertIn("*1. Concurrent test crashes* — 1 job", reply)
        self.assertIn("*Evidence:*", reply)

    def test_failure_reply_escapes_analysis_and_preserves_job_links(self):
        reply = format_failure_reply(
            1,
            "Failure <title> & details",
            [job("test <T> & output", "failure")],
            [("```\nvector<T> & value > 0\n```", "Reject <@U123> & <!channel>", "Use <memory> & retry > once")],
            "",
            self.run["url"],
            True,
            True,
        )
        self.assertIn("*Explanation:* Reject &lt;@U123&gt; &amp; &lt;!channel&gt;", reply)
        self.assertIn("```\nvector&lt;T&gt; &amp; value &gt; 0\n```", reply)
        self.assertIn("*Suggested fix / investigation:* Use &lt;memory&gt; &amp; retry &gt; once", reply)
        self.assertIn(f"<{self.run['url']}/job/123|test &lt;T&gt; &amp; output>", reply)
        self.assertNotIn("<@U123>", reply)
        self.assertNotIn("<!channel>", reply)

    def test_large_details_respect_block_limits_without_losing_content(self):
        details = "\n---\n".join(f"section {i}\n```\n{'x' * 8000}\n```" for i in range(100))
        report = build_report("short summary", [details])
        self.assertEqual(report["parent"]["text"], "short summary")
        self.assertGreater(len(report["replies"]), 1)
        texts = []
        for reply in report["replies"]:
            self.assertLessEqual(len(reply["blocks"]), 50)
            for block in reply["blocks"]:
                if block["type"] == "section":
                    text = block["text"]["text"]
                    texts.append(text)
                    self.assertLessEqual(len(text), 3000)
                    self.assertEqual(text.count("```") % 2, 0)
        for i in range(100):
            self.assertIn(f"section {i}", texts)

    @patch("lib.slack.time.sleep")
    @patch("lib.slack._post_message", side_effect=["123.456", "124.456", "125.456"])
    def test_replies_share_parent_and_do_not_broadcast(self, post, sleep):
        report = build_report("summary", ["job table", "failure evidence"])
        self.assertTrue(send_report(report, "token", "C123"))
        self.assertNotIn("thread_ts", post.call_args_list[0].args[0])
        for call in post.call_args_list[1:]:
            self.assertEqual(call.args[0]["thread_ts"], "123.456")
            self.assertEqual(call.args[0]["channel"], "C123")
            self.assertNotIn("reply_broadcast", call.args[0])
        self.assertEqual(sleep.call_count, 2)

    @patch("lib.slack.send_webhook", return_value=True)
    def test_webhook_fallback_only_sends_summary(self, webhook):
        report = build_report("summary", ["long details"])
        self.assertTrue(send_report(report, webhook_url="https://example.invalid"))
        webhook.assert_called_once_with(report["parent"], "https://example.invalid")

    @patch("lib.slack._post_message", side_effect=RuntimeError("invalid_auth"))
    @patch("lib.slack.send_webhook")
    def test_api_failure_does_not_fall_back(self, webhook, post):
        self.assertFalse(send_report(build_report("summary", []), "token", "C123", "webhook"))
        webhook.assert_not_called()

    @patch("lib.slack.time.sleep")
    @patch("lib.slack._post_message", side_effect=["123.456", RuntimeError("channel_not_found")])
    @patch("lib.slack.send_webhook")
    def test_partial_delivery_stops_without_posting_another_parent(self, webhook, post, sleep):
        report = build_report("summary", ["first detail", "second detail"])
        self.assertFalse(send_report(report, "token", "C123", "webhook"))
        self.assertEqual(post.call_count, 2)
        webhook.assert_not_called()

    @patch("lib.slack._post_message")
    def test_missing_channel_fails_before_posting(self, post):
        self.assertFalse(send_report(build_report("summary", []), "token"))
        post.assert_not_called()

    @patch("lib.slack.urllib.request.urlopen")
    def test_api_error_response_is_not_success(self, urlopen):
        urlopen.return_value.__enter__.return_value = io.BytesIO(b'{"ok": false, "error": "not_in_channel"}')
        with self.assertRaisesRegex(RuntimeError, "not_in_channel"):
            _post_message({"text": "summary"}, "token")

    @patch("lib.slack.time.sleep")
    @patch("lib.slack.urllib.request.urlopen")
    def test_rate_limit_retry_uses_retry_after(self, urlopen, sleep):
        response = Mock()
        response.__enter__ = Mock(return_value=io.BytesIO(b'{"ok": true, "ts": "123.456"}'))
        response.__exit__ = Mock(return_value=False)
        urlopen.side_effect = [
            urllib.error.HTTPError(
                "https://slack.com/api/chat.postMessage", 429, "rate limited", {"Retry-After": "2"}, None
            ),
            response,
        ]
        self.assertEqual(_post_message({"text": "summary"}, "token"), "123.456")
        sleep.assert_called_once_with(2)

    def test_main_uses_matching_variant_resolver_for_source_links(self):
        failed = job("pinned / velox-test / cpu", "failure")
        resolver = {**job("pinned / resolve-commits"), "databaseId": 456}
        upstream = {**job("upstream / resolve-commits"), "databaseId": 789}
        config = Config(run_id=1, repo="example/testing", analyze_cause=False, print_logs=True)
        raw_log = f"{failed['name']}\tRun tests\t/workspace/velox/velox/exec/tests/TaskTest.cpp:3963: Failure"
        sha = "b" * 40
        with (
            patch.object(workflow_status, "parse_args", return_value=Mock()),
            patch.object(workflow_status, "load_from_args", return_value=config),
            patch.object(workflow_status.shutil, "which", return_value="gh"),
            patch.object(workflow_status, "fetch_run", return_value=self.run),
            patch.object(workflow_status, "fetch_jobs", return_value=[failed, resolver, upstream]),
            patch.object(workflow_status, "fetch_log", return_value=raw_log),
            patch.object(
                workflow_status, "fetch_job_log", return_value=f"VELOX_REPO: example/pinned\nVelox SHA: {sha}"
            ) as fetch,
            patch.object(workflow_status, "_process_failed_job", return_value=("detail", "reply", "title")) as process,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            workflow_status.main()
        fetch.assert_called_once_with(1, 456, config)
        self.assertEqual(
            process.call_args.args[-1]["TaskTest.cpp:3963"],
            f"https://github.com/example/pinned/blob/{sha}/velox/exec/tests/TaskTest.cpp#L3963",
        )

    def test_main_exports_full_and_thread_reports_offline(self):
        for conclusion in ("success", "failure"):
            with self.subTest(conclusion=conclusion), tempfile.TemporaryDirectory() as directory:
                config = Config(
                    run_id=1,
                    repo="rapidsai/velox-testing",
                    analyze_cause=False,
                    output=str(Path(directory) / "full.json"),
                    slack_report=str(Path(directory) / "thread.json"),
                )
                run = {**self.run, "conclusion": conclusion}
                with (
                    patch.object(workflow_status, "parse_args", return_value=Mock()),
                    patch.object(workflow_status, "load_from_args", return_value=config),
                    patch.object(workflow_status.shutil, "which", return_value="gh"),
                    patch.object(workflow_status, "fetch_run", return_value=run),
                    patch.object(workflow_status, "fetch_jobs", return_value=[job("test", conclusion)]),
                    contextlib.redirect_stdout(io.StringIO()),
                ):
                    workflow_status.main()
                full = json.loads(Path(config.output).read_text(encoding="utf-8"))
                thread = json.loads(Path(config.slack_report).read_text(encoding="utf-8"))
                self.assertIn("blocks", full)
                self.assertNotIn("Status Summary", json.dumps(thread["parent"]))
                self.assertEqual(len(thread["replies"]), 1 if conclusion == "failure" else 0)
                if conclusion == "failure":
                    self.assertIn("no logs available", json.dumps(thread["replies"][0]))


if __name__ == "__main__":
    unittest.main()
