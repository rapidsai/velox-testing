# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lib.formatting import format_failure_reply
from lib.sources import link_analysis, source_links


class SourceTests(unittest.TestCase):
    def setUp(self):
        self.sha = "a" * 40
        self.resolve = f"VELOX_REPO: example/velox\nVelox SHA: {self.sha} (short: aaaaaaa)"
        self.log = "/workspace/velox/velox/exec/tests/TaskTest.cpp:3963: Failure"
        self.url = f"https://github.com/example/velox/blob/{self.sha}/velox/exec/tests/TaskTest.cpp#L3963"

    def test_observed_locations_use_recorded_repository_and_commit(self):
        links = source_links(self.resolve, self.log)
        for key in ("TaskTest.cpp:3963", "velox/exec/tests/TaskTest.cpp:3963", self.log.removesuffix(": Failure")):
            self.assertEqual(links[key], self.url)

    def test_missing_or_conflicting_provenance_does_not_guess(self):
        self.assertEqual(source_links("", self.log), {})
        self.assertEqual(source_links(self.resolve.replace(self.sha, "main"), self.log), {})
        self.assertEqual(source_links(self.resolve + "\nVELOX_REPO: another/fork", self.log), {})
        self.assertEqual(source_links(self.resolve, "/workspace/velox/../secret.cpp:10"), {})

    def test_duplicate_basename_is_not_linked_to_arbitrary_file(self):
        links = source_links(self.resolve, self.log + "\n/workspace/velox/other/TaskTest.cpp:3963: Failure")
        self.assertNotIn("TaskTest.cpp:3963", links)
        self.assertIn("velox/exec/tests/TaskTest.cpp:3963", links)

    def test_prose_escapes_mentions_preserves_code_and_links_known_locations(self):
        text = "`TaskTest.barrierAfterNoMoreSplits` fails at `TaskTest.cpp:3963`; <@U123> & TaskTest.cpp:9999"
        rendered = link_analysis(text, source_links(self.resolve, self.log))
        self.assertIn("`TaskTest.barrierAfterNoMoreSplits`", rendered)
        self.assertIn(f"<{self.url}|TaskTest.cpp:3963>", rendered)
        self.assertNotIn("`<https:", rendered)
        self.assertIn("&lt;@U123&gt; &amp; TaskTest.cpp:9999", rendered)

    def test_source_links_are_outside_evidence_code_fences(self):
        reply = format_failure_reply(
            1,
            "`TaskTest.barrierAfterNoMoreSplits` fails",
            [],
            [(self.log, "See `TaskTest.cpp:3963`.", "Inspect `task->requestBarrier()`.")],
            "",
            "",
            True,
            True,
            source_links(self.resolve, self.log),
        )
        self.assertIn(f"*Explanation:* See <{self.url}|TaskTest.cpp:3963>.", reply)
        self.assertIn(f"*Source:*\n• <{self.url}|TaskTest.cpp:3963>", reply)
        self.assertNotIn("https://", reply.split("```")[1])
        self.assertIn("`task-&gt;requestBarrier()`", reply)


if __name__ == "__main__":
    unittest.main()
