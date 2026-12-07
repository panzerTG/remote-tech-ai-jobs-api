"""Unit & optional live-API tests for remote-tech-ai-jobs-api."""

from __future__ import annotations

import os
import unittest

from src.engine import (
    aggregate_jobs,
    classify_remote_scope,
    classify_seniority,
    clean_html_text,
    compute_job_key,
    extract_tech_tags,
    parse_salary_usd,
)


class TestRemoteJobsUnit(unittest.TestCase):
    def test_clean_html(self):
        out = clean_html_text("<p>Hello&nbsp;<b>AI</b><br/>World &amp; Agents</p>")
        self.assertEqual(out, "Hello AI World & Agents")

    def test_job_key_dedupe(self):
        k1 = compute_job_key("Acme Labs, Inc.", "Senior Python Engineer (Remote)")
        k2 = compute_job_key("Acme", "Senior Python Engineer")
        self.assertEqual(k1, k2)

    def test_salary_normalization(self):
        lo, hi, cur = parse_salary_usd(raw_text="Compensation: $180k - $220k base")
        self.assertEqual((lo, hi, cur), (180000, 220000, "USD"))

        lo2, hi2, cur2 = parse_salary_usd(min_val=100000, max_val=120000, currency="EUR", period="year")
        self.assertEqual(cur2, "EUR")
        self.assertGreater(lo2, 100000)
        self.assertGreater(hi2, lo2)

        lo3, hi3, cur3 = parse_salary_usd(min_val=80, max_val=100, currency="USD", period="hour")
        self.assertEqual((lo3, hi3, cur3), (160000, 200000, "USD"))

    def test_classification(self):
        self.assertEqual(classify_seniority("Staff ML Platform Engineer"), "staff_principal")
        self.assertEqual(classify_seniority("Senior Backend Engineer"), "senior")
        self.assertEqual(classify_seniority("Engineering Intern"), "intern")
        self.assertEqual(classify_remote_scope("Anywhere in the world"), "worldwide")
        self.assertEqual(classify_remote_scope("Remote"), "unspecified")
        self.assertEqual(classify_remote_scope(""), "unspecified")
        self.assertEqual(classify_remote_scope("United States (Remote)"), "us")
        self.assertEqual(classify_remote_scope("Berlin, Germany"), "eu")

    def test_tech_tags(self):
        tags = extract_tech_tags(
            "Senior AI Agent Engineer",
            ["Python", "LLM"],
            "We build MCP tools with FastAPI, PyTorch, Postgres, and Kubernetes on AWS.",
        )
        for expected in ("python", "llm", "mcp", "fastapi", "pytorch", "postgres", "kubernetes", "aws", "ai-agents"):
            self.assertIn(expected, tags)


@unittest.skipUnless(os.environ.get("RUN_LIVE_TESTS") == "1", "Set RUN_LIVE_TESTS=1 to hit public job APIs")
class TestRemoteJobsLive(unittest.TestCase):
    def test_aggregate_all_default_sources(self):
        jobs, keys, meta = aggregate_jobs(
            sources=[
                "jobicy",
                "arbeitnow",
                "remoteok",
                "weworkremotely",
                "hn_hiring",
                "greenhouse",
                "ashby",
            ],
            per_source_limit=25,
            max_items=50,
            published_within_days=30,
            remote_only=False,
        )
        print("LIVE SOURCE COUNTS:", meta["sourceRawCounts"])
        print("LIVE SOURCE ERRORS:", meta["sourceErrors"])
        self.assertGreater(meta["totalRawFetched"], 50)
        self.assertGreaterEqual(len(jobs), 20)
        self.assertEqual(len(set(j["jobKey"] for j in jobs)), len(jobs))
        # At least 5 of the 7 live boards should respond with rows
        healthy = sum(1 for c in meta["sourceRawCounts"].values() if c > 0)
        self.assertGreaterEqual(healthy, 5)
        # Delta check: run two boards, feed emitted keys back, confirm 0 repeats
        batch1, _, _ = aggregate_jobs(
            sources=["jobicy", "arbeitnow"],
            per_source_limit=15,
            max_items=50,
            published_within_days=30,
            remote_only=False,
        )
        self.assertGreater(len(batch1), 0)
        batch2, _, _ = aggregate_jobs(
            sources=["jobicy", "arbeitnow"],
            per_source_limit=15,
            max_items=50,
            published_within_days=30,
            remote_only=False,
            seen_keys={j["jobKey"] for j in batch1},
        )
        self.assertEqual(len(batch2), 0)


if __name__ == "__main__":
    unittest.main()
