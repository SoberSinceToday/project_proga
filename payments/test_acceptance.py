"""Test the two-shop acceptance CLI workflow without contacting YooKassa."""

import json
import tempfile
import unittest
from pathlib import Path

from .acceptance import run, scenarios
from .test_payments import MCPDouble


class AcceptanceTests(unittest.IsolatedAsyncioTestCase):
    """Ensure the runner reports isolated checkouts and can resume the same orders."""

    async def test_report_and_resume(self) -> None:
        """Simulate both payments, then rerun and verify that nothing is charged again."""
        fake = MCPDouble()
        pair = scenarios("1001", "2002")
        prompts = []

        async def paid(label: str, url: str) -> None:
            """Simulate manual completion in the corresponding test shop."""
            self.assertTrue(url.startswith("https://"))
            prompts.append(label)
            shop = next(item.shop_id for item in pair if item.label == label)
            (matching,) = [row for (sid, _), row in fake.rows.items() if sid == shop]
            matching["status"] = "succeeded"

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            result = await run(path, pair, fake, paid, mode="simulation")
            self.assertEqual(result["mode"], "simulation")
            self.assertEqual(result["result"], "passed")
            self.assertEqual(prompts, ["business-a", "business-b"])
            self.assertEqual(
                {row["amount"] for row in result["stores"]}, {"100.00", "200.00"}
            )
            for item in result["stores"]:
                self.assertTrue(item["other_business_access_denied"])
                self.assertTrue(item["same_certificate_on_retry"])
                for key in ("order_id", "payment_id", "call_id", "trace_id"):
                    self.assertTrue(item[key])
            raw = (path / "report.json").read_text(encoding="utf-8")
            self.assertEqual(json.loads(raw), result)
            self.assertNotIn("https://", raw)
            self.assertNotIn("payment_url", raw)

            first_ids = [item["order_id"] for item in result["stores"]]
            resumed = await run(path, pair, fake, paid, mode="simulation")
            self.assertEqual(resumed["result"], "passed")
            self.assertEqual(
                [item["order_id"] for item in resumed["stores"]], first_ids
            )
            self.assertEqual(fake.creates, 2)
            self.assertEqual(len(prompts), 2)
