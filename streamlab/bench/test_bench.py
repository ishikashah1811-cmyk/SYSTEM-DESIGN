"""Tests for the benchmark scripts: python -m unittest discover -s bench"""
import json
import tempfile
import unittest
from pathlib import Path

import run_benchmark as rb

HERE = Path(__file__).resolve().parent


class RunBenchmarkTest(unittest.TestCase):
    def test_the_scenarios_file_is_valid(self):
        cfg = rb.load_scenarios(HERE / "scenarios.json")
        names = [s["name"] for s in cfg["scenarios"]]
        self.assertIn("loss3", names)
        self.assertEqual(cfg["modes"], ["fixed:high", "adaptive"])

    def test_bad_names_are_refused(self):
        for bad in ("loss_3", "", "a b", "x/y"):
            with tempfile.TemporaryDirectory() as d:
                path = Path(d) / "s.json"
                path.write_text(json.dumps({"seconds": 1, "modes": ["adaptive"], "scenarios": [{"name": bad}]}))
                with self.assertRaises(ValueError, msg=bad):
                    rb.load_scenarios(path)

    def test_names_and_settings(self):
        s = {"name": "loss3-rtt100", "loss_pct": 3, "rtt_ms": 100}
        self.assertEqual(rb.run_name(s, "fixed:high"), "loss3-rtt100_fixed-high")
        self.assertEqual(rb.netsim_setting(s), {"loss": 3, "delay": "100ms", "rate": 0})
        steps = rb.clumsy_steps(s)
        self.assertTrue(steps[0].startswith("Lag: on, Delay 50 ms"))
        self.assertEqual(steps[1], "Drop: on, Chance 3%")
        self.assertEqual(rb.clumsy_steps({"name": "bw3", "rate_kbps": 3000}), ["Bandwidth: on, Limit 375 KB/s"])
        self.assertIn("stop Clumsy", rb.clumsy_steps({"name": "clean"})[0])

    def test_summarize(self):
        text = ("t_s,tier,kbps,stalls,stall_ms,probe_ms\n"
                "1,T4,6000,0,0,50\n2,T4,5000,1,300,\n3,T2,2000,1,200,70\n4,T2,2000,0,0,60\n")
        sm = rb.summarize(text)
        self.assertEqual(sm["rows"], 4)
        self.assertAlmostEqual(sm["kbps"], 3750)
        self.assertEqual((sm["stalls"], sm["stall_s"], sm["stall_pct"]), (2, 0.5, 12.5))
        self.assertEqual(sm["tiers"], ["T4", "T2"])
        self.assertGreater(sm["probe_p95_ms"], 60)


if __name__ == "__main__":
    unittest.main()
