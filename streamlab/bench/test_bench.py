"""Tests for the benchmark scripts: python -m unittest discover -s bench"""
import json
import tempfile
import unittest
from pathlib import Path

import plot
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
        self.assertAlmostEqual(sm["probe_p95_ms"], 69)  # the same p95 as plot.py


CSV_HEAD = "t_s,tier,kbps,fps,stalls,stall_ms,loss_pct,rtt_ms,probe_ms,probes_lost\n"


class PlotTest(unittest.TestCase):
    def test_percentile(self):
        self.assertIsNone(plot.percentile([], 95))
        self.assertEqual(plot.percentile([7], 95), 7)
        self.assertEqual(plot.percentile([5, 1, 3, 2, 4], 50), 3)
        self.assertAlmostEqual(plot.percentile([1, 2, 3, 4, 5], 95), 4.8)

    def test_summarize_run(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "loss3_adaptive.csv"
            path.write_text(CSV_HEAD + "1,T4,6000,60,0,0,0,10,50,0\n2,T4,5000,58,1,300,2,12,,1\n"
                            "3,T2,2000,30,1,200,4,20,70,0\n4,T2,2000,30,0,0,0,30,60,0\n")
            rows = plot.read_rows(path)
        self.assertIsNone(rows[1]["probe_ms"])
        sm = plot.summarize_run(rows)
        self.assertEqual(sm["seconds"], 4)
        self.assertAlmostEqual(sm["kbps"], 3750)
        self.assertAlmostEqual(sm["stall_pct"], 12.5)  # 0.5s of 4s
        self.assertEqual((sm["stalls"], sm["probes"], sm["probes_lost"]), (2, 3, 1))
        self.assertEqual((sm["loss_pct"], sm["rtt_ms"]), (1.5, 16))
        self.assertEqual((sm["probe_p50_ms"], sm["tiers"]), (60, "T4 > T2"))

    def test_load_and_reductions(self):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            (d / "s.json").write_text(json.dumps({"seconds": 4, "modes": ["fixed:high", "adaptive"], "scenarios": [
                {"name": "clean"}, {"name": "loss8"}, {"name": "rtt100"}]}))
            stalled = lambda ms: CSV_HEAD + "".join(f"{i},T4,6000,60,1,{ms},0,10,50,0\n" for i in (1, 2))
            (d / "clean_fixed-high.csv").write_text(stalled(0))
            (d / "clean_adaptive.csv").write_text(stalled(0))
            (d / "loss8_adaptive.csv").write_text(stalled(100))  # written first, listed second
            (d / "loss8_fixed-high.csv").write_text(stalled(400))
            runs = plot.load(d, d / "s.json")
            red = plot.write_summary(runs, d)
            summary = (d / "summary.md").read_text()
        self.assertEqual([(s["name"], m) for s, m, _, _ in runs],
                         [("clean", "fixed:high"), ("clean", "adaptive"), ("loss8", "fixed:high"), ("loss8", "adaptive")])
        self.assertEqual(red, {"loss8": 75})  # 40% stalled -> 10%; clean had nothing to reduce
        self.assertIn("- loss8: 75% less", summary)
        self.assertIn("- clean: no stalls with fixed T4", summary)


if __name__ == "__main__":
    unittest.main()
