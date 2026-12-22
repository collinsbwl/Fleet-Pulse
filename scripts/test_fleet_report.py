import io
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone

from fleet_report import report, summarize


START = datetime(2026, 12, 21, 12, 0, 0, 123456, tzinfo=timezone.utc)
ID = "nyc-12-v-00001"


def summary(seconds, cars=1):
    return dict(run_id="nyc-12", seed=38, vehicles=cars, ticks=seconds,
                expected_ticks=seconds, sent=seconds * cars, failed=0,
                start_utc=START.isoformat(),
                end_utc_exclusive=(START + timedelta(seconds=seconds)).isoformat())


def reading(tick, state="idle", battery=80, vehicle=ID, delay=100, speed=None, lat=None):
    # Move north each second unless a test pins the coordinates.
    speed = (0 if state == "idle" else 30) if speed is None else speed
    lat = 40.7 + tick / 10000 if lat is None else lat
    return dict(vehicle_id=vehicle, event_ts=(START + timedelta(seconds=tick)).isoformat(),
                ride_state=state, speed_kph=str(speed), lat=str(lat), lon="-74",
                battery_pct=str(battery), delay_ms=str(delay))


def render(run, rows):
    output = io.StringIO()
    with redirect_stdout(output):
        report(run, *summarize(run, rows))
    return output.getvalue()


class FleetReportTests(unittest.TestCase):
    def test_one_kilometre(self):
        # 30 km/h for 120 seconds, one quarter of the drive to pickup.
        rows = [reading(i, "to_pickup" if i < 30 else "occupied", 80 - i / 240)
                for i in range(120)]
        rows.append(reading(120, "idle", 79.5))
        cars, delay = summarize(summary(121), rows)
        car = cars[ID]
        self.assertAlmostEqual(car.empty_km, 0.25)
        self.assertAlmostEqual(car.occupied_km, 0.75)
        self.assertAlmostEqual(car.battery_rate, 0.5)
        self.assertEqual(car.occupied, 90)
        self.assertEqual(delay, 12100)

    def test_idle_and_absent(self):
        text = render(summary(2, cars=2), [reading(0), reading(1)])
        self.assertIn("Cars 1/2", text)
        self.assertIn("Missing vehicle-seconds 2", text)
        self.assertIn("Utilization 0.00%", text)
        self.assertEqual(text.count("N/A"), 2)
        self.assertIn("v-00002", text)

    def test_gap_does_not_bridge_battery_or_extend_ride(self):
        rows = [reading(0, "occupied"), reading(2, "to_pickup", 70),
                reading(3, "idle", 70 - 1 / 240)]
        run = summary(4)
        cars, _ = summarize(run, rows)
        car = cars[ID]
        self.assertAlmostEqual(car.battery_rate, 0.5)
        self.assertAlmostEqual(car.occupied_km, 30 / 3600)
        text = render(run, rows)
        self.assertIn("Missing vehicle-seconds 1", text)
        self.assertIn("Utilization 33.33%", text)
        self.assertLess(text.index("WARNING"), text.index("Utilization"))

    def test_last_tick_and_delivery_order(self):
        rows = [reading(0, delay=3000), reading(1, "occupied", delay=100)]
        text = render(summary(2), rows)
        self.assertIn("Utilization 50.00%", text)
        self.assertIn("1550.0 ms", text)
        self.assertIn("N/A", text)  # no battery sample after the last tick

    def test_no_data(self):
        text = render(summary(5), [])
        self.assertIn("Missing vehicle-seconds 5", text)
        self.assertIn("Utilization N/A", text)

    def test_truncated_replay(self):
        run = summary(1)
        run["expected_ticks"] = 5
        self.assertIn("Missing vehicle-seconds 4", render(run, [reading(0)]))

    def test_reject_unexpected_samples(self):
        for case, rows in {
            "other run": [reading(0, vehicle="nyc-123-v-00001")],
            "wrong car": [reading(0, vehicle="nyc-12-v-00002")],
            "duplicate": [reading(0), reading(0)],
            "unordered": [reading(1), reading(0)],
            "end excluded": [reading(2)],
            "between ticks": [reading(0.5)],
            "bad state": [reading(0, "unknown")],
            "bad latitude": [reading(0, lat="nan")],
        }.items():
            with self.subTest(case=case), self.assertRaises(ValueError):
                summarize(summary(2), rows)

    def test_signals(self):
        def drive(seconds, rate=0.5, speed=30, freeze=None, gap=()):
            """Drive for some seconds. freeze is a (first, last) tick range."""
            rows = []
            for i in range(seconds + 1):
                if i in gap:
                    continue
                pinned = freeze and freeze[0] <= i <= freeze[1]
                rows.append(reading(i, "occupied", 80 - i * rate * speed / 3600, speed=speed,
                                    lat=40.7 + (freeze[0] if pinned else i) / 10000))
            return rows

        gps, drain = "frozen GPS", "battery drain"
        for name, rows, want, status in [
            ("healthy", drive(120), [], ("ok", "ok")),
            ("parked", [reading(i, lat=40.7) for i in range(200)], [], ("insufficient", "insufficient")),
            ("frozen 9 s", drive(30, freeze=(5, 14)), [], ("ok", "insufficient")),
            ("frozen 10 s", drive(30, freeze=(5, 15)), [(gps, 5, 15)], ("FLAG", "insufficient")),
            ("one flag per freeze", drive(60, freeze=(5, 45)), [(gps, 5, 45)], ("FLAG", "insufficient")),
            ("frozen at 10 km/h", drive(30, speed=10, freeze=(0, 30)), [], ("insufficient", "insufficient")),
            ("frozen above 10 km/h", drive(10, speed=10.1, freeze=(0, 10)), [(gps, 0, 10)], ("FLAG", "insufficient")),
            ("gap splits freeze", drive(15, freeze=(0, 15), gap=(8,)), [], ("insufficient", "insufficient")),
            ("drain under 1 km", drive(119, rate=1), [], ("ok", "insufficient")),
            ("drain at 1 km", drive(120, rate=1), [(drain, 0, 120)], ("ok", "FLAG")),
            ("drain at limit", drive(120, rate=0.75), [], ("ok", "ok")),
            ("drain over limit", drive(120, rate=0.76), [(drain, 0, 120)], ("ok", "FLAG")),
            ("gap splits drive", drive(130, rate=1, gap=(90,)), [], ("ok", "insufficient")),
            ("both", drive(130, rate=1, freeze=(20, 40)), [(gps, 20, 40), (drain, 0, 130)], ("FLAG", "FLAG")),
        ]:
            with self.subTest(name):
                signals = summarize(summary(200), rows)[0][ID].signals
                self.assertEqual([(f.kind, f.start, f.end) for f in signals.flags], want)
                self.assertEqual((signals.status(gps), signals.status(drain)), status)

    def test_stop_splits_drive(self):
        # Two 0.5 km trips with a stop between them never reach 1 km together.
        rows = [reading(i, "idle" if i == 60 else "occupied", 80 - i / 120) for i in range(121)]
        signals = summarize(summary(121), rows)[0][ID].signals
        self.assertEqual((signals.flags, signals.status("battery drain")), ([], "insufficient"))

    def test_flag_evidence_is_printed(self):
        text = render(summary(121), [reading(i, "occupied", 80 - i / 120, lat=40.7) for i in range(121)])
        self.assertIn(f"FLAG frozen GPS   {ID}   12:00:00 to 12:02:00 UTC   "
                      "120 s at 40.70000, -74.00000 while speed implies 1.000 km", text)
        self.assertIn(f"FLAG battery drain   {ID}   12:00:00 to 12:02:00 UTC   "
                      "1.000 pp/km over 1.000 km (80.00% to 79.00%)", text)
