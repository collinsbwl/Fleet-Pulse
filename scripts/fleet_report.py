"""Summarize the event-ordered CSV from fleet.sql using the T39b run summary."""

import csv
import json
import math
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

# Symptoms in the simulated fleet, not confirmed hardware faults. Keep these in
# step with the dashboard rules in internal/store/fleet.go.
FROZEN_SECONDS = 10
FROZEN_KPH = 10
DRAIN_KM = 1
DRAIN_RATE = 0.75
EPSILON = 1e-9  # Summing 120 steps of 30 km/h can land just under 1 km.


@dataclass
class Flag:
    kind: str
    start: int  # tick of the first reading in the evidence
    end: int
    km: float  # distance implied by reported speed, never by GPS
    detail: str


@dataclass
class Signals:
    """Look for suspicious readings in one car. Any missing second restarts both rules."""

    flags: list = field(default_factory=list)
    gps_checked: bool = False
    longest_km: float = 0
    previous: tuple = None
    fast_since: int = None
    frozen_since: int = None
    frozen_km: float = 0
    frozen_flag: Flag = None
    drive_start: tuple = None
    drive_km: float = 0
    drain_flag: Flag = None

    def add(self, tick, lat, lon, speed, battery):
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise ValueError("invalid coordinates")
        before, self.previous = self.previous, (tick, lat, lon, speed, battery)
        if before is None or tick != before[0] + 1:
            before = None
        self._gps(before, tick, lat, lon, speed)
        self._drain(before, tick, battery)

    def _gps(self, before, tick, lat, lon, speed):
        if before is None or before[3] <= FROZEN_KPH or speed <= FROZEN_KPH:
            self.fast_since = self.frozen_since = self.frozen_flag = None
            return
        if self.fast_since is None:
            self.fast_since = before[0]
        if tick - self.fast_since >= FROZEN_SECONDS:
            self.gps_checked = True
        if before[1:3] != (lat, lon):
            self.frozen_since = self.frozen_flag = None
            return
        if self.frozen_since is None:
            self.frozen_since, self.frozen_km = before[0], 0
        self.frozen_km += before[3] / 3600
        seconds = tick - self.frozen_since
        if seconds >= FROZEN_SECONDS:
            self.frozen_flag = self._flag(self.frozen_flag, Flag(
                "frozen GPS", self.frozen_since, tick, self.frozen_km,
                f"{seconds} s at {lat:.5f}, {lon:.5f} while speed implies {self.frozen_km:.3f} km"))

    def _drain(self, before, tick, battery):
        if before is None or before[3] <= 0:
            self.drive_start = self.drain_flag = None
            return
        if self.drive_start is None:
            self.drive_start, self.drive_km = (before[0], before[4]), 0
        self.drive_km += before[3] / 3600
        self.longest_km = max(self.longest_km, self.drive_km)
        start, charge = self.drive_start
        rate = (charge - battery) / self.drive_km
        if self.drive_km >= DRAIN_KM - EPSILON and rate > DRAIN_RATE + EPSILON:
            self.drain_flag = self._flag(self.drain_flag, Flag(
                "battery drain", start, tick, self.drive_km,
                f"{rate:.3f} pp/km over {self.drive_km:.3f} km ({charge:.2f}% to {battery:.2f}%)"))

    def _flag(self, current, new):
        """Extend one flag while its condition lasts instead of adding one per second."""
        if current is None:
            self.flags.append(new)
            return new
        current.__dict__.update(new.__dict__)
        return current

    def status(self, kind):
        if any(f.kind == kind for f in self.flags):
            return "FLAG"
        enough = self.gps_checked if kind == "frozen GPS" else self.longest_km >= DRAIN_KM - EPSILON
        return "ok" if enough else "insufficient"


@dataclass
class Car:
    signals: Signals = field(default_factory=Signals)
    observed: int = 0
    occupied: int = 0
    empty_km: float = 0
    occupied_km: float = 0
    paired_km: float = 0
    drain: float = 0
    previous_tick: int = -2
    previous_km: float = 0
    previous_battery: float = 0

    def add(self, tick, state, speed, battery):
        if tick <= self.previous_tick:
            raise ValueError("duplicate or out-of-order tick")
        if state not in ("idle", "to_pickup", "occupied"):
            raise ValueError(f"unknown ride state {state!r}")
        if not math.isfinite(speed) or speed < 0 or not 0 <= battery <= 100:
            raise ValueError("invalid speed or battery")

        # Each snapshot describes the next second. A battery change also
        # needs the following snapshot, so never pair across a gap.
        if tick == self.previous_tick + 1 and self.previous_km > 0:
            self.paired_km += self.previous_km
            self.drain += self.previous_battery - battery
        self.observed += 1
        km = speed / 3600
        if state == "occupied":
            self.occupied += 1
            self.occupied_km += km
        elif state == "to_pickup":
            self.empty_km += km
        self.previous_tick = tick
        self.previous_battery = battery
        self.previous_km = km if state != "idle" else 0

    @property
    def battery_rate(self):
        return self.drain / self.paired_km if self.paired_km else None


def summarize(run, rows):
    start = datetime.fromisoformat(run["start_utc"].replace("Z", "+00:00"))
    end = datetime.fromisoformat(run["end_utc_exclusive"].replace("Z", "+00:00"))
    if not 0 <= run["ticks"] <= run["expected_ticks"] or run["vehicles"] < 1:
        raise ValueError("invalid fleet size or tick count")
    if end - start != timedelta(seconds=run["ticks"]):
        raise ValueError("run window does not match tick count")
    cars = {f"{run['run_id']}-v-{i:05d}": Car() for i in range(1, run["vehicles"] + 1)}
    delay_sum = 0
    for row in rows:
        vehicle = row["vehicle_id"]
        if vehicle not in cars:
            raise ValueError(f"unexpected vehicle {vehicle}")
        at = datetime.fromisoformat(row["event_ts"])
        elapsed = at - start
        if not start <= at < end or elapsed.microseconds:
            raise ValueError(f"unexpected event time for {vehicle}: {at}")
        tick = int(elapsed.total_seconds())
        speed, battery = float(row["speed_kph"]), float(row["battery_pct"])
        cars[vehicle].add(tick, row["ride_state"], speed, battery)
        cars[vehicle].signals.add(tick, float(row["lat"]), float(row["lon"]), speed, battery)
        delay_sum += float(row["delay_ms"])
    return cars, delay_sum


def report(run, cars, delay_sum):
    seen = sum(c.observed > 0 for c in cars.values())
    observed = sum(c.observed for c in cars.values())
    expected = run["expected_ticks"] * run["vehicles"]
    missing = expected - observed
    occupied = sum(c.occupied for c in cars.values())
    print(f"Run {run['run_id']}   Seed {run['seed']}   {run['start_utc']} to {run['end_utc_exclusive']}")
    print(f"Cars {seen}/{run['vehicles']}   Ticks {run['ticks']}/{run['expected_ticks']}")
    print(f"Expected {expected}   Sent {run['sent']}   Failed {run['failed']}   Stored {observed}")
    print(f"Missing vehicle-seconds {missing}")
    if missing or run["sent"] != observed or run["failed"]:
        print("WARNING: incomplete coverage or delivery mismatch. Metrics use observed seconds only.")
    utilization = f"{occupied / observed:.2%}" if observed else "N/A"
    delay = f"{delay_sum / observed:.1f} ms" if observed else "N/A"
    print(f"Utilization {utilization} ({occupied}/{observed} vehicle-seconds)   Mean ingestion delay {delay}")
    print(f"Empty {sum(c.empty_km for c in cars.values()):.3f} km   "
          f"Occupied {sum(c.occupied_km for c in cars.values()):.3f} km")
    print("Battery in percentage points per km over consecutive driving samples")
    print("Car       Seen  Missing  Occupied(s)  Empty(km)  Occupied(km)  Battery(pp/km)  GPS check     Drain check")
    prefix = run["run_id"] + "-"
    for vehicle, c in cars.items():
        rate = "N/A" if c.battery_rate is None else f"{c.battery_rate:.3f}"
        print(f"{vehicle.removeprefix(prefix):9} {c.observed:4} "
              f"{run['expected_ticks'] - c.observed:8} {c.occupied:12} "
              f"{c.empty_km:10.3f} {c.occupied_km:13.3f} {rate:>15}  "
              f"{c.signals.status('frozen GPS'):12}  {c.signals.status('battery drain')}")
    report_signals(run, cars)


def report_signals(run, cars):
    start = datetime.fromisoformat(run["start_utc"].replace("Z", "+00:00"))
    print("\nSuspicious readings (symptoms, not confirmed faults)")
    for kind, need in (
        ("frozen GPS", f"{FROZEN_SECONDS} s of continuous readings above {FROZEN_KPH} km/h"),
        ("battery drain", f"{DRAIN_KM} km of continuous driving"),
    ):
        states = [c.signals.status(kind) for c in cars.values()]
        print(f"{kind}: {states.count('FLAG')} flagged   {states.count('ok')} ok   "
              f"{states.count('insufficient')} insufficient evidence (needs {need})")
    for vehicle, c in cars.items():
        for flag in c.signals.flags:
            first, last = (start + timedelta(seconds=t) for t in (flag.start, flag.end))
            print(f"FLAG {flag.kind}   {vehicle}   {first:%H:%M:%S} to {last:%H:%M:%S} UTC   {flag.detail}")


def main(path):
    run = json.loads(path.read_text())
    if run["run_id"] != path.stem:
        raise ValueError("summary ID does not match requested run")
    report(run, *summarize(run, csv.DictReader(sys.stdin)))


if __name__ == "__main__":
    try:
        main(Path(sys.argv[1]))
    except (OSError, KeyError, ValueError, csv.Error) as exc:
        sys.exit(f"Fleet report failed: {exc}")
