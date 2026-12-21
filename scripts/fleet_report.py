"""Summarize the event-ordered CSV from fleet.sql using the T39b run summary."""

import csv
import json
import math
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path


@dataclass
class Car:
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
        cars[vehicle].add(int(elapsed.total_seconds()), row["ride_state"],
                          float(row["speed_kph"]), float(row["battery_pct"]))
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
    print("Car       Seen  Missing  Occupied(s)  Empty(km)  Occupied(km)  Battery(pp/km)")
    prefix = run["run_id"] + "-"
    for vehicle, c in cars.items():
        rate = "N/A" if c.battery_rate is None else f"{c.battery_rate:.3f}"
        print(f"{vehicle.removeprefix(prefix):9} {c.observed:4} "
              f"{run['expected_ticks'] - c.observed:8} {c.occupied:12} "
              f"{c.empty_km:10.3f} {c.occupied_km:13.3f} {rate:>15}")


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
