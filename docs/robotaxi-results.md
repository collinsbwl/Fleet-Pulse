# Why did this robotaxi stop moving?

A car that stops on the live map could be parked, reporting a frozen location, or caught in a database outage. These four runs show how stored readings and pipeline health tell them apart.

**Date:** 2026-12-21, New York time (times below are UTC) · **Every run:** 100 simulated cars, 300 seconds, seed 38, the same Manhattan ride requests

## Results

| | Healthy | Frozen GPS | Double battery drain | Database paused |
| --- | --- | --- | --- | --- |
| Run ID | `nyc-1797888269524778000` | `nyc-1797897930187456000` | `nyc-1797898229990312000` | `nyc-1797898742547936000` |
| What was broken | Nothing | 10 cars repeat one location for 60 s | 10 cars use battery twice as fast | PostgreSQL paused for 62 s |
| Sent / stored | 30,000 / 30,000 | 30,000 / 30,000 | 30,000 / 30,000 | 30,000 / 30,000 |
| Cars flagged for GPS | 0 | **5** | 0 | 0 |
| Cars flagged for battery | 0 | 0 | **5** | 0 |
| False alarms | 0 | 0 | 0 | 0 |
| Cars with readings saved over 2 s late | 0 | 0 | 0 | **100** |
| Longest gap between saves, whole fleet | 1.0 s | 1.0 s | 1.0 s | **66.0 s** |
| Slowest reading to be saved | 0.3 s | 0.3 s | 0.3 s | **65.3 s** |

A vehicle fault shows up in a few cars' readings while saves continue. A database outage stops saves for every car, and no car is flagged.

## The same car, two different problems

Car `v-00037` drives the same trip at 30 km/h in every run.

- **Frozen GPS** — From 00:07:30 to 00:08:29 it reported 40.75401, -73.97612 every second. Its speed implied 0.492 km of travel. Fresh readings kept arriving from all 100 cars. When the freeze ended, it jumped 500 m to its true position.
- **Database paused** — It stopped on the map along with every other car. Its readings were saved late with their original times and changing locations, so the report found nothing wrong with the car.

## Database outage timeline

PostgreSQL was paused with `make drill-postgres HOLD=60` about 90 seconds into the replay. Full output: [postgres-2026-12-22.json](drills/postgres-2026-12-22.json).

| Time | Event |
| --- | --- |
| 00:20:33 | PostgreSQL paused. The last saved reading is from 00:20:32. |
| 00:20:35 | `/readyz` returns 503 |
| 00:21:35 | PostgreSQL resumed, `/readyz` returns 200, `PipelineStalled` alert seen firing |
| 00:21:38–00:21:39 | The backlog is saved, 6,400 readings more than 2 s late |
| 00:21:40 | New readings are saved within 0.3 s again |
| 00:21:42 | Queue back under the drill's recovery limit after peaking at 6,400 |

The map showed "Connected" throughout, because the browser's connection to the server never dropped. Its "Last reading" age climbed past 60 seconds instead. During an outage, trust that age and `/readyz` over the connection label.

## Faults the report missed

Each fault run broke the same 10 cars, chosen by seed. Five were caught each time. The other five gave too little evidence.

- **GPS** — All five were parked for the whole freeze, which looks the same as normal parking. Three drove at other times and show `ok`. That means no freeze was seen while driving, not that the GPS is healthy.
- **Battery** — Two never moved. Three drove 0.78–0.92 km without stopping, short of the 1 km the rule requires, and were marked `insufficient`.

## Limitations

- GPS, battery, movement and faults are simulated. Flags point to symptoms, not confirmed hardware faults.
- Each scenario ran once, with one seed and 100 cars. Five detections per fault cannot establish a general detection rate.
- The limits (10 seconds above 10 km/h, 0.75 points per km over 1 km) are tuned to this simulation, where normal drain is 0.5 points per km.
- `FreshnessBurnRatePage` also fired at 00:21:51. Prometheus had been running for only a few minutes, so its one-hour window held little healthy traffic. A longer-running stack may not page.
- Recovery was quick at 100 cars. A [two-minute pause with 1,000 cars](postmortems/postgres-down.md) took 222 seconds to recover.
- A broker outage behaves differently and [can lose readings](postmortems/redpanda-down.md).

## Reproduce

Start the stack with `make up`. If `tmp/nyc/requests.csv` is missing, download the January 2025 high-volume for-hire trips, zone lookup and zone shapes from [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) into `tmp/nyc/`, then run `scripts/nyc_demand.py` with DuckDB, PyShp, Shapely and pyproj installed.

```bash
make sim-robotaxi VEHICLES=100 TICKS=300                # healthy
make sim-robotaxi VEHICLES=100 TICKS=300 FAULT=gps      # frozen GPS
make sim-robotaxi VEHICLES=100 TICKS=300 FAULT=battery  # double drain
make fleet-report RUN_ID=nyc-...                        # ID from the simulator log
```

For the outage, start a healthy run, wait 90 seconds, then run `make drill-postgres HOLD=60` in a second terminal. Prometheus must be running.

The faulty car IDs are saved in `tmp/keys/<run_id>.json`. The report never reads that file. Open it only after saving the report.

## Two-minute demo

1. **0:00 · The question.** Open the map. "This car has stopped. Is it parked, is its GPS broken, or has our system stopped saving data?"
2. **0:20 · Broken car.** Show the GPS run's report. "Car 37 says it drove almost half a kilometre, but its location never changed. The other cars look normal and data is still arriving. I'd inspect this car."
3. **1:00 · Broken system.** Show the outage timeline. "Here every car stopped at once. Saves stopped for 66 seconds and the health check failed within 2 seconds. I'd fix the database and leave the cars in service."
4. **1:30 · Proof.** "All 30,000 readings were saved after recovery, and the report flagged no cars. The late readings kept their original times, so the history is complete."
5. **1:45 · Limits.** "A frozen GPS on a parked car can't be seen until it moves. The report caught 5 of 10 broken cars in each test, with no false alarms."
