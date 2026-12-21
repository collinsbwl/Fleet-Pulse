import unittest
from datetime import timedelta

import duckdb

import nyc_demand as nyc


class DemandTests(unittest.TestCase):
    def test_filters(self):
        points = {1: (), 2: ()}
        # Seconds relative to 08:00, then pickup zone, destination and miles.
        cases = [
            ("start", 0, 0, 30, 1, 2, 1, True),
            ("last second", 3599, 3610, 3700, 1, 2, 1, True),
            ("before start", -1, 1, 2, 1, 2, 1, False),
            ("end", 3600, 3601, 3602, 1, 2, 1, False),
            ("early pickup", 1, 0, 2, 1, 2, 1, False),
            ("zero duration", 0, 1, 1, 1, 2, 1, False),
            ("outside pickup", 0, 1, 2, 3, 2, 1, False),
            ("outside destination", 0, 1, 2, 1, 3, 1, False),
            ("same zone", 0, 1, 2, 1, 1, 1, False),
            ("zero distance", 0, 1, 2, 1, 2, 0, False),
            ("missing distance", 0, 1, 2, 1, 2, None, False),
            ("nonfinite", 0, 1, 2, 1, 2, float("nan"), False),
        ]
        with duckdb.connect() as db:
            db.execute("""CREATE TABLE trips(request_datetime TIMESTAMP,
                pickup_datetime TIMESTAMP, dropoff_datetime TIMESTAMP,
                PULocationID INTEGER, DOLocationID INTEGER, trip_miles DOUBLE)""")
            for name, req, pickup, drop, pu, dest, miles, valid in cases:
                with self.subTest(name=name):
                    times = [nyc.START + timedelta(seconds=t) for t in (req, pickup, drop)]
                    db.execute("DELETE FROM trips")
                    db.execute("INSERT INTO trips VALUES (?, ?, ?, ?, ?, ?)",
                               [*times, pu, dest, miles])
                    self.assertEqual(bool(nyc.candidates(db, points)), valid)

    def test_conversion_and_short_input(self):
        points = {1: (40.7, -74), 2: (40.8, -73.95)}
        rows = [(nyc.START + timedelta(minutes=3), 1, 2, 1)]
        self.assertEqual(nyc.sample(rows, points, 1),
                         [(180, 1, 2, 1.609344, 40.7, -74, 40.8, -73.95)])
        with self.assertRaises(ValueError):
            nyc.sample(rows, points)

    def test_manhattan_replay(self):
        points = nyc.zone_points(nyc.DATA)
        with duckdb.connect() as db:
            db.read_parquet(str(nyc.DATA / "fhvhv_tripdata_2025-01.parquet")).create_view("trips")
            rows = nyc.candidates(db, points)
        sample = nyc.sample(rows, points)
        self.assertEqual(len(sample), 1000)
        self.assertEqual(sample, sorted(sample))
        self.assertEqual(sample, nyc.sample(rows, points))
        for offset, pu, dest, km, *coords in sample:
            self.assertIn(offset, range(3600))
            self.assertGreater(km, 0)
            self.assertNotEqual(points[pu], points[dest])
            self.assertEqual(coords, [*points[pu], *points[dest]])
