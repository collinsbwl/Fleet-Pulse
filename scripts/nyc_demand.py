"""Build a repeatable Manhattan request replay from local NYC TLC files."""

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import shapefile
from pyproj import Transformer
from shapely.geometry import shape

DATA = Path("tmp/nyc")
START = datetime(2025, 1, 14, 8)
SEED = 38
SIZE = 1000
FIELDS = ("offset_s", "pickup_zone", "dropoff_zone", "reported_km",
          "pickup_lat", "pickup_lon", "dropoff_lat", "dropoff_lon")


def zone_points(directory):
    with (directory / "taxi_zone_lookup.csv").open(newline="") as f:
        ids = {int(r["LocationID"]) for r in csv.DictReader(f)
               if r["Borough"] == "Manhattan"}

    # TLC's shapefile is in New York Long Island State Plane feet.
    gps = Transformer.from_crs(2263, 4326, always_xy=True)
    points = {}
    with shapefile.Reader(str(directory / "taxi_zones.zip")) as zones:
        for feature in zones.iterShapeRecords():
            zone = feature.record.LocationID
            if zone not in ids:
                continue
            polygon = shape(feature.shape.__geo_interface__)
            point = polygon.representative_point()
            lon, lat = gps.transform(point.x, point.y)
            if not polygon.contains(point) or not (40.67 < lat < 40.90 and -74.06 < lon < -73.90):
                raise ValueError(f"invalid Manhattan point for zone {zone}")
            points[zone] = (round(lat, 6), round(lon, 6))
    if not ids or ids != points.keys():
        raise ValueError(f"missing Manhattan boundaries for {ids - points.keys()}")
    return points


def candidates(db, points):
    return db.execute("""
        SELECT request_datetime, PULocationID, DOLocationID, trip_miles
        FROM trips
        WHERE request_datetime >= ? AND request_datetime < ?
          AND request_datetime <= pickup_datetime AND pickup_datetime < dropoff_datetime
          AND trip_miles > 0 AND isfinite(trip_miles)
          AND PULocationID IN (SELECT unnest(?))
          AND DOLocationID IN (SELECT unnest(?))
          AND PULocationID <> DOLocationID
        ORDER BY 1, 2, 3, 4
    """, [START, START + timedelta(hours=1), list(points), list(points)]).fetchall()


def sample(rows, points, size=SIZE):
    if len(rows) < size:
        raise ValueError(f"need {size} eligible trips, found {len(rows)}")
    selected = sorted(random.Random(SEED).sample(rows, size))
    return [(int((when - START).total_seconds()), pu, dest,
             round(miles * 1.609344, 6), *points[pu], *points[dest])
            for when, pu, dest, miles in selected]


def main():
    points = zone_points(DATA)
    with duckdb.connect() as db:
        db.read_parquet(str(DATA / "fhvhv_tripdata_2025-01.parquet")).create_view("trips")
        rows = candidates(db, points)
    requests = sample(rows, points)
    output = DATA / "requests.csv"
    with output.open("w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(FIELDS)
        writer.writerows(requests)
    print(f"{len(points)} zones, {len(rows)} eligible trips, "
          f"{len(requests)} requests, seed {SEED} -> {output}")


if __name__ == "__main__":
    main()
