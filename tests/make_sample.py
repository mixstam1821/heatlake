"""Write SYNTHETIC station data in exactly the layout of NOAA's bucket.

Used by the tests and `make demo`, so the whole pipeline can run offline in about a minute.
The numbers are invented (seasonal cycle + random weather + a warming trend): never quote them.
"""

import sys
from datetime import date
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

STATIONS = [  # id, lat, lon, elevation, summer mean TMAX
    ("GR000000001", 40.5, 23.0, 5, 30.0),
    ("GR000000002", 35.3, 25.2, 39, 28.5),
    ("IT000000001", 41.8, 12.6, 105, 29.5),
    ("IT000000002", 45.5, 9.2, 120, 28.0),
    ("SP000000001", 37.4, -5.9, 34, 34.0),
    ("SP000000002", 40.4, -3.7, 667, 31.0),
    ("FR000000001", 43.5, 5.2, 9, 28.5),
    ("TU000000001", 36.9, 30.7, 54, 32.5),
    ("US000000001", 40.0, -100.0, 700, 30.0),  # outside the region: must be filtered out
]


def make(root: Path, first: int = 1961, last: int = 2025, seed: int = 7) -> None:
    rng = np.random.default_rng(seed)
    root.mkdir(parents=True, exist_ok=True)
    (root / "ghcnd-stations.txt").write_text(
        "".join(
            f"{i:<11} {lat:8.4f} {lon:9.4f} {elev:6.1f} {'':2} {'SYNTHETIC ' + i[:2] + i[-1]:<30}\n"
            for i, lat, lon, elev, _ in STATIONS
        )
    )
    weather = {s[0]: 0.0 for s in STATIONS}
    for year in range(first, last + 1):
        days = [
            date.fromordinal(o)
            for o in range(date(year, 1, 1).toordinal(), date(year, 12, 31).toordinal() + 1)
        ]
        doy = np.arange(len(days))
        rows = {"TMAX": [], "TMIN": []}
        for station, _, _, _, mean in STATIONS:
            noise = np.empty(len(days))
            for i, e in enumerate(rng.normal(0, 1.9, len(days))):  # hot spells persist (AR1)
                weather[station] = noise[i] = 0.72 * weather[station] + e
            warming = 0.035 * max(0, year - 1980)
            tmax = mean - 9 + 11 * np.sin(2 * np.pi * (doy - 111) / 365.25) + noise + warming
            tmin = tmax - 10 + rng.normal(0, 1, len(days)).clip(-3, 3)
            flags = np.where(rng.random(len(days)) < 0.002, "I", "")
            keep = rng.random(len(days)) > 0.01
            for name, values in (("TMAX", tmax), ("TMIN", tmin)):
                rows[name] += [
                    (station, d.strftime("%Y%m%d"), int(round(v * 10)), None, f or None, "S", None)
                    for d, v, f, k in zip(days, values, flags, keep, strict=True)
                    if k
                ]
        names = ["ID", "DATE", "DATA_VALUE", "M_FLAG", "Q_FLAG", "S_FLAG", "OBS_TIME"]
        types = [pa.string(), pa.string(), pa.int64()] + [pa.string()] * 4
        for element, data in rows.items():
            part = root / f"parquet/by_year/YEAR={year}/ELEMENT={element}"
            part.mkdir(parents=True, exist_ok=True)
            arrays = [pa.array(c, t) for c, t in zip(zip(*data, strict=True), types, strict=True)]
            pq.write_table(pa.table(arrays, names=names), part / "sample_0.snappy.parquet")


if __name__ == "__main__":
    make(Path(sys.argv[1]))
