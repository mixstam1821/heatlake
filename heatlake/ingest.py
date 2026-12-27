"""Decide which years need work, and copy them from NOAA's public bucket.

The source is laid out as parquet/by_year/YEAR=2024/ELEMENT=TMAX/*.parquet, so we fetch only
the two elements we need instead of the full yearly files.
"""

import re

import pyarrow.fs as pafs
import pyarrow.parquet as pq

from heatlake.config import Settings

ELEMENTS = ("TMAX", "TMIN")
REQUIRED_COLUMNS = {"ID", "DATE", "DATA_VALUE", "Q_FLAG"}
ALWAYS_REFRESH = 2  # NOAA keeps adding late reports, so the newest years are always re-read.


def open_fs(uri: str) -> tuple[pafs.FileSystem, str]:
    """Return a filesystem and the path inside it, for a local path or an s3:// URI."""
    if uri.startswith("s3://noaa-ghcn-pds"):
        # Public bucket: no AWS account or credentials needed.
        return pafs.S3FileSystem(anonymous=True, region="us-east-1"), uri[len("s3://") :]
    if uri.startswith("s3://"):
        return pafs.FileSystem.from_uri(uri)
    return pafs.LocalFileSystem(), uri


def years_done(settings: Settings) -> set[int]:
    """Years already present in the cleaned daily table."""
    fs, path = open_fs(settings.daily)
    entries = fs.get_file_info(pafs.FileSelector(path, allow_not_found=True))
    found = (re.fullmatch(r"year=(\d{4})", e.base_name) for e in entries)
    return {int(m.group(1)) for m in found if m}


def plan(settings: Settings, full: bool = False) -> list[int]:
    """Missing years, plus the newest ones. A normal run touches 2 years, the first run all."""
    wanted = range(settings.first_year, settings.last_year + 1)
    if full:
        return list(wanted)
    done = years_done(settings)
    newest = settings.last_year - ALWAYS_REFRESH
    return [y for y in wanted if y not in done or y > newest]


def ingest_year(settings: Settings, year: int) -> int:
    """Copy one year of TMAX and TMIN to bronze. Returns the number of files copied."""
    src, src_root = open_fs(settings.source)
    dst, dst_root = open_fs(settings.bronze)
    copied = 0
    for element in ELEMENTS:
        part = f"parquet/by_year/YEAR={year}/ELEMENT={element}"
        listing = src.get_file_info(pafs.FileSelector(f"{src_root}/{part}", allow_not_found=True))
        files = [f for f in listing if f.path.endswith(".parquet") and f.size]
        if not files:
            # On 1 January the new year does not exist yet. That is normal, not an error.
            print(f"{year} {element}: nothing at the source yet, skipped")
            continue

        columns = {c.upper() for c in pq.read_schema(files[0].path, filesystem=src).names}
        if missing := REQUIRED_COLUMNS - columns:
            raise ValueError(f"NOAA changed the file layout: {sorted(missing)} missing in {part}")

        # File names change on every NOAA refresh, so clear the partition to avoid duplicates.
        target = f"{dst_root}/{part}"
        dst.create_dir(target, recursive=True)
        dst.delete_dir_contents(target)
        for f in files:
            pafs.copy_files(
                f.path, f"{target}/{f.base_name}", source_filesystem=src, destination_filesystem=dst
            )
        copied += len(files)
        print(f"{year} {element}: {len(files)} files, {sum(f.size for f in files) / 1e6:.1f} MB")
    return copied


def ingest_stations(settings: Settings) -> None:
    src, src_root = open_fs(settings.source)
    dst, dst_root = open_fs(settings.bronze)
    dst.create_dir(dst_root, recursive=True)
    pafs.copy_files(
        f"{src_root}/ghcnd-stations.txt",
        f"{dst_root}/ghcnd-stations.txt",
        source_filesystem=src,
        destination_filesystem=dst,
    )
