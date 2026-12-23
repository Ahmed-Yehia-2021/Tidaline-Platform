"""Download the NGA World Port Index CSV, with fallbacks while NGA is down."""

from __future__ import annotations

import argparse
import io
import logging
import zipfile
from datetime import date
from pathlib import Path
from urllib.request import urlopen

import pandas as pd


PORTS_URL = (
    "https://msi.nga.mil/api/publications/download"
    "?key=16920959/SFH00000/UpdatedPub150.csv&type=view"
)# Zipped copy that NGA's maintenance page is reported to link to.
OUTAGE_ZIP_URL = "https://msi.nga.mil/apology_objects/WPI.zip"
# Unofficial mirror: NGA's original file as archived on 29 September 2026.
MIRROR_URL = (
    "https://raw.githubusercontent.com/datasets/world-port-index/"
    "abe663bc81147d5c78b68eb5d3619316cccdf590/archive/UpdatedPub150.csv.gz"
)
MIRROR_DATE = date(2026, 9, 29)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
LOGGER = logging.getLogger("ports")


def fetch(url: str) -> bytes:
    with urlopen(url, timeout=60) as response:
        return response.read()


def parse_csv(content: bytes, compression: str | None = None) -> pd.DataFrame:
    ports = pd.read_csv(
        io.BytesIO(content), compression=compression, encoding="utf-8-sig"
    )
    if ports.empty or "World Port Index Number" not in ports.columns:
        raise RuntimeError("The source did not return port data")
    return ports


def load_live() -> tuple[pd.DataFrame, date]:
    return parse_csv(fetch(PORTS_URL)), date.today().replace(day=1)


def load_outage_zip() -> tuple[pd.DataFrame, date]:
    with zipfile.ZipFile(io.BytesIO(fetch(OUTAGE_ZIP_URL))) as archive:
        info = archive.getinfo("UpdatedPub150.csv")
        return parse_csv(archive.read(info)), date(*info.date_time[:3])


def load_mirror() -> tuple[pd.DataFrame, date]:
    return parse_csv(fetch(MIRROR_URL), "gzip"), MIRROR_DATE


def download_ports(output_directory: Path) -> Path:
    output_directory.mkdir(parents=True, exist_ok=True)

    for load in (load_live, load_outage_zip, load_mirror):
        try:
            ports, data_date = load()
            break
        except Exception as error:
            LOGGER.warning("%s failed: %s", load.__name__, error)
    else:
        raise RuntimeError("All port data sources failed")

    # The file name shows how old the data is, not when it was downloaded.
    output_file = output_directory / f"ports_{data_date.isoformat()}.csv"
    temporary_file = output_file.with_suffix(".csv.tmp")
    ports.to_csv(temporary_file, index=False)
    temporary_file.replace(output_file)
    LOGGER.info("Saved %s ports to %s", len(ports), output_file)
    return output_file


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output-directory",
        type=Path,
        default=Path(__file__).resolve().parent / "data" / "ports",
    )
    arguments = parser.parse_args()
    download_ports(arguments.output_directory)


if __name__ == "__main__":
    main()
