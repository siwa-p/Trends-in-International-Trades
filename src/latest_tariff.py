import io
import os
import tempfile
import zipfile

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from dotenv import load_dotenv

from utils.logger_config import logger
from utils.utilities import get_minio_client

load_dotenv(override=True)

GITHUB_REPO = "Budget-Lab-Yale/tariff-rate-tracker"
SNAPSHOT_PREFIX = "actual/snapshots/valid_from="
COUNTRY_FILE_SUFFIX = "actual/daily/daily_by_country.parquet"
RATE_COLUMNS = [
    "hts10",
    "country",
    "base_rate",
    "total_rate",
    "total_additional",
    "valid_from",
    "valid_until",
    "revision",
]


def get_latest_release_asset_url():
    response = requests.get(
        f"https://api.github.com/repos/{GITHUB_REPO}/releases/latest"
    )
    response.raise_for_status()
    assets = response.json()["assets"]
    zip_assets = [a for a in assets if a["name"].endswith(".zip")]
    if not zip_assets:
        raise ValueError("No zip asset found on latest tariff-rate-tracker release")
    asset_url = zip_assets[0]["browser_download_url"]
    logger.info(f"Latest tariff-rate-tracker release asset: {asset_url}")
    return asset_url


def download_release_zip(asset_url, destination_path):
    with requests.get(asset_url, stream=True) as response:
        response.raise_for_status()
        with open(destination_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)
    logger.info(f"Downloaded tariff-rate-tracker release to {destination_path}")


def get_country_lookup(archive):
    country_member = next(
        name for name in archive.namelist() if name.endswith(COUNTRY_FILE_SUFFIX)
    )
    with archive.open(country_member) as f:
        country_df = pd.read_parquet(
            io.BytesIO(f.read()), columns=["country", "country_name"]
        )
    return country_df.drop_duplicates()


RATE_COLS = ["base_rate", "total_rate", "total_additional"]


def rollup_snapshot(archive, member):
    with archive.open(member) as f:
        rates = pd.read_parquet(io.BytesIO(f.read()), columns=RATE_COLUMNS)
    valid_from = pd.to_datetime(rates["valid_from"].iloc[0])
    valid_until = pd.to_datetime(rates["valid_until"].iloc[0])
    revision = rates["revision"].iloc[0]
    rates["hts6"] = rates["hts10"].astype(str).str[:6]
    rollup = rates.groupby(["hts6", "country"])[RATE_COLS].mean().reset_index()
    del rates
    return rollup, valid_from, valid_until, revision


def build_tariff_timeline(archive, country_lookup, output_path):
    """Builds a change-point (SCD2-style) hts6 x country tariff rate timeline:
    a new row is only emitted when a rate actually changes between revisions,
    instead of repeating the full cross product on every one of the ~57
    revisions (which would otherwise explode to ~78M mostly-duplicate rows).
    """
    snapshot_members = sorted(
        name
        for name in archive.namelist()
        if SNAPSHOT_PREFIX in name
        and name.endswith("rates.parquet")
        and "scenarios/" not in name
    )
    logger.info(f"Found {len(snapshot_members)} tariff rate snapshots")

    writer = None
    total_closed_rows = 0
    open_df = None
    last_valid_until = None

    def write_rows(rows):
        nonlocal writer, total_closed_rows
        if rows.empty:
            return
        merged = rows.merge(country_lookup, on="country", how="left")
        table = pa.Table.from_pandas(merged, preserve_index=False)
        if writer is None:
            writer = pq.ParquetWriter(output_path, table.schema)
        writer.write_table(table)
        total_closed_rows += len(merged)

    try:
        for member in snapshot_members:
            rollup, valid_from, valid_until, revision = rollup_snapshot(archive, member)
            last_valid_until = valid_until

            if open_df is None:
                open_df = rollup.copy()
                open_df["valid_from"] = valid_from
                open_df["revision"] = revision
                logger.info(f"Opened initial interval from {member}: {len(open_df)} rows")
                continue

            merged = open_df.merge(
                rollup,
                on=["hts6", "country"],
                how="outer",
                suffixes=("_old", "_new"),
                indicator=True,
            )

            changed = merged["_merge"].ne("both")
            for col in RATE_COLS:
                changed |= ~np.isclose(
                    merged[f"{col}_old"], merged[f"{col}_new"], equal_nan=True, atol=1e-9
                )

            to_close = merged.loc[changed & (merged["_merge"] != "right_only")]
            if not to_close.empty:
                closed_rows = to_close[["hts6", "country", "valid_from", "revision"]].copy()
                for col in RATE_COLS:
                    closed_rows[col] = to_close[f"{col}_old"]
                closed_rows["valid_until"] = valid_from
                write_rows(closed_rows)

            unchanged = merged.loc[~changed, ["hts6", "country", "valid_from", "revision"]].copy()
            for col in RATE_COLS:
                unchanged[col] = merged.loc[~changed, f"{col}_old"]

            new_open = merged.loc[changed & (merged["_merge"] != "left_only"), ["hts6", "country"]].copy()
            for col in RATE_COLS:
                new_open[col] = merged.loc[changed & (merged["_merge"] != "left_only"), f"{col}_new"]
            new_open["valid_from"] = valid_from
            new_open["revision"] = revision

            open_df = pd.concat([unchanged, new_open], ignore_index=True)
            logger.info(
                f"Processed snapshot {member}: closed {len(to_close)} changed intervals, "
                f"{len(open_df)} still open"
            )
    finally:
        if open_df is not None and last_valid_until is not None:
            final_rows = open_df.copy()
            final_rows["valid_until"] = last_valid_until
            write_rows(final_rows)
        if writer is not None:
            writer.close()

    logger.info(f"Built tariff timeline with {total_closed_rows} total rows")


def main():
    minio_client = get_minio_client(
        os.getenv("MINIO_EXTERNAL_URL"),
        os.getenv("MINIO_ACCESS_KEY"),
        os.getenv("MINIO_SECRET_KEY"),
    )
    asset_url = get_latest_release_asset_url()

    with tempfile.TemporaryDirectory() as tmp_dir:
        zip_path = os.path.join(tmp_dir, "tariff-rate-tracker.zip")
        download_release_zip(asset_url, zip_path)

        output_path = os.path.join(tmp_dir, "tariff_timeline.parquet")
        with zipfile.ZipFile(zip_path) as archive:
            country_lookup = get_country_lookup(archive)
            build_tariff_timeline(archive, country_lookup, output_path)

        bucket_name = os.getenv("MINIO_BUCKET_NAME")
        if not minio_client.bucket_exists(bucket_name):
            logger.info(f"Bucket {bucket_name} does not exist. Creating it.")
            minio_client.make_bucket(bucket_name)
        minio_client.fput_object(
            bucket_name,
            "tariff_timeline.parquet",
            output_path,
            content_type="application/octet-stream",
        )
    logger.info("Tariff timeline data uploaded to MinIO successfully")


if __name__ == "__main__":
    main()
