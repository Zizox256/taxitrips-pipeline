import csv
import io
import os
import time
from datetime import date

import requests
from hdfs import InsecureClient

# Period to extract (END_DATE is excluded)
START_DATE = "2023-01-01T00:00:00"
END_DATE = "2023-04-01T00:00:00"

API_URL = "https://data.cityofchicago.org/resource/wrvz-psew.csv"
HDFS_URL = os.getenv("HDFS_NAMENODE", "http://namenode:9870")
HDFS_USER = os.getenv("HDFS_USER", "hadoop")
BRONZE_DIR = "/data/bronze/taxi_trips"
PAGE_SIZE = 50000


def fetch_page(offset):
    params = {
        "$where": (
            f"trip_start_timestamp >= '{START_DATE}' "
            f"AND trip_start_timestamp < '{END_DATE}'"
        ),
        "$order": "trip_start_timestamp, trip_id",  # stable pagination
        "$limit": PAGE_SIZE,
        "$offset": offset,
    }

    for attempt in range(1, 6):
        try:
            response = requests.get(API_URL, params=params, timeout=(15, 600))
            response.raise_for_status()
            return response.content
        except requests.RequestException as error:
            if attempt == 5:
                raise
            print(f"Attempt {attempt} failed: {error}. Retrying...", flush=True)
            time.sleep(attempt * 5)


def extract_data():
    client = InsecureClient(HDFS_URL, user=HDFS_USER)
    folder = f"{BRONZE_DIR}/ingestion_date={date.today()}"

    # Start clean so a rerun leaves no old pages behind
    client.delete(folder, recursive=True)
    client.makedirs(folder)

    offset = 0
    total = 0
    page = 0

    while True:
        content = fetch_page(offset)
        text = io.StringIO(content.decode("utf-8"))
        rows = sum(1 for _ in csv.reader(text)) - 1  # minus the header

        if rows <= 0:
            break

        client.write(f"{folder}/part-{page:05d}.csv", data=content)
        total += rows
        print(f"Page {page}: {rows:,} rows | total: {total:,}", flush=True)

        if rows < PAGE_SIZE:  # last page
            break

        offset += PAGE_SIZE
        page += 1

    if total == 0:
        raise RuntimeError("No data received for this period")

    print(f"Done: {total:,} rows saved in {folder}", flush=True)


if __name__ == "__main__":
    extract_data()