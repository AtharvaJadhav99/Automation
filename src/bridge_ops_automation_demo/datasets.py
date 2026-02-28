from __future__ import annotations

from dataclasses import dataclass
from io import StringIO
from time import sleep

import pandas as pd
import requests


BASE_URL = "https://data.cityofnewyork.us/resource"


@dataclass(frozen=True)
class DatasetSpec:
    table_name: str
    dataset_id: str
    purpose: str

    @property
    def csv_url(self) -> str:
        return f"{BASE_URL}/{self.dataset_id}.csv"


DATASETS: list[DatasetSpec] = [
    DatasetSpec(
        table_name="omo_charges",
        dataset_id="mdbu-nrqn",
        purpose="Open Market Order work orders and charge records",
    ),
    DatasetSpec(
        table_name="omo_invoices",
        dataset_id="emrz-5p35",
        purpose="Invoices tied to OMO charges",
    ),
    DatasetSpec(
        table_name="hwo_charges",
        dataset_id="sbnd-xujn",
        purpose="Handyman work orders and related charges",
    ),
    DatasetSpec(
        table_name="dwelling_registrations",
        dataset_id="tesw-yqqr",
        purpose="Property and building registration master data",
    ),
    DatasetSpec(
        table_name="housing_complaints",
        dataset_id="ygpa-z7cr",
        purpose="Housing complaints and status",
    ),
    DatasetSpec(
        table_name="service_requests_311",
        dataset_id="erm2-nwe9",
        purpose="NYC 311 service requests",
    ),
]


def fetch_dataset(
    spec: DatasetSpec,
    limit: int,
    app_token: str = "",
    timeout_seconds: int = 120,
    max_retries: int = 3,
) -> pd.DataFrame:
    headers = {}
    if app_token:
        headers["X-App-Token"] = app_token

    last_error: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            response = requests.get(
                spec.csv_url,
                params={"$limit": limit},
                headers=headers,
                timeout=timeout_seconds,
            )
            response.raise_for_status()
            if not response.text.strip():
                return pd.DataFrame()
            return pd.read_csv(StringIO(response.text), low_memory=False)
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            if attempt < max_retries:
                sleep(min(2**attempt, 8))
            else:
                raise

    if last_error:
        raise last_error
    return pd.DataFrame()
