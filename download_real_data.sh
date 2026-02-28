#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
mkdir -p data/nyc_open_data

declare -A datasets=(
  [omo_charges]=mdbu-nrqn
  [omo_invoices]=emrz-5p35
  [hwo_charges]=sbnd-xujn
  [dwelling_registrations]=tesw-yqqr
  [housing_complaints]=ygpa-z7cr
  [service_requests_311]=erm2-nwe9
)

LIMIT="${1:-50000}"

for table in "${!datasets[@]}"; do
  id="${datasets[$table]}"
  url="https://data.cityofnewyork.us/resource/${id}.csv?\$limit=${LIMIT}"
  out="data/nyc_open_data/${table}.csv"
  echo "Downloading ${table} (${id})..."
  curl -fL --retry 5 --retry-delay 2 --connect-timeout 20 --max-time 300 "$url" -o "$out"
done

echo "Download complete. Files:"
ls -lh data/nyc_open_data
