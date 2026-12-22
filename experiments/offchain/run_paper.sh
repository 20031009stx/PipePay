#!/usr/bin/env bash
# Use the matrix defaults of ten seeds and three runs per seed. The two sweeps share n=200, e=30.
set -euo pipefail
cd -- "$(dirname -- "$0")"
out=${1:-results/throughput.csv}
mkdir -p -- "$(dirname -- "$out")"
go build -trimpath -buildvcs=false -o bench .
./bench -matrix all -scheme all -dist all -seed 1 -epochs 5 \
  -nodes 20,50,100,200,300 -periods 2,5,10,30,60 -n 200 -e 30 \
  -matrix-loads light:1000,medium:3000,heavy:5000 \
  -link-mbps 20 -full-duplex=true -workers 1 -cpu-queue 8192 \
  -link-queue 2s -max-drain 2m -pipeline=true -pre-settlement=true -out "$out"
