#!/usr/bin/env bash
set -euo pipefail

go build -o bench .
./bench -matrix nodes -scheme all -dist all -epochs 20 -seed 1 -out matrix_nodes.csv
./bench -matrix period -scheme all -dist all -epochs 20 -seed 1 -out matrix_period.csv
