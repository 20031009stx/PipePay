#!/usr/bin/env bash
set -euo pipefail

go build -o bench .

./bench -matrix nodes  -matrix-loads huge:40000 -scheme all -dist all -epochs 20 -seed 1 -out matrix_nodes.csv  -append
./bench -matrix period -matrix-loads huge:40000 -scheme all -dist all -epochs 20 -seed 1 -out matrix_period.csv -append
