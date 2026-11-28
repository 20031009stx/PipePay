$ErrorActionPreference = "Stop"

go build -o bench.exe .
.\bench.exe -matrix nodes -scheme all -dist all -epochs 20 -seed 1 -out matrix_nodes.csv
.\bench.exe -matrix period -scheme all -dist all -epochs 20 -seed 1 -out matrix_period.csv
