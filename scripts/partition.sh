#!/usr/bin/env bash
set -euo pipefail

# Usage: ./partition.sh [SF]
#   e.g. ./partition.sh 1   → SF=1, reads tpcds1
#         ./partition.sh 100 → SF=100
#         ./partition.sh     → SF=1000 (default)
SF=${1:-1000}

# 1) go to the proteus partitioner directory
cd /scratch/benello/proteus/cmake-build-debug/opt/pelago

# 2) fix up your library path so libc++.so.1 can be found
if [ -z "${LD_LIBRARY_PATH+x}" ]; then
  export LD_LIBRARY_PATH=/scratch/pelago/llvm-14/opt/lib
else
  export LD_LIBRARY_PATH=/scratch/pelago/llvm-14/opt/lib:$LD_LIBRARY_PATH
fi

# 3) partitioner binary
BIN=./proteusadm-partition-tpcds

# 4) input (always on nvme27 here) and the NVMe mounts to shard across
INPUT="/nvme27/benello/data/tpcds${SF}"
INPUT="/nvme25/benello/data/sorted/tpcds_sf3000"
#DRIVES=(16 19 26 30 28 27 24 25)               # ← just list the drives you want
DRIVES=(30 19 9 13 3 1 4 8)               # ← just list the drives you want
#DRIVES=(17)
NUM_DRIVES="${#DRIVES[@]}"   # ← auto-detect how many

# helper: build comma-separated list of:
#   /nvme<DRIVE>/benello/data/${prefix}_tpcds${SF}_${shardIdx}_${NUM_DRIVES}
make_out_list() {
  local prefix=$1
  local list=()
  for i in "${!DRIVES[@]}"; do
    local d=${DRIVES[i]}
    list+=("/nvme${d}/benello/data/${prefix}_tpcds${SF}_${i}_${NUM_DRIVES}")
  done
  IFS=,; echo "${list[*]}"
}

# 5) logs dir
mkdir -p run-logs

OUT_UNC=$(make_out_list uncompressed)
echo "=== SF=${SF} ~F~R UNCOMPRESSED shards (${NUM_DRIVES}): ${OUT_UNC} ==="
$BIN \
	  --input_directory="$INPUT" \
	    --output_directories="$OUT_UNC" \
	      --num_files="$NUM_DRIVES" \
	        --compress_data=false \
		  --compression_algorithm=cascaded \
		    2>&1 | tee run-logs/partition_sf${SF}_uncompressed.log

# 7) COMPRESSED
OUT_CMP=$(make_out_list compressed)
echo "=== SF=${SF} _~F~R COMPRESSED   shards (${NUM_DRIVES}): ${OUT_CMP} ==="
$BIN \
	  --input_directory="$INPUT" \
	    --output_directories="$OUT_CMP" \
	      --num_files="$NUM_DRIVES" \
	        --compress_data=true \
		  2>&1 | tee run-logs/partition_sf${SF}_compressed.log
