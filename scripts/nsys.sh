#!/usr/bin/env bash
set -euo pipefail

# ------------------------------------------------------------------------------
#  run_profiler.sh
#    Profiles proteusadm-play for Q1, Q6, Q9 with compressed/uncompressed data.
# ------------------------------------------------------------------------------

# 1) Build root and “installed” driver directory
BUILD_ROOT=/scratch/benello/proteus/cmake-build-debug
DRIVER_DIR=$BUILD_ROOT/opt/pelago

# 2) CD into the driver dir (for LD_LIBRARY_PATH expectations)
cd "$DRIVER_DIR"

# 3) fix up your library path
if [ -z "${LD_LIBRARY_PATH+x}" ]; then
  export LD_LIBRARY_PATH=/scratch/pelago/llvm-14/opt/lib
else
  export LD_LIBRARY_PATH=/scratch/pelago/llvm-14/opt/lib:$LD_LIBRARY_PATH
fi

# 4) Which GPU to use
export CUDA_VISIBLE_DEVICES=0

# 5) Absolute path to the proteusadm-play binary
BIN=$BUILD_ROOT/apps/standalones/adm/adm-play/proteusadm-play

# 6) where to drop profiles
PROF_DIR=/scratch/benello/profiling
mkdir -p "$PROF_DIR"

# 7) Experiment parameters
SCALE=1
SERVER=49
ITER=1
THRESH=2
QUERIES=(1 6 9)
COMP=(false true)

# 8) common nsys flags
NSYS_FLAGS=(
  --trace=cuda,nvtx,osrt
  --stats=false
  --sample=none
  --cpuctxsw=none
  --gpu-metrics-device=0
  --capture-range=cudaProfilerApi
  --capture-range-end=none
  -f true
  --gpu-metrics-frequency=1000
)

# 9) loop
for C in "${COMP[@]}"; do
  for Q in "${QUERIES[@]}"; do
    OUT="$PROF_DIR/comp_${C}_qid${Q}"
    echo ">> Profiling: compressed=${C}, query=${Q}"
    nsys profile \
      "${NSYS_FLAGS[@]}" \
      -o "$OUT" \
      "$BIN" \
        --scale_factor="$SCALE" \
        --server_number="$SERVER" \
        --num_iterations="$ITER" \
        --tpcds \
        --tpcds_qty_threshold="$THRESH" \
        --tpcds_compressed="$C" \
        --tpcds_query_id="$Q"
    echo "   → wrote: ${OUT}.qdrep (+ .sqlite)"
    echo
  done
done

echo "All done. Profiles in: $PROF_DIR"
