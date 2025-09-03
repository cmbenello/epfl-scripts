#!/bin/bash
set -euo pipefail

# 1. Go to the Proteus driver directory
cd /scratch/benello/proteus/cmake-build-debug/opt/pelago

# 2. Set up library path
if [ -z "${LD_LIBRARY_PATH+x}" ]; then
  export LD_LIBRARY_PATH=/scratch/pelago/llvm-14/opt/lib
else
  export LD_LIBRARY_PATH=/scratch/pelago/llvm-14/opt/lib:$LD_LIBRARY_PATH
fi

export CUDA_VISIBLE_DEVICES=0

# 3. Define paths
BIN=/scratch/benello/proteus/cmake-build-debug/apps/standalones/adm/adm-play/proteusadm-play
RESULTS_DIR=/scratch/benello/results

# 4. Prepare output directories and summary file
dir -p run-logs
mkdir -p "$RESULTS_DIR"
SUMMARY="$RESULTS_DIR/summary_8compressed.csv"

echo "threshold,query_id,compressed,try1,try2,try3,try4,try5,avg_texecute_ms" > "$SUMMARY"

# 5. Run experiments (uncompressed only)
COMP=true
for thr in 2 33 56 82 101; do
  for qid in $(seq 1 9); do
    echo "=== compressed=$COMP threshold=$thr query_id=$qid ==="
    LOG="run-logs/comp_${COMP}_ths${thr}_qid${qid}.log"

    # Run the binary (allow failures)
    set +e
    "$BIN" \
      --scale_factor=1000 \
      --server_number=49 \
      --num_iterations=5 \
      --tpcds \
      --tpcds_qty_threshold="$thr" \
      --tpcds_compressed="$COMP" \
      --tpcds_query_id="$qid" \
      2>&1 | tee "$LOG"
    status=$?
    set -e

    if [ "$status" -ne 0 ]; then
      echo "WARNING: run exited with code $status (see $LOG)" >&2
    fi

    # Extract Texecute times (skip warm-up)
    all=$(grep '|Texecute' "$LOG" | sed 's/.*|Texecute *: *\([0-9]\+\)ms.*/\1/')
    runs=$(echo "$all" | tail -n +2 | head -n 5)

    # Read into array and pad to length 5
    vals=()
    while read -r v; do
      vals+=("$v")
    done <<< "$runs"
    while [ "${#vals[@]}" -lt 5 ]; do
      vals+=("NA")
    done

    # Compute average (skip NA)
    sum=0
    count=0
    for v in "${vals[@]}"; do
      if [ "$v" != "NA" ]; then
        sum=$((sum + v))
        count=$((count + 1))
      fi
    done

    if [ "$count" -gt 0 ]; then
      avg=$(awk "BEGIN{printf \"%.2f\", $sum/$count}")
    else
      avg="NA"
    fi

    # Append to CSV
    echo "$thr,$qid,$COMP,${vals[0]},${vals[1]},${vals[2]},${vals[3]},${vals[4]},$avg" >> "$SUMMARY"
  done
done

echo "Done."
echo "Logs directory: run-logs/"
echo "Summary file:   $SUMMARY"
