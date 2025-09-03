#!/usr/bin/env bash
set -euo pipefail

#############################################
# Configuration
#############################################

SCALE_FACTOR=3000
SERVER_NUMBER=49
NUM_ITERS=5

# Sweeps
DRIVES=(1 2 4 8)
THRESHOLDS=(2 33 56 82 101)
QIDS=($(seq 1 4))

# Paths
BUILD_ROOT=/scratch/benello/proteus/cmake-build-debug
BIN="$BUILD_ROOT/apps/standalones/adm/adm-play/proteusadm-play"
PROTEUS_DRIVER_DIR="$BUILD_ROOT/opt/pelago"
RESULTS_DIR=/scratch/benello/results
LOG_DIR=run-logs

SUMMARY="$RESULTS_DIR/4_joins_temporal.csv"

#############################################
# Create results file immediately
#############################################

echo "[info] Results will be written to: $SUMMARY"
mkdir -p "$RESULTS_DIR"
printf "threshold,query_id,compressed,num_drives,try1,try2,try3,try4,try5,avg_texecute_ms,exit_code\n" > "$SUMMARY"
# Force flush to disk right away
sync -f "$SUMMARY" 2>/dev/null || sync

#############################################
# Environment
#############################################

cd "$PROTEUS_DRIVER_DIR"

if [ -z "${LD_LIBRARY_PATH+x}" ]; then
	    export LD_LIBRARY_PATH=/scratch/pelago/llvm-14/opt/lib
    else
	        export LD_LIBRARY_PATH=/scratch/pelago/llvm-14/opt/lib:$LD_LIBRARY_PATH
fi

export CUDA_VISIBLE_DEVICES=0

#############################################
# Prep
#############################################

mkdir -p "$LOG_DIR"

#############################################
# One run helper
#############################################

run_one () {
	    local comp="$1"      # "true" or "false"
	        local ndrives="$2"   # 1,2,4,8
		    local thr="$3"       # threshold
		        local qid="$4"       # query id

			    local tag="comp_${comp}_ndr${ndrives}_ths${thr}_qid${qid}"
			        local log="${LOG_DIR}/${tag}.log"

				    echo "=== compressed=${comp} num_drives=${ndrives} threshold=${thr} query_id=${qid} ==="

				        # Allow failure per-run; capture program exit status (not tee's)
					    set +e
					        "$BIN" \
							        --tpcds \
								        --scale_factor="${SCALE_FACTOR}" \
									        --server_number="${SERVER_NUMBER}" \
										        --num_iterations="${NUM_ITERS}" \
											        --tpcds_qty_threshold="${thr}" \
												        --tpcds_compressed="${comp}" \
													        --tpcds_query_id="${qid}" \
														        --num_drives="${ndrives}" \
																				       --synth	\
															        2>&1 | tee "${log}"
						    local status=${PIPESTATUS[0]}
						        set -e

							    if [ "$status" -ne 0 ]; then
								            echo "WARNING: run exited with code $status (see $log)" >&2
									        fi

										    # Extract Texecute (ms); drop warm-up (first occurrence)
										        local -a all
											    mapfile -t all < <(grep -E '\|Texecute' "$log" | sed -E 's/.*\|Texecute *: *([0-9]+)ms.*/\1/')

											        local -a runs=()
												    if ((${#all[@]} > 0)); then
													            # Take next NUM_ITERS entries after the first (warm-up)
														            for ((i=1; i<=NUM_ITERS && i<${#all[@]}; ++i)); do
																                runs+=("${all[$i]}")
																		        done
																			    fi

																			        # Pad to NUM_ITERS with NA
																				    while ((${#runs[@]} < NUM_ITERS)); do
																				            runs+=("NA")
																				        done

																				    # Average numeric entries only
																				        local sum=0 count=0
																				    for v in "${runs[@]}"; do
																				            if [[ "$v" =~ ^[0-9]+$ ]]; then
																				                sum=$((sum + v))
																				            count=$((count + 1))
																				            fi
																				        done
																				    local avg="NA"
																				        if [ "$count" -gt 0 ]; then
																				        avg=$(awk -v s="$sum" -v c="$count" 'BEGIN{printf "%.2f", s/c}')
																				    fi

																				        # Append to CSV (immediately) and flush
																				    printf "%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n" \
																				            "$thr" "$qid" "$comp" "$ndrives" \
																				            "${runs[0]}" "${runs[1]}" "${runs[2]}" "${runs[3]}" "${runs[4]}" \
																				            "$avg" "$status" >> "$SUMMARY"
																				        sync -f "$SUMMARY" 2>/dev/null || sync
																				}

																				#############################################
																				# Sweep: compressed and uncompressed
																				#############################################

for comp in true false; do
  for nd in "${DRIVES[@]}"; do
    for thr in "${THRESHOLDS[@]}"; do
      for qid in "${QIDS[@]}"; do
        run_one "$comp" "$nd" "$thr" "$qid"
      done
    done
  done
done
																				echo "Done."
																				echo "Logs directory: $LOG_DIR/"
																				echo "Summary file:   $SUMMARY"
