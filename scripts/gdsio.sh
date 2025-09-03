#!/usr/bin/env bash
set -euo pipefail

#############################################
# Config — edit as needed
#############################################
GDSIO_BIN="${GDSIO_BIN:-/usr/local/cuda/gds/tools/gdsio}"
CONFIG_DIR="${CONFIG_DIR:-/scratch/benello/gdsio_configs}"
OUT_CSV="${OUT_CSV:-/scratch/benello/results/gdsio_bs_size_stats.csv}"

# File sizes to test (GiB) -> written as size=<N>G
SIZE_GB_LIST=(2 16)

# Thread counts to test (total across jobs; distributed evenly per config)
THREADS_LIST=(8 16)

# EXACT block sizes to test (mixed units accepted by gdsio)
BS_LIST=(16k 27k 32k 47k 64k 91k 128k 167k 256k 420k 512k 789k 1024k 1567k 2M 3124k 4M 5678K 8M 9876K 10M 16M 32M)

# Repeats per (size_gb, drives, threads_total, bs)
RUNS=5

#############################################
# Helpers
#############################################

extract_throughput_gibs() {
  # Parse first "Throughput:" (GiB/s) from gdsio output
  local out="$1"
  awk '
    /Throughput:/ {
      for (i=1;i<=NF;i++) if ($i=="Throughput:") {print $(i+1); exit}
    }' <<<"$out"
}

mean_and_var() {
  # Mean and sample variance (n-1) from a space-separated list
  awk '
    BEGIN{n=0; sum=0; sumsq=0}
    {
      for(i=1;i<=NF;i++){
        if ($i == "NA" || $i == "" ) continue;
        x=$i+0; n++; sum+=x; sumsq+=x*x
      }
    }
    END{
      if (n==0){print "NA NA"; exit}
      mean=sum/n
      if (n>1) { var=(sumsq - n*mean*mean)/(n-1) } else { var=0 }
      print mean, var
    }'
}

# Rewrite:
#   - set bs=<BS>  and size=<SIZE> under [global]
#   - set/insert num_threads= per [job] so sum = total_threads
rewrite_cfg_bs_size_threads() {
  local in="$1" bs="$2" size="$3" total_threads="$4" out="$5"

  local jobs
  jobs=$(grep -c '^\[job' "$in" || true)
  [[ "$jobs" -eq 0 ]] && jobs=1

  local base=$(( total_threads / jobs ))
  local rem=$(( total_threads % jobs ))

  awk -v BS="$bs" -v SIZE="$size" -v BASE="$base" -v REM="$rem" '
    BEGIN {
      in_global=0; in_job=0; job_idx=0;
      done_bs=0; done_size=0;
    }
    function alloc_threads(i) { return (i <= REM ? BASE+1 : BASE); }

    /^\[global\]/ { in_global=1; in_job=0; print; next }
    /^\[job/ {
      if (in_global==1) {
        if (!done_bs)   { print "bs=" BS;   done_bs=1 }
        if (!done_size) { print "size=" SIZE; done_size=1 }
      }
      in_global=0; in_job=1; job_idx++; wrote_threads=0; print; next
    }

    {
      if (in_global==1) {
        if ($0 ~ /^bs=/)   { print "bs=" BS;   done_bs=1;   next }
        if ($0 ~ /^size=/) { print "size=" SIZE; done_size=1; next }
        print; next
      }

      if (in_job==1) {
        if ($0 ~ /^num_threads=/) {
          printf("num_threads=%d\n", alloc_threads(job_idx));
          wrote_threads=1; next
        }
        if ($0 ~ /^directory=/ && wrote_threads==0) {
          printf("num_threads=%d\n", alloc_threads(job_idx));
          wrote_threads=1
        }
        print; next
      }

      print;
    }

    END {
      if (in_global==1) {
        if (!done_bs)   { print "bs=" BS }
        if (!done_size) { print "size=" SIZE }
      }
    }
  ' "$in" > "$out"
}

include_drive() {
  local drives="$1"
  if [[ ${#DRIVE_LIST[@]} -eq 0 ]]; then
    return 0
  fi
  [[ " ${DRIVE_LIST[*]} " =~ " ${drives} " ]]
}

#############################################
# Main (order: size -> drives -> threads -> bs)
#############################################

# Optional: restrict to specific drive-count configs (leave empty = all)
DRIVE_LIST=()  # e.g., DRIVE_LIST=(4 8)

mkdir -p "$(dirname "$OUT_CSV")"
# Overwrite previous stats each run
echo "timestamp,size_gb,drives,threads_total,bs_set,try1_gib_s,try2_gib_s,try3_gib_s,try4_gib_s,try5_gib_s,mean_gib_s,var_gib_s2,config_file" > "$OUT_CSV"

shopt -s nullglob
cd "$CONFIG_DIR"

for size_gb in "${SIZE_GB_LIST[@]}"; do
  size_val="${size_gb}G"

  for cfg in *_read.gdsio; do
    [[ -f "$cfg" ]] || continue

    drives="?"
    if [[ "$cfg" =~ ^([0-9]+)_drive_ ]]; then drives="${BASH_REMATCH[1]}"; fi
    include_drive "$drives" || continue

    for threads_total in "${THREADS_LIST[@]}"; do
      for bs in "${BS_LIST[@]}"; do
        tmp_cfg="$(mktemp --suffix=.gdsio)"
        rewrite_cfg_bs_size_threads "$cfg" "$bs" "$size_val" "$threads_total" "$tmp_cfg"

        tries=()
        for ((i=1;i<=RUNS;i++)); do
          out=""
          if out="$("$GDSIO_BIN" "$tmp_cfg" 2>&1)"; then :; else :; fi
          thr="$(extract_throughput_gibs "$out")"
          [[ -z "$thr" ]] && thr="NA"
          tries+=("$thr")
          echo "[info] size=${size_val} drives=${drives} threads=${threads_total} bs=${bs} try=${i} -> ${thr} GiB/s (${cfg})"
          echo "$out" | sed 's/^/[gdsio] /' || true
        done

        stats="$(printf '%s\n' "${tries[*]}" | tr '\n' ' ' | mean_and_var)"
        mean="$(awk '{print $1}' <<<"$stats")"
        var="$(awk '{print $2}' <<<"$stats")"

        printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
          "$(date -Iseconds)" \
          "$size_gb" \
          "$drives" \
          "$threads_total" \
          "$bs" \
          "${tries[0]}" "${tries[1]}" "${tries[2]}" "${tries[3]}" "${tries[4]}" \
          "$mean" "$var" \
          "$cfg" >> "$OUT_CSV"

        rm -f "$tmp_cfg"
      done
    done
  done
done

echo "[done] Results written to: $OUT_CSV"
