#!/usr/bin/env bash
set -euo pipefail
# ------------------------------------------------------------------------------
# delete_tpcds.sh
#
# Usage:
#   ./delete_tpcds.sh --sf 1000 --drives 16 19 26 30 [--compressed]
#
# This will, for example with --compressed:
#   rm -rf /nvme16/benello/data/compressed_tpcds1000_0_4
#   rm -rf /nvme19/benello/data/compressed_tpcds1000_1_4
#   ...
# If you omit --compressed it uses "uncompressed_" instead.
# ------------------------------------------------------------------------------

usage() {
	  cat <<EOF
Usage: $0 --sf <scale_factor> --drives <d1> [d2 ...] [--compressed]

  --sf          TPC-DS scale factor (e.g. 1000)
  --drives      One or more drive numbers (e.g. 16 19 26 30)
  --compressed  If specified, uses "compressed_" prefix; otherwise "uncompressed_"
EOF
  exit 1
}

#–– 1) Initialize
SF=""
DRIVES=()
COMPRESSED=false

#–– 2) Parse args
while [[ $# -gt 0 ]]; do
	  case "$1" in
		      --sf)
			            [[ $# -ge 2 ]] || { echo "Error: --sf requires a value"; usage; }
				          SF="$2"
					        shift 2
						      ;;
						          --drives)
								        shift
									      # collect all following non-flag args as drives
									            while [[ $# -gt 0 && ${1:0:2} != "--" ]]; do
											            DRIVES+=("$1")
												            shift
													          done
														        ;;
															    --compressed)
																          COMPRESSED=true
																	        shift
																		      ;;
																		          *)
																				        echo "Unknown option: $1"
																					      usage
																					            ;;
																						      esac
																					      done

																					      #–– 3) Validate required params
																					      if [[ -z "$SF" ]]; then
																						        echo "Error: --sf is required"
																							  usage
																					      fi
																					      if [[ ${#DRIVES[@]} -eq 0 ]]; then
																						        echo "Error: at least one drive must be specified with --drives"
																							  usage
																					      fi

																					      #–– 4) Choose prefix
																					      if $COMPRESSED; then
																						        PREFIX="compressed_"
																						else
																							  PREFIX="uncompressed_"
																					      fi

																					      #–– 5) Delete loop
																					      COUNT=${#DRIVES[@]}
																					      for idx in "${!DRIVES[@]}"; do
																						        DRIVE="${DRIVES[$idx]}"
																							  TARGET="/nvme${DRIVE}/benello/data/${PREFIX}tpcds${SF}_${idx}_${COUNT}"
																							    echo "Deleting ${TARGET}"
																							      rm -rf "$TARGET"
																						      done
