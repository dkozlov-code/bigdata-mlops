#!/usr/bin/env sh
set -eu
nvidia-smi --query-gpu=index --format=csv,noheader | awk '
  BEGIN { printf "{\"name\":\"gpu\",\"addresses\":[" }
  { if (NR > 1) printf ","; printf "\"%s\"", $1 }
  END { print "]}" }
'
