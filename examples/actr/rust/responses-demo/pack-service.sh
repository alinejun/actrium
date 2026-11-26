#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 ]]; then
  printf 'Usage: %s PUBLISHER_SIGNING_KEY.json\n' "$0" >&2
  exit 2
fi

key_file="$(cd -- "$(dirname -- "$1")" && pwd)/$(basename -- "$1")"
project_dir="$(cd -- "$(dirname -- "$0")" && pwd)"
target_dir="${CARGO_TARGET_DIR:-$project_dir/../target}"
target_dir="$(python3 -c 'import os, sys; print(os.path.abspath(sys.argv[1]))' "$target_dir")"
cli="${ACTR_BIN:-actr}"
cd "$project_dir"

case "$(uname -s)" in
  Darwin) library=libactr_responses_demo.dylib ;;
  Linux) library=libactr_responses_demo.so ;;
  *) printf 'This package script supports macOS and Linux.\n' >&2; exit 2 ;;
esac

bundle="$project_dir/dist/service"
mkdir -p "$bundle" dist/.workload
cargo build --locked --target-dir "$target_dir" --bin actr-responses-demo
cargo build --locked --target-dir "$target_dir" --lib --no-default-features --features cdylib
cp "$target_dir/debug/$library" dist/.workload/responses_service.cdylib
cp "$target_dir/debug/actr-responses-demo" "$bundle/"

python3 - "$key_file" "$bundle/public-key.json" <<'PY'
import json
import sys
from pathlib import Path

key = json.loads(Path(sys.argv[1]).read_text())
Path(sys.argv[2]).write_text(json.dumps({"public_key": key["public_key"]}) + "\n")
PY

"$cli" build --no-compile --key "$key_file" -o dist/service/responses-service.actr
"$cli" pkg verify --package "$bundle/responses-service.actr" --pubkey "$bundle/public-key.json"
if [[ ! -f "$bundle/actr.toml" ]]; then
  cp actr.toml.example "$bundle/actr.toml"
fi
cp start-service.sh "$bundle/"
