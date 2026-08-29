#!/usr/bin/env sh
set -eu

: "${INFRAI_API_KEY:?set INFRAI_API_KEY before starting the worker}"
exec cargo run --release

