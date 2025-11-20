#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUTPUT_DIR="$ROOT_DIR/benchmarks/output"

echo "🚀 Starting experiments..."

echo "▶️ Experiment 1: Compression comparison"
python "$ROOT_DIR/benchmarks/run_benchmarks.py" compression \
  "$ROOT_DIR/data/datasets/ecommerce.csv" \
  --output "$OUTPUT_DIR"

echo "▶️ Experiment 2: Format comparison"
python "$ROOT_DIR/benchmarks/run_benchmarks.py" formats \
  "$ROOT_DIR/data/datasets/ecommerce.csv" \
  --output "$OUTPUT_DIR"

echo "▶️ Experiment 3: Partitioning strategies"
python "$ROOT_DIR/benchmarks/run_benchmarks.py" partitioning \
  --source "$ROOT_DIR/data/datasets/ecommerce.parquet" \
  --output "$OUTPUT_DIR"

echo "▶️ Experiment 4: Tier management"
python "$ROOT_DIR/benchmarks/run_benchmarks.py" tier-management \
  500 \
  8 \
  --migration-volume 120 \
  --output "$OUTPUT_DIR"

echo "✅ Experiments completed. Generating report..."
python "$ROOT_DIR/scripts/generate_report.py"
