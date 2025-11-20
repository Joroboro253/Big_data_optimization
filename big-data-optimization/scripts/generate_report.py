from __future__ import annotations

import json
from pathlib import Path
from textwrap import dedent


def load_json(path: Path) -> dict:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    output_dir = root / "reports"
    output_dir.mkdir(exist_ok=True)

    compression = load_json(root / "api/output/compression_results.json")
    partitioning = load_json(root / "api/output/partitioning_results.json")

    report = dedent(
        f"""
        # Experiment Summary

        ## Compression

        Best codec: {compression.get('best_codec', 'n/a')}
        Results: {compression.get('results', [])}

        ## Partitioning

        Outputs: {partitioning.get('outputs', [])}
        """
    ).strip()

    (output_dir / "summary.md").write_text(report, encoding="utf-8")
    print(f"Report generated at {output_dir / 'summary.md'}")


if __name__ == "__main__":
    main()



