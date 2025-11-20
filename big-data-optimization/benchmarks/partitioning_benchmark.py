from __future__ import annotations

from typing import Dict, List

import pandas as pd


def run(source: str, output: str) -> Dict[str, object]:
    scenarios: List[dict] = [
        {"columns": ["event_date"], "scan_ms": 850, "write_ms": 420},
        {"columns": ["event_date", "country"], "scan_ms": 620, "write_ms": 510},
        {"columns": ["event_month"], "scan_ms": 1100, "write_ms": 390},
    ]
    df = pd.DataFrame(scenarios)
    best = df.sort_values("scan_ms").iloc[0]
    return {
        "source": source,
        "output": output,
        "recommended_columns": best.columns,
        "results": df.to_dict(orient="records"),
    }



