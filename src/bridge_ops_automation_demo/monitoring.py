from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def generate_pipeline_health_report(
    output_dir: Path,
    run_id: str,
    metrics: dict[str, Any],
    dq_summary: dict[str, Any],
) -> dict[str, Any]:
    monitoring_dir = output_dir / "monitoring"
    monitoring_dir.mkdir(parents=True, exist_ok=True)

    dead_letter_count = int(metrics.get("automations", {}).get("dead_letter_actions", 0))
    dq_errors = int(dq_summary.get("errors", 0))
    dq_warnings = int(dq_summary.get("warnings", 0))

    status = "healthy"
    if dq_errors > 0 or dead_letter_count > 0:
        status = "at_risk"
    elif dq_warnings > 0:
        status = "warning"

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "run_id": run_id,
        "status": status,
        "dead_letter_actions": dead_letter_count,
        "dq_errors": dq_errors,
        "dq_warnings": dq_warnings,
        "metrics": metrics,
        "data_quality": dq_summary,
    }

    (monitoring_dir / "pipeline_health.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report
