"""What became of each step of an Analytical Pattern's run.

A run can fail at one of its operators. The AP log and the error response both
say at which one and why, in the terms of the DataGEMS common error format: an
operator succeeded, failed, or was skipped because an earlier one failed. An
operator that the run did not concern has no status.
"""

import json
from typing import Any

from dmm_api.logging_config import get_correlation_id
from dmm_api.tools.AP.parse_AP import APRequest, is_operator

SUCCEEDED = "succeeded"
FAILED = "failed"
SKIPPED = "skipped"


def with_outcome(
    ap: APRequest, steps: dict[str, str], error: dict[str, Any] | None = None
) -> APRequest:
    """A copy of the AP with the run's outcome on its task and operators.

    `steps` gives the status of the operators by ID, and `error` is the error
    object of the one that failed. Only the service that ran the AP knows its
    outcome, so what the caller sent under these names is dropped.
    """
    recorded = ap.model_copy(deep=True)
    for node in recorded.nodes:
        if "Task" in node.labels:
            status = FAILED if error else SUCCEEDED
        elif is_operator(node.labels):
            status = steps.get(str(node.id))
        else:
            continue
        node.properties.pop("status", None)
        node.properties.pop("error", None)
        if status is not None:
            node.properties["status"] = status
        if status == FAILED and "Task" not in node.labels:
            # The graph database stores every property as text.
            node.properties["error"] = json.dumps(error, ensure_ascii=False)
    return recorded


def execution_report(
    ap: APRequest, steps: dict[str, str], error: dict[str, Any], response: Any = None
) -> dict[str, Any]:
    """The `context.execution` of a failed run's error response.

    `response` is what the steps that succeeded answered.
    """
    nodes = []
    for node in ap.nodes:
        status = steps.get(str(node.id))
        if status is None:
            continue
        entry = {"id": str(node.id), "labels": node.labels, "status": status}
        if status == SUCCEEDED:
            entry["response"] = response
        elif status == FAILED:
            entry["error"] = error
        nodes.append(entry)
    ap_id = next(
        (str(n.id) for n in ap.nodes if "Analytical_Pattern" in n.labels), None
    )
    return {
        "apId": ap_id,
        # An AP runs once per request, so the request identifies the run.
        "executionId": get_correlation_id(),
        "status": FAILED,
        "nodes": nodes,
    }
