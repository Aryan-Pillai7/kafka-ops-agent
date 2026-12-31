# Injects each fault, asks the agent the same neutral question, and compares its answer with the real cause.

import json
import time
from datetime import UTC, datetime

from kafka_ops import config
from kafka_ops.lab.faults import FAULTS, PAGES

QUESTION = "Something is wrong with Kafka. What is the root cause?"
FOLDER = config.ROOT / "evals"


def evaluate(service, lab, count, show=print):
    rows = []
    lab.reset()
    for number, fault in enumerate(FAULTS[:count], 1):
        started = time.monotonic()
        row = _one(service, lab, fault)
        rows.append(row)
        result = _save(service.model, rows)  # After each fault, so that a crash loses nothing
        mark = "ok   " if row["correct"] else "WRONG"
        answer = row.get("error") or f"{row['found']} on {row['found_target']}, {row['seconds']} s"
        took = time.monotonic() - started
        show(f"{number:2} {mark} {fault.cause} on {fault.target} -> {answer} ({took:.0f} s with the fault)")
        lab.reset()
    show(
        f"Root cause: {result['correct']} of {len(rows)}, no answer: {result['no_answer']}. "
        f"Right runbook page: {result['right_page']} of {len(rows)}. "
        f"Average time to a diagnosis: {result['average_seconds']} s ({service.model})"
    )
    return result


def _one(service, lab, fault):
    row = {"fault": fault.cause, "target": fault.target}
    try:
        lab.inject(fault)
        incident = service.ask(QUESTION)
        if not incident["diagnosis"]:
            raise RuntimeError(incident["outcome"])  # Such as a used up quota
    except (TimeoutError, RuntimeError) as error:
        return row | {"correct": False, "right_page": False, "error": str(error)}
    pages = {step["step"].split(".")[0] for step in incident["citations"]}
    return row | {
        "found": incident["cause"],
        "found_target": incident["target"],
        "correct": fault.matches(incident["cause"], incident["target"]),
        "right_page": PAGES[fault.cause] in pages,
        "seconds": incident["seconds"],
        "evidence": incident["diagnosis"]["evidence"],
    }


def _save(model, rows):
    times = [row["seconds"] for row in rows if "seconds" in row]
    result = {
        "model": model,
        "date": datetime.now(UTC).date().isoformat(),
        "correct": sum(row["correct"] for row in rows),
        "right_page": sum(row["right_page"] for row in rows),
        "no_answer": sum("error" in row for row in rows),
        "faults": len(rows),
        "average_seconds": round(sum(times) / len(times), 2) if times else None,
        "rows": rows,
    }
    FOLDER.mkdir(exist_ok=True)
    name = "results.json" if model == "offline" else f"results-{model}.json"
    (FOLDER / name).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result
