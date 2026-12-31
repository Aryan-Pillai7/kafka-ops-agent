# The kafka-ops command.

import argparse
import sys

from kafka_ops import config, runbooks
from kafka_ops.cluster import Cluster
from kafka_ops.consumers import Workers
from kafka_ops.lab.faults import FAULTS, Lab


def main():
    parser = argparse.ArgumentParser(prog="kafka-ops", description="Diagnose Kafka problems")
    parser.add_argument("--model", choices=["auto", "offline", "gemini"], default="auto")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("ready", help="wait until the cluster is healthy")
    commands.add_parser("index", help="load the runbooks into pgvector")
    serve = commands.add_parser("serve", help="start the API and the chat page")
    serve.add_argument("--port", type=int, default=8000)
    commands.add_parser("ask", help="diagnose from the terminal").add_argument("question")
    fault = commands.add_parser("fault", help="cause a problem on the example cluster")
    fault.add_argument("cause", choices=sorted({fault.cause for fault in FAULTS}))
    commands.add_parser("reset", help="undo every fault")
    evaluate = commands.add_parser("eval", help="inject faults and count the right answers")
    evaluate.add_argument("--count", type=int, default=len(FAULTS))
    evaluate.add_argument("--at-least", type=int, default=0, help="fail below this many right answers")
    options = parser.parse_args()

    if options.command == "index":
        print("Loaded {} pages with {} steps".format(*runbooks.Runbooks(config.DATABASE).index()))
    elif options.command == "serve":
        _serve(options)
    elif options.command == "ask":
        _ask(options)
    else:
        _lab(options)


def _serve(options):
    import uvicorn

    from kafka_ops.api import create
    from kafka_ops.service import Service

    uvicorn.run(create(lambda: Service(options.model)), host="127.0.0.1", port=options.port)


def _ask(options):
    from kafka_ops.service import Service

    service = Service(options.model)
    incident = service.ask(options.question)
    service.close()
    if not incident["diagnosis"]:
        sys.exit(incident["outcome"])
    print(
        f"{incident['cause']} on {incident['target']} ({incident['seconds']} s)\n\n{incident['diagnosis']['summary']}"
    )
    for line in incident["diagnosis"]["evidence"]:
        print(f"  - {line}")
    for step in incident["citations"]:
        print(f"  [{step['step']}] {step['text']}")
    if incident["plan"]:
        print(f"\nProposed fix: {incident['plan']['title']}. Approve or reject it on the chat page.")


def _lab(options):
    lab = Lab(Cluster(), Workers())
    if options.command == "ready":
        lab.ready()
        print("The cluster is healthy")
    elif options.command == "reset":
        lab.reset()
        print("Every fault is undone")
    elif options.command == "fault":
        lab.reset()
        fault = next(fault for fault in FAULTS if fault.cause == options.cause)
        print(f"Causing {fault.cause} on {fault.target}, about a minute...")
        lab.inject(fault)
        print("The metrics show it now. Ask the agent.")
    elif options.command == "eval":
        from kafka_ops.lab.evaluate import evaluate
        from kafka_ops.service import Service

        service = Service(options.model)
        result = evaluate(service, lab, options.count, lambda line: print(line, flush=True))
        service.close()
        if result["correct"] < options.at_least:
            sys.exit(1)


if __name__ == "__main__":
    main()
