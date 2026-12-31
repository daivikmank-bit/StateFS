"""Run a workload against a running cluster: python -m apps w2 --coord coordinator:7000"""
import argparse
import time

from statefs.client import StateFS
from statefs.model import NODES, NodeDown
from statefs import rpc

from . import llm, w1_chat, w2_research, w3_tools, w4_shared

WORKLOADS = {"w1": w1_chat.run, "w2": w2_research.run, "w3": w3_tools.run, "w4": w4_shared.run}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("workload", choices=WORKLOADS)
    p.add_argument("--coord", required=True, help="host:port")
    p.add_argument("--delay", type=float, default=0, help="seconds each LLM call takes, to leave time for a fault")
    a = p.parse_args()
    if a.delay:
        def slow(task, *inputs):
            time.sleep(a.delay)
            return llm.stand_in(task, *inputs)
        llm.backend = slow
    host, port = a.coord.rsplit(":", 1)
    addr = (host, int(port))
    for _ in range(300):  # wait for every node to register
        try:
            if set(rpc.call(addr, "status")["nodes"]) == set(NODES):
                break
        except NodeDown:
            pass
        time.sleep(0.1)
    fs = StateFS(addr)
    print(WORKLOADS[a.workload](fs).decode())
    print("checkpoint", fs.checkpoint())
    print("recoveries", len(fs.dump()["recoveries"]), "steps run", fs.executed)


if __name__ == "__main__":
    main()
