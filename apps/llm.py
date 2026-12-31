"""The LLM the workloads call. By default a deterministic stand-in for a greedy-decoded model: the output
is a function of the prompt. Set `backend` to run the same workloads on a real model (bench/real_llm.py)."""
import hashlib

backend = None  # callable(task, *inputs) -> bytes


def generate(task: str, *inputs: bytes) -> bytes:
    return (backend or stand_in)(task, *inputs)


def stand_in(task: str, *inputs: bytes) -> bytes:
    h = hashlib.sha256(task.encode())
    for i in inputs:
        h.update(len(i).to_bytes(8, "big") + i)
    return f"{task}: {h.hexdigest()[:24]}".encode()
