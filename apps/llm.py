"""Deterministic stand-in for a greedy-decoded LLM: the output is a function of the prompt."""
import hashlib


def generate(task: str, *inputs: bytes) -> bytes:
    h = hashlib.sha256(task.encode())
    for i in inputs:
        h.update(len(i).to_bytes(8, "big") + i)
    return f"{task}: {h.hexdigest()[:24]}".encode()
