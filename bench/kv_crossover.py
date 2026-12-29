"""Week 1 study: W (write), R (restore), P (recompute), and the crossover f* = W / (P - R).

  python bench/kv_crossover.py                              # tiny random model: checks the harness only
  python bench/kv_crossover.py --model Qwen/Qwen2.5-1.5B    # downloads weights"""
import argparse
import csv
import fcntl
import os
import statistics
import sys
import tempfile
import time
from pathlib import Path

import torch
from transformers import AutoModelForCausalLM, LlamaConfig, LlamaForCausalLM

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from statefs import kv  # noqa: E402


def uncached(f):
    """Keep this file out of the page cache, so a restore reads the disk."""
    if sys.platform == "darwin":
        fcntl.fcntl(f, fcntl.F_NOCACHE, 1)
    else:
        os.fsync(f.fileno())
        os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def sync(device):
    if device != "cpu":
        getattr(torch, device).synchronize()


def write(path, cache, start, end, device):
    sync(device)
    t = time.perf_counter()
    data = kv.to_bytes(cache, start, end)
    with open(path, "wb") as f:
        if sys.platform == "darwin":
            uncached(f)
        f.write(data)
        f.flush()
        if sys.platform == "darwin":
            fcntl.fcntl(f, fcntl.F_FULLFSYNC)  # plain fsync stops at the drive's cache on macOS
        else:
            os.fsync(f.fileno())
    return time.perf_counter() - t, len(data)


def restore(path, device):
    with open(path, "rb") as f:
        uncached(f)
        t = time.perf_counter()
        kv.from_bytes([f.read()], device)
        sync(device)
        return time.perf_counter() - t


@torch.no_grad()
def prefill(model, ids, device):
    sync(device)
    t = time.perf_counter()
    cache = model(ids, use_cache=True, logits_to_keep=1).cache
    sync(device)
    return time.perf_counter() - t, cache


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--model")
    p.add_argument("--device", default="cpu", choices=["cpu", "mps", "cuda"])
    p.add_argument("--lengths", type=int, nargs="+", default=[512, 1024, 2048, 4096])
    p.add_argument("--new-tokens", type=int, default=256, help="tokens added since the last incremental checkpoint")
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--out", default="bench/out/kv_crossover.csv")
    a = p.parse_args()
    torch.manual_seed(0)
    if a.model:
        model = AutoModelForCausalLM.from_pretrained(a.model, dtype=torch.float32 if a.device == "cpu" else torch.float16)
    else:
        model = LlamaForCausalLM(LlamaConfig(vocab_size=1000, hidden_size=256, intermediate_size=512, num_hidden_layers=4,
                                             num_attention_heads=8, num_key_value_heads=4, max_position_embeddings=8192))
    model = model.to(a.device).eval()
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        prefill(model, torch.zeros(1, 64, dtype=torch.long, device=a.device), a.device)  # warm-up
        for n in a.lengths:
            ids = torch.randint(0, model.config.vocab_size, (1, n), device=a.device)
            got = {"P": [], "W_full": [], "W_incremental": [], "R": []}
            for i in range(a.repeats):
                t, cache = prefill(model, ids, a.device)
                got["P"].append(t)
                path = f"{tmp}/{n}-{i}"
                t, size = write(path, cache, 0, n, a.device)
                got["W_full"].append(t)
                got["W_incremental"].append(write(path + "i", cache, max(0, n - a.new_tokens), n, a.device)[0])
                got["R"].append(restore(path, a.device))
                os.unlink(path)
            m = {k: statistics.median(v) for k, v in got.items()}
            gain = m["P"] - m["R"]
            rows.append({"model": a.model or "tiny-random", "device": a.device, "tokens": n, "MiB": round(size / 2**20, 2),
                         **{k: round(v, 5) for k, v in m.items()},
                         "f_full": round(m["W_full"] / gain, 3) if gain > 0 else "never",
                         "f_incremental": round(m["W_incremental"] / gain, 3) if gain > 0 else "never"})
            print(rows[-1], flush=True)
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    with open(a.out, "w", newline="") as f:
        w = csv.DictWriter(f, rows[0])
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    main()
