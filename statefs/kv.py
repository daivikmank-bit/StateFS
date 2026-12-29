"""KV cache as derived state: fixed-size segments, integrity checks, trim and recompute.

Only valid for full-attention models: entry n must depend on tokens 0..n alone."""
import torch
from safetensors.torch import load, save
from transformers import DynamicCache

from .model import digest

SEGMENT = 128  # tokens. A bad hash condemns a whole segment, so smaller means less recompute.


def length(cache):
    return cache.get_seq_length()


def to_bytes(cache, start, end):
    """Tokens [start, end) of every layer, as safetensors."""
    t = {}
    for i, layer in enumerate(cache.layers):
        t[f"k{i}"] = layer.keys[:, :, start:end].contiguous().cpu()
        t[f"v{i}"] = layer.values[:, :, start:end].contiguous().cpu()
    return save(t)


def from_bytes(parts, device="cpu"):
    parts = [load(p) for p in parts]
    cache = DynamicCache()
    for i in range(len(parts[0]) // 2):
        cache.update(torch.cat([p[f"k{i}"] for p in parts], 2).to(device),
                     torch.cat([p[f"v{i}"] for p in parts], 2).to(device), i)
    return cache


def bounds(n, segment=SEGMENT):
    return [(a, min(a + segment, n)) for a in range(0, n, segment)]


def segment_hashes(cache, segment=SEGMENT):
    return [digest(to_bytes(cache, a, b)) for a, b in bounds(length(cache), segment)]


def valid_length(cache, expected, segment=SEGMENT):
    """Tokens before the first segment whose hash does not match."""
    spans = bounds(length(cache), segment)
    for (a, b), want in zip(spans, expected):
        if digest(to_bytes(cache, a, b)) != want:
            return a
    return spans[min(len(spans), len(expected)) - 1][1] if spans and expected else 0


def first_difference(old_ids, new_ids):
    """Tokens before the first changed one. Use when the text changed rather than the cache."""
    n = min(old_ids.shape[1], new_ids.shape[1])
    diff = (old_ids[0, :n] != new_ids[0, :n]).nonzero()
    return int(diff[0]) if len(diff) else n


@torch.no_grad()
def repair(model, cache, good_ids, valid_len):
    """Keep the first valid_len tokens of `cache` and recompute the rest, in place.

    Returns the model output, or None if nothing had to be recomputed."""
    valid_len = min(valid_len, good_ids.shape[1], length(cache))
    drop = length(cache) - valid_len
    if drop:
        cache.crop(-drop)  # negative = remove this many tokens
    if valid_len == good_ids.shape[1]:
        return None
    return model(good_ids[:, valid_len:], cache=cache, use_cache=True)


def max_error(a, b):
    return max(max((x.keys - y.keys).abs().max().item(), (x.values - y.values).abs().max().item())
               for x, y in zip(a.layers, b.layers))
