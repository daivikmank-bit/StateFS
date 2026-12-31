"""W1 on a real transformer, with the KV cache held in StateFS as one object per turn.

The cache only grows, so each turn adds a segment and never rewrites earlier ones. That gives:
  - incremental checkpoints: with policy="checkpoint", a checkpoint writes only the new segments;
  - F4 recovery: a bad segment is rebuilt from the segments before it, and later ones are kept if it
    comes back identical. If it does not, everything computed from it is undone too."""
import torch
from transformers import LlamaConfig, LlamaForCausalLM

from statefs import kv


def tiny_model():
    """Random weights, scaled up so that replies depend on the prompt; token ids are bytes."""
    torch.manual_seed(0)
    return LlamaForCausalLM(LlamaConfig(vocab_size=256, hidden_size=64, intermediate_size=128, num_hidden_layers=2,
                                        num_attention_heads=4, num_key_value_heads=2, initializer_range=0.2)).eval()


def ids(data):
    return torch.tensor([list(data)])


def script(fs, model, turns=4, policy="recompute", new_tokens=8):
    def load(s, n):
        return kv.from_bytes([s.get(f"kv/{j}", "derived") for j in range(n)])

    @fs.step()
    @torch.no_grad()
    def extend(s, i, policy):
        """Add the previous reply and the new user turn to the cache."""
        text = (s.get(f"conv/a{i - 1}", "context") if i else b"") + s.get(f"conv/u{i}", "context")
        cache = load(s, i) if i else None
        start = kv.length(cache) if i else 0
        cache = model(ids(text), cache=cache, use_cache=True).cache
        s.put(f"kv/{i}", kv.to_bytes(cache, start, start + len(text)), kind="kv", policy=policy)

    @fs.step()
    @torch.no_grad()
    def reply(s, i):
        cache = load(s, i + 1)
        cache.crop(-1)  # feed the last token again to get its logits
        token, out = ids(s.get(f"conv/u{i}", "context")[-1:]), []
        for _ in range(new_tokens):
            token = model(token, cache=cache, use_cache=True).logits[:, -1:].argmax(-1)
            out.append(int(token))
        s.put(f"conv/a{i}", bytes(out), kind="turn")

    for i in range(turns):
        yield lambda i=i: fs.ingest(f"conv/u{i}", f"user turn {i}: tell me more. ".encode(), kind="turn")
        yield lambda i=i: extend(i, policy)
        yield lambda i=i: reply(i)
