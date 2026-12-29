import pytest

torch = pytest.importorskip("torch")
from transformers import LlamaConfig, LlamaForCausalLM  # noqa: E402

from statefs import kv  # noqa: E402

TOL = 1e-5


@pytest.fixture(scope="module")
def model():
    torch.manual_seed(0)
    return LlamaForCausalLM(LlamaConfig(vocab_size=500, hidden_size=64, intermediate_size=128, num_hidden_layers=2,
                                        num_attention_heads=4, num_key_value_heads=2)).eval()


@torch.no_grad()
def build(model, ids):
    return model(ids, use_cache=True).cache


def test_text_changed_at_token_400(model):
    good = torch.randint(0, 500, (1, 600))
    bad = good.clone()
    bad[0, 400] = (bad[0, 400] + 1) % 500
    cache, full = build(model, bad), build(model, good)
    assert kv.max_error(cache, full) > TOL
    keep = kv.first_difference(bad, good)
    assert keep == 400
    kv.repair(model, cache, good, keep)
    assert kv.length(cache) == 600 and kv.max_error(cache, full) < TOL


def test_corrupt_segment_is_found_and_repaired(model):
    ids = torch.randint(0, 500, (1, 600))
    cache, full = build(model, ids), build(model, ids)
    hashes = kv.segment_hashes(cache)
    assert kv.valid_length(cache, hashes) == 600
    cache.layers[1].values[0, 0, 300, 0] += 1
    keep = kv.valid_length(cache, hashes)
    assert keep == 256  # start of the segment holding token 300
    kv.repair(model, cache, ids, keep)
    assert kv.max_error(cache, full) < TOL


def test_cache_longer_than_text_is_trimmed(model):
    ids = torch.randint(0, 500, (1, 200))
    cache = build(model, ids)
    assert kv.repair(model, cache, ids[:, :150], 150) is None
    assert kv.length(cache) == 150


def test_save_and_load_in_segments(model):
    cache = build(model, torch.randint(0, 500, (1, 300)))
    parts = [kv.to_bytes(cache, a, b) for a, b in kv.bounds(300)]
    assert kv.max_error(kv.from_bytes(parts), cache) == 0
