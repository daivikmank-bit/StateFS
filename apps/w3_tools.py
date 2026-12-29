"""W3: call 3 uses call 2, which uses call 1; calls 4 and 5 are unrelated to them."""
from .llm import generate

# child -> parents. This is the hand-drawn graph the week 2 gate compares with.
EXPECTED = {
    "docs/task": set(),
    "tools/call_1": {"docs/task"},
    "tools/call_2": {"tools/call_1"},
    "tools/call_3": {"tools/call_2"},
    "tools/call_4": {"docs/task"},
    "tools/call_5": {"tools/call_4"},
    "answers/chain": {"tools/call_3"},
    "answers/other": {"tools/call_5"},
}


def run(fs):
    @fs.step(effect="idempotent")
    def call(s, n, source):
        s.put(f"tools/call_{n}", generate(f"call {n}", s.get(source)), kind="tool")

    @fs.step()
    def answer(s, name, source):
        s.put(f"answers/{name}", generate(name, s.get(source)))

    fs.ingest("docs/task", b"plan a trip")
    call(1, "docs/task")
    call(2, "tools/call_1")
    call(3, "tools/call_2")
    call(4, "docs/task")
    call(5, "tools/call_4")
    answer("chain", "tools/call_3")
    answer("other", "tools/call_5")
    return fs.read("answers/chain") + fs.read("answers/other")
