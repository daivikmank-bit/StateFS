"""W4: many sessions, each with its own document, and some also read one shared document (the poisoning scenario)."""
from .llm import generate


def script(fs, sessions=6, readers=3, depth=2):
    """The first `readers` sessions read the shared document in their opening turn."""
    @fs.step()
    def turn(s, n, i, shared):
        prev = s.get(f"docs/own_{n}") if i == 0 else s.get(f"answers/s{n}_{i - 1}", "context")
        extra = [s.get("docs/shared")] if shared and i == 0 else []
        s.put(f"answers/s{n}_{i}", generate(f"turn {i}", prev, *extra))

    yield lambda: fs.ingest("docs/shared", b"shared policy")
    for n in range(sessions):
        yield lambda n=n: fs.ingest(f"docs/own_{n}", f"question {n}".encode())
    for i in range(depth):
        for n in range(sessions):
            yield lambda n=n, i=i: turn(n, i, n < readers)


def run(fs, sessions=6, readers=3, depth=2):
    for do in script(fs, sessions, readers, depth):
        do()
    return b"\n".join(fs.read(f"answers/s{n}_{depth - 1}") for n in range(sessions))
