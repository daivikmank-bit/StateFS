"""W2: read documents in parallel branches, refine each branch, merge at the end."""
from .llm import generate


def build(fs):
    @fs.step(effect="idempotent")
    def search(s, b):
        s.put(f"tools/search_{b}", generate("search", s.get(f"docs/{b}")), kind="tool")

    @fs.step()
    def refine(s, b, i):
        prev = s.get(f"tools/search_{b}") if i == 0 else s.get(f"answers/{b}_{i - 1}")
        s.put(f"answers/{b}_{i}", generate(f"refine {i}", prev))

    @fs.step()
    def merge(s, branches, depth):
        s.put("answers/final", generate("merge", *(s.get(f"answers/{b}_{depth - 1}") for b in range(branches))))
    return search, refine, merge


def script(fs, branches=4, depth=2):
    """The fixed sequence of steps, as zero-argument callables, so faults can land between any two."""
    search, refine, merge = build(fs)
    for b in range(branches):
        yield lambda b=b: fs.ingest(f"docs/{b}", f"document {b}".encode())
    for b in range(branches):
        yield lambda b=b: search(b)
    for i in range(depth):
        for b in range(branches):
            yield lambda b=b, i=i: refine(b, i)
    yield lambda: merge(branches, depth)


def run(fs, **kw):
    for do in script(fs, **kw):
        do()
    return fs.read("answers/final")
