"""W1: a linear chat. Every reply depends on every earlier turn, so expect no gain from selective rollback."""
from .llm import generate


def script(fs, turns=6):
    """The fixed sequence of steps, as zero-argument callables, so faults can land between any two."""
    @fs.step()
    def reply(s, i):
        history = [s.get(f"conv/{who}{j}", "context") for j in range(i + 1) for who in "ua" if (who, j) != ("a", i)]
        s.put(f"conv/a{i}", generate("reply", *history), kind="turn")

    for i in range(turns):
        yield lambda i=i: fs.ingest(f"conv/u{i}", f"user turn {i}".encode(), kind="turn")
        yield lambda i=i: reply(i)


def run(fs, turns=6):
    for do in script(fs, turns):
        do()
    return fs.read(f"conv/a{turns - 1}")
