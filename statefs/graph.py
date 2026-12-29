"""Pure functions over the dependency graph. No I/O."""
from collections import deque


def tainted(edges, bad_reads=(), lost=(), revoked=()):
    """Roots plus everything built on them.

    edges: (child, parent) pairs. bad_reads: children that read bytes whose hash
    differs from the parent's recorded hash. lost: versions whose bytes are gone.
    revoked: versions declared bad."""
    children = {}
    for child, parent in edges:
        children.setdefault(parent, []).append(child)
    dead = set(bad_reads) | set(lost) | set(revoked)
    queue = deque(dead)
    while queue:
        for c in children.get(queue.popleft(), ()):
            if c not in dead:
                dead.add(c)
                queue.append(c)
    return dead


def violations_closed(alive, edges):
    """I1: edges whose child is alive but whose parent is not."""
    return [(c, p) for c, p in edges if c in alive and p not in alive]


def violations_minimal(dead, roots, edges):
    """I2: dead versions that are neither a root nor a child of a dead version."""
    has_dead_parent = {c for c, p in edges if p in dead}
    return [v for v in dead if v not in roots and v not in has_dead_parent]
