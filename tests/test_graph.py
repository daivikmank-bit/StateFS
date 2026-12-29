from hypothesis import given, settings, strategies as st

from statefs.graph import tainted, violations_closed, violations_minimal


@st.composite
def cases(draw):
    n = draw(st.integers(1, 25))
    edges = [(c, p) for c in range(n) for p in (draw(st.sets(st.integers(0, c - 1), max_size=4)) if c else ())]
    pick = st.sets(st.integers(0, n - 1), max_size=3)
    return n, edges, draw(pick), draw(pick), draw(pick)


@settings(max_examples=3000, deadline=None)
@given(cases())
def test_closed_and_minimal(case):
    n, edges, bad, lost, revoked = case
    dead = tainted(edges, bad, lost, revoked)
    assert not violations_closed(set(range(n)) - dead, edges)
    assert not violations_minimal(dead, bad | lost | revoked, edges)


def test_checks_can_fail():
    assert violations_closed({1}, [(1, 0)])
    assert violations_minimal({2}, {0}, [(1, 0), (2, 1)])
