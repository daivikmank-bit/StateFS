"""Schema, hashing, object placement and error types shared by every process."""
import hashlib

SCHEMA = """
CREATE TABLE IF NOT EXISTS step (
  id INTEGER PRIMARY KEY, name TEXT NOT NULL, args BLOB NOT NULL,
  effect TEXT NOT NULL,              -- input | pure | idempotent | external
  attempt INTEGER NOT NULL,
  status TEXT NOT NULL               -- running | done | aborted | replay | blocked | needs_review
);
CREATE TABLE IF NOT EXISTS version (
  id TEXT PRIMARY KEY,               -- "conv/7@3", or "conv/7@3.2" for attempt 2 of step 3
  object TEXT NOT NULL, kind TEXT NOT NULL, node TEXT NOT NULL,
  hash TEXT NOT NULL, size INTEGER NOT NULL,
  step INTEGER NOT NULL, attempt INTEGER NOT NULL,
  policy TEXT NOT NULL,              -- checkpoint | recompute
  status TEXT NOT NULL               -- live | missing | dead | needs_review
);
CREATE INDEX IF NOT EXISTS version_object ON version(object, step);
CREATE INDEX IF NOT EXISTS version_step ON version(step);
CREATE TABLE IF NOT EXISTS dep (
  child TEXT NOT NULL, parent TEXT NOT NULL,
  dep_type TEXT NOT NULL,            -- data | context | derived
  observed_hash TEXT NOT NULL,
  span_start INTEGER, span_end INTEGER,
  PRIMARY KEY (child, parent, observed_hash)
);
CREATE INDEX IF NOT EXISTS dep_parent ON dep(parent);
CREATE TABLE IF NOT EXISTS checkpoint (
  id INTEGER PRIMARY KEY, manifest_hash TEXT NOT NULL, committed_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS node (
  name TEXT PRIMARY KEY, host TEXT NOT NULL, port INTEGER NOT NULL,
  incarnation INTEGER NOT NULL       -- epoch at which this process registered
);
CREATE TABLE IF NOT EXISTS recovery (epoch INTEGER PRIMARY KEY, report TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
"""

EFFECTS = ("input", "pure", "idempotent", "external")
PLACEMENT = {"docs": "retrieval", "tools": "tools"}  # everything else -> inference
NODES = ("inference", "retrieval", "tools")


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def place(obj: str) -> str:
    return PLACEMENT.get(obj.split("/", 1)[0], "inference")


def version_id(obj: str, step: int, attempt: int) -> str:
    return f"{obj}@{step}" if attempt == 1 else f"{obj}@{step}.{attempt}"


class StateFSError(Exception):
    pass


class Retryable(StateFSError):
    """The step can be retried once recovery has run."""


class Recovering(Retryable):
    """A fault is pending, or a value this step needs is being recomputed."""


class Corrupt(Retryable):
    """Verify-on-read refused to return bytes that do not match."""


class NodeDown(Retryable):
    def __init__(self, msg, node=None):
        super().__init__(msg)
        self.node = node


class NeedsReview(StateFSError):
    """Only a person (or `supply`) can resolve this value."""


ERRORS = {c.__name__: c for c in (StateFSError, Recovering, Corrupt, NodeDown, NeedsReview)}
