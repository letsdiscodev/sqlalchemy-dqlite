"""Names that moved between the SQLAlchemy versions this dialect supports."""

try:
    from sqlalchemy.util.concurrency import await_  # type: ignore[attr-defined,unused-ignore]
except ImportError:  # SQLAlchemy 2.0, where the adapter classes carry it as an attribute instead
    from sqlalchemy.util.concurrency import await_only as await_

__all__ = ["await_"]
