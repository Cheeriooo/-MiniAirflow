"""
Database session management.

Provides database connection pooling and session management.
"""

from typing import Generator

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from flowforge.config import settings


def get_engine():
    """Create and return SQLAlchemy engine."""
    return create_engine(
        settings.database.url,
        echo=settings.database.echo,
        pool_size=settings.database.pool_size,
        max_overflow=settings.database.max_overflow,
        pool_pre_ping=settings.database.pool_pre_ping,
        future=True,
    )


def get_session_factory(engine=None):
    """Get SQLAlchemy session factory."""
    if engine is None:
        engine = get_engine()
    return sessionmaker(bind=engine, class_=Session, expire_on_commit=False)


# Global session factory (created lazily)
_session_factory = None


def init_db():
    """Initialize database (create all tables)."""
    from flowforge.infrastructure.database.models import Base

    engine = get_engine()
    Base.metadata.create_all(engine)


def get_session() -> Generator[Session, None, None]:
    """
    Get a database session (for dependency injection).

    Usage in FastAPI:
        @app.get("/items")
        def get_items(session: Session = Depends(get_session)):
            ...
    """
    global _session_factory
    if _session_factory is None:
        _session_factory = get_session_factory()

    session = _session_factory()
    try:
        yield session
    finally:
        session.close()
