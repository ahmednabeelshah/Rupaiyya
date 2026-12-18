"""Bitcoin537-inspired causal research engine; no live/paper order side effects."""
from .catalogue import FAMILIES, catalogue
from .engine import Bar, evaluate

__all__ = ["Bar", "FAMILIES", "catalogue", "evaluate"]
