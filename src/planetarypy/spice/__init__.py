"""SPICE integration for planetarypy.

This package provides tools for working with SPICE kernels and performing
SPICE-related calculations for planetary science.
"""

from .archived_kernels import *
from .config import *
from .generic_kernels import *

__all__ = (
    # From archived_kernels
    archived_kernels.__all__
    +
    # From config
    config.__all__
    +
    # From generic_kernels
    generic_kernels.__all__
)


def __getattr__(name):
    # `datasets` is fetched on first access, not at import (issue #57)
    if name == "datasets":
        return archived_kernels.datasets
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
