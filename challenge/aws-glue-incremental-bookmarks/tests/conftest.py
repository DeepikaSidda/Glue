"""Shared pytest / hypothesis configuration for the pure logic layer tests.

Registers and loads a hypothesis profile with ``max_examples=100`` (the minimum
iteration count mandated by the design's testing strategy). Also ensures the
project root and the ``starter`` package are importable so tests can import the
module under test (``glue_incremental_job``) without a Spark environment.
"""

import os
import sys

from hypothesis import HealthCheck, settings

# Make the project root and the starter/ directory importable.
_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_STARTER_DIR = os.path.join(_PROJECT_ROOT, "starter")
for _path in (_PROJECT_ROOT, _STARTER_DIR):
    if _path not in sys.path:
        sys.path.insert(0, _path)

# Register a profile with the mandated minimum of 100 examples per property.
settings.register_profile(
    "default",
    max_examples=100,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))
