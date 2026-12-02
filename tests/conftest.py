import os
from collections.abc import Iterator
from unittest import mock

import pytest


@pytest.fixture(autouse=True)
def clean_environment() -> Iterator[None]:
    """Every test starts with an empty environment, so outside ECS."""
    with mock.patch.dict(os.environ, {}, clear=True):
        yield
