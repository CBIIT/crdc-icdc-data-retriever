import pytest

from core.processor.post_processor_registry import (
    get_post_processors,
    apply_post_processors,
)


def dummy_processor(metadata: dict, suffix: str = "") -> dict:
    return {**metadata, "extra": f"value_{suffix}"}


def dummy_processor_no_kwargs(metadata: dict) -> dict:
    return {**metadata, "static": True}


def test_get_nonexistent_post_processor():
    with pytest.raises(ValueError, match="Unknown post-processor"):
        get_post_processors(["nonexistent_post_processor"])


@pytest.mark.parametrize("names", [None, []])
def test_get_post_processors_empty(names):
    assert get_post_processors(names) == []


def test_get_post_processors_single_name():
    assert [fn.__name__ for fn in get_post_processors("format_for_ccdi")] == [
        "format_for_ccdi"
    ]


def test_apply_post_processor_with_kwargs():
    metadata = {"field": "data"}
    result = apply_post_processors([dummy_processor], metadata, suffix="123")
    assert result == {"field": "data", "extra": "value_123"}


def test_apply_post_processor_no_kwargs():
    metadata = {"field": "data"}
    result = apply_post_processors([dummy_processor_no_kwargs], metadata)
    assert result == {"field": "data", "static": True}


def test_apply_post_processor_without_kwargs():
    metadata = {"field": "data"}
    result = apply_post_processors(
        [dummy_processor_no_kwargs], metadata, ignore_kwarg=True
    )
    assert result == {"field": "data", "static": True}


def test_apply_post_processors_chains_in_order():
    metadata = {"field": "data"}
    result = apply_post_processors(
        [dummy_processor, dummy_processor_no_kwargs], metadata, suffix="1"
    )
    assert result == {"field": "data", "extra": "value_1", "static": True}


def test_apply_post_processors_empty_returns_input():
    metadata = {"field": "data"}
    assert apply_post_processors([], metadata) is metadata
