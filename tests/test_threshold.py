from src.streaming_job import is_elevated


def test_threshold_is_strictly_greater():
    assert is_elevated(101, 100) is True
    assert is_elevated(100, 100) is False
    assert is_elevated(100.0, 100) is False
    assert is_elevated(99.9, 100) is False
