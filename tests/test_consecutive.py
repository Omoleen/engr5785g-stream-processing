from datetime import datetime, timedelta

from src.streaming_job import detect_consecutive

W = timedelta(minutes=2)
T0 = datetime(2026, 1, 1, 0, 0, 0)


def _win(start, avg):
    return {"window_start": start, "window_end": start + W, "avg_hr": avg}


def test_single_elevated_window_does_not_alert():
    events = [_win(T0, 120)]
    alerts, last_end = detect_consecutive(events, None, 100)
    assert alerts == []
    assert last_end == T0 + W


def test_two_adjacent_elevated_windows_alert():
    prior_end = T0 + W
    events = [_win(T0 + W, 130)]
    alerts, last_end = detect_consecutive(events, prior_end, 100)
    assert len(alerts) == 1
    assert alerts[0]["window_start"] == T0 + W
    assert last_end == T0 + 2 * W


def test_normal_window_resets_streak():
    events = [_win(T0, 130), _win(T0 + W, 80), _win(T0 + 2 * W, 130)]
    alerts, last_end = detect_consecutive(events, None, 100)
    assert alerts == []
    assert last_end == T0 + 3 * W


def test_three_consecutive_alert_each_sustained_window():
    events = [_win(T0, 130), _win(T0 + W, 130), _win(T0 + 2 * W, 130)]
    alerts, last_end = detect_consecutive(events, None, 100)
    assert len(alerts) == 2
    assert last_end == T0 + 3 * W


def test_non_adjacent_elevated_windows_do_not_alert():
    events = [_win(T0, 130), _win(T0 + 2 * W, 130)]
    alerts, last_end = detect_consecutive(events, None, 100)
    assert alerts == []
