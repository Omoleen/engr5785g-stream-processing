from src.producer import patient_for, round_for

POOL = 50
RPW = 4


def test_patient_is_one_indexed_and_in_pool():
    assert patient_for(0, POOL) == 1
    assert patient_for(49, POOL) == 50
    assert patient_for(50, POOL) == 1


def test_pool_fully_covered():
    seen = {patient_for(i, POOL) for i in range(POOL)}
    assert seen == set(range(1, POOL + 1))


def test_round_advances_after_pool_times_readings():
    assert round_for(0, POOL, RPW) == 0
    assert round_for(POOL * RPW - 1, POOL, RPW) == 0
    assert round_for(POOL * RPW, POOL, RPW) == 1
    assert round_for(POOL * RPW * 3, POOL, RPW) == 3
