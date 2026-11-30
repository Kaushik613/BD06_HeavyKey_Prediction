import pytest

from src.python.salting.salting_strategy import SaltingStrategy


def test_invalid_salt_factor():
    with pytest.raises(ValueError):
        SaltingStrategy({"heavy"}, salt_factor=0)


def test_heavy_key_is_salted():
    salter = SaltingStrategy({"heavy"}, salt_factor=4, seed=42)
    salted = salter.salt_key("heavy")
    assert salted.startswith("heavy_salt_")
    suffix = int(salted.split("_salt_")[-1])
    assert 0 <= suffix < 4


def test_non_heavy_key_unchanged():
    salter = SaltingStrategy({"heavy"}, salt_factor=8)
    assert salter.salt_key("normal") == "normal"


def test_batch_salts_heavy_and_preserves_normal():
    salter = SaltingStrategy({"heavy"}, salt_factor=4, seed=1)
    result = salter.salt_batch(["heavy", "normal", "heavy"])
    assert result[1] == "normal"
    assert all(item.startswith("heavy_salt_") for item in [result[0], result[2]])


def test_seed_reproducibility():
    first = SaltingStrategy({"heavy"}, salt_factor=8, seed=123)
    second = SaltingStrategy({"heavy"}, salt_factor=8, seed=123)
    keys = ["heavy"] * 20
    assert first.salt_batch(keys) == second.salt_batch(keys)


def test_get_all_salted_variants():
    salter = SaltingStrategy({"heavy"}, salt_factor=4)
    assert salter.get_unsalt_keys("heavy") == [
        "heavy_salt_0",
        "heavy_salt_1",
        "heavy_salt_2",
        "heavy_salt_3",
    ]


def test_non_heavy_unsalt_variants():
    salter = SaltingStrategy({"heavy"}, salt_factor=4)
    assert salter.get_unsalt_keys("normal") == ["normal"]


def test_repr():
    salter = SaltingStrategy({"heavy", "heavy2"}, salt_factor=4)
    assert "heavy_keys=2" in repr(salter)
    assert "salt_factor=4" in repr(salter)
