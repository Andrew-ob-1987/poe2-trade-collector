from ggg_coverage import extract_ids

import pytest
import ggg_coverage as coverage


def test_extract_ids_valid():
    names = {
        "ggg/poe2/hourly/1734048000.json",
        "ggg/poe2/hourly/1734051600.json",
    }

    assert extract_ids(names, ".json") == {
        1734048000,
        1734051600,
    }


def test_extract_ids_invalid():
    names = {
        "ggg/poe2/hourly/invalid.json",
        "ggg/poe2/hourly/1734048001.json",
        "ggg/poe2/hourly/0.json",
        "ggg/poe2/hourly/-3600.json",
        "ggg/poe2/hourly/1734048000.txt",
    }

    assert extract_ids(names, ".json") == set()


def test_extract_ids_empty():
    assert extract_ids(set(), ".json") == set()


def test_extract_ids_duplicates():
    names = {
        "ggg/poe2/hourly/1734048000.json",
        "ggg/poe2/hourly/1734048000.json",
    }

    assert extract_ids(names, ".json") == {
        1734048000,
    }


def test_extract_ids_mixed():
    names = {
        "ggg/poe2/hourly/1734048000.json",
        "ggg/poe2/hourly/invalid.json",
        "ggg/poe2/hourly/1734048001.json",
        "ggg/poe2/hourly/1734051600.json",
    }

    assert extract_ids(names, ".json") == {
        1734048000,
        1734051600,
    }

def test_timestamp_prefixes_single_block():
    assert coverage.timestamp_prefixes(
        1734000000,
        1734100000,
    ) == ["17340"]


def test_timestamp_prefixes_multiple_blocks():
    assert coverage.timestamp_prefixes(
        1734000000,
        1734300000,
    ) == [
        "17340",
        "17341",
        "17342",
    ]


def test_timestamp_prefixes_unaligned_range():
    prefixes = coverage.timestamp_prefixes(
        1234,
        1267,
    )

    for value in range(1200, 1300):
        matched = any(
            str(value).startswith(prefix)
            for prefix in prefixes
        )

        assert matched == (1234 <= value < 1267)


@pytest.mark.parametrize(
    "start_id,end_id",
    [
        (0, 100),
        (-1, 100),
        (100, 100),
        (200, 100),
        ("100", 200),
        (100, "200"),
        (True, 200),
    ],
)
def test_timestamp_prefixes_invalid_range(
    start_id,
    end_id,
):
    with pytest.raises(ValueError):
        coverage.timestamp_prefixes(
            start_id,
            end_id,
        )