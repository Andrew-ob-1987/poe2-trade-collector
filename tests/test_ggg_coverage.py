from ggg_coverage import extract_ids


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