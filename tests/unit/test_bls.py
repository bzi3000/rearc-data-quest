import pytest

from ingestion import bls


@pytest.mark.skip(reason="TODO: implement list_remote_files against a saved BLS listing fixture")
def test_list_remote_files_parses_listing():
    ...


@pytest.mark.skip(reason="TODO: implement exceeds_row_drop")
@pytest.mark.parametrize("prev,new,expected", [(100, 95, False), (100, 89, True), (None, 10, False)])
def test_row_drop_guard(prev, new, expected):
    assert bls.exceeds_row_drop(prev, new, 0.10) is expected
