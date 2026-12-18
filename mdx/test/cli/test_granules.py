import pytest
from pathlib import Path
from mdx_cli import main

# ---------------------------------------------------------
# Individual granule extraction
# ---------------------------------------------------------

MDX_ROOT = Path(__file__).resolve().parents[2]

@pytest.fixture(autouse=True)
def working_directory(monkeypatch):
    """Ensure CLI tests execute from the MDX root directory."""
    monkeypatch.chdir(MDX_ROOT)


def test_extract_local_granule():
    rv = main(['--extract', '-n', 'dc8cpitc4',
               'test/fixtures/TC4_CPI_DC8_CP_20070628.txt'])
    assert rv == 0


def test_extract_s3_granule():
    rv = main(['--extract',
               's3://sharedsbx-private/mdx_test/wb57panthertc4/TC4_WB57_PANTHER_20070803_ECD.txt'])
    assert rv == 0


def test_extract_multiple_granules():
    rv = main(['--extract',
               's3://sharedsbx-private/mdx_test/wb57panthertc4/TC4_WB57_PANTHER_20070803_ECD.txt',
               's3://sharedsbx-private/mdx_test/wb57panthertc4/TC4_WB57_PANTHER_20070805_ECD.txt',
               's3://sharedsbx-private/mdx_test/wb57panthertc4/TC4_WB57_PANTHER_20070806_ECD.txt,'
               's3://sharedsbx-private/mdx_test/wb57panthertc4/TC4_WB57_PANTHER_20070808_ECD.txt'])
    assert rv == 0


def test_extract_multiple_collections():
    rv = main(['--extract',
               's3://sharedsbx-private/mdx_test/wb57panthertc4/TC4_WB57_PANTHER_20070803_ECD.txt',
               's3://sharedsbx-private/dc8cpitc4/TC4_CPI_DC8_CP_20070628.txt'])
    assert rv == 0


def test_extract_mixed_paths():
    rv = main(['--extract',
               's3://sharedsbx-private/mdx_test/wb57panthertc4/TC4_WB57_PANTHER_20070803_ECD.txt',
               'test/fixtures/TC4_CPI_DC8_CP_20070628.txt'])
    assert rv == 0


def test_extract_with_collection_definition():
    rv = main(['--extract',
               '-c', 'test/fixtures/dc8cpitc4.json',
               'test/fixtures/TC4_CPI_DC8_CP_20070628.txt'])
    assert rv == 0


def test_extract_with_explicit_module():
    rv = main(['--extract',
               '-n', 'nalma', '-m', 'ascii',
               'test/fixtures/LM_NALMA_fayetteville_201016_142000.dat.gz'])
    assert rv == 0


def test_extract_with_output_directory():
    from tempfile import TemporaryDirectory
    tempdir = TemporaryDirectory()
    tmppath = Path(tempdir.name)
    rv = main(['--extract', '-n', 'dc8cpitc4',
               '-o', tempdir.name, '-oc',
               'test/fixtures/TC4_CPI_DC8_CP_20070628.txt'])
    output_files = list(tmppath.glob('*.cmr.json'))
    assert len(output_files) > 0


def test_extract_without_paths():
    rv = main(['--extract',
               '-n', 'dc8cpitc4',
               '-b', 'sharedsbx-private'])
    assert rv != 0


def test_extract_nonexistent_granule():
    rv = main(['--extract', '-n', 'dc8cpitc4',
               'test/fixtures/bad_granule.txt'])
    assert rv != 0
