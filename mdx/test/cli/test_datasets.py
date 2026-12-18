import pytest
import os
from pathlib import Path
from mdx_cli import main

# ---------------------------------------------------------
# Dataset extraction
# ---------------------------------------------------------

MDX_ROOT = Path(__file__).resolve().parents[2]

@pytest.fixture(autouse=True)
def working_directory(monkeypatch):
    """Ensure CLI tests execute from the MDX root directory."""
    monkeypatch.chdir(MDX_ROOT)


import os
import boto3
from pathlib import Path


def test_extract_local_dataset():
    rv = main(['--dataset', '-n', 'wb57panthertc4', 'test/fixtures/wb57panthertc4/'])
    assert rv == 0

@pytest.mark.s3
def test_extract_s3_dataset():
    rv = main(['--dataset', '-n', 'wb57panthertc4',
               's3://sharedsbx-private/mdx_test/wb57panthertc4/'])
    assert rv == 0

@pytest.mark.s3
def test_extract_dataset_by_name_and_bucket():
    rv = main(['--dataset', '-n', 'wb57panthertc4',
               '-b', 'ghrcw-private'])
    assert rv == 0

@pytest.mark.s3
def test_extract_dataset_by_collection_definition():
    rv = main(['--dataset', '-c', 'test/fixtures/wb57panthertc4.json',
               '-b', 'sharedsbx-private'])
    assert rv == 0


def test_extract_dataset_with_explicit_module():
    rv = main(['--dataset', '-m', 'ascii', '-n', 'nalma',
               'test/fixtures/nalma/'])
    assert rv == 0

def test_extract_dataset_with_output_directory():
    from tempfile import TemporaryDirectory
    tempdir = TemporaryDirectory()
    tmppath = Path(tempdir.name)
    rv = main(['--dataset', '-n', 'wb57panthertc4',
               '-o', tempdir.name, '-oc',
               'test/fixtures/wb57panthertc4/'])
    output_files = list(tmppath.glob('*.cmr.json'))
    assert len(output_files) > 0


def test_extract_empty_dataset():
    from tempfile import TemporaryDirectory
    tempdir = TemporaryDirectory()
    rv = main(['--dataset', tempdir.name])
    assert rv != 0

@pytest.mark.s3
def test_extract_nonexistent_dataset():
    rv = main(['--dataset', '-n', 'nodata',
               's3://sharedsbx-private/mdx_test/nodata/'])
    assert rv != 0
