import json
import pytest
from pathlib import Path
from mdx_cli import parse_args, mdx_config, mdx_defaults, assume_collection_name_from_path

# ---------------------------------------------------------
# Configuration resolution
# ---------------------------------------------------------

MDX_ROOT = Path(__file__).resolve().parents[2]

@pytest.fixture(autouse=True)
def working_directory(monkeypatch):
    """Ensure CLI tests execute from the MDX root directory."""
    monkeypatch.chdir(MDX_ROOT)


@pytest.mark.parametrize('path, expected_name', [
    ('/data/gpmarsifld/file.nc', 'gpmarsifld'),
    ('gpmarsifld/file.nc', 'gpmarsifld'),
    ('./gpmarsifld/file.nc', 'gpmarsifld'),
    ('s3://bucket/gpmarsifld/file.nc', 'gpmarsifld'),
    ('C:/data/gpmarsifld/file.nc', 'gpmarsifld'),
])
def test_infer_collection_name(path, expected_name):
    args = parse_args([path])
    config = mdx_config(args)
    assume_collection_name_from_path(path, config, command='extract')
    assert 'collection_name' in config
    assert config['collection_name'] == expected_name

@pytest.mark.parametrize('argv, expected', [
    ([], False),
    (['-oc'], True),
    (['--output_cmr'], True),
    (['-nc'], False),
    (['--no_cmr'], False),
])
def test_cmr_output_config(argv, expected):
    args = parse_args(argv)
    config = mdx_config(args)
    assert config['cmr_output'] is expected


def test_explicit_collection_name():
    args = parse_args(['-n', 'dc8cpitc4'])
    config = mdx_config(args)
    assert config['collection_name'] == 'dc8cpitc4'


def test_load_collection_definition():
    args = parse_args(['-c', 'test/fixtures/dc8cpitc4.json'])
    config = mdx_config(args)
    assert 'collection' in config
    assert config['collection_name'] == 'dc8cpitc4'


def test_default_module():
    args = parse_args([])
    config = mdx_config(args)
    assert config['module'] == 'lookup'


def test_explicit_module():
    args = parse_args(['-m', 'ascii'])
    config = mdx_config(args)
    assert config['module'] == 'ascii'


def test_collection_name_precedence():
    args = parse_args(['-n', 'dc8cpitc4', 'path/to/collection/granule.txt'])
    config = mdx_config(args)
    assert config['collection_name'] == 'dc8cpitc4'


def test_default_bucket():
    if 's3' not in mdx_defaults:
        mdx_defaults['s3'] = {}
    if 'cli' not in mdx_defaults:
        mdx_defaults['cli'] = {}
    mdx_defaults['cli']['assume_default_bucket'] = True
    mdx_defaults['s3']['bucket'] = 'default_bucket'
    args = parse_args([])
    config = mdx_config(args)
    assert config['bucket'] == 'default_bucket'


def test_bucket_conflict():
    if 's3' not in mdx_defaults:
        mdx_defaults['s3'] = {}
    if 'cli' not in mdx_defaults:
        mdx_defaults['cli'] = {}
    mdx_defaults['cli']['assume_default_bucket'] = True
    mdx_defaults['s3']['bucket'] = 'default_bucket'
    args = parse_args(['-b', 'not_default_bucket'])
    config = mdx_config(args)
    assert config['bucket'] == 'not_default_bucket'


def test_missing_collection_definition():
    args = parse_args(['-c', 'test/fixtures/no_collection.json'])
    with pytest.raises(FileNotFoundError):
        mdx_config(args)


def test_invalid_collection_definition():
    args = parse_args(['-c', 'test/fixtures/nalma_bad.json'])
    with pytest.raises(json.decoder.JSONDecodeError):
        mdx_config(args)


def test_missing_collection_name(caplog):
    args = parse_args(['test/fixtures/granule.txt'])
    config = mdx_config(args)
    assert 'collection_name' not in config
