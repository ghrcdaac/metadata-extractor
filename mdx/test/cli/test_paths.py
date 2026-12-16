import pytest
from mdx_cli import parse_path

@pytest.mark.parametrize('path', [
    '/data/gpmarsifld/file.nc',
    './gpmarsifld/file.nc',
    'gpmarsifld/file.nc',
    'file.nc',
    r'C:\data\gpmarsifld\file.nc',
    '/data/my files/file.nc',
])
def test_parse_local_path(path):
    result = parse_path(path)

    assert result['path_type'] == 'local_path'
    assert result['path'] == path
    assert result['bucket'] is None
    assert result['prefix'] is None

@pytest.mark.parametrize('path, bucket, prefix, filename', [
    (
        's3://my-bucket/gpmarsifld/file.nc',
        'my-bucket',
        'gpmarsifld/',
        'file.nc'
    ),
    (
        's3://my-bucket/a/b/c/file.nc',
        'my-bucket',
        'a/b/c/',
        'file.nc'
    ),
    (
        's3://my-bucket/file.nc',
        'my-bucket',
        '',
        'file.nc'
    ),
    (
        's3://my-bucket/gpmarsifld/',
        'my-bucket',
        'gpmarsifld/',
        ''
    ),
])
def test_parse_s3_path(path, bucket, prefix, filename):
    result = parse_path(path)

    assert result['path_type'] == 's3_path'
    assert result['path'] == path
    assert result['bucket'] == bucket
    assert result['prefix'] == prefix
    assert result['filename'] == filename

@pytest.mark.parametrize('path', [
    's3://',
    's3:///file.nc',
])
def test_parse_invalid_s3_path(path):
    with pytest.raises(ValueError):
        parse_path(path)
