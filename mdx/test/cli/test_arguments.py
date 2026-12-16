
import pytest
from mdx_cli import parse_args

@pytest.mark.parametrize('argv, expected_command', [
    (['file.nc'], 'extract_metadata'),
    (['--extract', 'file.nc'], 'extract_metadata'),
    (['--extract_metadata', 'file.nc'], 'extract_metadata'),
    (['--dataset', 'dataset/'], 'extract_dataset'),
    (['--extract_dataset', 'dataset/'], 'extract_dataset'),
])
def test_command_selection(argv, expected_command):
    args = parse_args(argv)

    assert args.command == expected_command

@pytest.mark.parametrize('option, value, dest', [
    ('-n', 'gpmarsifld', 'name'),
    ('--name', 'gpmarsifld', 'name'),
    ('-c', 'collection.json', 'collection'),
    ('--collection', 'collection.json', 'collection'),
    ('-b', 'my-bucket', 'bucket'),
    ('--bucket', 'my-bucket', 'bucket'),
    ('-m', 'netcdf', 'module'),
    ('--module', 'netcdf', 'module'),
    ('-o', '/tmp/output', 'output'),
    ('--output', '/tmp/output', 'output'),
])
def test_optional_arguments(option, value, dest):
    args = parse_args([option, value, 'file.nc'])

    assert getattr(args, dest) == value

@pytest.mark.parametrize('argv, expected', [
    ([], False),
    (['-oc'], True),
    (['--output_cmr'], True),
    (['-nc'], False),
    (['--no_cmr'], False),
])
def test_cmr_output(argv, expected):
    args = parse_args(argv)

    assert args.cmr_output is expected

@pytest.mark.parametrize('argv, expected', [
    (['file.nc'], False),
    (['-v', 'file.nc'], True),
    (['--verbose', 'file.nc'], True),
])
def test_verbose(argv, expected):
    args = parse_args(argv)

    assert args.verbose is expected

def test_combined_arguments():
    args = parse_args([
        '--extract',
        '-n', 'gpmarsifld',
        '-c', 'collection.json',
        '-b', 'my-bucket',
        '-m', 'netcdf',
        '-o', '/tmp/output',
        '-oc',
        '-v',
        'file1.nc',
        'file2.nc'
    ])

    assert args.command == 'extract_metadata'
    assert args.name == 'gpmarsifld'
    assert args.collection == 'collection.json'
    assert args.bucket == 'my-bucket'
    assert args.module == 'netcdf'
    assert args.output == '/tmp/output'
    assert args.verbose is True
    assert args.paths == ['file1.nc', 'file2.nc']

@pytest.mark.parametrize('paths', [
    [],
    ['file.nc'],
    ['file1.nc', 'file2.nc'],
    ['/data/collection/file.nc'],
    ['s3://bucket/collection/file.nc'],
    [
        '/data/collection/file1.nc',
        's3://bucket/collection/file2.nc'
    ],
    ['/data/my files/file.nc'],
])
def test_positional_paths(paths):
    args = parse_args(paths)

    assert args.paths == paths

@pytest.mark.parametrize('argv', [
    ['--bogus'],
    ['--extract', '--dataset'],
    ['--name'],
    ['--collection'],
    ['--bucket'],
    ['--module'],
    ['--output'],
    (['-oc', '-nc']),
    (['-nc', '-oc']),
    (['--output_cmr', '--no_cmr']),
    (['--no_cmr', '--output_cmr']),
])
def test_invalid_arguments(argv):
    with pytest.raises(SystemExit) as exc:
        parse_args(argv)

    assert exc.value.code == 2

@pytest.mark.parametrize('option', ['-h', '--help'])
def test_help(option, capsys):
    with pytest.raises(SystemExit) as exc:
        parse_args([option])

    assert exc.value.code == 0

    captured = capsys.readouterr()

    assert 'usage:' in captured.out
    assert '--extract' in captured.out
    assert '--dataset' in captured.out
    assert '--collection' in captured.out
