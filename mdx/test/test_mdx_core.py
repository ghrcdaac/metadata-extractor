"""MDX core unit and regression tests. No live AWS calls."""
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call
import json
import pytest
from botocore.exceptions import ClientError
import metadata_extractor as core
from metadata_extractor import MDX

FIXTURES = Path(__file__).resolve().parent / 'fixtures'

@pytest.fixture
def mdx():
    return MDX()

@pytest.fixture
def config():
    return {'collection_name': 'dc8cpitc4', 'collection_version': 1,
            'metadata_extractor_vars': [{'module': 'lookup'}], 'cmr_output': False}

@pytest.fixture(autouse=True)
def isolated_defaults(monkeypatch):
    monkeypatch.setattr(core, 'mdx_defaults', {})

@pytest.fixture
def granule(tmp_path):
    p = tmp_path / 'granule.txt'
    p.touch()
    return str(p)

# Processor wrappers: test selection, forwarding, regex rejection and result.
CASES = [
    ('netcdf', 'generic', 'file.nc4', 'src', 'ExtractNetCDFMetadata', 'netCDF-4',
     {'time_variable_key': None, 'lon_variable_key': None, 'lat_variable_key': None, 'time_units': 'units'}),
    ('csv', 'generic', 'file.csv', 'src', 'ExtractCSVMetadata', 'CSV',
     {'time_position': 0, 'lon_postion': 15, 'lat_postion': 16, 'time_units': 'hours'}),
    ('binary', 'aces1cont', 'file.bin', 'processing', 'ExtractAces1ContMetadata', 'Binary', {}),
    ('ascii', 'nalma', 'file.dat.gz', 'processing', 'ExtractNalmaMetadata', 'ASCII', {}),
    ('kml', 'gpmsatpaifld', 'file.kml', 'processing', 'ExtractGpmsatpaifldMetadata', 'KML', {}),
    ('browse', 'gpmlipiphx', 'file.png', 'processing', 'ExtractGpmlipiphxPNGMetadata', 'PNG', {}),
    ('avi', 'gpmpipicepop', 'file.avi', 'processing', 'ExtractGpmpipicepopAVIMetadata', 'AVI', {}),
    ('legacy', 'generic', 'file.txt', 'processing', 'ExtractLegacyMetadata', 'ASCII', {}),
    ('lookup', 'dc8cpitc4', 'file.txt', 'processing', 'ExtractLookupMetadata', 'Not Provided', {}),
]

@pytest.mark.parametrize('module,name,path,namespace,cls,fmt,extra', CASES, ids=[c[0] for c in CASES])
@pytest.mark.parametrize('matches', [True, False], ids=['match', 'no-match'])
def test_processor_wrapper(monkeypatch, module, name, path, namespace, cls, fmt, extra, matches):
    constructor = Mock()
    expected = {'GranuleUR': path}
    constructor.return_value.get_metadata.return_value = expected
    monkeypatch.setattr(getattr(core, namespace), cls, constructor)
    result = getattr(MDX, f'extract_{module}_metadata')(name, 1, path, {'regex': '.*' if matches else '^never$'})
    if matches:
        assert result == expected
        constructor.assert_called_once_with(path)
        constructor.return_value.get_metadata.assert_called_once_with(ds_short_name=name, version=1, format=fmt, **extra)
    else:
        assert result == {}
        constructor.assert_not_called()

@pytest.mark.parametrize('module', ['binary', 'ascii', 'kml', 'browse', 'avi'])
def test_unknown_collection(module):
    with pytest.raises(KeyError, match='No .* processing module'):
        getattr(MDX, f'extract_{module}_metadata')('unknown_collection', 1, 'file.dat', {})

@pytest.mark.parametrize('module', ['netcdf','csv','binary','ascii','kml','browse','avi','legacy','lookup','lookup_fallback'])
def test_extract_dispatch(mdx, config, granule, tmp_path, monkeypatch, module):
    rule = {'module': module}
    config['metadata_extractor_vars'] = [rule]
    processor = Mock(return_value={'GranuleUR': 'granule.txt'})
    monkeypatch.setattr(mdx, f'extract_{"lookup" if module == "lookup_fallback" else module}_metadata', processor)
    assert mdx.extract_metadata(granule, config, str(tmp_path)) == processor.return_value
    processor.assert_called_once_with('dc8cpitc4', 1, granule, rule)

@pytest.mark.parametrize('enabled', [True, False, None], ids=['enabled','disabled','legacy-default'])
def test_cmr_output(mdx, config, granule, tmp_path, monkeypatch, enabled):
    if enabled is None:
        config.pop('cmr_output')
    else:
        config['cmr_output'] = enabled
    data = {'GranuleUR': 'granule.txt'}
    monkeypatch.setattr(mdx, 'extract_lookup_metadata', Mock(return_value=data))
    writer = Mock()
    monkeypatch.setattr(mdx, 'generate_json_data', writer)
    assert mdx.extract_metadata(granule, config, str(tmp_path)) == data
    if enabled is False:
        writer.assert_not_called()
    else:
        writer.assert_called_once_with(data=data, output_folder=str(tmp_path))

def test_generate_json_data(monkeypatch, tmp_path):
    generator = Mock()
    monkeypatch.setattr(core.src, 'GenerateUmmGJson', generator)
    data = {'GranuleUR': 'granule.txt'}
    assert MDX.generate_json_data(data, str(tmp_path)) is None
    generator.assert_called_once_with(data)
    generator.return_value.generate_umm_json_file.assert_called_once_with(output_folder=str(tmp_path))

def test_missing_local_file(mdx, config, tmp_path):
    config['metadata_extractor_vars'] = [{'module': 'ascii'}]
    assert mdx.extract_metadata(str(tmp_path/'missing.txt'), config, str(tmp_path)) == {}

def test_unknown_module(mdx, config, granule, tmp_path):
    config['metadata_extractor_vars'] = [{'module': 'bad'}]
    with pytest.raises(KeyError, match='Unknown processing module'):
        mdx.extract_metadata(granule, config, str(tmp_path))

def test_lookup_without_local_file(mdx, config, tmp_path, monkeypatch):
    """Regression: Cumulus lookup may supply a prospective local path."""
    processor = Mock(return_value={'GranuleUR': 'granule.txt'})
    monkeypatch.setattr(mdx, 'extract_lookup_metadata', processor)
    assert mdx.extract_metadata(str(tmp_path/'granule.txt'), config, str(tmp_path)) == processor.return_value
    processor.assert_called_once()

@pytest.mark.parametrize('s3', [False, True])
@pytest.mark.parametrize('base_url', [
    'https://example.org/collection',
    'https://example.org/collection/',
])
def test_access_url(
    mdx, config, granule, tmp_path, monkeypatch, s3, base_url
):
    config['access_url_base'] = base_url
    monkeypatch.setattr(
        mdx,
        'extract_lookup_metadata',
        Mock(return_value={'GranuleUR': 'granule.txt'})
    )
    path = 's3://bucket/prefix/granule.txt' if s3 else granule
    result = mdx.extract_metadata(path, config, str(tmp_path))
    assert result['OnlineAccessURL'] == (
        'https://example.org/collection/granule.txt'
    )

@pytest.mark.parametrize('with_url', [False, True])
def test_rule_fallback(mdx, config, granule, tmp_path, monkeypatch, with_url):
    config['metadata_extractor_vars'] = [{'module': 'lookup'}, {'module': 'ascii'}]
    if with_url:
        config['access_url_base'] = 'https://example.org/collection/'
    first = Mock(return_value={})
    second = Mock(return_value={'GranuleUR': 'granule.txt'})
    monkeypatch.setattr(mdx, 'extract_lookup_metadata', first)
    monkeypatch.setattr(mdx, 'extract_ascii_metadata', second)
    assert mdx.extract_metadata(granule, config, str(tmp_path))['GranuleUR'] == 'granule.txt'
    first.assert_called_once()
    second.assert_called_once()

def test_no_matching_rule(mdx, config, granule, tmp_path, monkeypatch):
    config['access_url_base'] = 'https://example.org/collection/'
    monkeypatch.setattr(mdx, 'extract_lookup_metadata', Mock(return_value={}))
    assert mdx.extract_metadata(granule, config, str(tmp_path)) == {}

@pytest.mark.parametrize('module,download', [('lookup',False),('ascii',True)])
def test_s3_extraction(mdx, config, granule, tmp_path, monkeypatch, module, download):
    uri = 's3://bucket/prefix/granule.txt'
    rule = {'module': module}
    config['metadata_extractor_vars'] = [rule]
    fetch = Mock(return_value=granule)
    processor = Mock(return_value={'GranuleUR': 'granule.txt'})
    monkeypatch.setattr(mdx, 'download_s3_file_to_temp', fetch)
    monkeypatch.setattr(mdx, f'extract_{module}_metadata', processor)
    assert mdx.extract_metadata(uri, config, str(tmp_path)) == processor.return_value
    if download:
        fetch.assert_called_once_with(uri)
    else:
        fetch.assert_not_called()
    processor.assert_called_once_with('dc8cpitc4', 1, granule if download else uri, rule)

@pytest.mark.parametrize('path,prefix,filename', [('s3://bucket/file.nc','', 'file.nc'),('s3://bucket/a/b/file.nc','a/b/','file.nc'),('s3://bucket/a/b/','a/b/','')])
def test_parse_s3_path(path,prefix,filename):
    assert MDX.parse_path(path) == {'path_type':'s3_path','path':path,'s3_path':prefix+filename,'bucket':'bucket','prefix':prefix,'filename':filename}

@pytest.mark.parametrize('path', ['s3://','s3:///file.nc'])
def test_invalid_s3_path(path):
    with pytest.raises(ValueError, match='Invalid S3 path'):
        MDX.parse_path(path)

@pytest.mark.parametrize('path', ['file.nc','./a/file.nc','/tmp/file.nc'])
def test_parse_local_path(path):
    assert MDX.parse_path(path) == {'path_type':'local_path','path':path,'bucket':None,'prefix':None}

def test_walk_local(tmp_path):
    (tmp_path/'nested').mkdir()
    files = [tmp_path/'a.txt',tmp_path/'nested'/'b.txt']
    for p in files: p.touch()
    assert set(MDX.walk_local(str(tmp_path))) == {str(p) for p in files}

def test_walk_s3(monkeypatch):
    client = Mock()
    paginator = client.get_paginator.return_value
    paginator.paginate.return_value = [{'Contents':[{'Key':'a/'},{'Key':'a/one.txt'}]}, {}, {'Contents':[{'Key':'a/b/two.txt'}]}]
    monkeypatch.setattr(core.boto3, 'client', Mock(return_value=client))
    assert list(MDX.walk_s3(bucket='bucket',prefix='a/')) == ['s3://bucket/a/one.txt','s3://bucket/a/b/two.txt']
    client.get_paginator.assert_called_once_with('list_objects_v2')
    paginator.paginate.assert_called_once_with(Bucket='bucket',Prefix='a/')

@pytest.mark.parametrize('bucket, key', [
    ('bucket', 'file.txt'),
    ('bucket', 'a/file.txt'),
    ('bucket', 'a/b/c/file.txt'),
    ('another-bucket', 'a/file.txt'),
])

def test_download_s3_file(monkeypatch, tmp_path, bucket, key):
    client = Mock()
    monkeypatch.setattr(
        core.boto3, 'client', Mock(return_value=client)
    )
    monkeypatch.setattr(
        core, 'tempdir', SimpleNamespace(name=str(tmp_path))
    )
    def download(**kwargs):
        Path(kwargs['Filename']).write_bytes(b'test data')
    client.download_file.side_effect = download
    expected_path = tmp_path / bucket / key
    path = MDX.download_s3_file_to_temp(
        f's3://{bucket}/{key}'
    )
    assert Path(path) == expected_path
    assert expected_path.is_file()
    assert expected_path.read_bytes() == b'test data'
    client.download_file.assert_called_once_with(
        Bucket=bucket,
        Key=key,
        Filename=str(expected_path)
    )

def test_download_s3_filename_collision(monkeypatch, tmp_path):
    client = Mock()
    monkeypatch.setattr(
        core.boto3, 'client', Mock(return_value=client)
    )
    monkeypatch.setattr(
        core, 'tempdir', SimpleNamespace(name=str(tmp_path))
    )
    def download(**kwargs):
        Path(kwargs['Filename']).write_text(kwargs['Key'])
    client.download_file.side_effect = download
    path1 = MDX.download_s3_file_to_temp(
        's3://bucket/a/file.txt'
    )
    path2 = MDX.download_s3_file_to_temp(
        's3://bucket/b/file.txt'
    )
    assert path1 != path2
    assert Path(path1).read_text() == 'a/file.txt'
    assert Path(path2).read_text() == 'b/file.txt'

def test_download_failure(monkeypatch, tmp_path):
    client = Mock()
    client.download_file.side_effect = ClientError(
        {
            'Error': {
                'Code': 'AccessDenied',
                'Message': 'Denied'
            }
        },
        'GetObject'
    )
    monkeypatch.setattr(
        core.boto3, 'client', Mock(return_value=client)
    )
    monkeypatch.setattr(
        core, 'tempdir', SimpleNamespace(name=str(tmp_path))
    )
    with pytest.raises(ClientError, match='AccessDenied'):
        MDX.download_s3_file_to_temp(
            's3://bucket/a/file.txt'
        )

@pytest.mark.parametrize('path, error', [
    ('file.txt', 'Not an S3 path'),
    ('/tmp/file.txt', 'Not an S3 path'),
    ('s3://bucket', 'S3 path does not identify a file'),
    ('s3://bucket/', 'S3 path does not identify a file'),
    ('s3://bucket/a/', 'S3 path does not identify a file'),
    ('s3://bucket/../../file.txt', 'Unsafe S3 key'),
])
def test_download_invalid_path(monkeypatch, tmp_path, path, error):
    client_factory = Mock()

    monkeypatch.setattr(core.boto3, 'client', client_factory)
    monkeypatch.setattr(
        core, 'tempdir', SimpleNamespace(name=str(tmp_path))
    )
    with pytest.raises(ValueError, match=error):
        MDX.download_s3_file_to_temp(path)

    client_factory.assert_not_called()

def test_extract_local_dataset(mdx,config,tmp_path,monkeypatch):
    config['metadata_extractor_vars'] = [{'module':'lookup','regex':r'.*\.txt$'}]
    paths = [tmp_path/'a.txt',tmp_path/'b.txt',tmp_path/'ignore.json']
    for p in paths: p.touch()
    processor = Mock(side_effect=lambda path,*args: {'GranuleUR':Path(path).name})
    monkeypatch.setattr(mdx,'extract_metadata',processor)
    result = mdx.extract_dataset(MDX.parse_path(str(tmp_path)),config,output_path=str(tmp_path))
    assert {d['GranuleUR'] for d in result} == {'a.txt','b.txt'}
    assert processor.call_count == 2
    processor.assert_has_calls([call(str(p),config,str(tmp_path)) for p in paths[:2]],any_order=True)

@pytest.mark.parametrize('configured_bucket',[None,'default_bucket'])
def test_dataset_s3_uri_precedence(mdx,config,monkeypatch,configured_bucket):
    if configured_bucket: config['bucket'] = configured_bucket
    walker = Mock(return_value=iter([]))
    monkeypatch.setattr(mdx,'walk_s3',walker)
    assert mdx.extract_dataset(MDX.parse_path('s3://actual-bucket/a/'),config) == []
    walker.assert_called_once_with(bucket='actual-bucket',prefix='a/')

def test_dataset_missing_bucket(mdx,config):
    with pytest.raises(ValueError,match='Could not determine bucket'):
        mdx.extract_dataset(None,config)

def test_dataset_missing_collection(mdx):
    with pytest.raises(ValueError,match='No collection_name'):
        mdx.extract_dataset(None,{})

def test_real_lookup_metadata(tmp_path,config):
    path = FIXTURES/'TC4_CPI_DC8_CP_20070628.txt'
    assert path.is_file(), f'Missing fixture: {path}'
    config['cmr_output'] = True
    data = MDX().extract_metadata(str(path),config,str(tmp_path))
    assert data
    output = list(tmp_path.glob('*.cmr.json'))
    assert len(output) == 1
    assert json.loads(output[0].read_text(encoding='utf-8'))

def test_legacy_lookup_baseline(tmp_path,config):
    baseline = FIXTURES/'mdx_core_baseline'/'dc8cpitc4.json'
    if not baseline.is_file(): pytest.skip('Capture pre-migration metadata dictionary first')
    actual = MDX().extract_metadata(str(FIXTURES/'TC4_CPI_DC8_CP_20070628.txt'),config,str(tmp_path))
    assert actual == json.loads(baseline.read_text(encoding='utf-8'))


@pytest.mark.parametrize('path', [
    's3://my-bucket',
    's3://my-bucket/'
])
def test_parse_s3_bucket_root(path):
    result = MDX.parse_path(path)

    assert result == {
        'path_type': 's3_path',
        'path': path,
        's3_path': '',
        'bucket': 'my-bucket',
        'prefix': '',
        'filename': ''
    }