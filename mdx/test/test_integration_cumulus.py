"""Cumulus adapter integration tests with recorded events and mocked uploads."""
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
import pytest
import mdx_cumulus as adapter
from mdx_cumulus import MDXCumulus

FIXTURES = Path(__file__).resolve().parent / 'fixtures'

@pytest.fixture
def raw_event():
    return json.loads((FIXTURES/'cumulus_raw_event.json').read_text(encoding='utf-8'))

@pytest.fixture
def adapted_event():
    return json.loads((FIXTURES/'cumulus_adapted_event.json').read_text(encoding='utf-8'))

@pytest.fixture
def lambda_context():
    return SimpleNamespace(aws_request_id='local-test', function_name='mdx-test',
                           invoked_function_arn='arn:aws:lambda:us-west-2:000000000000:function:mdx-test',
                           function_version='$LATEST', memory_limit_in_mb=1024,
                           get_remaining_time_in_millis=lambda: 300000)

@pytest.fixture
def cumulus(adapted_event,tmp_path,monkeypatch):
    monkeypatch.delenv('EBS_MNT',raising=False)
    monkeypatch.delenv('efs_mount_path',raising=False)
    # Constructor signature based on previously supplied adapter; verify locally.
    return MDXCumulus(input=adapted_event['input'],config=adapted_event['config'],path=str(tmp_path/'work'))

@pytest.fixture
def fake_upload(cumulus,adapted_event,monkeypatch):
    """Replace network upload, but derive returned URIs from actual output files."""
    source = adapted_event['input']['granules'][0]['files'][0]
    bucket, key = source['bucket'], source['key']
    prefix = key.rsplit('/',1)[0]
    def upload(published=False):
        uris = []
        for output in cumulus.output:
            name = Path(output).name
            # Verify a generated metadata file really exists before simulating upload.
            if name.endswith('.cmr.json'):
                assert Path(output).is_file()
                assert json.loads(Path(output).read_text(encoding='utf-8'))
            uris.append(f's3://{bucket}/{prefix}/{name}')
        return uris
    mock = Mock(side_effect=upload)
    monkeypatch.setattr(cumulus,'upload_output_files',mock)
    # Lookup fixture should not download the original granule.
    monkeypatch.setattr(cumulus,'fetch_all',Mock(side_effect=AssertionError('Unexpected download for lookup')))
    return mock


def assert_workflow_output(result, granule_id, bucket):
    assert isinstance(result,dict)
    assert result['system_bucket'] == bucket
    assert result['input'], 'No uploaded file URIs returned'
    granule = next(g for g in result['granules'] if g['granuleId']==granule_id)
    files = {f['fileName']:f for f in granule['files']}
    assert granule_id in files
    name = granule_id+'.cmr.json'
    assert name in files, 'Missing CMR JSON record'
    record = files[name]
    assert record['bucket'] == bucket
    assert record['key'].endswith('/'+name)
    assert record['size'] > 0
    assert f"s3://{record['bucket']}/{record['key']}" in result['input']


def test_adapted_lookup_workflow(cumulus,adapted_event,fake_upload):
    """Real extraction and JSON generation; no real S3 upload."""
    granule_id = adapted_event['input']['granules'][0]['granuleId']
    bucket = adapted_event['config']['bucket']
    result = cumulus.process()
    fake_upload.assert_called_once()
    assert_workflow_output(result,granule_id,bucket)


def test_handler_delegation(raw_event,lambda_context,monkeypatch):
    """Entry point wiring only, not actual CMA execution."""
    runner = Mock(return_value={'test':'result'})
    monkeypatch.setattr(adapter,'run_cumulus_task',runner)
    assert adapter.handler(raw_event,lambda_context) == runner.return_value
    runner.assert_called_once_with(adapter.task,raw_event,lambda_context)


def test_task_delegation(adapted_event,lambda_context,monkeypatch):
    constructor = Mock()
    constructor.return_value.process.return_value = {'test':'result'}
    monkeypatch.setattr(adapter,'MDXCumulus',constructor)
    assert adapter.task(adapted_event,lambda_context) == constructor.return_value.process.return_value
    constructor.assert_called_once_with(input=adapted_event['input'],config=adapted_event['config'])
    constructor.return_value.process.assert_called_once_with()


def test_full_handler_with_cma(raw_event,lambda_context):
    pytest.skip('Enable after isolating CMA AWS calls, adapter downloads/uploads and temporary paths')
