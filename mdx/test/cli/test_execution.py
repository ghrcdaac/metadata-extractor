import pytest
import shlex
from pathlib import Path
from mdx_cli import main


MDX_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def working_directory(monkeypatch):
    """Run commands relative to the MDX root directory."""
    monkeypatch.chdir(MDX_ROOT)


def execute_cli(command: str) -> bool:
    """Execute a CLI command and report whether it succeeded."""
    try:
        exit_code = main(shlex.split(command))
        print("exit code: ", exit_code)
    except SystemExit as exc:
        exit_code = exc.code
        print("SystemExit: exit_code: ", exit_code)
    except Exception as exc:
        exit_code = 1
        print("Exception: ", exc)

    return exit_code == 0


@pytest.mark.parametrize(
    'command, expected_success',
    [
        pytest.param(
            '--extract test/fixtures/TC4_CPI_DC8_CP_20070628.txt',
            False,
            id='missing-collection-name'
        ),
        pytest.param(
            '--extract -n dc8cpitc4 '
            'test/fixtures/TC4_CPI_DC8_CP_20070628.txt',
            True,
            id='default-lookup-module'
        ),
        pytest.param(
            '--extract -n dc8cpitc4 '
            'test/fixtures/bad_granule.txt',
            False,
            id='invalid-granule-path'
        ),
        pytest.param(
            '--extract -n dc8cpitc5 '
            'test/fixtures/TC4_CPI_DC8_CP_20070628.txt',
            False,
            id='invalid-collection-name'
        ),
        pytest.param(
            '-n nalma -m ascii '
            'test/fixtures/LM_NALMA_fayetteville_201016_142000.dat.gz',
            True,
            id='explicit-module'
        ),
        pytest.param(
            '-n nalma -m netcdf '
            'test/fixtures/LM_NALMA_fayetteville_201016_142000.dat.gz',
            False,
            id='incorrect-module'
        ),
        pytest.param(
            '-n nalma -m bad '
            'test/fixtures/LM_NALMA_fayetteville_201016_142000.dat.gz',
            False,
            id='invalid-module'
        ),
        pytest.param(
            '--extract -c test/fixtures/dc8cpitc4.json '
            'test/fixtures/TC4_CPI_DC8_CP_20070628.txt',
            True,
            id='collection-definition'
        ),
        pytest.param(
            '--extract -c test/fixtures/bad_collection.json '
            'test/fixtures/TC4_CPI_DC8_CP_20070628.txt',
            False,
            id='invalid-collection-definition'
        ),
    ]
)
def test_extract_execution(command, expected_success):
    assert execute_cli(command) == expected_success

@pytest.mark.s3
@pytest.mark.parametrize(
    'command, expected_success',
    [
        pytest.param(
            '--dataset -n dc8dialtc4 -b ghrcw-private',
            True,
            id='explicit-bucket'
        ),
        pytest.param(
            '--dataset -n dc8dialtc4 -b sharedsbx-fun-circus',
            False,
            id='invalid-bucket'
        ),
        pytest.param(
            '--dataset -c test/fixtures/wb57panthertc4.json '
            '-b sharedsbx-private',
            True,
            id='collection-definition-and-bucket'
        ),
    ]
)
def test_s3_dataset_execution(command, expected_success):
    assert execute_cli(command) == expected_success