"""Command-line interface for MDX."""
import os
import argparse
import json
from pathlib import Path
from typing import Any
from pprint import pprint
import tomlkit
from helpers import get_logger

# Suppress Py-ART notices
os.environ['PYART_QUIET'] = '1'

from metadata_extractor import MDX

logger = get_logger()

with open('mdx.toml', 'r', encoding='utf-8') as fp:
    mdx_defaults = tomlkit.load(fp).unwrap()

def parse_collection(collection_path: str|Path) -> dict:
    """Parse collection definition file for dataset config."""
    # Don't need to parse the whole thing probably
    if isinstance(collection_path, str):
        collection_path = Path(collection_path)
    if not collection_path.is_file():
        raise ValueError(f"Invalid collection path: {collection_path!r}")
    with open(collection_path) as f:
        collection = json.load(f)
    if collection['process'] != 'metadataextractor':
        raise ValueError(f"Collection definition has unexpected value for 'proces': {collection['process']!r}")
    config = {
        'collection_name': collection['collection_name'],
        'collection_version': collection['collection_version'],
        'files': collection['collection_files'],
        'collection': collection,
    }
    if 'meta' in collection:
        if 'metadata_extractor' in collection['meta']:
            config['metadata_extractor_vars'] = collection['meta']['metadata_extractor']
        config['provider_path'] = collection['provider_path']
    return config

def mdx_config(args) -> dict[str, Any]:
    """Setup config variable from CLI arguments."""
    config = {}
    print(args)
    if args.verbose:
        config['verbose'] = True
    else:
        config['verbose'] = False
    if args.name:
        config['collection_name'] = args.name
    if args.version:
        config['collection_version'] = args.version
    if args.bucket:
        config['bucket'] = args.bucket
    if args.module:
        config['module'] = args.module
    if args.output:
        config['output_path'] = args.output
    if 'cmr_output' in args:
        config['cmr_output'] = args.cmr_output
    if args.collection:
        collection_config = parse_collection(args.collection)
        config.update(collection_config)
    else:
        # Stub required fields
        config['metadata_extractor_vars'] = []
        # Assume lookup if no other module specific
        if args.verbose:
            print("Assuming 'lookup' module.")
        if 'bucket' not in config:
            if 's3' in mdx_defaults and 'bucket' in mdx_defaults['s3']:
                config['bucket'] = mdx_defaults['s3']['bucket']
        if 'module' not in config:
            config['module'] = 'lookup'
        mdx_var = {
            'module': config['module'],
        }
        config['metadata_extractor_vars'].append(mdx_var)

    return config


def parse_args(argv=None):
    """Parse MDX command-line arguments."""

    parser = argparse.ArgumentParser(
        description='GHRC Metadata Extractor (MDX)'
    )

    commands = parser.add_mutually_exclusive_group()

    commands.add_argument(
        '--extract', '--extract_metadata',
        dest='command',
        action='store_const',
        const='extract_metadata',
        help='Extract metadata from one or more granules.'
    )

    commands.add_argument(
        '--dataset', '--extract_dataset',
        dest='command',
        action='store_const',
        const='extract_dataset',
        help='Extract metadata from dataset.'
    )

    parser.set_defaults(command='extract_metadata')

    parser.add_argument(
        'paths',
        nargs='*',
        metavar='PATH',
        help='Local filesystem or S3 paths to granules.'
    )
    parser.add_argument(
        '-n', '--name',
        type=str,
        metavar='NAME',
        help='Collection name for granule/dataset.'
    )
    parser.add_argument(
        '-cv', '--version',
        type=int,
        metavar='VERSION',
        default=1,
        help='Collection version for granule/dataset.'
    )
    parser.add_argument(
        '-c', '--collection',
        type=str,
        metavar='PATH',
        help='Path to collection definition.'
    )
    parser.add_argument(
        '-b', '--bucket',
        type=str,
        metavar='BUCKET',
        help='S3 bucket where dataset is located.'
    )
    parser.add_argument(
        '-m', '--module',
        type=str,
        metavar='MODULE',
        help='MDX module to use.'
    )
    parser.add_argument(
        '-o', '--output',
        type=str,
        metavar='PATH',
        help='Local path for output.'
    )
    cmr_options = parser.add_mutually_exclusive_group()
    cmr_options.add_argument(
        '-oc', '--output_cmr',
        dest='cmr_output',
        action='store_true',
        default=False,
        help='Output CMR JSON files to OUTPUT.'
    )
    cmr_options.add_argument(
        '-nc', '--no_cmr',
        dest='cmr_output',
        action='store_false',
        help='No CMR JSON output.'
    )
    parser.add_argument(
        '-v', '--verbose',
        action='store_true',
        help='Enable verbose output.'
    )

    return parser.parse_args(argv)

def assume_collection_name_from_path(path: str, config: dict[str, Any]):
    """Assume collection name from path; i.e., in /path/to/collection/granule, collection is
    assumed to be the collection name."""
    p = Path(path)
    parent_dir = p.parts[-2]
    print(f"No collection name specified. Guessing {parent_dir!r} from path.")
    config['collection_name'] = parent_dir
    config['collection_version'] = 1

def main():
    """MDX command-line interface."""
    args = parse_args()
    config = mdx_config(args)
    print(config)
    if 'output_path' not in config:
        config['output_path'] = Path('.')
    if not config['output_path'].is_dir():
        os.makedirs(config['output_path'])

    if len(args.paths) == 0:
        if 'collection_name' not in config:
            logger.error("No collection name specified.")
            return
        if 'bucket' not in config:
            logger.error("No bucket specified.")
            return
        if args.command == 'extract_metadata':
            logger.error("Path to granule required for extract_metadata workflow.")
            return
        elif args.command == 'extract_dataset':
            if config['verbose']:
                print(f"No path specified. Looking for dataset in {config['collection_name']!r}.")
            md = MDX().extract_dataset(None, config, output_path=config['output_path'])
            pprint(md)
        else:
            logger.error("Invalid command.")
            return

    for path in args.paths:
        granule = {}
        try:
            granule = MDX.parse_path(path)
            if config['verbose']:
                print(granule)
        except ValueError as exc:
            logger.error(f"Failed to parse path {path!r}: {exc}")

        if 'collection_name' not in config:
            # Attempt to guess collection name from path
            assume_collection_name_from_path(path, config)

        lookup = False
        if 'module' in config and config['module'] == 'lookup':
            lookup = True
        if 'metadata_extractor_vars' in config and \
            all(mdxvar['module'] == 'lookup' for mdxvar in config['metadata_extractor_vars']):
            lookup = True

        if args.command == 'extract_metadata':
            md = MDX().extract_metadata(granule["path"], config, config['output_path'])
            pprint(md)
        elif args.command == 'extract_dataset':
            md = MDX().extract_dataset(granule, config, output_path=config['output_path'])
            pprint(md)
        else:
            logger.error("Invalid command.")



if __name__ == '__main__':
    main()
