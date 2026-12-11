import os
import argparse
import json
from tempfile import TemporaryDirectory
from pathlib import Path
from typing import Any
import boto3

# Suppress Py-ART notices
os.environ['PYART_QUIET'] = '1'

from metadata_extractor import MDX


def parse_path(path: str) -> dict:
    """Identify and parse a local filesystem path or S3 URI."""

    if path.startswith('s3://'):
        bucket, _, prefix = path[5:].partition('/')

        if not bucket or not prefix:
            raise ValueError(f"Invalid S3 path: {path!r}")

        prefix, _, filename = prefix.rpartition('/')

        return {
            'path_type': 's3_path',
            'path': path,
            's3_path': f"{prefix}/{filename}",
            'bucket': bucket,
            'prefix': prefix,
            'filename': filename,
        }

    return {
        'path_type': 'local_path',
        'path': path,
        'bucket': None,
        'prefix': None
    }

def parse_collection(collection_path: str|Path) -> dict:\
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
    config = {}
    if args.name:
        config['collection_name'] = args.name
    if args.bucket:
        config['bucket'] = args.bucket
    if args.module:
        config['module'] = args.module
    if args.output:
        config['output_path'] = args.output
    if args.collection:
        collection_config = parse_collection(args.collection)
        config.update(collection_config)
    else:
        # Stub required fields
        config['metadata_extractor_vars'] = []
        # Assume lookup if no other module specific
        if args.verbose:
            print("Assuming 'lookup' module.")
        if 'module' not in config:
            config['module'] = 'lookup'
        mdx_var = {
            'module': config['module'],
        }
        config['metadata_extractor_vars'].append(mdx_var)

    return config


def main():
    """Command-line interface for MDX."""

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
    parser.add_argument(
        '-v', '--verbose',
        action='store_true',
        help='Enable verbose output.'
    )

    args = parser.parse_args()
    config = mdx_config(args)
    print(config)
    if 'output_path' not in config:
        config['output_path'] = Path('.')
    if not config['output_path'].is_dir():
        os.makedirs(config['output_path'])

    if args.command == 'extract_metadata':
        for path in args.paths:
            try:
                granule = parse_path(path)
                print(granule)
            except ValueError as exc:
                parser.error(str(exc))

            if 'collection_name' not in config:
                # Attempt to guess collection name from path
                p = Path(path)
                parent_dir = p.parts[-2]
                print(f"No collection name specified. Guessing {parent_dir!r} from path.")
                config['collection_name'] = parent_dir
                config['collection_version'] = 1

            lookup = False
            if 'module' in config and config['module'] == 'lookup':
                lookup = True
            if 'metadata_extractor_vars' in config and \
                all(mdxvar['module'] == 'lookup' for mdxvar in config['metadata_extractor_vars']):
                lookup = True

            # Eventually want to try to stream everything but process modules
            # still expect granule to be downloaded locally
            if granule['path_type'] == 's3_path':
                tempdir = TemporaryDirectory()
                s3 = boto3.client('s3')
                granule_path = f"{tempdir.name}/{granule['filename']}"
                s3.download_file(
                    Bucket=granule['bucket'],
                    Key=granule['s3_path'],
                    Filename = granule_path
                )
            else:
                granule_path = granule['path']

            print(granule)
            MDX().extract_metadata(granule_path, config, config['output_path'])


if __name__ == '__main__':
    main()
