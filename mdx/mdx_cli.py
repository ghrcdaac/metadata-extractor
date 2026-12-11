import os
import argparse
import json
from pathlib import Path
from metadata_extractor import MDX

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

def mdx_config(args) -> dict[str, str|Path]:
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

    args = parser.parse_args()
    config = mdx_config(args)
    print(config)
    if 'output_path' not in config:
        config['output_path'] = Path('.')

    if args.command == 'extract_metadata':
        for path in args.paths:
            try:
                granule = parse_path(path)
            except ValueError as exc:
                parser.error(str(exc))

            if 'collection_name' not in config:
                # Attempt to guess collection name from path
                p = Path(path)
                parent_dir = p.parts[-2]
                print(f"No collection name specified. Guessing {parent_dir!r} from path.")
                config['collection_name'] = parent_dir

            print(granule)
            MDX().extract_metadata(path, config, output)


if __name__ == '__main__':
    main()
