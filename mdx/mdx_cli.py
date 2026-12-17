"""Command-line interface for MDX."""
import os
import sys
import argparse
import json
import re
from pathlib import Path
from typing import Any
from pprint import pprint
import tomlkit
import logging

# Suppress Py-ART notices
os.environ['PYART_QUIET'] = '1'

from metadata_extractor import MDX

logger = logging.getLogger('mdx')

try:
    with open('mdx.toml', 'r', encoding='utf-8') as fp:
        mdx_defaults = tomlkit.load(fp)
except FileNotFoundError:
    mdx_defaults = {}

def resolve_collection_module(path: str, config: dict[str, Any]) -> None:
    """Resolve module from collection definition, given path."""
    metadata_extractor_vars = config.get('metadata_extractor_vars', {})
    for item in metadata_extractor_vars:
        regex = item['regex']
        module = item['module']
        filename = os.path.basename(path)
        if re.match(regex, filename):
            config['module'] = module
        return

def parse_collection(collection_path: str|Path) -> dict:
    """Parse collection definition file for dataset config."""
    # Don't need to parse the whole thing probably
    if isinstance(collection_path, str):
        collection_path = Path(collection_path)
    if not collection_path.is_file():
        raise FileNotFoundError(f"Invalid collection path: {collection_path!r}")
    try:
        with open(collection_path) as f:
            collection = json.load(f)
    except json.decoder.JSONDecodeError as e:
        logger.error(f"Failed to parse collection definition {collection_path!r}: {e}")
        raise
    if collection['process'] != 'metadataextractor':
        raise ValueError(f"Collection definition has unexpected value for 'proces': {collection['process']!r}")
    config = {
        'collection_name': collection['name'],
        'collection_version': collection['version'],
        'files': collection['files'],
        'collection': collection,
    }
    if 'meta' in collection:
        if 'metadata_extractor' in collection['meta']:
            config['metadata_extractor_vars'] = collection['meta']['metadata_extractor']
        config['provider_path'] = collection['meta']['provider_path']
    return config

def log_config(verbose: bool = False):
    """Configure CLI log output."""
    if verbose:
        logging.basicConfig(
            level=logging.INFO,
            stream=sys.stdout,
            format="%(levelname)s: %(message)s",
        )
    else:
        logging.basicConfig(
            level=logging.WARNING,
            stream=sys.stdout,
            format="%(levelname)s: %(message)s",
        )

def mdx_config(args) -> dict[str, Any]:
    """Setup config variable from CLI arguments."""
    config = {}
    assume_default_bucket = mdx_defaults.get('cli', {}).get('assume_default_bucket', False)
    default_bucket = mdx_defaults.get('s3', {}).get('bucket', None)

    print(args)
    if args.verbose:
        config['verbose'] = True
        logger.setLevel(logging.INFO)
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
    config['cmr_output'] = args.cmr_output
    if args.collection:
        collection_config = parse_collection(args.collection)
        config.update(collection_config)

    # Stub required fields
    if 'metadata_extractor_vars' not in config:
        config['metadata_extractor_vars'] = []
    # Assume lookup if no other module specified
    if args.verbose:
        print("Assuming 'lookup' module.")
    if 'module' not in config:
        config['module'] = 'lookup'
    if 'module' in config and 'collection' not in config:
        mdx_var = {
            'module': config['module'],
        }
        config['metadata_extractor_vars'].append(mdx_var)
    if 'bucket' not in config:
        if assume_default_bucket and default_bucket:
            config['bucket'] = default_bucket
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

def assume_collection_name_from_path(path: str, config: dict[str, Any], *, command: str) -> bool:
    """Assume collection name from path; i.e., in /path/to/collection/granule, collection is
    assumed to be the collection name."""
    p = Path(path)
    if command == 'extract_dataset' or path.endswith('/'):
        parent_dir = p.parts[-1]
    else:
        parent_dir = p.parts[-2]
    # Some known directories we know aren't collections
    if parent_dir in ['fixtures']:
        return False
    logger.info(f"No collection name specified. Guessing {parent_dir!r} from path.")
    config['collection_name'] = parent_dir
    config['collection_version'] = 1
    return True

def main(argv=None):
    """MDX command-line interface."""
    args = parse_args(argv)
    config = mdx_config(args)
    log_config(args.verbose)
    print(config)
    md = None
    if 'output_path' not in config:
        config['output_path'] = Path('.')
    config['output_path'] = Path(config['output_path'])
    if not config['output_path'].is_dir():
        os.makedirs(config['output_path'])

    if len(args.paths) == 0:
        if 'collection_name' not in config:
            logger.error("No collection name specified.")
            return 1
        if 'bucket' not in config:
            logger.error("No bucket specified.")
            return 1
        if args.command == 'extract_metadata':
            logger.error("Path to granule required for extract_metadata workflow.")
            return 1
        elif args.command == 'extract_dataset':
            if config['verbose'] and 'collection' not in config:
                print(f"No path specified. Looking for dataset in {config['collection_name']!r}.")
            md = MDX().extract_dataset(None, config, output_path=config['output_path'])
            pprint(md)
        else:
            logger.error("Invalid command.")
            return 1

    for path in args.paths:
        try:
            granule = MDX.parse_path(path)
            if config['verbose']:
                print(granule)
        except ValueError as exc:
            logger.error(f"Failed to parse path {path!r}: {exc}")
            return 1

        if ('bucket' in granule and granule['bucket'] is not None
            and 'bucket' in config and config['bucket'] is not None
            and granule['bucket'] != config['bucket']):
            config['bucket'] = granule['bucket']

        if 'collection_name' not in config:
            # Attempt to guess collection name from path
            if not assume_collection_name_from_path(path, config, command=args.command):
                logger.error("No collection name specified.")
                return 1

        try:
            if args.command == 'extract_metadata':
                md = MDX().extract_metadata(granule["path"], config, config['output_path'])
                print("Return data:")
                pprint(md)
            elif args.command == 'extract_dataset':
                md = MDX().extract_dataset(granule, config, output_path=config['output_path'])
                print("Return data:")
                pprint(md)
            else:
                logger.error("Invalid command.")
        except ValueError as e:
            logger.error(f"Comment {args.command} failed: {e}")
        except Exception as e:
            logger.error(e)

    if md is None or len(md) == 0:
        return 1
    return 0


if __name__ == '__main__':
    main()
