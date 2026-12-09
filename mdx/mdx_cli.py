import argparse
from metadata_extractor import MDX


def parse_path(path: str) -> dict:
    """Identify and parse a local filesystem path or S3 URI."""

    if path.startswith('s3://'):
        bucket, _, prefix = path[5:].partition('/')

        if not bucket or not prefix:
            raise ValueError(f"Invalid S3 path: {path!r}")

        return {
            'path_type': 's3_path',
            'path': path,
            'bucket': bucket,
            'prefix': prefix
        }

    return {
        'path_type': 'local_path',
        'path': path,
        'bucket': None,
        'prefix': None
    }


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

    parser.set_defaults(command='extract_metadata')

    parser.add_argument(
        'paths',
        nargs='+',
        metavar='PATH',
        help='Local filesystem or S3 paths to granules.'
    )

    args = parser.parse_args()

    if args.command == 'extract_metadata':
        for path in args.paths:
            try:
                granule = parse_path(path)
            except ValueError as exc:
                parser.error(str(exc))

            # TODO: Invoke MDX.extract_metadata().
            print(granule)


if __name__ == '__main__':
    main()
