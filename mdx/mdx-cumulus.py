import json
import re

from mdx import MDX
from run_cumulus_task import run_cumulus_task
from cumulus_process import Process, s3
from re import match
import os
import boto3
from helpers import get_logger
import copy
import shutil

logger = get_logger()

class MDXCumulus(Process):
    """
    Class to extract spatial and temporal metadata
    """
    def __init__(self, input, config, path='/tmp/mdx'):
        super().__init__(input, config=config, path=path)
        shutil.rmtree(path, ignore_errors=True)
        os.makedirs(path)

    def upload_file(self, filename):
        info = self.get_publish_info(filename)
        if info is None:
            return filename
        try:
            uri = None
            if info.get('s3', None) is not None:
                uri = s3.upload(filename, info['s3'], extra={})
            return uri
        except Exception as e:
            logger.error("Error uploading file %s: %s" % (
                os.path.basename(os.path.basename(filename)), str(e)))

    def get_bucket(self, filename, files, buckets):
        """
        Extract the bucket from the files
        :param filename: Granule file name
        :param files: list of collection files
        :param buckets: Object holding buckets info
        :return: Bucket object
        """
        bucket_type = "public"
        for file in files:
            if match(file.get('regex', '*.'), filename):
                bucket_type = file['bucket']
                break
        return buckets[bucket_type]

    def exclude_fetch(self):
        """
        This function is to exclude fetching the granules from specific shortnames
        :return:
        """
        return ["tcspecmwf", "gpmwrflpvex", "relampagolma", "goesrpltavirisng", "gpmvanlpvex",
                "gpmikalpvex", "gpmkorlpvex", "gpmkerlpvex", "gpmkumlpvex", "gpmseafluxicepop",
                "kakqimpacts", "kccximpacts", "kbgmimpacts", "kboximpacts", "kbufimpacts",
                "gpmkarx2ifld", "gpmkdmx2ifld", "gpmkdvn2ifld", "gpmkmpx2ifld", "parprbimpacts"]

    def mutate_input(self, output_folder, input_file):
        """
        Point the input to local folder instead of S3
        :param input_file: The input file from S3
        :param output_folder: The local folder to ouput file to
        :return: path to the file in local machine
        """
        filename = os.path.basename(input_file)
        return [f"{output_folder.rstrip('/')}/{filename}"]

    def upload_output_files(self, published=False):
        """
        Uploads all self.output files to same location as input file
        :return: list of files uploaded to S3 (as well as input which should already be in S3)
        """
        upload_output_list = list()
        destination_path = os.path.dirname(self.input[0])
        for output_file in self.output:
            output_filename = os.path.basename(output_file)
            if published:
                collection = self.config.get('collection', {})
                for file in collection.get('files'):
                    res = re.search(file.get('regex'), output_filename)
                    if res:
                        destination_path = f's3://{os.getenv("stack_prefix")}-{file.get("bucket")}/{collection.get("url_path")}'
                        break
            uri_out = os.path.join(destination_path, output_filename)
            upload_output_list.append(uri_out)
            if output_filename != os.path.basename(self.input[0]):
                try:
                    uri_out_info = s3.uri_parser(uri_out)
                    s3_client = boto3.resource('s3').Bucket(uri_out_info["bucket"]).Object(
                        uri_out_info['key'])
                    with open(output_file, 'rb') as data:
                        s3_client.upload_fileobj(data)
                except Exception as e:
                    logger.error(f'Error uploading file {output_filename}: {str(e)}')
                    raise e from None
        return upload_output_list

    @property
    def input_keys(self):
        return {
            'input_key': r'^(.*)\.?(nc|tsv|txt|gif|tar|zip|png|kml|dat|gz|pdf|docx|kmz|xlsx|eos|csv'
                         r'|hdf5|hdf|nc4|ict|xls|.*rest|h5|xlsx|1Hz|impacts_archive|\d{5}|ar2v|mat'
                         r'|he5|raw|bz2|grb2f\d{4}|_\d{2}-00-00|cdf|piv|pv2|log|grb|grb2|out)$',
            'lookup_key': r'^(.*).*$'
        }

    @staticmethod
    def get_output_files(output_file_path, excluded):
        """
        """
        output_files = [] if excluded else [output_file_path]
        if os.path.isfile(f"{output_file_path}.cmr.json"):
            output_files += [f"{output_file_path}.cmr.json"]
        return output_files
    
    def process(self):
        if 'EBS_MNT' in os.environ:
            print('Using DAAC Split Processing')
            ret = self.process_mdx_ebs()
        else:
            print('Using Cumulus Processing')
            ret = self.process_mdx_cumulus()

        return ret

    def process_mdx_ebs(self):
        collection = self.config.get('collection')
        c_id = f'{collection.get("name")}__{collection.get("version")}'
        local_store = os.getenv('EBS_MNT')
        collection_store = f'{local_store}/{c_id}'
        self.path = collection_store
        self.config['fileStagingDir'] = collection_store
        event_file = f'{collection_store}/{c_id}.json'
        with open(event_file, 'r') as output:
            contents = json.load(output)
            print(f'Granule Count: {len(contents.get("granules"))}')
            granules = contents.get('granules')

        for granule in granules:
            mdata_file_paths = []
            for file in granule.get('files'):
                filename = file.get('fileName')
                file_path = file.get('key')
                data = self.extract_metadata(file_path=file_path, config=self.config, output_folder=self.path)
                if not data:
                    continue
                mdata_filename = f'{data.get("UpdatedGranuleUR", filename)}.cmr.json'
                mdata_file_paths.append(f'{collection_store}/{mdata_filename}')

            for mdata_file_path in mdata_file_paths:
                print(f'metadata file created: {mdata_file_path}')
                granule.get('files').append({
                    'fileName': os.path.basename(mdata_file_path),
                    'key': mdata_file_path,
                    'size': os.path.getsize(mdata_file_path)
                })

        shutil.move(event_file, f'{event_file}.mdx.in')
        with open(event_file, 'w+') as file:
            file.write(json.dumps({'granules': granules}))

        logger.info('MDX processing completed.')
        return {"granules": granules, "input": self.output}

    def process_mdx_cumulus(self):
        """
        Override the processing wrapper
        :return:
        """
        logger.info('MDX processing started.')
        self.path = os.getenv('efs_mount_path', self.path)
        granules = self.input['granules']
        cumulus_granules_meta = copy.deepcopy(granules[0])
        [cumulus_granules_meta.pop(ele, False) for ele in ['granuleId', 'files']]
        self.input = []
        for granule in granules:
            files = granule['files']
            i = 0
            while i < len(files):
                file = files[i]
                if file.get('fileName', '').endswith('.cmr.json'):
                    logger.info(f'Removing old metadata file: {file.get("fileName", "")}')
                    files.pop(i)
                    continue

                if 'metadata' not in file.get('type', ''):
                    self.input.append(f's3://{file["bucket"]}/{file["key"]}')
                else:
                    # logger.info(f'File skipped: {file.get("fileName", "")}')
                    pass
                i += 1

        collection = self.config.get('collection')
        collection_name = collection.get('name')
        has_lookup = collection.get('meta', {}).get('metadata_extractor', [])[0].get(
            'module') in ["legacy", "lookup"]
        key = 'lookup_key' if has_lookup else 'input_key'
        
        self.config['fileStagingDir'] = collection['url_path']

        excluded = collection_name in self.exclude_fetch() or has_lookup
        if excluded:
            self.output.append(self.input[0])
            output = {key: self.mutate_input(self.path, self.input[0])}
        else:
            output = self.fetch_all()
        # Assert we have inputs to process
        assert output[key], "fetched files list should not be empty"
        files_sizes = {}
        for output_file_path in output.get(key):
            data = self.extract_metadata(file_path=output_file_path, config=self.config, output_folder=self.path)
            generated_files = self.get_output_files(output_file_path, excluded)
            if data.get('UpdatedGranuleUR', False):
                updated_output_path = self.get_output_files(os.path.join(self.path, data['UpdatedGranuleUR']), excluded)
                generated_files.extend(updated_output_path)
            for generated_file in generated_files:
                files_sizes[generated_file.split('/')[-1]] = os.path.getsize(generated_file)
            self.output += generated_files
        temp_output = copy.deepcopy(self.output)
        for ele in temp_output:
            if os.path.basename(ele) in [os.path.basename(base_name) for base_name in self.input]:
                self.output.remove(ele)
        uploaded_files = self.upload_output_files(published=cumulus_granules_meta.get('published', False))
        granule_data = {}
        for uploaded_file in uploaded_files:
            if uploaded_file is None or not uploaded_file.startswith('s3'):
                continue
            granule_id = os.path.basename(uploaded_file).split('.cmr.json')[0]
            if granule_id not in granule_data.keys():
                granule_data[granule_id] = {'granuleId': granule_id, 'files': [], **cumulus_granules_meta}
            parsed_uri = s3.uri_parser(uploaded_file)
            granule_data[granule_id]['files'].append({
                'bucket': parsed_uri['bucket'],
                'fileName': os.path.basename(uploaded_file),  # Cumulus changed the key name to be camelCase
                'key': parsed_uri['key'],
                'size': files_sizes.get(os.path.basename(uploaded_file), 1983)
            })
        granule_data_temp = copy.deepcopy(granule_data)
        for granule in granules:
            for granule_ in granule_data_temp:
                if granule['granuleId'] == granule_:
                    granule['files'] += granule_data[granule_]['files']
                    granule_data.pop(granule_)

        for granule_ in granule_data:
            granules.append(granule_data[granule_])

        # Clean up
        for granule_dict in granules:
            for file_dict in granule_dict.get('files'):
                self.delete_file(file_dict.get('fileName'))

        # Workaround for local file since system bucket shouldn't matter locally
        system_bucket_path = uploaded_files[0] if len(uploaded_files) > 0 else \
            f"s3://{os.path.basename(self.input[0])}"
        logger.info('MDX processing completed.')
        return {"granules": granules, "input": uploaded_files,
                "system_bucket": s3.uri_parser(system_bucket_path)['bucket']}

    def delete_file(self, filename):
        path = f'{self.path.rstrip("/")}/{filename}'
        if os.path.exists(path):
            os.remove(path)
            logger.info(f'Deleted: {path}')

    def default_switch(self, *args):
        """
        This is a default switch to pass
        *args is an arbitrary argument
        :return:
        """
        pass


def task(event, context):
    """
    Intermediate task to parse event and initialize MDX
    :param event: AWS event passed into lambda
    :param context: object provides methods and properties that provide information about the
                    invocation, function, and execution environment
    :return: mdx processing output
    """
    # event = json.loads(event)
    logger.info(event)
    mdx_instance = MDX(input=event['input'], config=event['config'])
    return mdx_instance.process()


def handler(event, context=None):
    """
    Lambda handler entry point which will run the mdx_task
    :param event: AWS event passed into lambda
    :param context: object provides methods and properties that provide information about the
                    invocation, function, and execution environment
    """
    return run_cumulus_task(task, event, context)


def main(event, context):
    # print(f'MDX main event: {event}')
    return MDX(input=event.get('input'), config=event.get('config')).process()


if __name__ == '__main__':
    print('calling Cumulus CLI')
    MDX.cli()
