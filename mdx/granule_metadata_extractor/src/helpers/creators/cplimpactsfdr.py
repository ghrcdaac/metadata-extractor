"""Lookup creator for CPL IMPACTS Ferry (cplimpactsfdr)."""
from utils.mdx import MDX
from datetime import datetime
import re

short_name = "cplimpactsfdr"
provider_path = "cplimpactsfdr/"

# This data set has bad/malformed spatial and temporal data scattered across file types and flights,
# so a lookup dict has been made from temporal info from L1B files and spatial info from layer files.
lookup = {
    '20191216':
        {
            'start': '2019-12-16 22:06:56+00:00', 
            'end': '2019-12-16 23:46:48+00:00', 
            'north': 38.47246, 
            'south': 34.402657, 
            'east': -94.037674, 
            'west': -123.36428
        },
    '20211206':
        {
            'start': '2021-12-06 18:52:27+00:00', 
            'end': '2021-12-06 20:33:37+00:00', 
            'north': 38.2936, 
            'south': 34.786125, 
            'east': -118.15944, 
            'west': -123.49425
        },
}


class MDXProcessing(MDX):
    def __init__(self):
        super().__init__()

    def process(self, filename, file_obj_stream) -> dict:
        """
        Individual collection processing logic for spatial and temporal
        metadata extraction
        :param filename: name of file to process
        :type filename: str
        :param file_obj_stream: file object stream to be processed
        :type file_obj_stream: botocore.response.StreamingBody
        """
        date = re.search(r'.*_(\d{8}).hdf5', filename).group(1)
        md = lookup[date]
        
        return {
            'start': datetime.fromisoformat(md['start']), 
            'end': datetime.fromisoformat(md['end']), 
            'north': md['north'], 
            'south': md['south'], 
            'east': md['east'], 
            'west': md['west'],
            'format': 'HDF-5'
        }

    def main(self):
        self.process_collection(short_name, provider_path)
        # self.shutdown_ec2()


if __name__ == '__main__':
    MDXProcessing().main()
