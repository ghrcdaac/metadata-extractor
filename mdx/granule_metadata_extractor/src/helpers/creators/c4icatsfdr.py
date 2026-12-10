"""Lookup creator for DC-8 ICATS CAMEX-4 (c4icatsfdr)."""
# for all future collections
from utils.mdx import MDX
from datetime import datetime
import os
import re

short_name = "c4icatsfdr"
provider_path = "c4icatsfdr/"

# Metadata pulled from each flight's .asc file
lookup = {
    'camex4_icats_2001_215_010403':
        {
            'start': '2001-08-03 17:21:13+00:00', 
            'end': '2001-08-03 21:10:18+00:00', 
            'north': 35.431666666666665, 
            'south': 29.8, 
            'east': -117.135, 
            'west': -119.46666666666667
        },
    'camex4_icats_2001_220_010404':
        {
            'start': '2001-08-08 16:37:44+00:00', 
            'end': '2001-08-08 20:25:22+00:00', 
            'north': 35.76166666666667, 
            'south': 33.30166666666667, 
            'east': -112.61833333333334, 
            'west': -118.43166666666667
        },
    'camex4_icats_2001_227_010405':
        {
            'start': '2001-08-15 15:29:59+00:00', 
            'end': '2001-08-15 20:58:26+00:00', 
            'north': 35.09166666666667, 
            'south': 29.02, 
            'east': -81.66666666666667, 
            'west': -118.00333333333333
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
        base_name = re.match(r'camex4_icats_\d{4}_\d{3}_\d{6}', filename).group(0)
        gn, ext = os.path.splitext(base_name)
        if ext == '.asa' or ext == '.asc' or gn.endswith('_md_log'):
            self.file_type = 'ASCII'
        else:
            self.file_type = 'Binary'
        md = lookup[gn]
        
        return {
            'start': datetime.fromisoformat(md['start']), 
            'end': datetime.fromisoformat(md['end']), 
            'north': md['north'], 
            'south': md['south'], 
            'east': md['east'], 
            'west': md['west'],
            'format': self.file_type
        }

    def main(self):
        self.process_collection(short_name, provider_path)
        # self.shutdown_ec2()


if __name__ == '__main__':
    MDXProcessing().main()
