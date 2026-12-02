"""Lookup creator for ER-2 CRS TC4 (er2crstc4)."""
# for all future collections
from datetime import datetime
from utils.mdx import MDX

short_name = "er2crstc4"
provider_path = "er2crstc4/"

nav_lookup = {'TC4_ER2_CRS_20070717.txt': {'start': '2007-07-17T13:00:25+00:00',
  'end': '2007-07-17T16:53:25+00:00',
  'north': 8.838,
  'south': 3.93,
  'east': -81.138,
  'west': -84.703},
 'TC4_ER2_CRS_20070719.txt': {'start': '2007-07-19T12:19:31+00:00',
  'end': '2007-07-19T16:22:11+00:00',
  'north': 16.717,
  'south': 7.15,
  'east': -75.388,
  'west': -89.739},
 'TC4_ER2_CRS_20070722.txt': {'start': '2007-07-22T12:30:24+00:00',
  'end': '2007-07-22T17:25:00+00:00',
  'north': 9.26,
  'south': 6.071,
  'east': -79.461,
  'west': -86.902},
 'TC4_ER2_CRS_20070724.txt': {'start': '2007-07-24T12:12:29+00:00',
  'end': '2007-07-24T18:14:28+00:00',
  'north': 11.64,
  'south': 5.018,
  'east': -82.558,
  'west': -87.972},
 'TC4_ER2_CRS_20070729.txt': {'start': '2007-07-29T12:33:33+00:00',
  'end': '2007-07-29T17:47:15+00:00',
  'north': 8.715,
  'south': -6.567,
  'east': -81.418,
  'west': -84.797},
 'TC4_ER2_CRS_20070731.txt': {'start': '2007-07-31T12:42:57+00:00',
  'end': '2007-07-31T17:26:57+00:00',
  'north': 10.48,
  'south': 7.986,
  'east': -82.278,
  'west': -85.554},
 'TC4_ER2_CRS_20070803.txt': {'start': '2007-08-03T14:16:54+00:00',
  'end': '2007-08-03T18:01:15+00:00',
  'north': 13.766,
  'south': 6.996,
  'east': -80.192,
  'west': -86.293},
 'TC4_ER2_CRS_20070805.txt': {'start': '2007-08-05T13:44:24+00:00',
  'end': '2007-08-05T17:07:35+00:00',
  'north': 8.742,
  'south': 6.154,
  'east': -78.593,
  'west': -84.062},
 'TC4_ER2_CRS_20070808.txt': {'start': '2007-08-08T12:54:09+00:00',
  'end': '2007-08-08T17:50:17+00:00',
  'north': 9.253,
  'south': 5.8,
  'east': -81.982,
  'west': -85.797}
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
        self.file_type = 'ASCII'
        if filename in nav_lookup:
            metadata = nav_lookup[filename]
        else:
            raise KeyError(f"No nav lookup for file {filename}")
        for field in ['start', 'end']:
            metadata[field] = datetime.fromisoformat(metadata[field])
        metadata['format'] = self.file_type
        return metadata



    def main(self):
        # start_time = time.time()
        self.process_collection(short_name, provider_path)
        # elapsed_time = time.time() - start_time
        # print(f"Elapsed time in seconds: {elapsed_time}")
        self.shutdown_ec2()


if __name__ == '__main__':
    MDXProcessing().main()
    # The below can be use to run a profiler and see which functions are
    # taking the most time to process
    # cProfile.run('MDXProcessing().main()', sort='tottime')
