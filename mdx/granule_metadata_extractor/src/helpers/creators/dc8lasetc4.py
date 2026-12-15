"""Lookup creator for DC-8 LASE TC4 (dc8lasetc4)."""
from datetime import datetime
from utils.mdx import MDX

short_name = "dc8lasetc4"
provider_path = "dc8lasetc4/"

nav_lookup = {'TC4_LASE_20070628_AER.txt': {'start': '2007-06-28T21:40:46+00:00',
  'end': '2007-06-28T23:30:49+00:00',
  'north': 40.13,
  'south': 38.57,
  'east': -119.37,
  'west': -126.36},
 'TC4_LASE_20070628_H2OMIX.txt': {'start': '2007-06-28T21:40:46+00:00',
  'end': '2007-06-28T22:57:49+00:00',
  'north': 40.09,
  'south': 38.57,
  'east': -119.39,
  'west': -125.58},
 'TC4_LASE_20070630_AER.txt': {'start': '2007-06-30T19:44:21+00:00',
  'end': '2007-06-30T22:50:31+00:00',
  'north': 44.42,
  'south': 39.03,
  'east': -122.17,
  'west': -127.52},
 'TC4_LASE_20070702_AER.txt': {'start': '2007-07-02T18:59:11+00:00',
  'end': '2007-07-02T22:43:18+00:00',
  'north': 38.13,
  'south': 31.69,
  'east': -117.37,
  'west': -125.12},
 'TC4_LASE_20070713_AER.txt': {'start': '2007-07-13T15:19:59+00:00',
  'end': '2007-07-13T21:19:57+00:00',
  'north': 38.04,
  'south': 9.9,
  'east': -86.01,
  'west': -120.5},
 'TC4_LASE_20070713_H2OMIX.txt': {'start': '2007-07-13T15:21:41+00:00',
  'end': '2007-07-13T21:19:48+00:00',
  'north': 37.89,
  'south': 9.9,
  'east': -86.03,
  'west': -120.35},
 'TC4_LASE_20070717_AER.txt': {'start': '2007-07-17T13:14:08+00:00',
  'end': '2007-07-17T20:04:45+00:00',
  'north': 9.5,
  'south': -3.37,
  'east': -80.03,
  'west': -84.82},
 'TC4_LASE_20070717_H2OMIX.txt': {'start': '2007-07-17T13:15:02+00:00',
  'end': '2007-07-17T20:02:57+00:00',
  'north': 9.27,
  'south': -3.37,
  'east': -80.03,
  'west': -84.82},
 'TC4_LASE_20070721_AER.txt': {'start': '2007-07-21T12:29:28+00:00',
  'end': '2007-07-21T19:13:05+00:00',
  'north': 12.29,
  'south': 2.46,
  'east': -72.43,
  'west': -85.59},
 'TC4_LASE_20070721_H2OMIX.txt': {'start': '2007-07-21T12:30:25+00:00',
  'end': '2007-07-21T19:12:52+00:00',
  'north': 12.29,
  'south': 2.46,
  'east': -72.43,
  'west': -84.84},
 'TC4_LASE_20070722_AER.txt': {'start': '2007-07-22T13:12:55+00:00',
  'end': '2007-07-22T20:40:36+00:00',
  'north': 15.94,
  'south': 5.91,
  'east': -78.15,
  'west': -85.81},
 'TC4_LASE_20070722_H2OMIX.txt': {'start': '2007-07-22T13:14:38+00:00',
  'end': '2007-07-22T20:32:29+00:00',
  'north': 15.94,
  'south': 5.91,
  'east': -78.15,
  'west': -85.81},
 'TC4_LASE_20070724_AER.txt': {'start': '2007-07-24T13:02:24+00:00',
  'end': '2007-07-24T16:16:49+00:00',
  'north': 9.4,
  'south': 5.01,
  'east': -84.31,
  'west': -86.05},
 'TC4_LASE_20070724_H2OMIX.txt': {'start': '2007-07-24T13:13:36+00:00',
  'end': '2007-07-24T16:13:14+00:00',
  'north': 8.48,
  'south': 5.08,
  'east': -84.62,
  'west': -85.86},
 'TC4_LASE_20070728_AER.txt': {'start': '2007-07-28T12:58:40+00:00',
  'end': '2007-07-28T18:38:20+00:00',
  'north': 16.57,
  'south': 8.7,
  'east': -81.29,
  'west': -88.79},
 'TC4_LASE_20070728_H2OMIX.txt': {'start': '2007-07-28T12:59:29+00:00',
  'end': '2007-07-28T18:37:11+00:00',
  'north': 16.57,
  'south': 8.7,
  'east': -81.29,
  'west': -88.79},
 'TC4_LASE_20070729_AER.txt': {'start': '2007-07-29T12:51:11+00:00',
  'end': '2007-07-29T19:33:42+00:00',
  'north': 9.93,
  'south': -6.47,
  'east': -78.21,
  'west': -85.17},
 'TC4_LASE_20070729_H2OMIX.txt': {'start': '2007-07-29T12:57:25+00:00',
  'end': '2007-07-29T19:33:28+00:00',
  'north': 9.92,
  'south': -6.47,
  'east': -78.21,
  'west': -85.17},
 'TC4_LASE_20070731_AER.txt': {'start': '2007-07-31T12:48:25+00:00',
  'end': '2007-07-31T19:50:08+00:00',
  'north': 10.61,
  'south': 7.93,
  'east': -82.36,
  'west': -89.5},
 'TC4_LASE_20070731_H2OMIX.txt': {'start': '2007-07-31T12:52:36+00:00',
  'end': '2007-07-31T19:49:55+00:00',
  'north': 10.61,
  'south': 8.31,
  'east': -82.36,
  'west': -89.5},
 'TC4_LASE_20070803_AER.txt': {'start': '2007-08-03T13:00:56+00:00',
  'end': '2007-08-03T19:22:08+00:00',
  'north': 13.87,
  'south': 5.13,
  'east': -80.04,
  'west': -86.31},
 'TC4_LASE_20070803_H2OMIX.txt': {'start': '2007-08-03T13:58:51+00:00',
  'end': '2007-08-03T19:21:53+00:00',
  'north': 13.79,
  'south': 5.13,
  'east': -80.04,
  'west': -86.31},
 'TC4_LASE_20070805_AER.txt': {'start': '2007-08-05T12:33:03+00:00',
  'end': '2007-08-05T19:00:08+00:00',
  'north': 9.68,
  'south': 5.28,
  'east': -76.69,
  'west': -83.35},
 'TC4_LASE_20070805_H2OMIX.txt': {'start': '2007-08-05T12:34:50+00:00',
  'end': '2007-08-05T18:59:53+00:00',
  'north': 9.6,
  'south': 5.28,
  'east': -76.68,
  'west': -83.18},
 'TC4_LASE_20070806_AER.txt': {'start': '2007-08-06T11:54:16+00:00',
  'end': '2007-08-06T18:24:19+00:00',
  'north': 9.58,
  'south': -3.0,
  'east': -84.31,
  'west': -92.31},
 'TC4_LASE_20070806_H2OMIX.txt': {'start': '2007-08-06T11:54:16+00:00',
  'end': '2007-08-06T18:24:06+00:00',
  'north': 9.58,
  'south': -3.0,
  'east': -84.31,
  'west': -92.31},
 'TC4_LASE_20070808_AER.txt': {'start': '2007-08-08T12:10:40+00:00',
  'end': '2007-08-08T20:51:14+00:00',
  'north': 9.77,
  'south': 1.58,
  'east': -70.42,
  'west': -85.17},
 'TC4_LASE_20070808_H2OMIX.txt': {'start': '2007-08-08T12:11:39+00:00',
  'end': '2007-08-08T20:51:04+00:00',
  'north': 9.7,
  'south': 1.58,
  'east': -70.43,
  'west': -85.17},
 'TC4_LASE_20070810_AER.txt': {'start': '2007-08-10T14:56:19+00:00',
  'end': '2007-08-10T21:03:50+00:00',
  'north': 38.91,
  'south': 10.29,
  'east': -84.5,
  'west': -119.85},
 'TC4_LASE_20070810_H2OMIX.txt': {'start': '2007-08-10T14:56:19+00:00',
  'end': '2007-08-10T21:02:49+00:00',
  'north': 38.84,
  'south': 10.29,
  'east': -84.5,
  'west': -119.75}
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