"""Lookup creator for DC-8 LASE TC4 (dc8lasetc4)."""
from datetime import datetime
from utils.mdx import MDX

short_name = "dc8lasetc4"
provider_path = "dc8lasetc4/"

nav_lookup = {'TC4_LASE_20070628_AER.txt': {'start': '2007-06-28T21:40:46+00:00',
  'end': '2007-06-28T23:30:49+00:00',
  'north': 4.013,
  'south': 3.857,
  'east': -11.937,
  'west': -12.636},
 'TC4_LASE_20070628_H2OMIX.txt': {'start': '2007-06-28T21:40:46+00:00',
  'end': '2007-06-28T22:57:49+00:00',
  'north': 4.009,
  'south': 3.857,
  'east': -11.939,
  'west': -12.558},
 'TC4_LASE_20070630_AER.txt': {'start': '2007-06-30T19:44:21+00:00',
  'end': '2007-06-30T22:50:31+00:00',
  'north': 4.442,
  'south': 3.903,
  'east': -12.217,
  'west': -12.752},
 'TC4_LASE_20070702_AER.txt': {'start': '2007-07-02T18:59:11+00:00',
  'end': '2007-07-02T22:43:18+00:00',
  'north': 3.813,
  'south': 3.169,
  'east': -11.737,
  'west': -12.512},
 'TC4_LASE_20070713_AER.txt': {'start': '2007-07-13T15:19:59+00:00',
  'end': '2007-07-13T21:19:57+00:00',
  'north': 3.804,
  'south': 0.99,
  'east': -8.601,
  'west': -12.05},
 'TC4_LASE_20070713_H2OMIX.txt': {'start': '2007-07-13T15:21:41+00:00',
  'end': '2007-07-13T21:19:48+00:00',
  'north': 3.789,
  'south': 0.99,
  'east': -8.603,
  'west': -12.035},
 'TC4_LASE_20070717_AER.txt': {'start': '2007-07-17T13:14:08+00:00',
  'end': '2007-07-17T20:04:45+00:00',
  'north': 0.95,
  'south': -0.337,
  'east': -8.003,
  'west': -8.482},
 'TC4_LASE_20070717_H2OMIX.txt': {'start': '2007-07-17T13:15:02+00:00',
  'end': '2007-07-17T20:02:57+00:00',
  'north': 0.927,
  'south': -0.337,
  'east': -8.003,
  'west': -8.482},
 'TC4_LASE_20070721_AER.txt': {'start': '2007-07-21T12:29:28+00:00',
  'end': '2007-07-21T19:13:05+00:00',
  'north': 1.229,
  'south': 0.246,
  'east': -7.243,
  'west': -8.559},
 'TC4_LASE_20070721_H2OMIX.txt': {'start': '2007-07-21T12:30:25+00:00',
  'end': '2007-07-21T19:12:52+00:00',
  'north': 1.229,
  'south': 0.246,
  'east': -7.243,
  'west': -8.484},
 'TC4_LASE_20070722_AER.txt': {'start': '2007-07-22T13:12:55+00:00',
  'end': '2007-07-22T20:40:36+00:00',
  'north': 1.594,
  'south': 0.591,
  'east': -7.815,
  'west': -8.581},
 'TC4_LASE_20070722_H2OMIX.txt': {'start': '2007-07-22T13:14:38+00:00',
  'end': '2007-07-22T20:32:29+00:00',
  'north': 1.594,
  'south': 0.591,
  'east': -7.815,
  'west': -8.581},
 'TC4_LASE_20070724_AER.txt': {'start': '2007-07-24T13:02:24+00:00',
  'end': '2007-07-24T16:16:49+00:00',
  'north': 0.94,
  'south': 0.501,
  'east': -8.431,
  'west': -8.605},
 'TC4_LASE_20070724_H2OMIX.txt': {'start': '2007-07-24T13:13:36+00:00',
  'end': '2007-07-24T16:13:14+00:00',
  'north': 0.848,
  'south': 0.508,
  'east': -8.462,
  'west': -8.586},
 'TC4_LASE_20070728_AER.txt': {'start': '2007-07-28T12:58:40+00:00',
  'end': '2007-07-28T18:38:20+00:00',
  'north': 1.657,
  'south': 0.87,
  'east': -8.129,
  'west': -8.879},
 'TC4_LASE_20070728_H2OMIX.txt': {'start': '2007-07-28T12:59:29+00:00',
  'end': '2007-07-28T18:37:11+00:00',
  'north': 1.657,
  'south': 0.87,
  'east': -8.129,
  'west': -8.879},
 'TC4_LASE_20070729_AER.txt': {'start': '2007-07-29T12:51:11+00:00',
  'end': '2007-07-29T19:33:42+00:00',
  'north': 0.993,
  'south': -0.647,
  'east': -7.821,
  'west': -8.517},
 'TC4_LASE_20070729_H2OMIX.txt': {'start': '2007-07-29T12:57:25+00:00',
  'end': '2007-07-29T19:33:28+00:00',
  'north': 0.992,
  'south': -0.647,
  'east': -7.821,
  'west': -8.517},
 'TC4_LASE_20070731_AER.txt': {'start': '2007-07-31T12:48:25+00:00',
  'end': '2007-07-31T19:50:08+00:00',
  'north': 1.061,
  'south': 0.793,
  'east': -8.236,
  'west': -8.95},
 'TC4_LASE_20070731_H2OMIX.txt': {'start': '2007-07-31T12:52:36+00:00',
  'end': '2007-07-31T19:49:55+00:00',
  'north': 1.061,
  'south': 0.831,
  'east': -8.236,
  'west': -8.95},
 'TC4_LASE_20070803_AER.txt': {'start': '2007-08-03T13:00:56+00:00',
  'end': '2007-08-03T19:22:08+00:00',
  'north': 1.387,
  'south': 0.513,
  'east': -8.004,
  'west': -8.631},
 'TC4_LASE_20070803_H2OMIX.txt': {'start': '2007-08-03T13:58:51+00:00',
  'end': '2007-08-03T19:21:53+00:00',
  'north': 1.379,
  'south': 0.513,
  'east': -8.004,
  'west': -8.631},
 'TC4_LASE_20070805_AER.txt': {'start': '2007-08-05T12:33:03+00:00',
  'end': '2007-08-05T19:00:08+00:00',
  'north': 0.968,
  'south': 0.528,
  'east': -7.669,
  'west': -8.335},
 'TC4_LASE_20070805_H2OMIX.txt': {'start': '2007-08-05T12:34:50+00:00',
  'end': '2007-08-05T18:59:53+00:00',
  'north': 0.96,
  'south': 0.528,
  'east': -7.668,
  'west': -8.318},
 'TC4_LASE_20070806_AER.txt': {'start': '2007-08-06T11:54:16+00:00',
  'end': '2007-08-06T18:24:19+00:00',
  'north': 0.958,
  'south': -0.3,
  'east': -8.431,
  'west': -9.231},
 'TC4_LASE_20070806_H2OMIX.txt': {'start': '2007-08-06T11:54:16+00:00',
  'end': '2007-08-06T18:24:06+00:00',
  'north': 0.958,
  'south': -0.3,
  'east': -8.431,
  'west': -9.231},
 'TC4_LASE_20070808_AER.txt': {'start': '2007-08-08T12:10:40+00:00',
  'end': '2007-08-08T20:51:14+00:00',
  'north': 0.977,
  'south': 0.158,
  'east': -7.042,
  'west': -8.517},
 'TC4_LASE_20070808_H2OMIX.txt': {'start': '2007-08-08T12:11:39+00:00',
  'end': '2007-08-08T20:51:04+00:00',
  'north': 0.97,
  'south': 0.158,
  'east': -7.043,
  'west': -8.517},
 'TC4_LASE_20070810_AER.txt': {'start': '2007-08-10T14:56:19+00:00',
  'end': '2007-08-10T21:03:50+00:00',
  'north': 3.891,
  'south': 1.029,
  'east': -8.45,
  'west': -11.985},
 'TC4_LASE_20070810_H2OMIX.txt': {'start': '2007-08-10T14:56:19+00:00',
  'end': '2007-08-10T21:02:49+00:00',
  'north': 3.884,
  'south': 1.029,
  'east': -8.45,
  'west': -11.975}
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