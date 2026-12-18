"""Lookup creator for HS3 AVAPS2 FDR (hs3avaps2fdr)."""
# for all future collections
from datetime import datetime
from utils.mdx import MDX
from utils.streams import as_text_stream
from datetime import datetime, time, timezone
import re
from pyproj import Geod


short_name = "hs3avaps2fdr"
provider_path = "hs3avaps2fdr/"


geod = Geod(ellps="WGS84")


def filter_coordinates(lats, lons, max_distance=1000):
    valid_lats = []
    valid_lons = []

    for lat, lon in zip(lats, lons):
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            continue

        if valid_lats:
            _, _, distance = geod.inv(
                valid_lons[-1], valid_lats[-1],
                lon, lat
            )
            if distance > max_distance:
                print(f"({(lon, lat)}, {(valid_lons[-1], valid_lats[-1])}) distance: {distance}")
                continue

        valid_lats.append(lat)
        valid_lons.append(lon)

    return valid_lats, valid_lons

class MDXProcessing(MDX):

    def __init__(self):
        super().__init__()

    def parse_date_from_filename(self, filename):
        if m := re.search(r'_(20\d{2})(\d{2})(\d{2})_', filename):
            year = m.group(1)
            month = m.group(2)
            day = m.group(3)
            date_obj = datetime(year=int(year), month=int(month), day=int(day))
            return date_obj
        else:
            raise ValueError(f"Could not parse date from filename {filename!r}")

    def process(self, filename, file_obj_stream) -> dict:
        """
        Individual collection processing logic for spatial and temporal
        metadata extraction
        :param filename: name of file to process
        :type filename: str
        :param file_obj_stream: file object stream to be processed
        :type file_obj_stream: botocore.response.StreamingBody
        """

        stream = as_text_stream(file_obj_stream)
        start_of_day = self.parse_date_from_filename(filename)

        # Read past header
        for line in stream:
            if line.startswith("------"):
                break

        start_time = datetime.max.replace(tzinfo=timezone.utc)
        end_time = datetime.min.replace(tzinfo=timezone.utc)
        north = -90.0
        south = 90.0
        east = -180.0
        west = 180.0
        file_type = 'ascii'

        lats = []
        lons = []

        for line in stream:
            time_hh = int(line[9:11].strip())
            time_mm = int(line[12:14].strip())
            time_ss = int(round(float(line[15:20].strip()), 0))
            if time_ss == 60:
                time_ss = 0
                time_mm += 1
            if time_mm == 60:
                time_mm = 0
                time_hh += 1
            lon = float(line[102:113].strip())
            lat = float(line[114:125].strip())

            time_obj = time(hour=time_hh, minute=time_mm, second=time_ss)
            timestamp = datetime.combine(start_of_day, time_obj, tzinfo=timezone.utc)

            if timestamp < start_time:
                start_time = timestamp
            if timestamp > end_time:
                end_time = timestamp

                lats.append(lat)
                lons.append(lon)

        valid_lats, valid_lons = filter_coordinates(lats, lons)
        north = max(valid_lats)
        south = min(valid_lats)
        east = max(valid_lons)
        west = min(valid_lons)

        return {
            'start': start_time,
            'end': end_time,
            'north': north,
            'south': south,
            'east': east,
            'west': west,
            'format': file_type
        }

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
