"""Lookup creator for DC-8 MMS CAMEX-4 (cplimpactsfdr)."""
from utils.mdx import MDX
from utils.ames import open_ames_1001
from utils.streams import as_seekable_binary_stream
from datetime import datetime, time, timedelta, timezone
import re
import tarfile
import io

short_name = "c4mmsfdr"
provider_path = "c4mmsfdr/"

# MM .20H file occasionally have bad headers (e.g. missing FFI) or malformed data. MM DC8 files lack
# spatial coordinated. Therefore metadata is pulled from the MG file of each tarball.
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
        seekable_stream = as_seekable_binary_stream(file_obj_stream)
        mg_pattern = re.compile(r"MG.*\.DC8$")
        with tarfile.open(fileobj=seekable_stream, mode="r:*") as tar:
            mg_data = None
            for member in tar:
                if member.isfile() and mg_pattern.search(member.name):
                    # some files have problematic \x1a EOF so they are explicitly stripped
                    mg_data = tar.extractfile(member)
                    mg_strp = mg_data.read().rstrip(b"\x1a")
                    break
            if mg_data is None:
                raise ValueError(
                    f"No member matching pattern {mg_pattern.pattern!r} found in granule tarball."
                )
            
            
            with open_ames_1001(io.BytesIO(mg_strp)) as (header, records):
                midnight_utc = datetime.combine(header.data_date, time.min, tzinfo=timezone.utc)
                start_time = datetime.max.replace(tzinfo=timezone.utc)
                end_time = datetime.min.replace(tzinfo=timezone.utc)
                max_lon = float("-inf")
                min_lon = float("inf")
                max_lat = float("-inf")
                min_lat = float("inf")

                lat_idx = header.variable_names.index("Differential GPS Latitude +N (deg)")
                lon_idx = header.variable_names.index("Differential GPS Longitude +E (deg)")

                for record in records:
                    lat = record.values[lat_idx]  
                    lon = record.values[lon_idx]
                    if lat is not None and lon is not None:
                        max_lat = lat  if lat > max_lat else max_lat
                        min_lat = lat  if lat < min_lat else min_lat
                    
                        max_lon = lon  if lon > max_lon else max_lon
                        min_lon = lon  if lon < min_lon else min_lon
        
                        timestamp = midnight_utc + timedelta(seconds=record.independent)
                        start_time = timestamp if timestamp < start_time else start_time
                        end_time = timestamp if timestamp > end_time else end_time
                
                if min_lat == float("inf") or max_lat == float("-inf") or \
                    min_lon == float("inf") or max_lon == float("-inf"):
                    raise ValueError(f"No valid lat/lon records found in MG file for {filename}")
                
                return {
                    "start": start_time, 
                    "end": end_time, 
                    "north": max_lat, 
                    "south": min_lat, 
                    "east": max_lon, 
                    "west": min_lon,
                    "format": "TAR"
                }


    def main(self):
        self.process_collection(short_name, provider_path)
        # self.shutdown_ec2()


if __name__ == '__main__':
    MDXProcessing().main()