"""Lookup creator for EXRAD ALOFT v2."""
# create lookup zip for exradaloft
# for all future collections
from datetime import datetime, timedelta
from utils.mdx import MDX
import cProfile
import time
import math
import re

from netCDF4 import Dataset
import numpy as np

# This is 100% a copy of exradaloft, for a new version of the dataset named exradaloftv2.

short_name = "exradaloftv2"
provider_path = "exradaloft/"
file_type = "HDF-5"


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
        return self.get_nc_metadata(filename, file_obj_stream)

    def get_nc_metadata(self, filename, file_obj_stream):
        """
        Extract temporal and spatial metadata from HDF-5 files
        """
        h5 = Dataset("in-mem-file", mode='r', memory=file_obj_stream.read())
        lat = h5.groups['Navigation'].groups['Data'].variables['Latitude'][:]
        lon = h5.groups['Navigation'].groups['Data'].variables['Longitude'][:]
        tm = h5.groups['Time'].groups['Data'].variables['TimeUTC'][:]

        #If zero lat/lon values, set them to nan
        lat=lat.astype(float)
        lon=lon.astype(float)
        lat[lat==0]=np.nan
        lon[lon==0]=np.nan

        #Find indices of non nan values
        idx_lat = list(np.where(~np.isnan(lat))[0])
        #idx_lon = list(np.where(~np.isnan(lon))[0])
                               
        #if not all(x==y for x,y in zip(idx_lat,idx_lon)):
        #    print(filename,'lat,lon idx doesnot match!')
        #    exit()

        north, south, east, west = [np.max(lat[idx_lat]),np.min(lat[idx_lat]),
                                    np.max(lon[idx_lat]),np.min(lon[idx_lat])]

        start_time = datetime(1970,1,1) + timedelta(seconds=float(np.min(tm[idx_lat])))
        end_time = datetime(1970,1,1) + timedelta(seconds=float(np.max(tm[idx_lat])))


        h5.close()
        return {
            "start": start_time,
            "end": end_time,
            "north": north,
            "south": south,
            "east": east,
            "west": west,
            "format": file_type
        }


    def main(self):
        # start_time = time.time()
        self.process_collection(short_name, provider_path, max_concurrent=2)
        # elapsed_time = time.time() - start_time
        # print(f"Elapsed time in seconds: {elapsed_time}")
        self.shutdown_ec2()


if __name__ == '__main__':
    MDXProcessing().main()
    # The below can be use to run a profiler and see which functions are
    # taking the most time to process
    # cProfile.run('MDXProcessing().main()', sort='tottime')
