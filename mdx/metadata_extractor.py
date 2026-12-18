"""MDX core functionality."""

import os
import re
from pathlib import Path
import shutil
import logging
import boto3
from botocore.exceptions import ClientError
from tempfile import TemporaryDirectory
import tomlkit
from collections.abc import Iterator
from typing import Any
import granule_metadata_extractor.processing as processing
import granule_metadata_extractor.src as src

logger = logging.getLogger('mdx')
tempdir = TemporaryDirectory()

try:
    with open('mdx.toml', 'r', encoding='utf-8') as fp:
        mdx_defaults = tomlkit.load(fp)
except FileNotFoundError:
    mdx_defaults = {}

class MDX:
    """MDX core functionality."""

    def __init__(self):
        pass

    @staticmethod
    def generate_json_data(data: dict[str, Any], output_folder: str) -> None:
        """
        Generates UMM-G JSON for CMR metadata
        :param data: python dict containing granule extracted metadata
        :param output_folder: local folder to create JSON file at
        """
        umm_json = src.GenerateUmmGJson(data)
        umm_json.generate_umm_json_file(output_folder=output_folder)

    def extract_metadata(self, file_path: str, config: dict[str, Any], output_folder: str) -> dict[str, Any]:
        """
        High-level extract metadata from file
        :param file_path: Path to file
        :param config: Config passed in through aws step function
        :param output_folder: Location to output created echo10xml file
        :return:
        """
        ds_short_name = config['collection_name']
        version = config['collection_version']
        metadata_extractor_vars = config['metadata_extractor_vars']
        if 'access_url_base' in config:
            access_url = (
                    config['access_url_base'].rstrip('/')
                    + '/'
                    + os.path.basename(file_path)
            )
        else:
            access_url = None

        if all(mdxvar['module'] == 'lookup' for mdxvar in metadata_extractor_vars):
            lookup_only = True
        else:
            lookup_only = False

        # We now have two possible input paths:
        # from MDXCumulus, which should have already downloaded file
        # or from MDX_CLI, which may be passing an S3 path
        if file_path.startswith("s3:") and lookup_only is False:
            logger.info(f"Downloading granule {file_path}.")
            file_path = self.download_s3_file_to_temp(file_path)
        logger.info(f"extract_metadata: {file_path}")

        # Short-circuit on a bad local path
        if not lookup_only and not file_path.startswith("s3:") and not os.path.isfile(file_path):
            logger.error(f"Path {file_path} does not exist.")
            return {}

        processing_switcher = {
            "netcdf": self.extract_netcdf_metadata,
            "csv": self.extract_csv_metadata,
            "binary": self.extract_binary_metadata,
            "ascii": self.extract_ascii_metadata,
            "browse": self.extract_browse_metadata,
            "kml": self.extract_kml_metadata,
            "avi": self.extract_avi_metadata,
            "legacy": self.extract_legacy_metadata,
            "lookup": self.extract_lookup_metadata,
            "lookup_fallback": self.extract_lookup_metadata,
        }

        for metadata_extractor_var in metadata_extractor_vars:
            module_option = metadata_extractor_var['module']
            if module_option not in processing_switcher:
                raise KeyError(f"Unknown processing module {module_option!r}")
            processing_module = processing_switcher[module_option]
            data = processing_module(ds_short_name, version, file_path, metadata_extractor_var)
            granule_new_name: str = data.get('UpdatedGranuleUR', "")
            if granule_new_name and access_url is not None:
                access_url = access_url.replace(os.path.basename(access_url), os.path.basename(granule_new_name))
            if not data:
                # No data returned; try the next rule (if any)
                continue
            if access_url:
                data['OnlineAccessURL'] = access_url
            if 'cmr_output' not in config or config['cmr_output']:
                # A legacy caller will default to CMR output
                logger.info("Writing CMR JSON output.")
                self.generate_json_data(data=data, output_folder=output_folder)
            return data
        return {}

    @staticmethod
    def extract_netcdf_metadata(ds_short_name, version, netcdf_file, netcdf_vars, file_format='netCDF-4'):
        """
        Function to extract metadata from netCDF files
        :param ds_short_name: collection shortname
        :param version: version
        :param netcdf_file: Path to netCDF file
        :param netcdf_vars: netCDF variables
        :param file_format: data type of input file
        :return:
        """
        switcher: dict[str, type] = {
            "goesrpltcrs": processing.ExtractGeosrpltcrsMetadata,
            "gpmwrflpvex": processing.ExtractLpvexwrfMetadata,
            "gpmseafluxicepop": processing.ExtractGpmseafluxicepopMetadata,
            "uiucsndimpacts": processing.ExtractUiucsndimpactsMetadata,
            "gpmvn": processing.ExtractGpmvnMetadata,
            "noaasndimpacts": processing.ExtractNoaasndimpactsMetadata,
            "kakqimpacts": processing.ExtractKakqimpactsMetadata,
            "kccximpacts": processing.ExtractKccximpactsMetadata,
            "kbgmimpacts": processing.ExtractKbgmimpactsMetadata,
            "kboximpacts": processing.ExtractKboximpactsMetadata,
            "kbufimpacts": processing.ExtractKbufimpactsMetadata,
            "sbusndimpacts": processing.ExtractSbusndimpactsMetadata,
            "nexeastimpacts": processing.ExtractNexeastimpactsMetadata,
            "nexmidwstimpacts": processing.ExtractNexmidwstimpactsMetadata,
            "ncsusndimpacts": processing.ExtractNcsusndimpactsMetadata,
            "goesimpacts": processing.ExtractGoesimpactsMetadata,
            "amsua15sp": processing.ExtractAMSUAMetadata,
            "npolimpacts": processing.ExtractNpolimpactsMetadata,
            "sbuceilimpacts": processing.ExtractSbuceilimpactsMetadata,
            "sbulidarimpacts": processing.ExtractSbulidarimpactsMetadata,
            "sbukasprimpacts": processing.ExtractSbukasprimpactsMetadata,
            "sbumrr2impacts": processing.ExtractSbumrr2impactsMetadata,
            "sbumetimpacts": processing.ExtractSbumetimpactsNetCDFMetadata,
            "rss1tpwnv7r01": processing.ExtractRssClimatologyMetadata,
            "rss1windnv7r01": processing.ExtractRssClimatologyMetadata,
            "sbuparsimpacts": processing.ExtractSbuparsimpactsMetadata,
            "cosmirimpacts": processing.ExtractCosmirimpactsMetadata,
            "cplimpacts": processing.ExtractCplimpactsMetadata,
            "parprbimpacts": processing.ExtractParprbimpactsMetadata,
            "isslis_v1_nrt": processing.ExtractIsslisv1Metadata,
            "isslis_v1_nqc": processing.ExtractIsslisv1Metadata,
            "isslisg_v1_nrt": processing.ExtractIsslisgv1Metadata,
            "isslisg_v1_nqc": processing.ExtractIsslisgv1Metadata,
            "seaflux": processing.ExtractSeafluxMetadata,
            "asosimpacts": processing.ExtractAsosimpactsMetadata,
            "wrfimpacts": processing.ExtractWrfimpactsMetadata,
            "hs3shis": processing.ExtractHs3shisMetadata,
            "hiwrapimpacts": processing.ExtractHiwrapimpactsMetadata,
            "gpmwacrc3vp": processing.ExtractGpmwacrc3vpMetadata,
            "crsimpacts": processing.ExtractCrsimpactsMetadata,
            "exradimpacts": processing.ExtractExradimpactsMetadata,
            "amprimpacts": processing.ExtractAmprimpactsMetadata,
            "kjklimpacts": processing.ExtractKjklimpactsMetadata,
            "klotimpacts": processing.ExtractKlotimpactsMetadata,
            "klwximpacts": processing.ExtractKlwximpactsMetadata,
            "kmhximpacts": processing.ExtractKmhximpactsMetadata,
            "kmkximpacts": processing.ExtractKmkximpactsMetadata,
            "isslisg_v1_fin": processing.ExtractIsslisgv1Metadata,
            "isslis_v1_fin": processing.ExtractIsslisv1Metadata,
            "kokximpacts": processing.ExtractNexradimpactsMetadata,
            "kpbzimpacts": processing.ExtractNexradimpactsMetadata,
            "kraximpacts": processing.ExtractNexradimpactsMetadata,
            "krlximpacts": processing.ExtractNexradimpactsMetadata,
            "ktyximpacts": processing.ExtractNexradimpactsMetadata,
            "kvwximpacts": processing.ExtractNexradimpactsMetadata,
            "kcleimpacts": processing.ExtractNexradimpactsMetadata,
            "kcxximpacts": processing.ExtractNexradimpactsMetadata,
            "kdiximpacts": processing.ExtractNexradimpactsMetadata,
            "kdoximpacts": processing.ExtractNexradimpactsMetadata,
            "kdtximpacts": processing.ExtractNexradimpactsMetadata,
            "kgyximpacts": processing.ExtractNexradimpactsMetadata,
            "kilnimpacts": processing.ExtractNexradimpactsMetadata,
            "kilximpacts": processing.ExtractNexradimpactsMetadata,
            "kindimpacts": processing.ExtractNexradimpactsMetadata,
            "kiwximpacts": processing.ExtractNexradimpactsMetadata,
            "kdvnimpacts": processing.ExtractNexradimpactsMetadata,
            "kenximpacts": processing.ExtractNexradimpactsMetadata,
            "kfcximpacts": processing.ExtractNexradimpactsMetadata,
            "kgrbimpacts": processing.ExtractNexradimpactsMetadata,
            "kgrrimpacts": processing.ExtractNexradimpactsMetadata,
            "lislip": processing.ExtractLislipMetadata,
            "lislipG": processing.ExtractLislipGMetadata,
            "lislip_v5_fin": processing.ExtractLislipMetadata,
            "lislipG_v5_fin": processing.ExtractLislipGMetadata,
            "msutls": processing.ExtractMsuMetadata,
            "msutlt": processing.ExtractMsuMetadata,
            "msutmt": processing.ExtractMsuMetadata,
            "msuttp": processing.ExtractMsuMetadata,
            "isslis_v2_nrt": processing.ExtractIsslisv1Metadata,
            "isslis_v2_nqc": processing.ExtractIsslisv1Metadata,
            "isslis_v2_fin": processing.ExtractIsslisv1Metadata,
            "isslisg_v2_nrt": processing.ExtractIsslisgv1Metadata,
            "isslisg_v2_nqc": processing.ExtractIsslisgv1Metadata,
            "isslisg_v2_fin": processing.ExtractIsslisgv1Metadata,
            "isslis_v3_fin": processing.ExtractIsslisv1Metadata,
            "isslisg_v3_fin": processing.ExtractIsslisgv1Metadata,
            "ualbparsimpacts": processing.ExtractUalbparsimpactsMetadata,
            "ualbmrr2impacts": processing.ExtractUalbmrr2impactsMetadata,
            "goesrglmgrid": processing.ExtractGoesrglmgridMetadata,
            "exradepoch": processing.ExtractExradepochMetadata,
            "gpmkarx2ifld": processing.ExtractGpmkarx2ifldMetadata,
            "gpmkdmx2ifld": processing.ExtractGpmkdmx2ifldMetadata,
            "gpmkdvn2ifld": processing.ExtractGpmkdvn2ifldMetadata,
            "gpmkmpx2ifld": processing.ExtractGpmkmpx2ifldMetadata,
            "pmhailclim": processing.ExtractPmhailclimMetadata,
            "hamsrepoch": processing.ExtractHamsrepochMetadata,
            "hamsrcpexaw": processing.ExtractHamsrcpexawMetadata,
            "glmgoesL3": processing.ExtractGlmgoesL3Metadata,
            "apr3cpexaw": processing.ExtractApr3cpexawMetadata,
            "mrmsimpacts": processing.ExtractMrmsimpactsMetadata,
            "apr3cpex": processing.ExtractApr3cpexMetadata,
            "scrxsondecpexaw": processing.ExtractScrxsondecpexawMetadata,
            "ascatcpex": processing.ExtractAscatcpexMetadata,
            "gfscpex": processing.ExtractGfscpexMetadata,
            "goescpex": processing.ExtractGoescpexMetadata,
            "imergcpex": processing.ExtractImergcpexMetadata,
            "hamsrcpex": processing.ExtractHamsrcpexMetadata,
            "masccpex": processing.ExtractMasccpexMetadata,
            "modiscpex": processing.ExtractModiscpexMetadata,
            "exrad3dimpacts": processing.ExtractExrad3dimpactsMetadata,
            "aamhcpex": processing.ExtractAamhcpexMetadata,
            "airscpex": processing.ExtractAirscpexMetadata,
            "sbuskylerimpacts": processing.ExtractSbuskylerimpactsMetadata,
            "gpmpal": processing.ExtractGpmpalMetadata,
            "hamsrcpexcv": processing.ExtractHamsrcpexcvMetadata,
            "apr3cpexcv": processing.ExtractApr3cpexcvMetadata,
            "goescpexcv": processing.ExtractGoescpexcvMetadata,
            "sondecpexcv": processing.ExtractSondecpexcvMetadata,
            "hiwat": processing.ExtractHiwatMetadata,
            "sbuairmarimpacts": processing.ExtractSbuairmarimpactsMetadata,
            "sbumwrimpacts": processing.ExtractSbumwrimpactsMetadata,
            "glmcierra": processing.ExtractGlmcierraMetadata,
            "gpmd3ruconn": processing.ExtractGpmd3ruconnMetadata,
            "gpmpipuconn": processing.ExtractGpmpipuconnMetadata,
            "sportlis": processing.ExtractSportlisMetadata,
            "kpol": processing.ExtractKwajaleinMetadata,
        }

        time_variable_key = netcdf_vars.get('time_var_key')
        lon_variable_key = netcdf_vars.get('lon_var_key')
        lat_variable_key = netcdf_vars.get('lat_var_key')
        time_units = netcdf_vars.get('time_units', 'units')
        regex: str = netcdf_vars.get('regex', '.*')
        pattern: str = os.path.basename(netcdf_file)

        if re.match(regex, pattern):
            processing_module = switcher.get(ds_short_name, src.ExtractNetCDFMetadata)
            metadata = processing_module(netcdf_file)
            file_format = 'netCDF-3' if '.nc4' not in netcdf_file else file_format
            return metadata.get_metadata(ds_short_name=ds_short_name,
                                         time_variable_key=time_variable_key,
                                         lon_variable_key=lon_variable_key,
                                         lat_variable_key=lat_variable_key,
                                         time_units=time_units, format=file_format, version=version)
        return {}

    @staticmethod
    def extract_csv_metadata(ds_short_name, version, csv_file, csv_vars=None, file_format='CSV'):
        """
        Function to extract metadata from netCDF files
        :param ds_short_name: collection shortname
        :param version: version
        :param csv_file: Path to csv file
        :param csv_vars: Variables within csv file
        :param file_format: data type of input file
        :return:
        """

        if csv_vars is None:
            csv_vars = {}

        time_position = csv_vars.get('time_row_position', 0)
        lon_postion = csv_vars.get('lon_row_position', 15)
        lat_postion = csv_vars.get('lat_row_position', 16)
        time_units = csv_vars.get('time_units', 'hours')
        regex: str = csv_vars.get('regex', '.*')
        pattern: str = os.path.basename(csv_file)

        if re.match(regex, pattern):
            metadata = src.ExtractCSVMetadata(csv_file)
            return metadata.get_metadata(ds_short_name=ds_short_name, time_position=time_position,
                                         time_units=time_units, lon_postion=lon_postion,
                                         lat_postion=lat_postion,
                                         format=file_format, version=version)
        return {}

    @staticmethod
    def extract_binary_metadata(ds_short_name, version, binary_file,
                                binary_vars=None, file_format='Binary'):
        """
        Function to extract metadata from binary files
        :param ds_short_name: collection shortname
        :param version: version
        :param binary_file: Path to binary file
        :param binary_vars: Binary variables
        :param file_format: data type of input file
        :return:
        """
        if binary_vars is None:
            binary_vars = {}
        switcher = {
            "aces1cont": processing.ExtractAces1ContMetadata,
            "aces1efm": processing.ExtractAces1EfmMetadata,
            "aces1log": processing.ExtractAces1LogMetadata,
            "aces1time": processing.ExtractAces1TimeMetadata,
            "globalir": processing.ExtractGlobalirMetadata
        }
        regex: str = binary_vars.get('regex', '.*')
        pattern: str = os.path.basename(binary_file)
        if re.match(regex, pattern):
            if ds_short_name not in switcher:
                raise KeyError(f"No binary processing module found for {ds_short_name!r}")
            processing_module = switcher[ds_short_name]
            extractor = processing_module(binary_file)
            return extractor.get_metadata(ds_short_name=ds_short_name, version=version,
                                         format=file_format)
        return {}

    @staticmethod
    def extract_ascii_metadata(ds_short_name, version, ascii_file, ascii_vars=None, file_format='ASCII'):
        """
        Function to extract metadata from ASCII files
        :param ds_short_name: collection shortname
        :param version: version
        :param ascii_file: Path to ascii file
        :param ascii_vars: ASCII variables
        :param file_format: data type of input file
        :return:
        """
        if ascii_vars is None:
            ascii_vars = {}
        switcher = {
            "gpmodmlpvex": processing.ExtractGpmodmlpvexMetadata,
            "gpmjwlpvex": processing.ExtractGpmjwlpvexMetadata,
            "gpmparawifld": processing.ExtractGpmparawifldMetadata,
            "gpmpipicepop": processing.ExtractGpmpipicepopASCIIMetadata,
            "namdrop_raw": processing.ExtractNamdrop_rawMetadata,
            "gripstorm": processing.ExtractGripstormASCIIMetadata,
            "relampagolma": processing.ExtractLmarelampagoMetadata,
            "goesrpltavirisng": processing.ExtractGoesrpltavirisngMetadata,
            "gpmvanlpvex": processing.ExtractGpmvanlpvexMetadata,
            "gpmikalpvex": processing.ExtractGpmikalpvexMetadata,
            "gpmkorlpvex": processing.ExtractGpmkorlpvexMetadata,
            "gpmkerlpvex": processing.ExtractGpmkerlpvexMetadata,
            "gpmkumlpvex": processing.ExtractGpmkumlpvexMetadata,
            "gpm2dc3vp": processing.ExtractGpm2dc3vpMetadata,
            "gpmlipiphx": processing.ExtractGpmlipiphxASCIIMetadata,
            "misrepimpacts": processing.ExtractMisrepimpactsMetadata,
            "2dimpacts": processing.Extract2dimpactsMetadata,
            "apuimpacts": processing.ExtractApuimpactsMetadata,
            "sbumetimpacts": processing.ExtractSbumetimpactsASCIIMetadata,
            "sbuplimpacts": processing.ExtractSbuplimpactsMetadata,
            "er2navimpacts": processing.ExtractEr2navimpactsMetadata,
            "nalma": processing.ExtractNalmaMetadata,
            "nalmanrt": processing.ExtractNalmanrtMetadata,
            "nalmaraw": processing.ExtractNalmarawMetadata,
            "p3metnavimpacts": processing.ExtractP3metnavimpactsMetadata,
            "tammsimpacts": processing.ExtractTammsimpactsMetadata,
            "lipimpacts": processing.ExtractLipimpactsMetadata,
            "gpmsurmetc3vp": processing.ExtractGpmsurmetc3vpMetadata,
            "gpmarsifld": processing.ExtractGpmarsifldMetadata,
            "gpmvisecc3vp": processing.ExtractGpmvisecc3vpMetadata,
            "cmimpacts": processing.ExtractCmimpactsMetadata,
            "gpmxetc3vp": processing.ExtractGpmxetc3vpMetadata,
            "avapsimpacts": processing.ExtractAvapsimpactsMetadata,
            "wisperimpacts": processing.ExtractWisperimpactsMetadata,
            "fltrepepoch": processing.ExtractFltrepepochMetadata,
            "navghepoch": processing.ExtractNavghepochMetadata,
            "metnavcpexaw": processing.ExtractMetnavcpexawMetadata,
            "prsondecpexaw": processing.ExtractPrsondecpexawMetadata,
            "musondeimpacts": processing.ExtractMusondeimpactsMetadata,
            "navdc8cpex": processing.ExtractNavdc8cpexMetadata,
            "metnavcpexcv": processing.ExtractMetnavcpexcvMetadata,
            "gpmkcxxgcpex": processing.ExtractGpmkcxxgcpexMetadata,
            "dclma": processing.ExtractDclmaMetadata,
            "wfflma": processing.ExtractWfflmaMetadata,
            "malma": processing.ExtractMalmaMetadata,
            "malmaraw": processing.ExtractMalmaRawMetadata,
            "auslma": processing.ExtractAuslmaMetadata,
            "auslmaraw": processing.ExtractAuslmarawMetadata,
        }

        regex: str = ascii_vars.get('regex', '.*')
        pattern: str = os.path.basename(ascii_file)

        if re.match(regex, pattern):
            if ds_short_name not in switcher:
                raise KeyError(f"No ascii processing module found for {ds_short_name!r}")
            processing_module = switcher[ds_short_name]
            metadata = processing_module(ascii_file)
            return metadata.get_metadata(ds_short_name=ds_short_name, format=file_format,
                                         version=version)
        return {}

    @staticmethod
    def extract_kml_metadata(ds_short_name, version, kml_file, ascii_vars=None, file_format='KML'):
        """
        Function to extract metadata from KML files
        :param ds_short_name: collection shortname
        :param version: version
        :param kml_file: Path to kml file
        :param ascii_vars: ascii variables
        :param file_format: data type of input file
        :return:
        """
        if ascii_vars is None:
            ascii_vars = {}
        switcher = {
            "gpmsatpaifld": processing.ExtractGpmsatpaifldMetadata,
            "gripstorm": processing.ExtractGripstormKMLMetadata
        }

        regex: str = ascii_vars.get('regex', '.*')
        pattern: str = os.path.basename(kml_file)

        if re.match(regex, pattern):
            if ds_short_name not in switcher:
                raise KeyError(f"No kml processing module found for {ds_short_name!r}")
            processing_module = switcher[ds_short_name]
            metadata = processing_module(kml_file)
            return metadata.get_metadata(ds_short_name=ds_short_name, format=file_format,
                                         version=version)
        return {}

    @staticmethod
    def extract_browse_metadata(ds_short_name, version, browse_file, browse_vars=None, file_format='BROWSE'):
        """
        Function to extract metadata from Browse files
        :param ds_short_name: collection shortname
        :param version: version
        :param browse_file: Path to Browse file
        :param browse_vars: Browse variables
        :param file_format: data type of input file
        :return:
        """
        if browse_vars is None:
            browse_vars = {}
        switcher = {
            "er2edop": processing.ExtractEr2edopMetadata,
            "dc8lase": processing.ExtractDc8laseMetadata,
            "gpmsatpaifld": processing.ExtractGpmsatpaifldPNGMetadata,
            "gpmpipicepop": processing.ExtractGpmpipicepopPNGMetadata,
            "aces1am": processing.ExtractAces1amMetadata,
            "tcspecmwf": processing.ExtractTcspecmwfMetadata,
            "er2mir": processing.ExtractEr2mirMetadata,
            "dc8ammr": processing.ExtractDc8ammrMetadata,
            "goesrpltmisrep": processing.ExtractGoesrpltmisrepMetadata,
            "gpmlipiphx": processing.ExtractGpmlipiphxPNGMetadata,
            "phipsimpacts": processing.ExtractPhipsimpactsMetadata,
            "nymesoimpacts": processing.ExtractNymesoimpactsMetadata,
            "misrepcpexaw": processing.ExtractMisrepcpexawMetadata
        }

        format_template = {
            "er2edop": "GIF",
            "dc8lase": "GIF",
            "gpmsatpaifld": "PNG",
            "gpmpipicepop": "PNG",
            "aces1am": "MATLAB",
            "tcspecmwf": "GRIB",
            "er2mir": "GIF",
            "dc8ammr": "GIF",
            "goesrpltmisrep": "PNG",
            "gpmlipiphx": "PNG",
            "phipsimpacts": "PNG",
            "nymesoimpacts": "PNG",
            "misrepcpexaw": "Word"
        }

        regex: str = browse_vars.get('regex', '.*')
        pattern: str = os.path.basename(browse_file)
        if re.match(regex, pattern):
            if ds_short_name not in switcher:
                raise KeyError(f"No browse processing module found for {ds_short_name!r}")
            processing_module = switcher[ds_short_name]
            metadata = processing_module(browse_file)
            return metadata.get_metadata(ds_short_name=ds_short_name,
                                         format=format_template.get(ds_short_name, file_format),
                                         version=version)
        return {}

    @staticmethod
    def extract_avi_metadata(ds_short_name, version, browse_file, browse_vars=None, file_format='AVI'):
        """
        Function to extract metadata from AVI files
        :param ds_short_name: collection shortname
        :param version: version
        :param browse_file: Path to AVI file
        :param browse_vars: AVI variables
        :param file_format: data type of input file
        :return:
        """
        if browse_vars is None:
            browse_vars = {}
        switcher = {
            "gpmpipicepop": processing.ExtractGpmpipicepopAVIMetadata
        }

        regex: str = browse_vars.get('regex', '.*')
        pattern: str = os.path.basename(browse_file)

        if re.match(regex, pattern):
            if ds_short_name not in switcher:
                raise KeyError(f"No avi processing module found for {ds_short_name!r}")
            processing_module = switcher[ds_short_name]
            metadata = processing_module(browse_file)
            return metadata.get_metadata(ds_short_name=ds_short_name, format=file_format,
                                         version=version)
        return {}

    @staticmethod
    def extract_legacy_metadata(ds_short_name, version, legacy_file, legacy_vars=None, file_format='ASCII'):
        """
        Function to extract metadata from legacy dataset files
        :param ds_short_name: collection shortname
        :param version: version
        :param legacy_file: Path to legacy file
        :param legacy_vars: legacy variables
        :param file_format: data type of input file
        :return:
        """
        if legacy_vars is None:
            legacy_vars = {}
        regex: str = legacy_vars.get('regex', '.*')
        pattern: str = os.path.basename(legacy_file)

        if re.match(regex, pattern):
            metadata = processing.ExtractLegacyMetadata(legacy_file)
            return metadata.get_metadata(ds_short_name=ds_short_name, format=file_format,
                                         version=version)
        return {}

    @staticmethod
    def extract_lookup_metadata(ds_short_name, version, source_file, source_vars=None, file_format='Not Provided'):
        """
        Function to extract metadata from source dataset files
        :param ds_short_name: collection shortname
        :param version: version
        :param source_file: Path to source file
        :param source_vars: source variables
        :param file_format: data type of input file
        :return:
        """
        if source_vars is None:
            source_vars = {}
        regex: str = source_vars.get('regex', '.*')
        pattern: str = os.path.basename(source_file)

        if re.match(regex, pattern):
            metadata = processing.ExtractLookupMetadata(source_file)
            return metadata.get_metadata(ds_short_name=ds_short_name, format=file_format,
                                         version=version)
        return {}

    @staticmethod
    def walk_s3(*, bucket: str, prefix: str = '') -> Iterator[str]:
        """Yield S3 URIs for all objects beneath a given prefix."""

        s3 = boto3.client('s3')
        paginator = s3.get_paginator('list_objects_v2')

        try:
            for page in paginator.paginate(
                    Bucket=bucket,
                    Prefix=prefix
            ):
                for obj in page.get('Contents', []):
                    key = obj['Key']

                    # Ignore directory marker objects.
                    if key.endswith('/'):
                        continue

                    yield f's3://{bucket}/{key}'
        except s3.exceptions.NoSuchBucket:
            logger.error(f"Bucket {bucket} does not exist")
            raise
        except ClientError as e:
            logger.error(f"S3 Client Error: {e}")
            raise

    @staticmethod
    def walk_local(path: str) -> Iterator[str]:
        """Yield paths for all descendant files in a directory."""

        for root, dirs, files in os.walk(path):
            for filename in files:
                yield os.path.join(root, filename)

    @staticmethod
    def parse_path(path: str) -> dict[str, Any]:
        """Identify and parse a local filesystem path or S3 URI."""

        if path.startswith('s3://'):
            bucket, _, prefix = path[5:].partition('/')

            if not bucket:
                raise ValueError(f"Invalid S3 path: {path!r}")

            if '/' in prefix:
                prefix, _, filename = prefix.rpartition('/')
                prefix += '/'
            else:
                filename = prefix
                prefix = ''

            return {
                'path_type': 's3_path',
                'path': path,
                's3_path': f"{prefix}{filename}",
                'bucket': bucket,
                'prefix': prefix,
                'filename': filename,
            }

        return {
            'path_type': 'local_path',
            'path': path,
            'bucket': None,
            'prefix': None
        }

    @classmethod
    def download_s3_file_to_temp(cls, path: str):
        """Download a file from S3 to a temporary location."""
        granule = cls.parse_path(path)

        if granule['path_type'] != 's3_path':
            raise ValueError(f"Not an S3 path: {path!r}")
        if not granule['filename']:
            raise ValueError(f"S3 path does not identify a file: {path!r}")
        bucket = granule['bucket']
        key = granule['s3_path']
        granule_path = os.path.join(
            tempdir.name,
            bucket,
            key
        )

        # Ensure the destination remains within the temporary directory.
        temp_root = os.path.realpath(tempdir.name)
        granule_path = os.path.realpath(granule_path)

        if os.path.commonpath([temp_root, granule_path]) != temp_root:
            raise ValueError(f"Unsafe S3 key: {key!r}")

        os.makedirs(
            os.path.dirname(granule_path),
            exist_ok=True
        )

        s3 = boto3.client('s3')
        logger.debug(f"s3.download_file: Bucket={bucket}, Key={key}")

        try:
            s3.download_file(
                Bucket=bucket,
                Key=key,
                Filename=granule_path
            )
        except ClientError as e:
            logger.error(f"S3 Client Error: {e}")
            raise
        return granule_path

    def extract_dataset(self, dataset_path: dict[str, Any]|None, config: dict[str, Any],
                        *, output_path='.'):
        """Extract metadata from a whole dataset.
        This command is accessible only the CLI."""
        bucket: str|None = None
        if 'collection_name' in config:
            collection_name = config['collection_name']
        else:
            raise ValueError("No collection_name provided for extract_dataset.")

        assume_default_bucket = mdx_defaults.get('cli', {}).get('assume_default_bucket', False)
        default_bucket = mdx_defaults.get('s3', {}).get('bucket', None)

        if dataset_path and dataset_path['path_type'] == 'local_path':
            bucket = '__local'
        elif dataset_path and dataset_path['path_type'] == 's3_path' and 'bucket' in dataset_path:
            bucket = dataset_path['bucket']
        elif 'bucket' in config:
            bucket = config['bucket']
        elif dataset_path and 'bucket' in dataset_path:
            bucket = dataset_path['bucket']
        elif assume_default_bucket and default_bucket:
            bucket = default_bucket
        if not bucket:
            raise ValueError(f"Could not determine bucket for dataset {collection_name!r}")

        if dataset_path and dataset_path['path_type'] == 's3_path':
            prefix = dataset_path['prefix']
        elif 'provider_path' in config:
            prefix = config['provider_path']
        else:
            prefix = f"{collection_name}/"

        if bucket == '__local' and dataset_path is not None:
            if not os.path.isdir(dataset_path['path']):
                logger.error(f"Path {dataset_path['path']!r} does not exist.")
                return []
            logger.info(f"Local path: {dataset_path['path']}")
            file_generator = self.walk_local(dataset_path['path'])
        else:
            logger.info(f"S3 path: bucket={bucket}, prefix={prefix}")
            file_generator = self.walk_s3(bucket=bucket, prefix=prefix)

        results = []

        for file_path in file_generator:
            # File inclusion/exclusion logic
            if 'metadata_extractor_vars' in config:
                keep_file = False
                # Check against all regexes
                for item in config['metadata_extractor_vars']:
                    filename = os.path.basename(file_path)
                    regex = item.get('regex', r'.*')
                    if re.match(regex, filename):
                        # If matches at least one regex, keep for processing
                        keep_file = True
                if not keep_file:
                    continue
            try:
                md = self.extract_metadata(file_path, config, output_path)
                if md:
                    results.append(md)
            except ValueError as e:
                logger.error(f"extract_dataset: Failed to extract metadata for {file_path!r}: {e}")

            # Cleanup the temp dir between granules
            for entry in Path(tempdir.name).iterdir():
                if entry.is_dir() and not entry.is_symlink():
                    shutil.rmtree(entry)
                else:
                    entry.unlink()

        return results