"""MDX core functionality."""

import os
import granule_metadata_extractor.processing as processing
import granule_metadata_extractor.src as src
import re
from typing import Any

class MDX:
    """MDX core functionality."""

    def __init__(self):
        pass

    @staticmethod
    def generate_json_data(data: dict[str, Any], access_url, output_folder):
        """
        Generates umm-g json for CMR metadata
        :param data: python dict containing granule extracted metadata
        :param access_url: url to get data
        :param output_folder: local folder to create json file at
        :return: input dict
        """

        granule_new_name: str = data.get('UpdatedGranuleUR', "")
        if granule_new_name:
            access_url = access_url.replace(os.path.basename(access_url),
                                            os.path.basename(granule_new_name))
        data['OnlineAccessURL'] = access_url
        umm_json = src.GenerateUmmGJson(data)
        umm_json.generate_umm_json_file(output_folder=output_folder)
        return data

    def extract_metadata(self, file_path, config, output_folder):
        """
        High-level extract metadata from file
        :param file_path: Path to file
        :param config: Config passed in through aws step function
        :param output_folder: Location to output created echo10xml file
        :return:
        """
        collection = config.get('collection')
        buckets = config.get('buckets')
        protected_bucket = buckets.get('protected').get('name')
        ds_short_name = collection.get('name')
        version = collection.get('version')
        metadata_extractor_vars = collection.get('meta', {}).get('metadata_extractor', [])
        access_url = os.path.join(
            config.get('distribution_endpoint'), protected_bucket,
            config['fileStagingDir'],
            os.path.basename(file_path)
        )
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

        return_data_dict = {}
        for metadata_extractor_var in metadata_extractor_vars:
            module_option = metadata_extractor_var.get('module')
            if module_option not in processing_switcher:
                raise KeyError(f"Unknown processing module {module_option!r}")
            processing_module = processing_switcher[module_option]
            data = processing_module(ds_short_name, version, access_url,
                                            file_path, metadata_extractor_var,
                                            output_folder)
            return_data_dict = data if data else return_data_dict
        return return_data_dict

    def extract_netcdf_metadata(self, ds_short_name, version, access_url, netcdf_file, netcdf_vars,
                                output_folder='/tmp', format='netCDF-4'):
        """
        Function to extract metadata from netCDF files
        :param ds_short_name: collection shortname
        :param version: version
        :param access_url: The access URL to the granule
        :param netcdf_file: Path to netCDF file
        :param netcdf_vars: netCDF variables
        :param output_folder: Location to output created echo10xml file
        :param format: data type of input file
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
            format = 'netCDF-3' if '.nc4' not in netcdf_file else format
            data = metadata.get_metadata(ds_short_name=ds_short_name,
                                         time_variable_key=time_variable_key,
                                         lon_variable_key=lon_variable_key,
                                         lat_variable_key=lat_variable_key,
                                         time_units=time_units, format=format, version=version)
            return self.generate_json_data(data=data, access_url=access_url,
                                          output_folder=output_folder)
        return {}

    def extract_csv_metadata(self, ds_short_name, version, access_url, csv_file, csv_vars=None,
                             output_folder='/tmp', format='CSV'):
        """
        Function to extract metadata from netCDF files
        :param ds_short_name: collection shortname
        :param version: version
        :param access_url: The access URL to the granule
        :param csv_file: Path to csv file
        :param csv_vars: Variables within csv file
        :param output_folder: Location to output created echo10xml file
        :param format: data type of input file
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
            data = metadata.get_metadata(ds_short_name=ds_short_name, time_position=time_position,
                                         time_units=time_units, lon_postion=lon_postion,
                                         lat_postion=lat_postion,
                                         format=format, version=version)
            return self.generate_json_data(data=data, access_url=access_url,
                                          output_folder=output_folder)
        return {}

    def extract_binary_metadata(self, ds_short_name, version, access_url, binary_file,
                                binary_vars=None,
                                output_folder='/tmp', format='Binary'):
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
            data = extractor.get_metadata(ds_short_name=ds_short_name, version=version,
                                         format=format)
            return self.generate_json_data(data=data, access_url=access_url,
                                          output_folder=output_folder)
        return {}

    def extract_ascii_metadata(self, ds_short_name, version, access_url, ascii_file, ascii_vars=None,
                               output_folder='/tmp', format='ASCII'):
        """
        Function to extract metadata from ASCII files
        :param ds_short_name: collection shortname
        :param version: version
        :param access_url: The access URL to the granule
        :param ascii_file: Path to ascii file
        :param ascii_vars: ASCII variables
        :param output_folder: Location to output created echo10xml file
        :param format: data type of input file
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
            data = metadata.get_metadata(ds_short_name=ds_short_name, format=format,
                                         version=version)
            return self.generate_json_data(data=data, access_url=access_url,
                                          output_folder=output_folder)
        return {}

    def extract_kml_metadata(self, ds_short_name, version, access_url, kml_file, ascii_vars=None,
                             output_folder='/tmp', format='KML'):
        """
        Function to extract metadata from KML files
        :param ds_short_name: collection shortname
        :param version: version
        :param access_url: The access URL to the granule
        :param kml_file: Path to kml file
        :param ascii_vars: ascii variables
        :param output_folder: Location to output created echo10xml file
        :param format: data type of input file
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
            data = metadata.get_metadata(ds_short_name=ds_short_name, format=format,
                                         version=version)
            return self.generate_json_data(data=data, access_url=access_url,
                                          output_folder=output_folder)
        return {}

    def extract_browse_metadata(self, ds_short_name, version, access_url, browse_file,
                                browse_vars=None, output_folder='/tmp', format='BROWSE'):
        """
        Function to extract metadata from Browse files
        :param format:
        :param ds_short_name: collection shortname
        :param version: version
        :param access_url: The access URL to the granule
        :param browse_file: Path to Browse file
        :param browse_vars: Browse variables
        :param output_folder: Location to output created echo10xml file
        :param format: data type of input file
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
            data = metadata.get_metadata(ds_short_name=ds_short_name,
                                         format=format_template.get(ds_short_name, format),
                                         version=version)
            return self.generate_json_data(data=data, access_url=access_url,
                                          output_folder=output_folder)
        return {}

    def extract_avi_metadata(self, ds_short_name, version, access_url, browse_file, browse_vars=None,
                             output_folder='/tmp', format='AVI'):
        """
        Function to extract metadata from Browse files
        :param format:
        :param ds_short_name: collection shortname
        :param version: version
        :param access_url: The access URL to the granule
        :param browse_file: Path to Browse file
        :param browse_vars: Browse variables
        :param output_folder: Location to output created echo10xml file
        :param format: data type of input file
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
            data = metadata.get_metadata(ds_short_name=ds_short_name, format=format,
                                         version=version)
            return self.generate_json_data(data=data, access_url=access_url,
                                          output_folder=output_folder)
        return {}

    def extract_legacy_metadata(self, ds_short_name, version, access_url, legacy_file,
                                legacy_vars=None, output_folder='/tmp', format='ASCII'):
        """
        Function to extract metadata from legacy dataset files
        :param ds_short_name: collection shortname
        :param version: version
        :param access_url: The access URL to the granule
        :param legacy_file: Path to legacy file
        :param legacy_vars: legacy variables
        :param output_folder: Location to output created echo10xml file
        :param format: data type of input file
        :return:
        """
        if legacy_vars is None:
            legacy_vars = {}
        regex: str = legacy_vars.get('regex', '.*')
        pattern: str = os.path.basename(legacy_file)

        if re.match(regex, pattern):
            metadata = processing.ExtractLegacyMetadata(legacy_file)
            data = metadata.get_metadata(ds_short_name=ds_short_name, format=format,
                                         version=version)
            return self.generate_json_data(data=data, access_url=access_url,
                                          output_folder=output_folder)
        return {}

    def extract_lookup_metadata(self, ds_short_name, version, access_url, source_file,
                                source_vars=None, output_folder='/tmp', format='Not Provided'):
        """
        Function to extract metadata from source dataset files
        :param ds_short_name: collection shortname
        :param version: version
        :param access_url: The access URL to the granule
        :param source_file: Path to source file
        :param source_vars: source variables
        :param output_folder: Location to output created echo10xml file
        :param format: data type of input file
        :return:
        """
        if source_vars is None:
            source_vars = {}
        regex: str = source_vars.get('regex', '.*')
        pattern: str = os.path.basename(source_file)

        if re.match(regex, pattern):
            metadata = processing.ExtractLookupMetadata(source_file)
            data = metadata.get_metadata(ds_short_name=ds_short_name, format=format,
                                         version=version)
            return self.generate_json_data(data=data, access_url=access_url,
                                          output_folder=output_folder)
        return {}
