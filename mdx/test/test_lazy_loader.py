"""Test lazy loader."""
import unittest
from lazy_loader import *
from src import MetadataExtractor
from utils.mdx import MDX

LOOKUP_TEST_MODULE = 'crsaloft'
#PROCESSING_MODULE = 'gpmarsifld'

class TestLookupFallback(unittest.TestCase):
    def test_get_extractor_class_lookup(self):
        extractor = get_extractor_class(LOOKUP_TEST_MODULE, module_type='lookup')
        self.assertEqual(extractor.__name__, 'MDXProcessing')

    #def test_get_extractor_processing(self):
    #    extractor = get_extractor_class(PROCESSING_MODULE, module_type='processing')
    #    self.assertIsInstance(extractor, MetadataExtractor)