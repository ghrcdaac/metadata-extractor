import importlib
import sys
import json
import inspect
from pathlib import Path
from helpers import get_logger

logger = get_logger()

_MAP_CACHE = None
_LOADED_CACHE = {}

LOOKUP_CREATORS_REGISTRY = "granule_metadata_extractor/src/helpers/creators/creators.json"
PROCESSING_REGISTRY = "granule_metadata_extractor/processing/processing.json"

def _load_registry():
    global _MAP_CACHE
    if _MAP_CACHE is None:
        lookup_creators_path = Path(__file__).parent / LOOKUP_CREATORS_REGISTRY
        processing_path = Path(__file__).parent / PROCESSING_REGISTRY
        with open(processing_path, "r") as f:
            processing_map = json.load(f)
            processing_map = {short_name: ["processing", filename] for short_name, filename
                              in processing_map.items()}
            _MAP_CACHE = processing_map
        with open(lookup_creators_path, "r") as f:
            lookup_creators_map = json.load(f)
            lookup_creators_map = {short_name: ["lookup", filename] for short_name, filename
                                   in lookup_creators_map.items()}
            _MAP_CACHE = _MAP_CACHE.update(lookup_creators_map)
    return _MAP_CACHE

def lazy_load_module(filename, module_type='lookup'):
    if module_type == 'lookup':
        module_base_path = Path(f"granule_metadata_extractor/src/helpers/creators")
    elif module_type == 'processing':
        module_base_path = Path(f"granule_metadata_extractor/processing")
    else:
        raise ValueError(f"Unknown module type for lazy loading: {module_type}")
    resolved_path = module_base_path.resolve()

    # Ensure directory is on sys.path so 'from utils.mdx import MDX' resolves
    if str(resolved_path) not in sys.path:
        sys.path.insert(0, str(resolved_path))

    module_name = (module_base_path / filename).stem
    import_path = str(module_base_path).replace("/", ".") + '.' + module_name
    try:
        module = importlib.import_module(import_path)
    except ImportError as e:
        logger.warning(f"Failed to lazy-load module at {import_path}")
        logger.warning(e)
        return None
    return module

def get_extractor_class(ds_short_name: str, module_type='lookup'):
    """
    Lazily import and return the extractor class using the JSON map.
    """
    if ds_short_name in _LOADED_CACHE:
        return _LOADED_CACHE[ds_short_name]

    registry = _load_registry()
    module_type, filename = registry.get(ds_short_name, [None, None])

    if filename is None:
        # Module not found in registry
        # Attempt to find a matching one anyway
        # Assume lookup module named {collection_name}.py
        filename = f"{ds_short_name}.py"
        module = lazy_load_module(filename, module_type=module_type)

    # Import the specific module dynamically
    elif module_type in ["lookup", "processing"]:
        module = lazy_load_module(filename, module_type=module_type)
    else:
        raise ValueError(f"Unknown module type: {module_type}")

    if module is None:
        raise ValueError(f"Failed to load lookup module for {ds_short_name}")

    extractor_class = None
    if module_type == "processing":
        for name, cls in inspect.getmembers(module, inspect.isclass):
            if name.startswith("Extract"):
                extractor_class = cls
                break
        if extractor_class is None:
            raise ValueError(f"Failed to identify extractor class for module {ds_short_name}")
    else:
        extractor_class = module.MDXProcessing
    if not hasattr(extractor_class, 'process'):
        # Doesn't have what we need; abort
        raise ImportError(f"Could not find valid extractor class in {filename}")

    _LOADED_CACHE[ds_short_name] = extractor_class
    return extractor_class
