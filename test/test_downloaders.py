import datetime
import importlib
import inspect
import pkgutil
import shutil
from unittest.mock import patch

import pytest

import fetcheo.downloaders as downloaders_pkg
from fetcheo.downloaders._downloader import BaseDownloader, ItemDownloadReport
from fetcheo.loader import DOWNLOADER_DICT

VALID_FREQUENCIES = frozenset({"hourly", "daily", "monthly", "yearly", "event", "all"})


def discover_downloader_classes() -> list[tuple[str, str]]:
    """Automatically discover all concrete BaseDownloader subclasses in fetcheo.downloaders."""
    discovered: list[tuple[str, str]] = []
    for modinfo in sorted(pkgutil.iter_modules(downloaders_pkg.__path__), key=lambda m: m.name):
        if modinfo.name.startswith("_"):
            continue
        modname = f"fetcheo.downloaders.{modinfo.name}"
        mod = importlib.import_module(modname)
        for class_name, obj in inspect.getmembers(mod, inspect.isclass):
            if (
                issubclass(obj, BaseDownloader)
                and obj is not BaseDownloader
                and not inspect.isabstract(obj)
                and obj.__module__ == modname
            ):
                discovered.append((modname, class_name))
    return discovered


DOWNLOADER_CLASSES = discover_downloader_classes()

# Global test variables for consistency
TEST_START_DATE = datetime.datetime(2021, 1, 1)
TEST_END_DATE = datetime.datetime(2021, 3, 31)

# Test is California bounding box
TEST_POLYGON = {
    "type": "Polygon",
    "coordinates": [
        [
            [-124.0, 32.0],
            [-114.0, 32.0],
            [-114.0, 42.0],
            [-124.0, 42.0],
            [-124.0, 32.0],
        ]
    ],
}


def test_discover_downloader_classes_finds_downloaders():
    assert len(DOWNLOADER_CLASSES) >= len(DOWNLOADER_DICT)


@pytest.mark.parametrize(
    "modname,class_name",
    DOWNLOADER_CLASSES,
    ids=[f"{m.rsplit('.', 1)[-1]}.{c}" for m, c in DOWNLOADER_CLASSES],
)
def test_downloader_generalized(tmp_path, modname, class_name, mock_fetch=True):
    mod = importlib.import_module(modname)
    Downloader = getattr(mod, class_name)
    time_frame = (TEST_START_DATE, TEST_END_DATE)

    # Verify required BaseDownloader interface & fetch signature
    fetch_params = inspect.signature(Downloader.fetch).parameters
    for required_param in ("polygon", "time_frame", "output_dir", "show_progress"):
        assert required_param in fetch_params, (
            f"{class_name}.fetch is missing required parameter '{required_param}'"
        )
    assert isinstance(getattr(Downloader, "frequency", None), property), (
        f"{class_name}.frequency must be a @property"
    )

    dummy_report = [
        ItemDownloadReport(
            data_source="test_source",
            variable_name="test_variable",
            acquisition_time=datetime.datetime(2021, 2, 1),
            polygon=TEST_POLYGON,
            bbox=[-124.0, 32.0, -114.0, 42.0],
            path=tmp_path / f"{class_name}_202102.tif",
            download_successful=True,
            error=None,
            metadata=None,
        ),
        ItemDownloadReport(
            data_source="test_source",
            variable_name="test_variable",
            acquisition_time=datetime.datetime(2021, 3, 1),
            polygon=TEST_POLYGON,
            bbox=[-124.0, 32.0, -114.0, 42.0],
            path=tmp_path / f"{class_name}_202103.tif",
            download_successful=True,
            error=None,
            metadata=None,
        ),
    ]

    fetch_path = f"{modname}.{class_name}.fetch"
    init_path = f"{modname}.{class_name}.__init__"
    if mock_fetch:
        with patch(init_path, return_value=None), patch(fetch_path, return_value=dummy_report):
            _run_downloader_test(Downloader, tmp_path, time_frame)
    else:
        _run_downloader_test(Downloader, tmp_path, time_frame)


def _run_downloader_test(Downloader, tmp_path, time_frame):
    downloader = (
        Downloader(cache_dir=tmp_path)
        if "cache_dir" in inspect.signature(Downloader).parameters
        else Downloader()
    )
    try:
        report = downloader.fetch(
            polygon=TEST_POLYGON,
            time_frame=time_frame,
            output_dir=tmp_path,
            cache_dir=tmp_path,
        )
        assert isinstance(report, list)
        assert all(isinstance(item, ItemDownloadReport) for item in report)
        assert all(item.download_successful for item in report)

        freq = downloader.frequency
        assert isinstance(freq, str) and freq in VALID_FREQUENCIES, (
            f"{Downloader.__name__}.frequency returned unexpected value {freq!r}"
        )
    finally:
        shutil.rmtree(tmp_path, ignore_errors=True)


@pytest.mark.parametrize("registry_key,target", sorted(DOWNLOADER_DICT.items()))
def test_registered_downloaders_conform_to_loader_contract(registry_key, target):
    """Every downloader in DOWNLOADER_DICT must import cleanly and accept cache_dir in fetch()."""
    modname, class_name = target.rsplit(".", 1)
    mod = importlib.import_module(modname)
    Downloader = getattr(mod, class_name)

    assert issubclass(Downloader, BaseDownloader)
    assert not inspect.isabstract(Downloader)

    fetch_params = inspect.signature(Downloader.fetch).parameters
    assert "cache_dir" in fetch_params, (
        f"Registered downloader '{registry_key}' ({class_name}) must accept 'cache_dir' "
        "in fetch() because FetchEOLoader passes cache_dir=..."
    )
