import datetime
from pathlib import Path
from unittest.mock import patch

from fetcheo.downloaders._downloader import ItemDownloadReport
from fetcheo.loader import FetchEOLoader

TEST_POLYGON = {
    "type": "Polygon",
    "coordinates": [
        [
            [0, 0],
            [1, 0],
            [1, 1],
            [0, 1],
            [0, 0],
        ]
    ],
}


def test_loader_instantiates_downloaders():
    class DummyDownloader:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def fetch(self, *a, **k):
            return []

    loader = FetchEOLoader({}, {})
    loader.downloaders = {
        'era5_land': DummyDownloader(),
        'era5_single_levels': DummyDownloader(),
        'modis_ndvi': DummyDownloader(),
    }
    assert 'era5_land' in loader.downloaders
    assert 'era5_single_levels' in loader.downloaders
    assert 'modis_ndvi' in loader.downloaders
    assert 'sen3_openeo' not in loader.downloaders


@patch('fetcheo.loader.connect_to_db')
@patch('fetcheo.loader.initialise_tables')
@patch('fetcheo.loader.fetch_or_create_location_id')
@patch('fetcheo.loader.upsert_file')
def test_loader_fetch_calls_downloaders(
    mock_upsert, mock_locid, mock_init_tables, mock_connect_db, tmp_path
):
    class DummyReport:
        def __init__(self):
            self.acquisition_time = datetime.datetime(2020, 1, 1)
            self.path = tmp_path / "dummy.tif"
            self.download_successful = True
            self.data_source = "test"
            self.variable_name = "var"
            self.frequency = "monthly"
            self.error = None
            self.metadata = None
            self.polygon = TEST_POLYGON
            self.bbox = (0, 0, 1, 1)
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_bytes(b"test")

    class DummyDownloader:
        def fetch(self, *a, **k):
            return [DummyReport()]

    loader = FetchEOLoader({}, {})
    loader.downloaders = {
        'era5_land': DummyDownloader(),
        'modis_ndvi': DummyDownloader(),
    }
    time_frame = (datetime.datetime(2020, 1, 1), datetime.datetime(2020, 1, 31))
    reports = loader.fetch(
        TEST_POLYGON,
        time_frame,
        location_nickname="testloc",
        output_dir=tmp_path,
        cache_dir=tmp_path,
    )
    assert isinstance(reports, list)
    assert reports[0].acquisition_time == datetime.datetime(2020, 1, 1)
    required_attrs = [
        "acquisition_time", "path", "download_successful", "data_source",
        "variable_name", "frequency", "error", "metadata", "polygon", "bbox",
    ]
    for report in reports:
        for attr in required_attrs:
            assert hasattr(report, attr), f"Missing attribute: {attr}"
        assert isinstance(report.acquisition_time, datetime.datetime)
        assert isinstance(report.path, Path)
        assert isinstance(report.download_successful, bool)
        assert isinstance(report.data_source, str)
        assert isinstance(report.variable_name, str)
        assert isinstance(report.frequency, str)
        assert isinstance(report.polygon, dict)
        assert isinstance(report.bbox, (tuple, list))
    mock_connect_db.assert_called_once()
    mock_init_tables.assert_called_once()
    mock_locid.assert_called_once()
    mock_upsert.assert_called()


def test_loader_handles_empty_config():
    loader = FetchEOLoader({}, {})
    assert loader.downloaders == {}


def test_loader_handles_missing_kwargs():
    config = {'modis_ndvi': True}
    loader = FetchEOLoader(config)
    assert 'modis_ndvi' in loader.downloaders


@patch('fetcheo.loader.connect_to_db')
@patch('fetcheo.loader.initialise_tables')
@patch('fetcheo.loader.fetch_or_create_location_id', return_value="loc-1")
@patch('fetcheo.loader.upsert_file')
def test_loader_organizes_output_subdirs_shares_cache_and_records_frequency(
    mock_upsert, mock_locid, mock_init_tables, mock_connect_db, tmp_path
):
    recorded_calls = []

    class RecordingDownloader:
        frequency = "daily"

        def fetch(self, polygon, time_frame, output_dir, cache_dir=None, show_progress=True):
            recorded_calls.append((output_dir, cache_dir))
            out_file = Path(output_dir) / "sample.tif"
            out_file.write_bytes(b"tif")
            (Path(cache_dir) / "raw.nc").write_bytes(b"nc")
            return [
                ItemDownloadReport(
                    data_source="era5_single_levels",
                    variable_name="sst",
                    acquisition_time=datetime.datetime(2024, 5, 14),
                    polygon=polygon,
                    bbox=[0, 0, 1, 1],
                    path=out_file,
                    download_successful=True,
                )
            ]

    loader = FetchEOLoader({}, {})
    loader.downloaders = {"era5_single_levels": RecordingDownloader()}
    time_frame = (datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 14))

    loader.fetch(TEST_POLYGON, time_frame, location_nickname="lofoten", output_dir=tmp_path)
    loader.fetch(TEST_POLYGON, time_frame, location_nickname="svalbard", output_dir=tmp_path)

    # Outputs are separated by location and downloader name
    assert recorded_calls[0][0] == tmp_path / "lofoten" / "era5_single_levels"
    assert recorded_calls[1][0] == tmp_path / "svalbard" / "era5_single_levels"
    # Default cache is shared across locations under <output_dir>/.cache/<downloader_name>
    assert recorded_calls[0][1] == tmp_path / ".cache" / "era5_single_levels"
    assert recorded_calls[1][1] == tmp_path / ".cache" / "era5_single_levels"
    # Frequency is read from downloader.frequency when ItemDownloadReport lacks it
    assert mock_upsert.call_args.kwargs["frequency"] == "daily"

    # Flat output mode writes directly to output_dir
    recorded_calls.clear()
    loader.fetch(
        TEST_POLYGON,
        time_frame,
        location_nickname="lofoten",
        output_dir=tmp_path,
        use_subdirs=False,
    )
    assert recorded_calls[0][0] == tmp_path


@patch('fetcheo.loader.connect_to_db')
@patch('fetcheo.loader.initialise_tables')
@patch('fetcheo.loader.fetch_or_create_location_id', return_value="loc-1")
@patch('fetcheo.loader.upsert_file')
def test_loader_clear_cache_modes_and_failure_retention(
    mock_upsert, mock_locid, mock_init_tables, mock_connect_db, tmp_path
):
    class CachingDownloader:
        frequency = "daily"

        def __init__(self, succeed: bool = True):
            self.succeed = succeed

        def fetch(self, polygon, time_frame, output_dir, cache_dir=None, show_progress=True):
            (Path(cache_dir) / "raw.nc").write_bytes(b"cached")
            out_file = Path(output_dir) / "out.tif"
            if self.succeed:
                out_file.write_bytes(b"tif")
            return [
                ItemDownloadReport(
                    data_source="src",
                    variable_name="v",
                    acquisition_time=datetime.datetime(2024, 5, 14),
                    polygon=polygon,
                    bbox=[0, 0, 1, 1],
                    path=out_file,
                    download_successful=self.succeed,
                    error=None if self.succeed else "failed",
                )
            ]

    time_frame = (datetime.datetime(2024, 5, 14), datetime.datetime(2024, 5, 14))

    # Selective clear_cache clears only listed downloaders
    loader = FetchEOLoader({}, {})
    loader.downloaders = {
        "era5_single_levels": CachingDownloader(succeed=True),
        "dive_chla": CachingDownloader(succeed=True),
    }
    loader.fetch(
        TEST_POLYGON,
        time_frame,
        location_nickname="lofoten",
        output_dir=tmp_path / "run1",
        clear_cache=["era5_single_levels"],
    )
    assert not (tmp_path / "run1" / ".cache" / "era5_single_levels").exists()
    assert (tmp_path / "run1" / ".cache" / "dive_chla" / "raw.nc").is_file()

    # clear_cache=True clears successful downloaders but keeps cache if a run had failures
    loader_mixed = FetchEOLoader({}, {})
    loader_mixed.downloaders = {
        "era5_single_levels": CachingDownloader(succeed=True),
        "cmems_gobh": CachingDownloader(succeed=False),
    }
    loader_mixed.fetch(
        TEST_POLYGON,
        time_frame,
        location_nickname="lofoten",
        output_dir=tmp_path / "run2",
        clear_cache=True,
    )
    assert not (tmp_path / "run2" / ".cache" / "era5_single_levels").exists()
    assert (tmp_path / "run2" / ".cache" / "cmems_gobh" / "raw.nc").is_file()
