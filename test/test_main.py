import json
from unittest.mock import MagicMock, patch

import click
import pytest
from click.testing import CliRunner

from fetcheo.main import main, validate_downloaders


def test_validate_downloaders_excludes_local_only_by_default():
    default_selected = validate_downloaders(())
    assert "apn_acoustic_survey" not in default_selected
    assert "era5_land" in default_selected
    assert "era5_single_levels" in default_selected

    with_csv = validate_downloaders((), acoustic_survey_csv="survey.csv")
    assert "apn_acoustic_survey" in with_csv


def test_validate_downloaders_requires_csv_when_acoustic_survey_selected():
    with pytest.raises(click.UsageError, match="--acoustic-survey-csv"):
        validate_downloaders(("apn_acoustic_survey",))

    assert validate_downloaders(
        ("apn_acoustic_survey",), acoustic_survey_csv="survey.csv"
    ) == ["apn_acoustic_survey"]


@patch("fetcheo.main.FetchEOLoader")
def test_cli_passes_acoustic_survey_csv_to_loader(mock_loader_cls, tmp_path):
    geojson_path = tmp_path / "aoi.geojson"
    geojson_path.write_text(
        json.dumps(
            {
                "type": "FeatureCollection",
                "features": [
                    {
                        "type": "Feature",
                        "geometry": {
                            "type": "Polygon",
                            "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]],
                        },
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    csv_path = tmp_path / "survey.csv"
    csv_path.write_text("datetime_UTC,latitude_dd,longitude_dd\n", encoding="utf-8")

    mock_loader_cls.return_value = MagicMock()
    runner = CliRunner()
    result = runner.invoke(
        main,
        [
            "-d",
            "apn_acoustic_survey",
            "--geojson_path",
            str(geojson_path),
            "--start-date",
            "2024-05-14",
            "--end-date",
            "2024-05-15",
            "--acoustic-survey-csv",
            str(csv_path),
            "--output-dir",
            str(tmp_path / "out"),
        ],
    )

    assert result.exit_code == 0, result.output
    call_kwargs = mock_loader_cls.call_args.kwargs
    assert call_kwargs["downloader_config"] == {"apn_acoustic_survey": True}
    assert call_kwargs["downloader_kwargs"] == {
        "apn_acoustic_survey": {"local_csv_path": str(csv_path)}
    }
