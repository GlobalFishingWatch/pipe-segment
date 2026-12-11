"""Tests for the satellite-timing-offsets CLI command."""

from datetime import date
from unittest.mock import MagicMock

import pytest

from pytest_mock import MockerFixture

from pipe_segment.cli import main
from pipe_segment.pipelines.satellite_timing_offsets.config import SatelliteTimingOffsetsConfig
from .base_args import SATELLITE_TIMING_OFFSETS as BASE_ARGS


@pytest.fixture
def run(mocker: MockerFixture) -> MagicMock:
    """Mocks the pipeline run that the CLI calls."""
    return mocker.patch("pipe_segment.cli.commands.satellite_timing_offsets.main.run")


def test_cli_executes_run_with_the_config(run: MagicMock) -> None:
    """Checks that the CLI builds the config and passes it to run."""
    main.run(BASE_ARGS)

    config = run.call_args.args[0]
    assert isinstance(config, SatelliteTimingOffsetsConfig)
    assert config.bq_in_normalized_messages == "project.dataset.messages"
    assert config.bq_in_norad_to_receiver == "project.dataset.norad"
    assert config.bq_in_satellite_positions == "project.dataset.sat_positions"
    assert config.bq_out_satellite_timing_offsets == "project.dataset.satellite_timing_offsets"
    assert config.start_date == date(2024, 1, 1)
    assert config.end_date == date(2024, 1, 8)
    assert config.project == "test-project"
    assert config.labels == {"environment": "test"}
