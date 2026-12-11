"""Tests for the satellite-timing-offsets pipeline."""

from datetime import date
from typing import Any
from unittest.mock import MagicMock

from google.cloud.bigquery import QueryJobConfig

from gfw.common.bigquery.helper import BigQueryHelper
from pipe_segment.pipelines.satellite_timing_offsets import main
from pipe_segment.pipelines.satellite_timing_offsets.config import SatelliteTimingOffsetsConfig


def make_config(**kwargs: Any) -> SatelliteTimingOffsetsConfig:
    """Returns a config with all the tables set."""
    defaults = {
        "project": "test-project",
        "bq_in_normalized_messages": "project.dataset.messages",
        "bq_in_norad_to_receiver": "project.dataset.norad",
        "bq_in_sat_positions": "project.dataset.sat_positions",
        "bq_out_satellite_timing_offsets": "project.dataset.offsets",
        "start_date": date(2024, 1, 1),
        "end_date": date(2024, 1, 3),
        "labels": {"environment": "test"},
        "mock_bq_clients": True,
    }
    return SatelliteTimingOffsetsConfig(**(defaults | kwargs))


def run_with_client(config: SatelliteTimingOffsetsConfig) -> MagicMock:
    """Runs the pipeline and returns the mocked BigQuery client it used."""
    mocked_factory = BigQueryHelper.get_client_factory(mocked=True)
    clients = []

    def client_factory(**kwargs: Any) -> MagicMock:
        client = mocked_factory(**kwargs)
        client.default_query_job_config = kwargs["default_query_job_config"]
        clients.append(client)
        return client

    main.run(config, bq_client_factory=client_factory)
    return clients[0]


def job_configs(client: MagicMock) -> list[QueryJobConfig]:
    """Returns the job configs of the queries that the client ran, in order."""
    return [call.kwargs["job_config"] for call in client.query.call_args_list]


def queries(client: MagicMock) -> list[str]:
    """Returns the queries that the client ran, in order."""
    return [call.args[0] for call in client.query.call_args_list]


def test_windows_split_the_range_in_windows_of_at_most_the_maximum_days() -> None:
    """Checks that the windows cover the range once, with both days included."""
    result = list(main.windows(date(2024, 1, 1), date(2024, 1, 3)))
    assert result == [(date(2024, 1, 1), date(2024, 1, 2))]

    start, end = date(2020, 1, 1), date(2024, 1, 1)
    result = list(main.windows(start, end))
    assert len(result) > 1
    assert result[0][0] == start
    assert result[-1][1] == date(2023, 12, 31)
    for (_, last), (first, _) in zip(result, result[1:]):
        assert (first - last).days == 1


def test_run_computes_the_days_of_the_range_from_the_inputs() -> None:
    """Checks that the query reads the inputs for the days of the range, not the end date."""
    client = run_with_client(make_config())

    _, query = queries(client)
    assert "FROM `project.dataset.messages`" in query
    assert "`project.dataset.norad`" in query
    assert "`project.dataset.sat_positions*`" in query
    assert 'BETWEEN "2024-01-01" AND "2024-01-02"' in query
    assert "2024-01-03" not in query


def test_run_appends_the_offsets_to_the_output_table() -> None:
    """Checks that the offsets are appended to the output table, with its layout, and labeled."""
    client = run_with_client(make_config())

    _, job_config = job_configs(client)
    assert job_config.destination.table_id == "offsets"
    assert job_config.write_disposition == "WRITE_APPEND"
    assert job_config.time_partitioning.type_ == "MONTH"
    assert job_config.time_partitioning.field == "hour"
    assert job_config.clustering_fields == ["hour"]
    assert job_config.labels == {"environment": "test"}


def test_run_creates_the_output_table_and_deletes_the_range_first() -> None:
    """Checks that the table is created if needed and the rows of the range are deleted."""
    client = run_with_client(make_config())

    table = client.create_table.call_args.args[0]
    assert table.time_partitioning.field == "hour"
    delete = queries(client)[0]
    assert "DELETE FROM `project.dataset.offsets`" in delete
    assert ">= '2024-01-01'" in delete
    assert "< '2024-01-03'" in delete


def test_run_in_dry_run_only_runs_the_offsets_query() -> None:
    """Checks that a dry run only runs the query as a dry run job, and changes nothing."""
    client = run_with_client(make_config(dry_run=True))

    assert client.default_query_job_config.dry_run is True
    client.create_table.assert_not_called()
    client.update_table.assert_not_called()
    (query,) = queries(client)
    assert "DELETE FROM" not in query
