"""Entry point of the satellite-timing-offsets pipeline."""

import datetime as dt
import logging

from typing import Any, Callable, Iterator

from gfw.common.bigquery.helper import BigQueryHelper
from pipe_segment.pipelines.satellite_timing_offsets.config import SatelliteTimingOffsetsConfig
from pipe_segment.pipelines.satellite_timing_offsets.queries import SatelliteTimingOffsetsQuery
from pipe_segment.pipelines.satellite_timing_offsets.table_config import (
    SatelliteTimingOffsetsTableConfig,
    SatelliteTimingOffsetsTableDescription,
)
from pipe_segment.version import __version__


logger = logging.getLogger(__name__)

MAX_WINDOW_DAYS = 800
"""Days that a query covers at most: a longer range is split in several queries."""


def windows(start_date: dt.date, end_date: dt.date) -> Iterator[tuple[dt.date, dt.date]]:
    """Yields the first and last day of the windows of the range [start_date, end_date)."""
    last_day = end_date - dt.timedelta(days=1)
    start = start_date
    while start <= last_day:
        end = min(start + dt.timedelta(days=MAX_WINDOW_DAYS), last_day)
        yield start, end
        start = end + dt.timedelta(days=1)


def run(
    config: SatelliteTimingOffsetsConfig,
    bq_client_factory: Callable | None = None,
    **kwargs: Any,
) -> None:
    """Runs the satellite-timing-offsets pipeline.

    Creates the output table if needed, deletes the days of the range and appends them, with a
    query for each window of days. With ``dry_run`` it does not create the table, and the
    queries run as dry run jobs.

    Args:
        config:
            The resolved configuration.

        bq_client_factory:
            Builds the BigQuery client. Defaults to gfw-common's, mocked if
            config.mock_bq_clients is set.

        **kwargs:
            Extra arguments of the CLI, which this pipeline does not use.
    """
    if bq_client_factory is None:
        bq_client_factory = BigQueryHelper.get_client_factory(mocked=config.mock_bq_clients)

    bq = BigQueryHelper(
        client_factory=bq_client_factory,
        dry_run=config.dry_run,
        project=config.project,
    )

    table_config = SatelliteTimingOffsetsTableConfig(
        table_id=config.bq_out_satellite_timing_offsets,
        description=SatelliteTimingOffsetsTableDescription(
            version=__version__,
            relevant_params={
                "bq_in_normalized_messages": config.bq_in_normalized_messages,
                "bq_in_norad_to_receiver": config.bq_in_norad_to_receiver,
                "bq_in_sat_positions": config.bq_in_sat_positions,
                "start_date": config.start_date,
                "end_date": config.end_date,
            },
        ),
    )

    if not config.dry_run:
        bq.create_table(**table_config.to_bigquery_params(), labels=config.labels, exists_ok=True)
        logger.info(f"Deleting the days [{config.start_date}, {config.end_date})...")
        bq.run_query(
            table_config.delete_query(config.start_date, config.end_date),
            labels=config.labels,
        )

    for start, end in windows(config.start_date, config.end_date):
        query = SatelliteTimingOffsetsQuery(
            source=config.bq_in_normalized_messages,
            norad_to_receiver_tbl=config.bq_in_norad_to_receiver,
            sat_positions_tbl=config.bq_in_sat_positions,
            start_window=start,
            end_window=end,
        ).with_env(config.jinja_env)

        logger.info(f"Writing {table_config.table_id} for [{start}, {end}]...")
        bq.run_query(
            query_str=query.render(),
            destination=table_config.table_id,
            labels=config.labels,
            write_disposition="WRITE_APPEND",
            partition_field=table_config.partition_field,
            partition_type=table_config.partition_type,
            clustering_fields=table_config.clustering_fields,
            schema=table_config.schema,
            description=table_config.description.render(),
            update_table_metadata=True,
        )

    logger.info("Done.")
