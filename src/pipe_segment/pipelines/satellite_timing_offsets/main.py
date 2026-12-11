"""Entry point of the satellite-timing-offsets pipeline."""

import dataclasses
import datetime as dt
import logging

from typing import Any, Callable

from gfw.common.bigquery.helper import BigQueryHelper
from pipe_segment.pipelines.satellite_timing_offsets.config import SatelliteTimingOffsetsConfig
from pipe_segment.pipelines.satellite_timing_offsets.queries import (
    ReceiversWithoutPositionsQuery,
    SatelliteTimingOffsetsQuery,
)
from pipe_segment.pipelines.satellite_timing_offsets.table_config import (
    SatelliteTimingOffsetsTableConfig,
    SatelliteTimingOffsetsTableDescription,
)
from pipe_segment.version import __version__


logger = logging.getLogger(__name__)


class MissingSatellitePositionsError(Exception):
    """Raised when there are satellite messages of receivers that have no satellite positions."""


def run(
    config: SatelliteTimingOffsetsConfig,
    bq_client_factory: Callable | None = None,
    **kwargs: Any,
) -> None:
    """Runs the satellite-timing-offsets pipeline.

    Fails, before changing anything, if there are satellite messages of receivers that have no
    satellite positions in the range, as their messages would be left out of the calculation.
    Then it creates the output table if needed, deletes the days of the range and appends them,
    with a single query for the whole range. With ``dry_run`` it does not check the receivers or
    create the table, and the queries run as dry run jobs.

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
                "bq_in_satellite_positions": config.bq_in_satellite_positions,
                "start_date": config.start_date,
                "end_date": config.end_date,
            },
        ),
    )

    last_day = config.end_date - dt.timedelta(days=1)
    query = SatelliteTimingOffsetsQuery(
        source=config.bq_in_normalized_messages,
        norad_to_receiver_table=config.bq_in_norad_to_receiver,
        satellite_positions_table=config.bq_in_satellite_positions,
        start_window=config.start_date,
        end_window=last_day,
    ).with_env(config.jinja_env)

    if not config.dry_run:
        check_receivers_have_positions(bq, query, config)
        bq.create_table(**table_config.to_bigquery_params(), labels=config.labels, exists_ok=True)
        logger.info(f"Deleting the days [{config.start_date}, {config.end_date})...")
        bq.run_query(
            table_config.delete_query(config.start_date, config.end_date),
            labels=config.labels,
        )

    logger.info(f"Writing {table_config.table_id} for [{config.start_date}, {last_day}]...")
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


def check_receivers_have_positions(
    bq: BigQueryHelper,
    query: SatelliteTimingOffsetsQuery,
    config: SatelliteTimingOffsetsConfig,
) -> None:
    """Raises if there are satellite messages of receivers with no satellite positions.

    Args:
        bq:
            The BigQuery helper that runs the check.

        query:
            The offsets query, whose inputs and days the check uses.

        config:
            The resolved configuration.

    Raises:
        MissingSatellitePositionsError:
            If a receiver has messages in the range but no satellite positions in it. The message
            names the receivers and their NORAD IDs, to add them to the positions table.
    """
    logger.info("Checking that all the receivers have satellite positions...")
    fields = dataclasses.asdict(query)
    missing = ReceiversWithoutPositionsQuery(**fields).with_env(config.jinja_env)
    rows = bq.run_query(missing.render(), labels=config.labels).tolist()

    if not rows:
        return

    receivers = ", ".join(f"{row['receiver']} (norad_id: {row['norad_id']})" for row in rows)
    raise MissingSatellitePositionsError(
        f"There are no satellite positions in {config.bq_in_satellite_positions} for "
        f"{len(rows)} receivers with messages in [{config.start_date}, {config.end_date}): "
        f"{receivers}. Add them to the positions table (or to {config.bq_in_norad_to_receiver} "
        "if the norad_id is None)."
    )
