"""Configuration of the satellite timing offsets table."""

from dataclasses import dataclass
from datetime import date
from typing import Optional

from gfw.common.bigquery.table_config import TableConfig
from gfw.common.bigquery.table_description import TableDescription


SUMMARY = """\
Offset of the clock of each satellite, with one row per receiver and hour: how many seconds it
differs from the median of the clocks of all the satellites, from the hour on, for sixty minutes.
"""

CAVEATS = """\
⬖ Only the hours with an offset have a row. Offsets use the position messages of satellite
receivers with a speed between 5 and 10, one per vessel and minute, and a pair of receivers needs
at least 10 of them per day.
⬖ dt is a median of medians: first per pair of receivers and hour, then per receiver and hour.
⬖ avg_distance_from_sat_km and med_dist_from_sat_km are NULL when there is no position of the
satellite at the exact second of the message, and dt supersedes them.
⬖ The offsets of a day need the messages of all the vessels: computed from a subset of them,
the medians are noisy and flag many hours that are not bad.
"""


@dataclass
class SatelliteTimingOffsetsTableDescription(TableDescription):
    """Description of the satellite timing offsets table."""

    repo_name: str = "pipe-segment"
    title: str = "SATELLITE TIMING OFFSETS"
    subtitle: str = "Offset of the clock of each satellite, per hour"
    summary: str = SUMMARY
    caveats: str = CAVEATS


@dataclass
class SatelliteTimingOffsetsTableConfig(TableConfig):
    """Configuration of the satellite timing offsets table."""

    schema_file: str = "satellite_offsets.schema.json"
    # Same layout as the legacy pipeline's output table.
    partition_type: str = "MONTH"
    partition_field: str = "hour"
    clustering_fields: tuple[str, ...] = ("hour",)

    def delete_query(self, start_date: date, end_date: Optional[date] = None) -> str:
        """Returns the query that deletes the rows of the days in [start_date, end_date).

        The pipeline appends, so the range is cleared first to make reprocessing it idempotent.
        Without end_date, it deletes everything from start_date on.
        """
        query = f"DELETE FROM `{self.table_id}` WHERE DATE(hour) >= '{start_date}'"
        if end_date is not None:
            query += f" AND DATE(hour) < '{end_date}'"

        return query
