"""Queries of the satellite-timing-offsets pipeline."""

import dataclasses
import datetime

from dataclasses import dataclass

from gfw.common.query import Query


@dataclass
class SatelliteTimingOffsetsQuery(Query):
    """Offset of the clock of each satellite, per receiver and hour, between two days.

    Its fields are the template's variables (see template_vars). Both days are included.
    """

    source: str
    norad_to_receiver_table: str
    satellite_positions_table: str
    start_window: datetime.date
    end_window: datetime.date

    @property
    def template_filename(self) -> str:
        """The template's file, in assets/queries."""
        return "satellite_timing_offsets.sql.j2"

    @property
    def template_vars(self) -> dict:
        """The template's variables: the query's fields."""
        return dataclasses.asdict(self)
