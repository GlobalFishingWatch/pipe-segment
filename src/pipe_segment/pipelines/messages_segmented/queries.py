"""Queries of the messages-segmented pipeline."""

import dataclasses
import datetime

from dataclasses import dataclass
from typing import Optional

from gfw.common.query import Query


@dataclass
class PriorSegmentsQuery(Query):
    """State of the segments at the end of a day: one row per segment with a fragment on it.

    Its fields are the template's variables (see template_vars).
    """

    segments_table: str
    fragments_table: str
    day: datetime.date
    ssvid_filter_query: Optional[str] = None

    @property
    def template_filename(self) -> str:
        """The template's file, in assets/queries."""
        return "prior_segments.sql.j2"

    @property
    def template_vars(self) -> dict:
        """The template's variables: the query's fields."""
        return dataclasses.asdict(self)


@dataclass
class MessagesQuery(Query):
    """Messages of a source table between two days, with the timestamp in seconds.

    The messages are filtered by the day of their timestamp, so the query only reads
    the partitions of the days. Its fields are the template's variables (see template_vars).
    """

    source: str
    start_date: datetime.date
    end_date: datetime.date
    ssvid_filter_query: Optional[str] = None

    @property
    def template_filename(self) -> str:
        """The template's file, in assets/queries."""
        return "messages.sql.j2"

    @property
    def template_vars(self) -> dict:
        """The template's variables: the query's fields."""
        return dataclasses.asdict(self)


@dataclass
class SatelliteOffsetsQuery(Query):
    """Satellite offsets of a table between two days, with the hour in seconds.

    Its fields are the template's variables (see template_vars).
    """

    source: str
    start_date: datetime.date
    end_date: datetime.date

    @property
    def template_filename(self) -> str:
        """The template's file, in assets/queries."""
        return "satellite_offsets.sql.j2"

    @property
    def template_vars(self) -> dict:
        """The template's variables: the query's fields."""
        return dataclasses.asdict(self)


@dataclass
class MessageDaysQuery(Query):
    """Number of days with messages in a source table between two days.

    Its fields are the template's variables (see template_vars).
    """

    source: str
    start_date: datetime.date
    end_date: datetime.date

    @property
    def template_filename(self) -> str:
        """The template's file, in assets/queries."""
        return "message_days.sql.j2"

    @property
    def template_vars(self) -> dict:
        """The template's variables: the query's fields."""
        return dataclasses.asdict(self)


@dataclass
class FragmentsQuery(Query):
    """Fragments of a table, with their times in seconds.

    Without ``start_date`` it reads all of them, whatever ``end_date`` is. Its fields are the
    template's variables (see template_vars).
    """

    source: str
    end_date: datetime.date
    start_date: Optional[datetime.date] = None

    @property
    def template_filename(self) -> str:
        """The template's file, in assets/queries."""
        return "fragments.sql.j2"

    @property
    def template_vars(self) -> dict:
        """The template's variables: the query's fields."""
        return dataclasses.asdict(self)
