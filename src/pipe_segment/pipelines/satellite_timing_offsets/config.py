"""Configuration of the satellite-timing-offsets pipeline."""

from __future__ import annotations

from dataclasses import dataclass

from gfw.common.config import DatePipelineConfig


@dataclass(frozen=True, kw_only=True)
class SatelliteTimingOffsetsConfig(DatePipelineConfig):
    """Configuration of the satellite-timing-offsets pipeline.

    Processes the days in [start_date, end_date).
    """

    project: str
    """GCP project that runs the queries and is billed for them."""

    bq_in_normalized_messages: str
    """Table to read the normalized messages from."""

    bq_in_norad_to_receiver: str
    """Table that links NORAD IDs and receivers."""

    bq_in_satellite_positions: str
    """Table with the distance to the satellite by receiver at 1s resolution."""

    bq_out_satellite_timing_offsets: str
    """Table in which to store the satellite timing offsets."""

    dry_run: bool = False
    """If True, only executes the queries, in dry run mode."""
