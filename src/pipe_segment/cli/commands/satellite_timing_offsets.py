"""CLI command that computes the satellite timing offsets."""

from types import SimpleNamespace
from typing import Any

from gfw.common.cli import Command, Option, date_range_options

from pipe_segment.pipelines.satellite_timing_offsets import main
from pipe_segment.pipelines.satellite_timing_offsets.config import SatelliteTimingOffsetsConfig


DESCRIPTION = """\
Computes the offset of the clock of each satellite, per receiver and hour, from the position
messages that two receivers got of the same vessel. The messages-segmented command reads the
result to drop the messages that a satellite received during an hour with a bad clock.

The days in the range are computed with a single query, and written to their partitions
of the output table, after deleting the range's existing rows.
The range starts at start-date and ends before end-date.

It fails, before changing anything, if there are satellite messages of receivers with no
satellite positions in the range, and names those receivers.

The offsets of a day need the messages of all the vessels: a subset of them gives noisy offsets.

You can provide a configuration file or command-line arguments.
The latter take precedence, so if you provide both, command-line arguments
will overwrite options in the config file provided.
"""

HELP_MESSAGES = "BigQuery table to read the normalized messages from."
HELP_NORAD = "BigQuery table that links NORAD IDs and receivers."
HELP_POSITIONS = "BigQuery table, partitioned by day on timestamp, with the satellite positions at 1s."
HELP_OUTPUT = "BigQuery table in which to store the satellite timing offsets."
HELP_DRY_RUN = "If True, only executes the queries, in dry run mode."


class SatelliteTimingOffsets(Command):
    """Computes the satellite timing offsets."""

    @property
    def name(self) -> str:
        """The command's name."""
        return "satellite-timing-offsets"

    @property
    def description(self) -> str:
        """The command's description."""
        return DESCRIPTION

    @property
    def options(self) -> list[Option]:
        """The command's options."""
        return [
            Option("--bq-in-normalized-messages", type=str, required=True, help=HELP_MESSAGES),
            Option("--bq-in-norad-to-receiver", type=str, required=True, help=HELP_NORAD),
            Option("--bq-in-satellite-positions", type=str, required=True, help=HELP_POSITIONS),
            Option("--bq-out-satellite-timing-offsets", type=str, required=True, help=HELP_OUTPUT),
            *date_range_options(),
            Option("--dry-run", type=bool, help=HELP_DRY_RUN),
        ]

    @property
    def allow_unknown(self) -> bool:
        """Rejects unknown arguments: the command only runs queries, so it has no Beam options."""
        return False

    def run(self, config: SimpleNamespace, **kwargs: Any) -> Any:
        """Runs the pipeline with the resolved configuration."""
        return main.run(SatelliteTimingOffsetsConfig.from_namespace(config), **kwargs)
