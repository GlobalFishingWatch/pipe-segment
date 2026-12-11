"""Command-line interface of pipe-segment, built on gfw-common's CLI."""

import sys

from typing import Any

from gfw.common.cli import CLI, labels_option
from gfw.common.cli.formatting import default_formatter
from gfw.common.logging import LoggerConfig

from pipe_segment.cli.commands import (
    MessagesSegmented,
    SatelliteTimingOffsets,
    SegmentIdentityDaily,
    SegmentInfo,
    SegmentVessel,
    SegmentVesselDaily,
    VesselInfo,
)
from pipe_segment.cli.options import mock_bq_clients_option, project_option
from pipe_segment.version import __version__


NAME = "pipe-segment"
DESCRIPTION = (
    "Divides vessel tracks into contiguous segments, separating out signals that come "
    "from two or more vessels which are broadcasting using the same MMSI at the same time."
)
EXAMPLES = (
    "pipe-segment messages-segmented -c config/messages-segmented/example.yaml",
    "pipe-segment satellite-timing-offsets -c config/satellite-timing-offsets/example.yaml",
)

COMMANDS = [
    SatelliteTimingOffsets,
    MessagesSegmented,
    SegmentIdentityDaily,
    SegmentVesselDaily,
    SegmentVessel,
    SegmentInfo,
    VesselInfo,
]


def run(args: list[str]) -> Any:
    """Executes the command given in ``args``.

    Args:
        args:
            Command-line arguments, without the program name.

    Returns:
        The result of the command.
    """
    cli = CLI(
        name=NAME,
        description=DESCRIPTION,
        formatter=default_formatter(max_pos=120),
        subcommands=COMMANDS,
        # Common options for all subcommands.
        options=[labels_option(), project_option(), mock_bq_clients_option()],
        version=__version__,
        examples=EXAMPLES,
        logger_config=LoggerConfig(
            warning_level=[
                "apache_beam.runners.portability",
                "apache_beam.runners.worker",
                "apache_beam.transforms.core",
                "apache_beam.io.filesystem",
                "apache_beam.io.gcp.bigquery_tools",
                "urllib3",
            ]
        ),
        allow_unknown=True,
    )

    result, _ = cli.execute(args)
    return result


def main() -> None:
    """Runs the CLI with the arguments of the command line.

    A job that does not finish in DONE raises, so that the process (and the Airflow task that
    runs it) fails.
    """
    run(sys.argv[1:])


if __name__ == "__main__":
    main()
