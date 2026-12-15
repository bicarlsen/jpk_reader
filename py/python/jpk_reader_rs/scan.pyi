"""Handle scan data (`.jpk`)."""

from typing import Optional

import polars

def load(path: str) -> Scan:
    """Load a scan.

    The thumbnail image is skipped.
    Each channel is scaled to its default calibration slot.

    Args:
        path (str): Path to the scan file.

    Returns:
        Scan: Metadata and data of all channels.
    """

class Scan:
    """A complete scan: metadata and data of all channels."""

    @property
    def metadata(self) -> ScanMetadata:
        """Metadata of the scan as a whole."""

    @property
    def channel_metadata(self) -> dict[str, ChannelMetadata]:
        """Metadata of each channel, keyed by the channel's column name in `data`."""

    @property
    def data(self) -> polars.DataFrame:
        """Image data.

        Columns `i` (pixel column index) and `j` (pixel row index),
        followed by one column per channel, named after the channel.
        Retrace channels are suffixed with `_retrace`.
        """

class ScanMetadata:
    """Metadata of the scan as a whole.

    Every tag is optional: which tags are written depends on the
    software version and the feedback mode.
    """

    file_format_version: Optional[float]
    """e.g. `2.0`."""
    program_version: Optional[str]
    """e.g. `8.1.74`."""
    saved_by_program: Optional[int]
    start_date: Optional[str]
    """e.g. `2026-11-19 14:33:31.450 CET`."""
    end_date: Optional[str]
    name: Optional[str]
    comment: Optional[str]
    sample: Optional[str]
    unique_id: Optional[str]
    account_name: Optional[str]
    approach_id: Optional[str]
    cantilever: CantileverMetadata
    feedback: FeedbackMetadata
    approach: ApproachMetadata
    tipsaver: TipsaverMetadata
    grid: GridMetadata
    scan_rate: ScanRateMetadata
    lineend: Optional[str]
    """Line end handling, e.g. `lineend-quintic`."""
    motion: Optional[str]
    """Slow axis motion, e.g. `topDown`."""
    scanline_start: Optional[float]
    scanline_size: Optional[float]
    properties: dict[str, str]
    """General properties of the instrument and measurement,
    e.g. `cantilever-calibration-info.spring-constant` -> `4.06831 N/m`."""

    def property_group(self, prefix: str) -> dict[str, str]:
        """Properties under `prefix`, keyed relative to it.

        `prefix` is a dotted key path, e.g. `cantilever-calibration-info`
        matches the keys `cantilever-calibration-info.<rest>`, which are returned as `<rest>`.
        A trailing `.` on `prefix` is ignored.
        A key equal to `prefix` itself is not included.
        An empty `prefix` matches all keys.
        """

class CantileverMetadata:
    comment: Optional[str]
    spring_constant: Optional[float]
    """[N/m]"""
    calibrated: Optional[bool]
    shape: Optional[str]
    radius: Optional[float]
    """[m]"""

class FeedbackMetadata:
    mode: Optional[str]
    """e.g. `contact`."""
    p_gain: Optional[float]
    i_gain: Optional[float]
    setpoint: Optional[float]
    settings: FeedbackSettings
    properties: dict[str, str]
    """Feedback properties, e.g. `adjust-baseline-feedback-settings.enabled` -> `true`."""

    def property_group(self, prefix: str) -> dict[str, str]:
        """Properties under `prefix`, keyed relative to it.

        `prefix` is a dotted key path, e.g. `setpoint-feedback-settings`
        matches the keys `setpoint-feedback-settings.<rest>`, which are returned as `<rest>`.
        A trailing `.` on `prefix` is ignored.
        A key equal to `prefix` itself is not included.
        An empty `prefix` matches all keys.
        """

class FeedbackSettings:
    """Mode dependent feedback settings."""

    class Contact(FeedbackSettings):
        """Contact mode."""

        adjust_baseline: Optional[bool]
        baseline: Optional[float]

    class Dynamic(FeedbackSettings):
        """Any mode other than contact. Assumed to be an oscillating mode."""

        adjust_reference_amplitude: Optional[bool]
        reference_amplitude: Optional[float]
        amplitude: Optional[float]
        frequency: Optional[float]
        phase_shift: Optional[float]

class ApproachMetadata:
    p_gain: Optional[float]
    i_gain: Optional[float]

class TipsaverMetadata:
    active: Optional[bool]
    setpoint: Optional[float]
    lower_limit: Optional[float]

class GridMetadata:
    """Scan area."""

    x0: Optional[float]
    """Origin x. [m]"""
    y0: Optional[float]
    """Origin y. [m]"""
    u_length: Optional[float]
    """Length along the fast axis. [m]"""
    v_length: Optional[float]
    """Length along the slow axis. [m]"""
    theta: Optional[float]
    """Rotation. [rad]"""
    reflect: Optional[bool]
    i_length: Optional[int]
    """Pixels along the fast axis."""
    j_length: Optional[int]
    """Pixels along the slow axis."""

class ScanRateMetadata:
    frequency: Optional[float]
    """Lines per second. [Hz]"""
    duty_cycle: Optional[float]

class ChannelMetadata:
    """Metadata of a single channel."""

    name: str
    """e.g. `height`."""
    retrace: bool
    fancy_name: Optional[str]
    """e.g. `Height`."""
    calibration_age: Optional[float]
    calibration_operator: Optional[str]
    default_slot: Optional[str]
    """Name of the slot the data is displayed in by default."""
    slots: list[CalibrationSlot]
    """Calibration slots, in file order. The first is usually `raw`."""
    properties: dict[str, str]
    """Channel properties, e.g. `channel.name` -> `height`."""

    def slot(self, name: str) -> Optional[CalibrationSlot]:
        """Calibration slot with the given name."""

    def default_calibration_slot(self) -> Optional[CalibrationSlot]:
        """The default calibration slot."""

    def property_group(self, prefix: str) -> dict[str, str]:
        """Properties under `prefix`, keyed relative to it.

        `prefix` is a dotted key path, e.g. `channel`
        matches the keys `channel.<rest>`, which are returned as `<rest>`.
        A trailing `.` on `prefix` is ignored.
        A key equal to `prefix` itself is not included.
        An empty `prefix` matches all keys.
        """

class CalibrationSlot:
    """A calibration of a channel's raw data."""

    name: str
    """e.g. `raw`, `volts`, `nominal`."""
    calibration_type: Optional[str]
    """e.g. `AbsoluteCalibration`, `RelativeCalibration`, `UnknownCalibration`."""
    parent: Optional[str]
    """Name of the slot this slot is calibrated relative to."""
    calibration_name: Optional[str]
    """e.g. `Nominal height`."""
    encoder: Optional[str]
    """Encoding of the raw data, e.g. `SignedInteger`."""
    unit: Optional[str]
    """e.g. `m`."""
    scaling: Optional[Scaling]
    """Conversion from raw data to this slot."""

class Scaling:
    """Conversion from raw data to a calibration slot.
    Applied directly to the raw data, not to the parent slot.
    """

    class Null(Scaling):
        """`NullScaling`: the raw data as is."""

    class Linear(Scaling):
        """`LinearScaling`: `raw * multiplier + offset`."""

        multiplier: float
        offset: float

    class Other(Scaling):
        """Any other scaling, with its raw parameters."""

        kind: str
        vars: list[Optional[float]]
