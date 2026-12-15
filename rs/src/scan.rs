//! Scan (`.jpk`) reader.

use std::{
    collections::HashMap,
    fs::File,
    io::BufReader,
    path::Path,
};

use polars::{
    error::{ErrString, PolarsError, PolarsResult},
    lazy::frame::{IntoLazy, LazyFrame},
    prelude::{Column, DataFrame},
};
use tiff::{
    TiffError,
    decoder::{Decoder, DecodingResult, Limits, ifd::Value},
    tags::Tag,
};

pub const JPK_FILE_EXT: &str = "jpk";

/// A complete scan: metadata and data of all channels.
#[derive(Debug, Clone)]
pub struct Scan {
    metadata: ScanMetadata,
    channel_metadata: HashMap<String, ChannelMetadata>,
    data: DataFrame,
}

impl Scan {
    /// Load a scan.
    ///
    /// The thumbnail image is skipped.
    /// Each channel is scaled to its default calibration slot.
    ///
    /// See [`Self::data`] for the layout of the data.
    pub fn load(uri: impl AsRef<Path>) -> PolarsResult<Self> {
        let file = File::open(uri.as_ref())?;
        let mut decoder = Decoder::new(BufReader::new(file))
            .map_err(tiff_err)?
            .with_limits(Limits::unlimited());

        let metadata = ScanMetadata::read(&mut decoder)?;

        let mut shape = None;
        let mut channel_metadata = HashMap::new();
        let mut channels = Vec::new();
        while decoder.more_images() {
            decoder.next_image().map_err(tiff_err)?;
            let Some(channel) = ChannelMetadata::read(&mut decoder)? else {
                continue;
            };
            let name = channel.column_name();
            if channel_metadata.contains_key(&name) {
                return Err(PolarsError::Duplicate(
                    format!("channel `{name}` appears more than once").into(),
                ));
            }

            let dims = decoder.dimensions().map_err(tiff_err)?;
            match shape {
                None => shape = Some(dims),
                Some(shape) if shape != dims => {
                    return Err(PolarsError::ShapeMismatch(
                        format!("channel `{name}` has shape {dims:?}, expected {shape:?}")
                            .into(),
                    ));
                }
                Some(_) => {}
            }

            let (multiplier, offset) = default_scaling(&channel)?;
            let data: Vec<f64> = match decoder.read_image().map_err(tiff_err)? {
                DecodingResult::I32(data) => data
                    .into_iter()
                    .map(|v| v as f64 * multiplier + offset)
                    .collect(),
                DecodingResult::F32(data) => data
                    .into_iter()
                    .map(|v| v as f64 * multiplier + offset)
                    .collect(),
                DecodingResult::F64(data) => {
                    data.into_iter().map(|v| v * multiplier + offset).collect()
                }
                _ => {
                    return Err(PolarsError::ComputeError(
                        format!("unsupported data type for channel `{name}`").into(),
                    ));
                }
            };

            channels.push(Column::new(name.as_str().into(), data));
            channel_metadata.insert(name, channel);
        }

        let data = match shape {
            None => DataFrame::empty(),
            Some((cols, rows)) => {
                let i = (0..rows).flat_map(|_| 0..cols).collect::<Vec<u32>>();
                let j = (0..rows)
                    .flat_map(|j| std::iter::repeat_n(j, cols as usize))
                    .collect::<Vec<u32>>();

                let mut columns = Vec::with_capacity(channels.len() + 2);
                columns.push(Column::new("i".into(), i));
                columns.push(Column::new("j".into(), j));
                columns.extend(channels);
                DataFrame::new_infer_height(columns)?
            }
        };

        Ok(Self {
            metadata,
            channel_metadata,
            data,
        })
    }

    /// Metadata of the scan as a whole.
    pub fn metadata(&self) -> &ScanMetadata {
        &self.metadata
    }

    /// Metadata of each channel, keyed by the channel's column name in [`Self::data`].
    pub fn channel_metadata(&self) -> &HashMap<String, ChannelMetadata> {
        &self.channel_metadata
    }

    /// Image data, with columns
    /// + `i`: Pixel column index.
    /// + `j`: Pixel row index.
    /// + One column per channel, named by [`ChannelMetadata::column_name`].
    pub fn data(&self) -> &DataFrame {
        &self.data
    }

    /// Split into `(metadata, channel_metadata, data)`.
    pub fn into_parts(
        self,
    ) -> (
        ScanMetadata,
        HashMap<String, ChannelMetadata>,
        DataFrame,
    ) {
        (self.metadata, self.channel_metadata, self.data)
    }
}

/// Metadata of the scan as a whole.
/// Read from the tags of page 0 (the thumbnail).
///
/// Every tag is optional: which tags are written depends on the
/// software version and the feedback mode.
/// String tags with the value `<empty>` are read as `None`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ScanMetadata {
    /// e.g. `2.0`.
    pub file_format_version: Option<f64>,
    /// e.g. `8.1.74`.
    pub program_version: Option<String>,
    pub saved_by_program: Option<i64>,
    /// e.g. `2026-11-19 14:33:31.450 CET`.
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub name: Option<String>,
    pub comment: Option<String>,
    pub sample: Option<String>,
    pub unique_id: Option<String>,
    pub account_name: Option<String>,
    pub approach_id: Option<String>,
    pub cantilever: CantileverMetadata,
    pub feedback: FeedbackMetadata,
    pub approach: ApproachMetadata,
    pub tipsaver: TipsaverMetadata,
    pub grid: GridMetadata,
    pub scan_rate: ScanRateMetadata,
    /// Line end handling, e.g. `lineend-quintic`.
    pub lineend: Option<String>,
    /// Slow axis motion, e.g. `topDown`.
    pub motion: Option<String>,
    pub scanline_start: Option<f64>,
    pub scanline_size: Option<f64>,
    /// General properties of the instrument and measurement,
    /// e.g. `cantilever-calibration-info.spring-constant` -> `4.06831 N/m`,
    /// `metadata.jpkspm.version` -> `8.1.74`.
    pub properties: HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct CantileverMetadata {
    pub comment: Option<String>,
    /// [N/m]
    pub spring_constant: Option<f64>,
    pub calibrated: Option<bool>,
    pub shape: Option<String>,
    /// [m]
    pub radius: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct FeedbackMetadata {
    /// e.g. `contact`.
    pub mode: Option<String>,
    pub p_gain: Option<f64>,
    pub i_gain: Option<f64>,
    pub setpoint: Option<f64>,
    pub settings: FeedbackSettings,
    /// Feedback properties,
    /// e.g. `adjust-baseline-feedback-settings.enabled` -> `true`.
    pub properties: HashMap<String, String>,
}

impl FeedbackMetadata {
    /// Properties under `prefix`, keyed relative to it.
    /// See [`property_group`].
    pub fn property_group(&self, prefix: &str) -> HashMap<&str, &str> {
        property_group(&self.properties, prefix)
    }
}

/// Mode dependent feedback settings.
#[derive(Debug, Clone, PartialEq)]
pub enum FeedbackSettings {
    /// Contact mode.
    Contact {
        adjust_baseline: Option<bool>,
        baseline: Option<f64>,
    },

    /// Any mode other than contact.
    /// Assumed to be an oscillating mode.
    Dynamic {
        adjust_reference_amplitude: Option<bool>,
        reference_amplitude: Option<f64>,
        amplitude: Option<f64>,
        frequency: Option<f64>,
        phase_shift: Option<f64>,
    },
}

impl Default for FeedbackSettings {
    fn default() -> Self {
        Self::Contact {
            adjust_baseline: None,
            baseline: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct ApproachMetadata {
    pub p_gain: Option<f64>,
    pub i_gain: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct TipsaverMetadata {
    pub active: Option<bool>,
    pub setpoint: Option<f64>,
    pub lower_limit: Option<f64>,
}

/// Scan area.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct GridMetadata {
    /// Origin x. [m]
    pub x0: Option<f64>,
    /// Origin y. [m]
    pub y0: Option<f64>,
    /// Length along the fast axis. [m]
    pub u_length: Option<f64>,
    /// Length along the slow axis. [m]
    pub v_length: Option<f64>,
    /// Rotation. [rad]
    pub theta: Option<f64>,
    pub reflect: Option<bool>,
    /// Pixels along the fast axis.
    pub i_length: Option<u32>,
    /// Pixels along the slow axis.
    pub j_length: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct ScanRateMetadata {
    /// Lines per second. [Hz]
    pub frequency: Option<f64>,
    pub duty_cycle: Option<f64>,
}

impl ScanMetadata {
    /// Properties under `prefix`, keyed relative to it.
    /// See [`property_group`].
    pub fn property_group(&self, prefix: &str) -> HashMap<&str, &str> {
        property_group(&self.properties, prefix)
    }

    /// Read the scan metadata from page 0.
    /// Leaves the decoder positioned at page 0.
    pub fn read<R>(decoder: &mut Decoder<R>) -> PolarsResult<Self>
    where
        R: std::io::Read + std::io::Seek,
    {
        use tags::scan as t;

        decoder.seek_to_image(0).map_err(tiff_err)?;
        let mut d = TagReader(decoder);

        let feedback_mode = d.string(t::FEEDBACK_MODE)?;
        let feedback_settings = if feedback_mode.as_deref() == Some("contact") {
            FeedbackSettings::Contact {
                adjust_baseline: d.bool(t::FEEDBACK_APPROACH_ADJUST_BASELINE)?,
                baseline: d.f64(t::FEEDBACK_BASELINE)?,
            }
        } else {
            FeedbackSettings::Dynamic {
                adjust_reference_amplitude: d.bool(t::FEEDBACK_ADJUST_REFERENCE_AMPLITUDE)?,
                reference_amplitude: d.f64(t::FEEDBACK_REFERENCE_AMPLITUDE)?,
                amplitude: d.f64(t::FEEDBACK_AMPLITUDE)?,
                frequency: d.f64(t::FEEDBACK_FREQUENCY)?,
                phase_shift: d.f64(t::FEEDBACK_PHASESHIFT)?,
            }
        };

        Ok(Self {
            program_version: d.string(t::PROGRAM_VERSION)?,
            file_format_version: d.f64(t::FILE_FORMAT_VERSION)?,
            saved_by_program: d.i64(t::SAVED_BY_PROGRAM)?,
            start_date: d.string(t::START_DATE)?,
            end_date: d.string(t::END_DATE)?,
            name: d.string(t::NAME)?,
            comment: d.string(t::COMMENT)?,
            sample: d.string(t::SAMPLE)?,
            unique_id: d.string(t::UNIQUE_ID)?,
            account_name: d.string(t::ACCOUNT_NAME)?,
            approach_id: d.string(t::APPROACH_ID)?,
            cantilever: CantileverMetadata {
                comment: d.string(t::CANTILEVER_COMMENT)?,
                spring_constant: d.f64(t::CANTILEVER_SPRING_CONST)?,
                calibrated: d.bool(t::CANTILEVER_CALIBRATED)?,
                shape: d.string(t::CANTILEVER_SHAPE)?,
                radius: d.f64(t::CANTILEVER_RADIUS)?,
            },
            feedback: FeedbackMetadata {
                mode: feedback_mode,
                p_gain: d.f64(t::FEEDBACK_P_GAIN)?,
                i_gain: d.f64(t::FEEDBACK_I_GAIN)?,
                setpoint: d.f64(t::FEEDBACK_SETPOINT)?,
                settings: feedback_settings,
                properties: d.properties(t::FEEDBACK_PROPERTIES)?,
            },
            approach: ApproachMetadata {
                p_gain: d.f64(t::APPROACH_P_GAIN)?,
                i_gain: d.f64(t::APPROACH_I_GAIN)?,
            },
            tipsaver: TipsaverMetadata {
                active: d.bool(t::TIPSAVER_ACTIVE)?,
                setpoint: d.f64(t::TIPSAVER_SETPOINT)?,
                lower_limit: d.f64(t::TIPSAVER_LOWER_LIMIT)?,
            },
            grid: GridMetadata {
                x0: d.f64(t::GRID_X0)?,
                y0: d.f64(t::GRID_Y0)?,
                u_length: d.f64(t::GRID_U_LENGTH)?,
                v_length: d.f64(t::GRID_V_LENGTH)?,
                theta: d.f64(t::GRID_THETA)?,
                reflect: d.bool(t::GRID_REFLECT)?,
                i_length: d.u32(t::GRID_I_LENGTH)?,
                j_length: d.u32(t::GRID_J_LENGTH)?,
            },
            scan_rate: ScanRateMetadata {
                frequency: d.f64(t::SCANRATE_FREQUENCY)?,
                duty_cycle: d.f64(t::SCANRATE_DUTYCYCLE)?,
            },
            lineend: d.string(t::LINEEND)?,
            motion: d.string(t::MOTION)?,
            scanline_start: d.f64(t::SCANLINE_START)?,
            scanline_size: d.f64(t::SCANLINE_SIZE)?,
            properties: d.properties(t::PROPERTIES)?,
        })
    }
}

/// Typed access to the JPK tags of the current page.
/// Missing tags are read as `None`.
struct TagReader<'a, R>(&'a mut Decoder<R>)
where
    R: std::io::Read + std::io::Seek;

impl<R> TagReader<'_, R>
where
    R: std::io::Read + std::io::Seek,
{
    /// Value used by JPK for unset strings.
    const EMPTY: &str = "<empty>";

    fn value(&mut self, tag: u16) -> PolarsResult<Option<Value>> {
        self.0.find_tag(Tag::Unknown(tag)).map_err(tiff_err)
    }

    fn string(&mut self, tag: u16) -> PolarsResult<Option<String>> {
        let Some(value) = self.value(tag)? else {
            return Ok(None);
        };
        let value = value.into_string().map_err(tiff_err)?;
        Ok((value != Self::EMPTY).then_some(value))
    }

    fn i64(&mut self, tag: u16) -> PolarsResult<Option<i64>> {
        self.value(tag)?.map(value_to_i64).transpose()
    }

    fn u32(&mut self, tag: u16) -> PolarsResult<Option<u32>> {
        self.i64(tag)?
            .map(|v| {
                u32::try_from(v).map_err(|_| {
                    PolarsError::ComputeError(format!("tag {tag:#x} out of range: {v}").into())
                })
            })
            .transpose()
    }

    fn bool(&mut self, tag: u16) -> PolarsResult<Option<bool>> {
        Ok(self.i64(tag)?.map(|v| v != 0))
    }

    fn f64(&mut self, tag: u16) -> PolarsResult<Option<f64>> {
        self.value(tag)?.map(value_to_f64).transpose()
    }

    /// Read a block of Java properties.
    fn properties(&mut self, tag: u16) -> PolarsResult<HashMap<String, String>> {
        Ok(self
            .string(tag)?
            .map(|text| parse_properties(&text))
            .unwrap_or_default())
    }
}

/// Properties under `prefix`, keyed relative to it.
///
/// `prefix` is a dotted key path, e.g. `cantilever-calibration-info`,
/// matching the keys `cantilever-calibration-info.<rest>`, which are returned as `<rest>`.
/// A trailing `.` on `prefix` is ignored.
/// A key equal to `prefix` itself is not included.
/// An empty `prefix` matches all keys.
pub fn property_group<'a>(
    properties: &'a HashMap<String, String>,
    prefix: &str,
) -> HashMap<&'a str, &'a str> {
    let prefix = prefix.strip_suffix('.').unwrap_or(prefix);
    properties
        .iter()
        .filter_map(|(key, value)| {
            let rest = if prefix.is_empty() {
                key.as_str()
            } else {
                key.strip_prefix(prefix)?.strip_prefix('.')?
            };
            Some((rest, value.as_str()))
        })
        .collect()
}

/// Parse text in the Java properties format, as `java.util.Properties::load` does.
///
/// + Lines end with `\n`, `\r`, or `\r\n`.
/// + Blank lines, and lines whose first non-whitespace character is `#` or `!`, are ignored.
/// + A line ending in an odd number of `\` continues on the next line,
///   with the next line's leading whitespace removed.
/// + The key ends at the first unescaped `=`, `:`, or whitespace.
///   Whitespace around the separator is skipped.
///   The rest of the line, including trailing whitespace, is the value.
/// + Escapes are decoded in keys and values, see [`unescape`].
/// + If a key repeats, the last value is kept.
fn parse_properties(text: &str) -> HashMap<String, String> {
    let text = text.replace("\r\n", "\n");
    let mut lines = text.split(['\n', '\r']);
    let mut properties = HashMap::new();
    while let Some(line) = lines.next() {
        let mut line = line.trim_start_matches(PROPERTIES_WHITESPACE);
        if line.is_empty() || line.starts_with(['#', '!']) {
            continue;
        }

        let mut logical = String::new();
        loop {
            let trailing_backslashes = line.len() - line.trim_end_matches('\\').len();
            if trailing_backslashes % 2 == 0 {
                logical.push_str(line);
                break;
            }

            logical.push_str(&line[..line.len() - 1]);
            match lines.next() {
                Some(next) => line = next.trim_start_matches(PROPERTIES_WHITESPACE),
                None => break,
            }
        }

        let (key, value) = split_property(&logical);
        properties.insert(unescape(key), unescape(value));
    }

    properties
}

/// Whitespace as defined by the Java properties format.
const PROPERTIES_WHITESPACE: [char; 3] = [' ', '\t', '\x0c'];

/// Split a logical properties line, without leading whitespace, into its raw key and value.
fn split_property(line: &str) -> (&str, &str) {
    let mut escaped = false;
    for (idx, c) in line.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }

        match c {
            '\\' => escaped = true,
            '=' | ':' => {
                let value = line[idx + 1..].trim_start_matches(PROPERTIES_WHITESPACE);
                return (&line[..idx], value);
            }
            c if PROPERTIES_WHITESPACE.contains(&c) => {
                let rest = line[idx..].trim_start_matches(PROPERTIES_WHITESPACE);
                let value = rest
                    .strip_prefix(['=', ':'])
                    .map_or(rest, |rest| rest.trim_start_matches(PROPERTIES_WHITESPACE));
                return (&line[..idx], value);
            }
            _ => {}
        }
    }

    (line, "")
}

/// Decode Java properties escapes:
/// `\uXXXX` (including UTF-16 surrogate pairs), `\t`, `\n`, `\r`, `\f`,
/// and `\<char>` -> `<char>`.
/// Invalid `\u` escapes and unpaired surrogates are kept as is.
fn unescape(input: &str) -> String {
    /// Read the 4 hex digits of a `\u` escape from the start of `s`.
    fn hex4(s: &str) -> Option<u32> {
        let hex = s.get(..4)?;
        hex.chars()
            .all(|c| c.is_ascii_hexdigit())
            .then(|| u32::from_str_radix(hex, 16).ok())
            .flatten()
    }

    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }

        match chars.next() {
            Some('u') => {
                let rest = chars.as_str();
                let Some(unit) = hex4(rest) else {
                    out.push_str("\\u");
                    continue;
                };

                if let Some(code) = char::from_u32(unit) {
                    out.push(code);
                    chars = rest[4..].chars();
                    continue;
                }

                // Surrogate: combine with a following low surrogate escape.
                let low = rest[4..].strip_prefix("\\u").and_then(hex4).filter(|low| {
                    (0xD800..0xDC00).contains(&unit) && (0xDC00..0xE000).contains(low)
                });
                match low {
                    Some(low) => {
                        let code = 0x10000 + ((unit - 0xD800) << 10) + (low - 0xDC00);
                        out.push(char::from_u32(code).expect("valid surrogate pair"));
                        chars = rest[10..].chars();
                    }
                    None => {
                        out.push_str("\\u");
                        out.push_str(&rest[..4]);
                        chars = rest[4..].chars();
                    }
                }
            }
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('f') => out.push('\x0c'),
            Some(c) => out.push(c),
            None => out.push('\\'),
        }
    }
    out
}

/// Metadata of a single channel.
/// Read from the tags of the channel's page.
///
/// String tags with the value `<empty>` are read as `None`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ChannelMetadata {
    /// e.g. `height`.
    pub name: String,
    pub retrace: bool,
    /// e.g. `Height`.
    pub fancy_name: Option<String>,
    pub calibration_age: Option<f64>,
    pub calibration_operator: Option<String>,
    /// Name of the slot the data is displayed in by default.
    pub default_slot: Option<String>,
    /// Calibration slots, in file order.
    /// The first is usually `raw`.
    pub slots: Vec<CalibrationSlot>,
    /// Channel properties,
    /// e.g. `channel.name` -> `height`.
    pub properties: HashMap<String, String>,
}

impl ChannelMetadata {
    /// Properties under `prefix`, keyed relative to it.
    /// See [`property_group`].
    pub fn property_group(&self, prefix: &str) -> HashMap<&str, &str> {
        property_group(&self.properties, prefix)
    }

    /// Read the metadata of the current page.
    ///
    /// # Returns
    /// `None` if the page has no channel name.
    /// Note that page 0 has the channel name `thumbnail`.
    pub fn read<R>(decoder: &mut Decoder<R>) -> PolarsResult<Option<Self>>
    where
        R: std::io::Read + std::io::Seek,
    {
        use tags::channel as t;

        let mut d = TagReader(decoder);
        let Some(name) = d.string(t::NAME)? else {
            return Ok(None);
        };

        let slot_count = d.u32(t::SLOT_COUNT)?.unwrap_or(0);
        let slot_count = u16::try_from(slot_count)
            .ok()
            .filter(|&count| {
                u32::from(t::SLOT_BASE) + u32::from(count) * u32::from(t::SLOT_STRIDE)
                    <= u32::from(u16::MAX)
            })
            .ok_or_else(|| {
                PolarsError::ComputeError(format!("invalid slot count {slot_count}").into())
            })?;
        let slots = (0..slot_count)
            .map(|idx| CalibrationSlot::read(&mut d, t::SLOT_BASE + idx * t::SLOT_STRIDE))
            .collect::<PolarsResult<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();

        Ok(Some(Self {
            name,
            retrace: d.bool(t::RETRACE)?.unwrap_or(false),
            fancy_name: d.string(t::FANCY_NAME)?,
            calibration_age: d.f64(t::CALIBRATION_AGE)?,
            calibration_operator: d.string(t::CALIBRATION_OPERATOR)?,
            default_slot: d.string(t::SLOT_DEFAULT)?,
            slots,
            properties: d.properties(t::PROPERTIES)?,
        }))
    }

    /// Calibration slot with the given name.
    pub fn slot(&self, name: &str) -> Option<&CalibrationSlot> {
        self.slots.iter().find(|slot| slot.name == name)
    }

    /// Name of the channel's column in [`Scan::data`].
    /// Retrace channels are suffixed with `_retrace`.
    pub fn column_name(&self) -> String {
        if self.retrace {
            format!("{}_retrace", self.name)
        } else {
            self.name.clone()
        }
    }

    /// The default calibration slot.
    pub fn default_calibration_slot(&self) -> Option<&CalibrationSlot> {
        self.slot(self.default_slot.as_deref()?)
    }
}

/// A calibration of a channel's raw data.
#[derive(Debug, Clone, PartialEq)]
pub struct CalibrationSlot {
    /// e.g. `raw`, `volts`, `nominal`.
    pub name: String,
    /// e.g. `AbsoluteCalibration`, `RelativeCalibration`, `UnknownCalibration`.
    pub calibration_type: Option<String>,
    /// Name of the slot this slot is calibrated relative to.
    pub parent: Option<String>,
    /// e.g. `Nominal height`.
    pub calibration_name: Option<String>,
    /// Encoding of the raw data, e.g. `SignedInteger`.
    pub encoder: Option<String>,
    /// e.g. `m`.
    pub unit: Option<String>,
    /// Conversion from raw data to this slot.
    pub scaling: Option<Scaling>,
}

impl CalibrationSlot {
    /// Read the slot whose tags start at `base`.
    ///
    /// # Returns
    /// `None` if the slot has no name.
    fn read<R>(d: &mut TagReader<'_, R>, base: u16) -> PolarsResult<Option<Self>>
    where
        R: std::io::Read + std::io::Seek,
    {
        use tags::channel as t;

        let Some(name) = d.string(base + t::SLOT_OFFSET_NAME)? else {
            return Ok(None);
        };

        let scaling = match d.string(base + t::SLOT_OFFSET_SCALING_TYPE)? {
            None => None,
            Some(kind) if kind == t::SCALING_NULL => Some(Scaling::Null),
            Some(kind) if kind == t::SCALING_LINEAR => {
                let multiplier = d.f64(base + t::SLOT_OFFSET_SCALING_MULTIPLIER)?;
                let offset = d.f64(base + t::SLOT_OFFSET_SCALING_OFFSET)?;
                let (Some(multiplier), Some(offset)) = (multiplier, offset) else {
                    return Err(PolarsError::ComputeError(
                        format!("linear scaling of slot `{name}` is missing its parameters").into(),
                    ));
                };
                Some(Scaling::Linear { multiplier, offset })
            }
            Some(kind) => Some(Scaling::Other {
                kind,
                vars: [
                    d.f64(base + t::SLOT_OFFSET_SCALING_VAR1)?,
                    d.f64(base + t::SLOT_OFFSET_SCALING_VAR2)?,
                    d.f64(base + t::SLOT_OFFSET_SCALING_VAR3)?,
                    d.f64(base + t::SLOT_OFFSET_SCALING_VAR4)?,
                    d.f64(base + t::SLOT_OFFSET_SCALING_VAR5)?,
                ],
            }),
        };

        Ok(Some(Self {
            name,
            calibration_type: d.string(base + t::SLOT_OFFSET_TYPE)?,
            parent: d.string(base + t::SLOT_OFFSET_PARENT)?,
            calibration_name: d.string(base + t::SLOT_OFFSET_CALIBRATION_NAME)?,
            encoder: d.string(base + t::SLOT_OFFSET_ENCODER_NAME)?,
            unit: d.string(base + t::SLOT_OFFSET_ENCODER_UNIT)?,
            scaling,
        }))
    }
}

/// Conversion from raw data to a calibration slot.
/// Applied directly to the raw data, not to the parent slot.
#[derive(Debug, Clone, PartialEq)]
pub enum Scaling {
    /// `NullScaling`: the raw data as is.
    Null,

    /// `LinearScaling`: `raw * multiplier + offset`.
    Linear { multiplier: f64, offset: f64 },

    /// Any other scaling, with its raw parameters.
    Other {
        kind: String,
        vars: [Option<f64>; 5],
    },
}

impl Scaling {
    /// `(multiplier, offset)` of the scaling, if it is linear.
    /// [`Scaling::Null`] is the identity, `(1.0, 0.0)`.
    pub fn as_linear(&self) -> Option<(f64, f64)> {
        match self {
            Self::Null => Some((1.0, 0.0)),
            Self::Linear { multiplier, offset } => Some((*multiplier, *offset)),
            Self::Other { .. } => None,
        }
    }
}

/// JPK private TIFF tags.
/// Taken from `gwyddion`'s `modules/files/jpk.h`.
mod tags {
    /// Scan tags.
    /// Available on page 0 of the image.
    pub mod scan {
        pub const PROGRAM_VERSION: u16 = 0x8000;
        pub const FILE_FORMAT_VERSION: u16 = 0x8001;
        pub const SAVED_BY_PROGRAM: u16 = 0x8002;
        pub const START_DATE: u16 = 0x8003;
        pub const NAME: u16 = 0x8004;
        pub const COMMENT: u16 = 0x8005;
        pub const END_DATE: u16 = 0x8006;
        pub const SAMPLE: u16 = 0x8007;
        pub const UNIQUE_ID: u16 = 0x8008;
        pub const ACCOUNT_NAME: u16 = 0x8009;
        pub const CANTILEVER_COMMENT: u16 = 0x8010;
        pub const CANTILEVER_SPRING_CONST: u16 = 0x8011;
        pub const CANTILEVER_CALIBRATED: u16 = 0x8012;
        pub const CANTILEVER_SHAPE: u16 = 0x8013;
        pub const CANTILEVER_RADIUS: u16 = 0x8014;
        pub const APPROACH_ID: u16 = 0x8015;
        pub const FEEDBACK_MODE: u16 = 0x8030;
        pub const FEEDBACK_P_GAIN: u16 = 0x8031;
        pub const FEEDBACK_I_GAIN: u16 = 0x8032;
        pub const FEEDBACK_SETPOINT: u16 = 0x8033;
        pub const FEEDBACK_VAR1: u16 = 0x8034;
        pub const FEEDBACK_VAR2: u16 = 0x8035;
        pub const FEEDBACK_VAR3: u16 = 0x8036;
        pub const FEEDBACK_VAR4: u16 = 0x8037;
        pub const FEEDBACK_VAR5: u16 = 0x8038;
        pub const FEEDBACK_APPROACH_ADJUST_BASELINE: u16 = FEEDBACK_VAR1;
        pub const FEEDBACK_BASELINE: u16 = FEEDBACK_VAR2;
        pub const FEEDBACK_ADJUST_REFERENCE_AMPLITUDE: u16 = FEEDBACK_VAR1;
        pub const FEEDBACK_REFERENCE_AMPLITUDE: u16 = FEEDBACK_VAR2;
        pub const FEEDBACK_AMPLITUDE: u16 = FEEDBACK_VAR3;
        pub const FEEDBACK_FREQUENCY: u16 = FEEDBACK_VAR4;
        pub const FEEDBACK_PHASESHIFT: u16 = FEEDBACK_VAR5;
        pub const APPROACH_I_GAIN: u16 = 0x8039;
        pub const APPROACH_P_GAIN: u16 = 0x801A;
        pub const TIPSAVER_SETPOINT: u16 = 0x801B;
        pub const TIPSAVER_ACTIVE: u16 = 0x801C;
        pub const TIPSAVER_LOWER_LIMIT: u16 = 0x801D;
        pub const GRID_X0: u16 = 0x8040;
        pub const GRID_Y0: u16 = 0x8041;
        pub const GRID_U_LENGTH: u16 = 0x8042;
        pub const GRID_V_LENGTH: u16 = 0x8043;
        pub const GRID_THETA: u16 = 0x8044;
        pub const GRID_REFLECT: u16 = 0x8045;
        pub const LINEEND: u16 = 0x8048;
        pub const SCANRATE_FREQUENCY: u16 = 0x8049;
        pub const SCANRATE_DUTYCYCLE: u16 = 0x804A;
        pub const MOTION: u16 = 0x804B;
        pub const SCANLINE_START: u16 = 0x804C;
        pub const SCANLINE_SIZE: u16 = 0x804D;
        pub const FORCE_SETTINGS_NAME: u16 = 0x8050;
        pub const K_LENGTH: u16 = 0x8051;
        pub const FORCE_MAP_FEEDBACK_MODE: u16 = 0x8052;
        pub const Z_START: u16 = 0x8053;
        pub const Z_END: u16 = 0x8054;
        pub const SETPOINT: u16 = 0x8055;
        pub const PAUSE_AT_END: u16 = 0x8056;
        pub const PAUSE_AT_START: u16 = 0x8057;
        pub const PAUSE_ON_TIPSAVER: u16 = 0x8058;
        pub const TRACE_SCAN_TIME: u16 = 0x8059;
        pub const RETRACE_SCAN_TIME: u16 = 0x805A;
        pub const Z_START_PAUSE_OPTION: u16 = 0x805B;
        pub const Z_END_PAUSE_OPTION: u16 = 0x805C;
        pub const TIPSAVER_PAUSE_OPTION: u16 = 0x805D;
        pub const SCANNER: u16 = 0x8060;
        pub const FIT_ALGORITHM_NAME: u16 = 0x8061;
        pub const LAST_INDEX: u16 = 0x8062;
        pub const BACK_AND_FORTH: u16 = 0x8063;

        // Not in `gwyddion`. Determined from example files.
        /// Block of `key : value` lines describing the instrument and measurement.
        pub const PROPERTIES: u16 = 0x8017;
        /// Block of `*-feedback-settings.* : value` lines.
        pub const FEEDBACK_PROPERTIES: u16 = 0x803E;
        pub const GRID_I_LENGTH: u16 = 0x8046;
        pub const GRID_J_LENGTH: u16 = 0x8047;
    }

    /// channel tags
    pub mod channel {
        pub const NAME: u16 = 0x8050;
        pub const RETRACE: u16 = 0x8051;
        pub const FANCY_NAME: u16 = 0x8052;
        pub const CALIBRATION_AGE: u16 = 0x8060;
        pub const CALIBRATION_OPERATOR: u16 = 0x8061;
        pub const SLOT_COUNT: u16 = 0x8080;
        pub const SLOT_DEFAULT: u16 = 0x8081;
        pub const SLOT_STRIDE: u16 = 0x30;
        pub const SLOT_BASE: u16 = 0x8090;
        pub const SLOT_OFFSET_NAME: u16 = 0x00;
        pub const SLOT_OFFSET_TYPE: u16 = 0x01;
        pub const SLOT_OFFSET_PARENT: u16 = 0x02;
        pub const SLOT_OFFSET_CALIBRATION_NAME: u16 = 0x10;
        pub const SLOT_OFFSET_ENCODER_NAME: u16 = 0x11;
        pub const SLOT_OFFSET_ENCODER_UNIT: u16 = 0x12;
        pub const SLOT_OFFSET_SCALING_TYPE: u16 = 0x13;
        pub const SLOT_OFFSET_SCALING_VAR1: u16 = 0x14;
        pub const SLOT_OFFSET_SCALING_VAR2: u16 = 0x15;
        pub const SLOT_OFFSET_SCALING_VAR3: u16 = 0x16;
        pub const SLOT_OFFSET_SCALING_VAR4: u16 = 0x17;
        pub const SLOT_OFFSET_SCALING_VAR5: u16 = 0x18;
        pub const SLOT_OFFSET_SCALING_MULTIPLIER: u16 = SLOT_OFFSET_SCALING_VAR1;
        pub const SLOT_OFFSET_SCALING_OFFSET: u16 = SLOT_OFFSET_SCALING_VAR2;

        pub const SCALING_NULL: &str = "NullScaling";
        pub const SCALING_LINEAR: &str = "LinearScaling";

        // Not in `gwyddion`. Determined from example files.
        /// Block of `channel.* : value` lines.
        pub const PROPERTIES: u16 = 0x8053;
    }
}

/// Load all channels of a scan.
///
/// The thumbnail image is skipped.
/// Each channel is scaled to its default calibration slot.
///
/// # Returns
/// [`LazyFrame`] with columns
/// + `i`: Pixel column index.
/// + `j`: Pixel row index.
/// + One column per channel, named after the channel.
///   Retrace channels are suffixed with `_retrace`.
pub fn load_data(uri: impl AsRef<Path>) -> PolarsResult<LazyFrame> {
    let (_, _, data) = Scan::load(uri)?.into_parts();
    Ok(data.lazy())
}

/// Get the `(multiplier, offset)` of the channel's default calibration slot.
/// Falls back to the identity if there is no default slot,
/// or its scaling is not linear.
fn default_scaling(metadata: &ChannelMetadata) -> PolarsResult<(f64, f64)> {
    const IDENTITY: (f64, f64) = (1.0, 0.0);

    let Some(default) = metadata.default_slot.as_deref() else {
        return Ok(IDENTITY);
    };
    let Some(slot) = metadata.slot(default) else {
        return Err(PolarsError::ComputeError(
            format!(
                "default slot `{default}` of channel `{}` not found",
                metadata.name
            )
            .into(),
        ));
    };

    Ok(slot
        .scaling
        .as_ref()
        .and_then(Scaling::as_linear)
        .unwrap_or(IDENTITY))
}

/// Convert any integer tag value to an `i64`.
fn value_to_i64(value: Value) -> PolarsResult<i64> {
    match value {
        Value::Byte(v) => Ok(v.into()),
        Value::Short(v) => Ok(v.into()),
        Value::Unsigned(v) => Ok(v.into()),
        Value::SignedByte(v) => Ok(v.into()),
        Value::SignedShort(v) => Ok(v.into()),
        Value::Signed(v) => Ok(v.into()),
        Value::SignedBig(v) => Ok(v),
        value => Err(PolarsError::ComputeError(
            format!("expected integer tag, found {value:?}").into(),
        )),
    }
}

/// Convert any numeric tag value to an `f64`.
fn value_to_f64(value: Value) -> PolarsResult<f64> {
    match value {
        Value::Double(v) => Ok(v),
        Value::Float(v) => Ok(v.into()),
        Value::Rational(n, d) => Ok(f64::from(n) / f64::from(d)),
        Value::SRational(n, d) => Ok(f64::from(n) / f64::from(d)),
        value => value_to_i64(value).map(|v| v as f64),
    }
}

fn tiff_err(err: TiffError) -> PolarsError {
    PolarsError::ComputeError(ErrString::from(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_data_test() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../data/jpk/01.jpk");
        let df = load_data(path).unwrap().collect().unwrap();
        println!("{df}");
        assert_eq!(df.height(), 512 * 256);
    }

    #[test]
    fn scan_load_test() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../data/jpk/01.jpk");
        let scan = Scan::load(path).unwrap();

        assert_eq!(scan.metadata().grid.i_length, Some(512));
        assert_eq!(scan.data().height(), 512 * 256);
        assert_eq!(scan.data().width(), scan.channel_metadata().len() + 2);
        for name in scan.channel_metadata().keys() {
            assert!(scan.data().column(name).is_ok(), "missing column `{name}`");
        }

        let height = &scan.channel_metadata()["height_retrace"];
        assert_eq!(height.name, "height");
        assert!(height.retrace);
    }

    #[test]
    fn property_group_test() {
        let properties = HashMap::from(
            [
                ("a", "0"),
                ("a.b", "1"),
                ("a.b.c", "2"),
                ("a.d", "3"),
                ("ab.e", "4"),
            ]
            .map(|(key, value)| (key.to_string(), value.to_string())),
        );

        let expected = HashMap::from([("b", "1"), ("b.c", "2"), ("d", "3")]);
        assert_eq!(property_group(&properties, "a"), expected);
        assert_eq!(property_group(&properties, "a."), expected);
        assert_eq!(
            property_group(&properties, "a.b"),
            HashMap::from([("c", "2")])
        );
        assert!(property_group(&properties, "x").is_empty());
        assert_eq!(property_group(&properties, "").len(), properties.len());
    }

    #[test]
    fn parse_properties_test() {
        let text = concat!(
            "# comment\n",
            "  ! also a comment\n",
            "\n",
            "colon : value with  spaces \n",
            "equals=1\r\n",
            "space\tvalue\r",
            "  indented = x\n",
            "both = : y\n",
            "empty\n",
            "escaped\\ key\\:with\\=separators = v\n",
            "unicode : 159.6 nV/\\u221AHz \\uD83D\\uDE00\n",
            "escapes = a\\tb\\nc\\\\d\\qe\n",
            "continued = first, \\\n",
            "    second, \\\r\n",
            "\tthird\n",
            "not\\\\continued = end\\\\\n",
            "# comment \\\n",
            "after-comment = z\n",
            "equals=2\n",
        );

        let properties = parse_properties(text);
        let expected = HashMap::from(
            [
                ("colon", "value with  spaces "),
                ("equals", "2"),
                ("space", "value"),
                ("indented", "x"),
                ("both", ": y"),
                ("empty", ""),
                ("escaped key:with=separators", "v"),
                ("unicode", "159.6 nV/\u{221A}Hz \u{1F600}"),
                ("escapes", "a\tb\nc\\dqe"),
                ("continued", "first, second, third"),
                ("not\\continued", "end\\"),
                ("after-comment", "z"),
            ]
            .map(|(key, value)| (key.to_string(), value.to_string())),
        );
        assert_eq!(properties, expected);
    }

    #[test]
    fn unescape_invalid_test() {
        assert_eq!(unescape("\\u12"), "\\u12");
        assert_eq!(unescape("\\uzzzz"), "\\uzzzz");
        assert_eq!(unescape("\\uD83Dx"), "\\uD83Dx");
        assert_eq!(unescape("trailing\\"), "trailing\\");
    }

    #[test]
    fn scan_metadata_test() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../data/jpk/01.jpk");
        let file = File::open(path).unwrap();
        let mut decoder = Decoder::new(BufReader::new(file)).unwrap();
        let metadata = ScanMetadata::read(&mut decoder).unwrap();
        println!("{metadata:#?}");

        assert_eq!(metadata.program_version.as_deref(), Some("8.1.74"));
        assert_eq!(metadata.account_name.as_deref(), Some("jpkuser"));
        assert_eq!(metadata.name, None);
        assert_eq!(metadata.feedback.mode.as_deref(), Some("contact"));
        assert_eq!(
            metadata.feedback.settings,
            FeedbackSettings::Contact {
                adjust_baseline: Some(true),
                baseline: Some(-1.3625138233232719),
            }
        );
        assert_eq!(metadata.grid.i_length, Some(512));
        assert_eq!(metadata.grid.j_length, Some(256));
        assert_eq!(metadata.grid.u_length, Some(1.9999999999999998e-5));
        assert_eq!(metadata.motion.as_deref(), Some("topDown"));
        assert_eq!(
            metadata
                .properties
                .get("cantilever-calibration-info.amplitude")
                .map(String::as_str),
            Some("159.6 nV/\u{221A}Hz")
        );
        assert_eq!(
            metadata
                .properties
                .get("imaging.run-id")
                .map(String::as_str),
            Some("2026-11-19 14:33:30.821 CET")
        );
        assert_eq!(
            metadata
                .feedback
                .properties
                .get("setpoint-feedback-settings.feedback-channel.name")
                .map(String::as_str),
            Some("vDeflection")
        );

        let cantilever = metadata.property_group("cantilever-calibration-info");
        assert_eq!(cantilever.get("amplitude"), Some(&"159.6 nV/\u{221A}Hz"));
        let instrument = metadata.property_group("metadata.jpkspm.instrument");
        assert_eq!(instrument.get("controller"), Some(&"vtc2"));
        assert_eq!(instrument.get("family"), Some(&"spm"));
    }

    #[test]
    fn channel_metadata_test() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../data/jpk/01.jpk");
        let file = File::open(path).unwrap();
        let mut decoder = Decoder::new(BufReader::new(file)).unwrap();

        decoder.seek_to_image(1).unwrap();
        let height = ChannelMetadata::read(&mut decoder).unwrap().unwrap();
        println!("{height:#?}");
        assert_eq!(height.name, "height");
        assert!(!height.retrace);
        assert_eq!(height.fancy_name.as_deref(), Some("Height"));
        assert_eq!(height.default_slot.as_deref(), Some("calibrated"));
        assert_eq!(
            height
                .slots
                .iter()
                .map(|slot| slot.name.as_str())
                .collect::<Vec<_>>(),
            ["raw", "volts", "nominal", "calibrated"]
        );
        assert_eq!(height.slots[0].scaling, Some(Scaling::Null));
        let calibrated = height.default_calibration_slot().unwrap();
        assert_eq!(calibrated.parent.as_deref(), Some("nominal"));
        assert_eq!(calibrated.unit.as_deref(), Some("m"));
        assert_eq!(
            calibrated.scaling,
            Some(Scaling::Linear {
                multiplier: -2.748964587866553e-15,
                offset: 5.9033564986255165e-6,
            })
        );
        assert_eq!(
            height.properties.get("channel.name").map(String::as_str),
            Some("height")
        );

        decoder.seek_to_image(2).unwrap();
        let precision = ChannelMetadata::read(&mut decoder).unwrap().unwrap();
        let user = precision.slot("user").unwrap();
        assert_eq!(user.calibration_type.as_deref(), Some("UnknownCalibration"));
        assert_eq!(user.scaling, None);

        decoder.seek_to_image(3).unwrap();
        let height_retrace = ChannelMetadata::read(&mut decoder).unwrap().unwrap();
        assert_eq!(height_retrace.name, "height");
        assert!(height_retrace.retrace);
    }
}
