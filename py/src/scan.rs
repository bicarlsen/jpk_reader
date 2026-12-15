//! Load scan data (`.jpk`).

use pyo3::prelude::*;

#[pymodule(name = "scan")]
pub mod export {
    use jpk_reader::scan;
    use pyo3::{exceptions::PyRuntimeError, prelude::*};
    use pyo3_polars::PyDataFrame;
    use std::{collections::HashMap, path::PathBuf};

    /// Implement `__repr__` using `Debug`.
    macro_rules! debug_repr {
        ($($ty:ty),+ $(,)?) => {
            $(
                #[pymethods]
                impl $ty {
                    fn __repr__(&self) -> String {
                        format!("{self:?}")
                    }
                }
            )+
        };
    }

    debug_repr!(
        CantileverMetadata,
        ApproachMetadata,
        TipsaverMetadata,
        GridMetadata,
        ScanRateMetadata,
        CalibrationSlot,
        FeedbackSettings,
        Scaling,
    );

    /// Load a scan.
    #[pyfunction]
    pub fn load(path: PathBuf) -> PyResult<Scan> {
        let scan =
            scan::Scan::load(&path).map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
        Ok(scan.into())
    }

    /// A complete scan: metadata and data of all channels.
    #[pyclass(frozen, skip_from_py_object, module = "jpk_reader_rs.scan")]
    pub struct Scan {
        metadata: Py<ScanMetadata>,
        channel_metadata: HashMap<String, Py<ChannelMetadata>>,
        data: polars::frame::DataFrame,
    }

    #[pymethods]
    impl Scan {
        /// Metadata of the scan as a whole.
        #[getter]
        fn metadata(&self, py: Python<'_>) -> Py<ScanMetadata> {
            self.metadata.clone_ref(py)
        }

        /// Metadata of each channel, keyed by the channel's column name in `data`.
        #[getter]
        fn channel_metadata(&self, py: Python<'_>) -> HashMap<String, Py<ChannelMetadata>> {
            self.channel_metadata
                .iter()
                .map(|(name, metadata)| (name.clone(), metadata.clone_ref(py)))
                .collect()
        }

        /// Image data.
        #[getter]
        fn data(&self) -> PyDataFrame {
            PyDataFrame(self.data.clone())
        }

        fn __repr__(&self) -> String {
            let mut channels = self.channel_metadata.keys().collect::<Vec<_>>();
            channels.sort();
            format!("Scan(channels={channels:?}, shape={:?})", self.data.shape())
        }
    }

    impl From<scan::Scan> for Scan {
        fn from(value: scan::Scan) -> Self {
            let (metadata, channel_metadata, data) = value.into_parts();
            Python::attach(|py| Self {
                metadata: Py::new(py, ScanMetadata::from(metadata)).unwrap(),
                channel_metadata: channel_metadata
                    .into_iter()
                    .map(|(name, metadata)| {
                        let metadata = Py::new(py, ChannelMetadata::from(metadata)).unwrap();
                        (name, metadata)
                    })
                    .collect(),
                data,
            })
        }
    }

    /// Metadata of the scan as a whole.
    #[pyclass(frozen, skip_from_py_object, get_all, module = "jpk_reader_rs.scan")]
    #[derive(Debug, Clone)]
    pub struct ScanMetadata {
        file_format_version: Option<f64>,
        program_version: Option<String>,
        saved_by_program: Option<i64>,
        start_date: Option<String>,
        end_date: Option<String>,
        name: Option<String>,
        comment: Option<String>,
        sample: Option<String>,
        unique_id: Option<String>,
        account_name: Option<String>,
        approach_id: Option<String>,
        cantilever: CantileverMetadata,
        feedback: FeedbackMetadata,
        approach: ApproachMetadata,
        tipsaver: TipsaverMetadata,
        grid: GridMetadata,
        scan_rate: ScanRateMetadata,
        lineend: Option<String>,
        motion: Option<String>,
        scanline_start: Option<f64>,
        scanline_size: Option<f64>,
        properties: HashMap<String, String>,
    }

    #[pymethods]
    impl ScanMetadata {
        /// Properties under `prefix`, keyed relative to it.
        /// e.g. `cantilever-calibration-info` matches `cantilever-calibration-info.<rest>`,
        /// returned as `<rest>`.
        fn property_group(&self, prefix: &str) -> HashMap<&str, &str> {
            scan::property_group(&self.properties, prefix)
        }

        fn __repr__(&self) -> String {
            format!("{self:?}")
        }
    }

    impl From<scan::ScanMetadata> for ScanMetadata {
        fn from(value: scan::ScanMetadata) -> Self {
            Self {
                file_format_version: value.file_format_version,
                program_version: value.program_version,
                saved_by_program: value.saved_by_program,
                start_date: value.start_date,
                end_date: value.end_date,
                name: value.name,
                comment: value.comment,
                sample: value.sample,
                unique_id: value.unique_id,
                account_name: value.account_name,
                approach_id: value.approach_id,
                cantilever: value.cantilever.into(),
                feedback: value.feedback.into(),
                approach: value.approach.into(),
                tipsaver: value.tipsaver.into(),
                grid: value.grid.into(),
                scan_rate: value.scan_rate.into(),
                lineend: value.lineend,
                motion: value.motion,
                scanline_start: value.scanline_start,
                scanline_size: value.scanline_size,
                properties: value.properties,
            }
        }
    }

    #[pyclass(frozen, skip_from_py_object, get_all, module = "jpk_reader_rs.scan")]
    #[derive(Debug, Clone)]
    pub struct CantileverMetadata {
        comment: Option<String>,
        spring_constant: Option<f64>,
        calibrated: Option<bool>,
        shape: Option<String>,
        radius: Option<f64>,
    }

    impl From<scan::CantileverMetadata> for CantileverMetadata {
        fn from(value: scan::CantileverMetadata) -> Self {
            Self {
                comment: value.comment,
                spring_constant: value.spring_constant,
                calibrated: value.calibrated,
                shape: value.shape,
                radius: value.radius,
            }
        }
    }

    #[pyclass(frozen, skip_from_py_object, get_all, module = "jpk_reader_rs.scan")]
    #[derive(Debug, Clone)]
    pub struct FeedbackMetadata {
        mode: Option<String>,
        p_gain: Option<f64>,
        i_gain: Option<f64>,
        setpoint: Option<f64>,
        settings: FeedbackSettings,
        properties: HashMap<String, String>,
    }

    #[pymethods]
    impl FeedbackMetadata {
        /// Properties under `prefix`, keyed relative to it.
        /// e.g. `cantilever-calibration-info` matches `cantilever-calibration-info.<rest>`,
        /// returned as `<rest>`.
        fn property_group(&self, prefix: &str) -> HashMap<&str, &str> {
            scan::property_group(&self.properties, prefix)
        }

        fn __repr__(&self) -> String {
            format!("{self:?}")
        }
    }

    impl From<scan::FeedbackMetadata> for FeedbackMetadata {
        fn from(value: scan::FeedbackMetadata) -> Self {
            Self {
                mode: value.mode,
                p_gain: value.p_gain,
                i_gain: value.i_gain,
                setpoint: value.setpoint,
                settings: value.settings.into(),
                properties: value.properties,
            }
        }
    }

    /// Mode dependent feedback settings.
    #[pyclass(frozen, skip_from_py_object, module = "jpk_reader_rs.scan")]
    #[derive(Debug, Clone)]
    pub enum FeedbackSettings {
        /// Contact mode.
        Contact {
            adjust_baseline: Option<bool>,
            baseline: Option<f64>,
        },

        /// Any mode other than contact.
        Dynamic {
            adjust_reference_amplitude: Option<bool>,
            reference_amplitude: Option<f64>,
            amplitude: Option<f64>,
            frequency: Option<f64>,
            phase_shift: Option<f64>,
        },
    }

    impl From<scan::FeedbackSettings> for FeedbackSettings {
        fn from(value: scan::FeedbackSettings) -> Self {
            match value {
                scan::FeedbackSettings::Contact {
                    adjust_baseline,
                    baseline,
                } => Self::Contact {
                    adjust_baseline,
                    baseline,
                },
                scan::FeedbackSettings::Dynamic {
                    adjust_reference_amplitude,
                    reference_amplitude,
                    amplitude,
                    frequency,
                    phase_shift,
                } => Self::Dynamic {
                    adjust_reference_amplitude,
                    reference_amplitude,
                    amplitude,
                    frequency,
                    phase_shift,
                },
            }
        }
    }

    #[pyclass(frozen, skip_from_py_object, get_all, module = "jpk_reader_rs.scan")]
    #[derive(Debug, Clone)]
    pub struct ApproachMetadata {
        p_gain: Option<f64>,
        i_gain: Option<f64>,
    }

    impl From<scan::ApproachMetadata> for ApproachMetadata {
        fn from(value: scan::ApproachMetadata) -> Self {
            Self {
                p_gain: value.p_gain,
                i_gain: value.i_gain,
            }
        }
    }

    #[pyclass(frozen, skip_from_py_object, get_all, module = "jpk_reader_rs.scan")]
    #[derive(Debug, Clone)]
    pub struct TipsaverMetadata {
        active: Option<bool>,
        setpoint: Option<f64>,
        lower_limit: Option<f64>,
    }

    impl From<scan::TipsaverMetadata> for TipsaverMetadata {
        fn from(value: scan::TipsaverMetadata) -> Self {
            Self {
                active: value.active,
                setpoint: value.setpoint,
                lower_limit: value.lower_limit,
            }
        }
    }

    /// Scan area.
    #[pyclass(frozen, skip_from_py_object, get_all, module = "jpk_reader_rs.scan")]
    #[derive(Debug, Clone)]
    pub struct GridMetadata {
        x0: Option<f64>,
        y0: Option<f64>,
        u_length: Option<f64>,
        v_length: Option<f64>,
        theta: Option<f64>,
        reflect: Option<bool>,
        i_length: Option<u32>,
        j_length: Option<u32>,
    }

    impl From<scan::GridMetadata> for GridMetadata {
        fn from(value: scan::GridMetadata) -> Self {
            Self {
                x0: value.x0,
                y0: value.y0,
                u_length: value.u_length,
                v_length: value.v_length,
                theta: value.theta,
                reflect: value.reflect,
                i_length: value.i_length,
                j_length: value.j_length,
            }
        }
    }

    #[pyclass(frozen, skip_from_py_object, get_all, module = "jpk_reader_rs.scan")]
    #[derive(Debug, Clone)]
    pub struct ScanRateMetadata {
        frequency: Option<f64>,
        duty_cycle: Option<f64>,
    }

    impl From<scan::ScanRateMetadata> for ScanRateMetadata {
        fn from(value: scan::ScanRateMetadata) -> Self {
            Self {
                frequency: value.frequency,
                duty_cycle: value.duty_cycle,
            }
        }
    }

    /// Metadata of a single channel.
    #[pyclass(frozen, skip_from_py_object, get_all, module = "jpk_reader_rs.scan")]
    #[derive(Debug, Clone)]
    pub struct ChannelMetadata {
        name: String,
        retrace: bool,
        fancy_name: Option<String>,
        calibration_age: Option<f64>,
        calibration_operator: Option<String>,
        default_slot: Option<String>,
        slots: Vec<CalibrationSlot>,
        properties: HashMap<String, String>,
    }

    #[pymethods]
    impl ChannelMetadata {
        /// Calibration slot with the given name.
        fn slot(&self, name: &str) -> Option<CalibrationSlot> {
            self.slots.iter().find(|slot| slot.name == name).cloned()
        }

        /// The default calibration slot.
        fn default_calibration_slot(&self) -> Option<CalibrationSlot> {
            self.slot(self.default_slot.as_deref()?)
        }

        /// Properties under `prefix`, keyed relative to it.
        /// e.g. `channel` matches `channel.<rest>`, returned as `<rest>`.
        fn property_group(&self, prefix: &str) -> HashMap<&str, &str> {
            scan::property_group(&self.properties, prefix)
        }

        fn __repr__(&self) -> String {
            format!("{self:?}")
        }
    }

    impl From<scan::ChannelMetadata> for ChannelMetadata {
        fn from(value: scan::ChannelMetadata) -> Self {
            Self {
                name: value.name,
                retrace: value.retrace,
                fancy_name: value.fancy_name,
                calibration_age: value.calibration_age,
                calibration_operator: value.calibration_operator,
                default_slot: value.default_slot,
                slots: value.slots.into_iter().map(Into::into).collect(),
                properties: value.properties,
            }
        }
    }

    /// A calibration of a channel's raw data.
    #[pyclass(frozen, skip_from_py_object, get_all, module = "jpk_reader_rs.scan")]
    #[derive(Debug, Clone)]
    pub struct CalibrationSlot {
        name: String,
        calibration_type: Option<String>,
        parent: Option<String>,
        calibration_name: Option<String>,
        encoder: Option<String>,
        unit: Option<String>,
        scaling: Option<Scaling>,
    }

    impl From<scan::CalibrationSlot> for CalibrationSlot {
        fn from(value: scan::CalibrationSlot) -> Self {
            Self {
                name: value.name,
                calibration_type: value.calibration_type,
                parent: value.parent,
                calibration_name: value.calibration_name,
                encoder: value.encoder,
                unit: value.unit,
                scaling: value.scaling.map(Into::into),
            }
        }
    }

    /// Conversion from raw data to a calibration slot.
    /// Applied directly to the raw data, not to the parent slot.
    #[pyclass(frozen, skip_from_py_object, module = "jpk_reader_rs.scan")]
    #[derive(Debug, Clone)]
    pub enum Scaling {
        /// `NullScaling`: the raw data as is.
        Null {},

        /// `LinearScaling`: `raw * multiplier + offset`.
        Linear { multiplier: f64, offset: f64 },

        /// Any other scaling, with its raw parameters.
        Other {
            kind: String,
            vars: [Option<f64>; 5],
        },
    }

    impl From<scan::Scaling> for Scaling {
        fn from(value: scan::Scaling) -> Self {
            match value {
                scan::Scaling::Null => Self::Null {},
                scan::Scaling::Linear { multiplier, offset } => {
                    Self::Linear { multiplier, offset }
                }
                scan::Scaling::Other { kind, vars } => Self::Other { kind, vars },
            }
        }
    }
}
