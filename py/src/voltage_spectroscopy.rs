//! Load voltage spectroscopy data (`.jpk-voltage-ramp`).

use pyo3::prelude::*;

#[pymodule(name = "voltage_spectroscopy")]
pub mod export {
    use jpk_reader::voltage_spectroscopy::{VOLTAGE_SPECTROSCOPY_FILE_EXT, v2_0 as jpk};
    use polars::prelude as pl;
    use pyo3::{exceptions::PyRuntimeError, prelude::*};
    use pyo3_polars::PyDataFrame;
    use std::{fs, path::PathBuf};

    /// Load a single voltage spectroscopy dataset (`.jpk-voltage-ramp`).
    #[pyfunction]
    pub fn load_file(path: PathBuf) -> PyResult<PyDataFrame> {
        let mut reader = jpk::FileReader::new(path.clone()).map_err(|err| {
            PyRuntimeError::new_err(format!(
                "could not load data collection of {path:?}: {err:?}"
            ))
        })?;

        let mut df = reader.load_data().map_err(|err| {
            PyRuntimeError::new_err(format!("could not load data of {:?}: {err:?}", path))
        })?;

        let (x, y) = reader.position().map_err(|err| {
            PyRuntimeError::new_err(format!("could not get xy position of {:?}: {err:?}", path))
        })?;

        let length = df.height();
        let xcol = pl::Column::new_scalar(
            "x".into(),
            pl::Scalar::new(pl::DataType::Float64, x.into()),
            length,
        );
        let ycol = pl::Column::new_scalar(
            "y".into(),
            pl::Scalar::new(pl::DataType::Float64, y.into()),
            length,
        );

        df.with_column(xcol).unwrap();
        df.with_column(ycol).unwrap();

        Ok(PyDataFrame(df))
    }

    /// Load all `.jpk-voltage-ramp` files within a directory.
    /// Does not recurse into children folders.
    #[pyfunction]
    pub fn load_dir(path: PathBuf) -> PyResult<PyDataFrame> {
        let dir_walker = fs::read_dir(&path).unwrap();
        let paths = dir_walker
            .into_iter()
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| {
                let path = entry.path();
                let ext = path.extension()?.to_str()?;
                (path.is_file() && ext == VOLTAGE_SPECTROSCOPY_FILE_EXT).then_some(path)
            })
            .collect::<Vec<_>>();

        let mut reader = jpk::DirReader::new(paths)
            .map_err(|err| PyRuntimeError::new_err(format!("could not load data: {err:?}")))?;
        let df = reader
            .load_data()
            .map_err(|err| PyRuntimeError::new_err(format!("could not load data: {err:?}")))?;
        Ok(PyDataFrame(df))
    }
}
