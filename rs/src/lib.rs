//! Read various data produced by JPK AFM.

use std::borrow::Cow;

pub mod dataset;
pub mod image;

#[cfg(feature = "qi_map")]
pub mod qi_map;
#[cfg(feature = "scan")]
pub mod scan;
#[cfg(feature = "scope")]
pub mod scope;
#[cfg(feature = "voltage_spectroscopy")]
pub mod voltage_spectroscopy;

pub trait ArchiveReader {
    /// List of files in the archive.
    fn files(&self) -> Vec<Cow<'_, str>>;

    /// Number of files in the archive.
    fn len(&self) -> usize;
}
