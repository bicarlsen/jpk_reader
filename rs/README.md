# jpk_reader

Rust library for reading JPK AFM data files. For an overview of the project and supported formats, see the [main README](../README.md).

## Installation

The crate is not on crates.io. Add it from Git:

```toml
[dependencies]
jpk_reader = { git = "https://github.com/bicarlsen/jpk_reader" }
```

## Features

Each data type is behind a Cargo feature. All data types are enabled by default.

| Feature | Module | Extra dependencies |
| --- | --- | --- |
| `scan` | `scan` | `polars`, `tiff` |
| `qi_map` | `qi_map` | `rayon` |
| `scope` | `scope` | `polars` |
| `voltage_spectroscopy` | `voltage_spectroscopy` | none |
| `tracing` | Logging with `tracing` | `tracing`, `tracing-subscriber` |

To enable only some data types:

```toml
jpk_reader = { git = "https://github.com/bicarlsen/jpk_reader", default-features = false, features = ["scan"] }
```

The `dataset` and `image` modules are always available. `dataset` holds the reader for the zip archives that QI maps and voltage spectroscopy files use, and parsers for their `.properties` files.

## Usage

### Scans (`.jpk`)

```rust
use jpk_reader::scan::Scan;

let scan = Scan::load("data/jpk/01.jpk")?;
let grid = &scan.metadata().grid;
let height = &scan.channel_metadata()["height"];
println!("{:?} x {:?} px", grid.i_length, grid.j_length);
println!("{:?}", scan.data()); // columns `i`, `j`, then one per channel
```

Each channel is scaled to its default calibration slot. Retrace channels are suffixed with `_retrace`.

### QI maps (`.jpk-qi-data`)

```rust
use jpk_reader::qi_map::v2_0::FileReader;

let mut reader = FileReader::new("data/qi_data/qi_data-2_0-lg.jpk-qi-data")?;
let df = reader.load_data_all()?;
```

`FileReader` reads datasets in parallel. `Reader` works on any `zip::ZipArchive` and reads in series.

### Voltage spectroscopy (`.jpk-voltage-ramp`)

```rust
use jpk_reader::voltage_spectroscopy::v2_0::{DirReader, FileReader};

// One file.
let mut reader = FileReader::new("ramp.jpk-voltage-ramp")?;
let df = reader.load_data()?;

// Several files, combined into one DataFrame.
let mut reader = DirReader::new(paths)?;
let df = reader.load_data()?;
```

The DataFrame has the position (`x`, `y`), the segment (`segment`) and one column per channel.

### Scope data (`.out`)

```rust
let lf = jpk_reader::scope::load_data("time-current-deflection.out")?; // polars LazyFrame
```

## Development

Run from the repository root:

```sh
cargo build
cargo test
```

The tests in [`tests/`](tests) read the sample files in [`../data`](../data).
