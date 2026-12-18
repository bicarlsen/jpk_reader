# JPK data reader

Read data files produced by JPK (Bruker) atomic force microscopes.

The core reader is written in Rust. Python bindings are built on top of it. Data is returned as [Polars](https://pola.rs) DataFrames.

## Supported formats

| Data type | Extension | Rust module | Python module |
| --- | --- | --- | --- |
| Scan images | `.jpk` | `scan` | `jpk_reader_rs.scan` |
| QI force maps | `.jpk-qi-data` | `qi_map` | `jpk_reader_rs.qi_map` |
| Voltage spectroscopy | `.jpk-voltage-ramp` | `voltage_spectroscopy` | `jpk_reader_rs.voltage_spectroscopy` |
| Real time scope data | `.out` | `scope` | `jpk_reader_rs.scope` |

QI maps and voltage spectroscopy files are zip archives that contain `.properties` metadata files and binary channel data. The reader supports file format version 2.0 of these archives.

## Repository layout

| Path | Contents |
| --- | --- |
| [`rs/`](rs) | `jpk_reader`, the Rust library. See [rs/README.md](rs/README.md). |
| [`py/`](py) | `jpk-reader-rs`, the Python bindings. See [py/README.md](py/README.md). |
| [`analysis/`](analysis) | Experimental analysis routines, such as exponential fits of voltage spectroscopy data. Not part of the workspace build. |
| [`data/`](data) | Sample files used by tests and examples. |

## Quick start

Python:

```python
import jpk_reader_rs as jpk

scan = jpk.scan.load("data/jpk/01.jpk")
scan.data  # polars.DataFrame with one column per channel
```

Rust:

```rust
use jpk_reader::scan::Scan;

let scan = Scan::load("data/jpk/01.jpk")?;
println!("{:?}", scan.data());
```

See the language specific READMEs for installation and more examples.

## File format references

- [`jpkfile`'s explanation of the format](https://jpkfile.readthedocs.io/en/latest/structure.html)
- [rs/jpkfile-structure_of_jpk_archives.pdf](rs/jpkfile-structure_of_jpk_archives.pdf)

## License

Dual licensed under [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), at your option.
