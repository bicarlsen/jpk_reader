# jpk-reader-rs

Read JPK AFM data files in Python, with a Rust backend. Data is returned as [Polars](https://pola.rs) DataFrames.

For an overview of the project and supported formats, see the [main README](../README.md).

## Installation

The package needs Python 3.10 or newer. [Polars](https://pola.rs) is installed with it as a dependency.

### Prebuilt wheels

Each [GitHub release](https://github.com/bicarlsen/jpk_reader/releases) has prebuilt wheels for Linux (x86_64), Windows (x64) and macOS (Apple silicon). A wheel works with every Python version from 3.10 up, so there is one wheel per platform. You do not need Rust to install a wheel.

1. Open the latest release and download the `.whl` file for your platform:
   - Linux: the file name contains `manylinux` and `x86_64`
   - Windows: the file name contains `win_amd64`
   - macOS: the file name contains `macosx` and `arm64`
2. Install it into your environment:

   ```sh
   pip install path/to/jpk_reader_rs-<version>-cp310-abi3-<platform>.whl
   ```

   pip can also install the wheel directly from its download link:

   ```sh
   pip install https://github.com/bicarlsen/jpk_reader/releases/download/<tag>/<wheel file name>
   ```

If there is no wheel for your platform, for example Intel macOS or Linux on ARM, install from source.

### From source

Building from source compiles the Rust library, which takes a few minutes. You need:

- A Rust toolchain, installed with [rustup](https://rustup.rs). The crate uses the 2024 edition, so Rust 1.85 or newer is required.
- On Windows, the Microsoft C++ Build Tools. rustup offers to install them.
- pip 21.3 or newer. pip downloads [maturin](https://www.maturin.rs/), the build tool, by itself.

Install straight from GitHub:

```sh
pip install "git+https://github.com/bicarlsen/jpk_reader.git#subdirectory=py"
```

To install a specific release, add the tag after the repository URL, for example `jpk_reader.git@v0.0.3#subdirectory=py`.

Or clone the repository and install from the local copy:

```sh
git clone https://github.com/bicarlsen/jpk_reader.git
cd jpk_reader
pip install ./py
```

The Python package in `py/` uses the Rust library in `rs/`, so you need the whole repository. Copying the `py/` folder alone is not enough.

To check the installation:

```sh
python -c "import jpk_reader_rs as jpk; print(jpk.scan.load)"
```

For an editable development build, see [Development](#development).


## Usage

```python
import jpk_reader_rs as jpk
```

### Scans (`.jpk`)

```python
scan = jpk.scan.load("data/jpk/01.jpk")

scan.metadata  # ScanMetadata: cantilever, feedback, grid, scan rate, ...
scan.channel_metadata  # dict of ChannelMetadata, keyed by column name
scan.data  # polars.DataFrame: `i`, `j`, then one column per channel

grid = scan.metadata.grid
height = scan.data["height"].to_numpy().reshape(grid.j_length, grid.i_length)
unit = scan.channel_metadata["height"].default_calibration_slot().unit
```

Each channel is scaled to its default calibration slot. Retrace channels are suffixed with `_retrace`. Properties that have no typed field are in the `properties` dicts. `property_group(prefix)` returns the properties under a dotted key prefix.

### QI maps (`.jpk-qi-data`)

```python
reader = jpk.qi_map.QIMapReader("map.jpk-qi-data")
data = reader.all_data()  # polars.DataFrame
metadata = reader.all_metadata()  # dict keyed by (type, index, segment)
```

### Voltage spectroscopy (`.jpk-voltage-ramp`)

```python
df = jpk.voltage_spectroscopy.load_data("ramp.jpk-voltage-ramp")
df = jpk.voltage_spectroscopy.load_dir(
    "collection/"
)  # every .jpk-voltage-ramp file in the directory
```

The DataFrame has the position (`x`, `y`), the segment (`segment`) and one column per channel.

### Scope data (`.out`)

```python
lf = jpk.scope.load_data("time-current-deflection.out")  # polars.LazyFrame
```

More examples are in [`examples/`](examples). Type stubs ship with the package.

## Development

Use [`maturin`](https://www.maturin.rs/) to build the package. From this folder:

```sh
maturin develop          # build and install into the active virtual environment
maturin build --release  # build a wheel into target/wheels
```

### Publish

Pushing a `v*` tag runs the [release workflow](../.github/workflows/release.yml). It builds wheels for Linux, Windows and macOS and attaches them to a GitHub release.

To publish to [PyPI](https://pypi.org), run `maturin publish` with username `__token__` and an API token as the password.
