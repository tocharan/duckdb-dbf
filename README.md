# read_dbf

This repository is based on https://github.com/duckdb/extension-template, check it out if you want to build and ship your own DuckDB extension.

---

This extension, read_dbf, allow you to read dbf files from duckdb.

### Using the extension
```
D install read_dbf from community;
D load read_dbf;
D select * from read_dbf('sample.dbf');
```

### Data types

| DBF type | DuckDB type | |
|---|---|---|
| `C` character | `VARCHAR` | trimmed, non-ASCII characters are removed |
| `N` numeric, `F` float | `DOUBLE` or `BIGINT` | depends on the number of decimals |
| `L` logical | `BOOLEAN` | |
| `D` date | `DATE` | |
| `I` integer | `INTEGER` | |
| `T` datetime | `TIMESTAMP` | FoxPro, rounded to the second |
| `Y` currency | `DECIMAL(19,4)` | FoxPro |
| `M` memo | `VARCHAR` | FoxPro, non-ASCII characters are removed |
| `B`, `O` double | `VARCHAR` | |
| others | `VARCHAR` | not supported, always `NULL` |

Memos are read from the `.fpt` file next to the `.dbf` file, and only if the memo column is selected. The query fails if
the memo file is missing or damaged. dBase memo files (`.dbt`) are not supported.

## Building
### Managing dependencies
DuckDB extensions uses VCPKG for dependency management. Enabling VCPKG is very simple: follow the [installation instructions](https://vcpkg.io/en/getting-started) or just run the following:
```shell
git clone https://github.com/Microsoft/vcpkg.git
./vcpkg/bootstrap-vcpkg.sh
export VCPKG_TOOLCHAIN_PATH=`pwd`/vcpkg/scripts/buildsystems/vcpkg.cmake
```
Note: VCPKG is only required for extensions that want to rely on it for dependency management. If you want to develop an extension without dependencies, or want to do your own dependency management, just skip this step. Note that the example extension uses VCPKG to build with a dependency for instructive purposes, so when skipping this step the build may not work without removing the dependency.

### Build steps
Now to build the extension, run:
```sh
make
```
The main binaries that will be built are:
```sh
./build/release/duckdb
./build/release/test/unittest
./build/release/extension/read_dbf/read_dbf.duckdb_extension
```
- `duckdb` is the binary for the duckdb shell. Since DuckDB v2.0 the extension is not linked into it and has to be loaded.
- `unittest` is the test runner of duckdb. It loads the extension from the build directory.
- `read_dbf.duckdb_extension` is the loadable binary as it would be distributed.

## Running the extension
To run the extension code, start the shell with `./build/release/duckdb -unsigned` and load the extension:
```
D load './build/release/extension/read_dbf/read_dbf.duckdb_extension';
```

Now we can use the features from the extension directly in DuckDB. The template contains a single scalar function `read_dbf()` that takes a string arguments and returns a string:
```
D select * from read_dbf('sample.dbf');
┌───────────────┐
│    col_name   │
│    varchar    │
├───────────────┤
│ col_value     │
└───────────────┘
```

## Running the tests
Different tests can be created for DuckDB extensions. The primary way of testing DuckDB extensions should be the SQL tests in `./test/sql`. These SQL tests can be run using:
```sh
make test
```

### Installing the deployed binaries
To install your extension binaries from S3, you will need to do two things. Firstly, DuckDB should be launched with the
`allow_unsigned_extensions` option set to true. How to set this will depend on the client you're using. Some examples:

CLI:
```shell
duckdb -unsigned
```

Python:
```python
con = duckdb.connect(':memory:', config={'allow_unsigned_extensions' : 'true'})
```

NodeJS:
```js
db = new duckdb.Database(':memory:', {"allow_unsigned_extensions": "true"});
```

Secondly, you will need to set the repository endpoint in DuckDB to the HTTP url of your bucket + version of the extension
you want to install. To do this run the following SQL query in DuckDB:
```sql
SET custom_extension_repository='bucket.s3.eu-west-1.amazonaws.com/<your_extension_name>/latest';
```
Note that the `/latest` path will allow you to install the latest extension version available for your current version of
DuckDB. To specify a specific version, you can pass the version instead.

After running these steps, you can install and load your extension using the regular INSTALL/LOAD commands in DuckDB:
```sql
INSTALL read_dbf;
LOAD read_dbf;
```

## Setting up CLion

### Opening project
Configuring CLion with this extension requires a little work. Firstly, make sure that the DuckDB submodule is available.
Then make sure to open `./duckdb/CMakeLists.txt` (so not the top level `CMakeLists.txt` file from this repo) as a project in CLion.
Now to fix your project path go to `tools->CMake->Change Project Root`([docs](https://www.jetbrains.com/help/clion/change-project-root-directory.html)) to set the project root to the root dir of this repo.

### Debugging
To set up debugging in CLion, there are two simple steps required. Firstly, in `CLion -> Settings / Preferences -> Build, Execution, Deploy -> CMake` you will need to add the desired builds (e.g. Debug, Release, RelDebug, etc). There's different ways to configure this, but the easiest is to leave all empty, except the `build path`, which needs to be set to `../build/{build type}`, and CMake Options to which the following flag should be added, with the path to the extension CMakeList:

```
-DDUCKDB_EXTENSION_CONFIGS=<path_to_the_exentension_CMakeLists.txt>
```

The second step is to configure the unittest runner as a run/debug configuration. To do this, go to `Run -> Edit Configurations` and click `+ -> Cmake Application`. The target and executable should be `unittest`. This will run all the DuckDB tests. To specify only running the extension specific tests, add `--test-dir ../../.. [sql]` to the `Program Arguments`. Note that it is recommended to use the `unittest` executable for testing/development within CLion. The actual DuckDB CLI currently does not reliably work as a run target in CLion.
