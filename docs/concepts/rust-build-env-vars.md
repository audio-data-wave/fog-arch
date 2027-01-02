# Rust build environment variables

Lists the environment variables that matter while `cargo` and `rustc` compile a project, and explains what
removing debug symbols does and does not affect. This page does not make a decision.

Checked against the stable Cargo reference and with `cargo` / `rustc` 1.99.0 on Linux x86_64.
See [Sources](#sources).

## Who reads what

```mermaid
flowchart LR
    Shell["Shell / Dockerfile ENV"] -->|"RUSTFLAGS, CARGO_*"| Cargo
    Cargo -->|"OUT_DIR, TARGET, PROFILE"| Build["build.rs (running)"]
    Cargo -->|"CARGO_PKG_*, OUT_DIR"| Rustc["rustc (compiling the crate)"]
    Shell -->|"CC, CFLAGS"| Build
    Rustc --> Bin["Binary"]
    Env["Runtime environment"] -->|"RUST_BACKTRACE, RUST_LOG"| Bin
```

Build-time variables do not exist in the running program unless they are set again at runtime. The exception is
a value read with `env!` or `option_env!`: it is copied into the binary as a constant.

**Never pass a secret through `env!` or `option_env!`.** Anyone with the binary can extract it.

## Naming rule and precedence

Most Cargo configuration keys have a matching variable: uppercase the key and replace `.` and `-` with `_`.
For example, `build.target-dir` becomes `CARGO_BUILD_TARGET_DIR`.

Precedence, highest first:

1. `cargo --config KEY=VALUE`
2. Environment variable
3. `.cargo/config.toml`

Profile variables also override the `[profile.*]` settings in `Cargo.toml`.

## Variables you set

### Compiler and flags

| Variable | Effect | Example |
|---|---|---|
| `RUSTFLAGS` | Extra flags for every `rustc` call, split on whitespace | `-C target-cpu=native` |
| `CARGO_ENCODED_RUSTFLAGS` | Same, separated by the `0x1f` character, so flags may contain spaces | |
| `CARGO_BUILD_RUSTFLAGS` | Variable form of `build.rustflags`; lowest-priority flag source | `-D warnings` |
| `CARGO_TARGET_<TARGET>_RUSTFLAGS` | Extra flags for one target only | `CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_RUSTFLAGS` |
| `CARGO_TARGET_<TARGET>_LINKER` | Linker for one target; common when cross-compiling | `aarch64-linux-gnu-gcc` |
| `CARGO_TARGET_<TARGET>_RUNNER` | Program that runs the built binary for `cargo run` / `cargo test` | `qemu-aarch64` |
| `RUSTC` | Compiler to run instead of `rustc` | |
| `RUSTC_WRAPPER` | Program that wraps every `rustc` call | `sccache` |
| `RUSTC_WORKSPACE_WRAPPER` | Same, for workspace members only | |
| `RUSTDOC`, `RUSTDOCFLAGS` | Same idea as `RUSTC` and `RUSTFLAGS`, for `rustdoc` | `-D warnings` |
| `RUSTUP_TOOLCHAIN` | Toolchain to use; read by `rustup`, not by Cargo | `nightly` |

Flag sources are **mutually exclusive**. Cargo uses the first one it finds and ignores the others:

1. `CARGO_ENCODED_RUSTFLAGS`
2. `RUSTFLAGS`
3. `target.*.rustflags`
4. `build.rustflags`

So setting `RUSTFLAGS` silently drops the `rustflags` from `.cargo/config.toml`.

### Build behavior and output

| Variable | Effect | Example |
|---|---|---|
| `CARGO_TARGET_DIR` | Where build artifacts go | `./target` |
| `CARGO_BUILD_TARGET` | Default target platform | `x86_64-unknown-linux-musl` |
| `CARGO_BUILD_JOBS` | Maximum parallel jobs; see [Parallelism](#parallelism) | `4` |
| `CARGO_INCREMENTAL` | `1` forces incremental compilation on, `0` forces it off | `0` |
| `CARGO_HOME` | Registry and git cache | `$HOME/.cargo` (default) |
| `RUSTUP_HOME` | Installed toolchains | `~/.rustup` (default) |

### Profile overrides

`<NAME>` is the profile, such as `DEV` or `RELEASE`. Each variable overrides the matching key in `Cargo.toml`.

| Variable | Controls | `dev` default | `release` default |
|---|---|---|---|
| `CARGO_PROFILE_<NAME>_OPT_LEVEL` | Optimization: `0`–`3`, `s`, `z` | `0` | `3` |
| `CARGO_PROFILE_<NAME>_DEBUG` | Amount of debug info generated | `true` (full) | `false` (none) |
| `CARGO_PROFILE_<NAME>_SPLIT_DEBUGINFO` | Debug info inside or beside the binary | Platform-specific | Platform-specific |
| `CARGO_PROFILE_<NAME>_STRIP` | What to remove: `none`, `debuginfo`, `symbols` | `none` | `none` |
| `CARGO_PROFILE_<NAME>_DEBUG_ASSERTIONS` | `debug_assert!` and `cfg(debug_assertions)` | `true` | `false` |
| `CARGO_PROFILE_<NAME>_OVERFLOW_CHECKS` | Panic on integer overflow | `true` | `false` |
| `CARGO_PROFILE_<NAME>_LTO` | Link-time optimization | `false` (thin, local crate only) | `false` (thin, local crate only) |
| `CARGO_PROFILE_<NAME>_CODEGEN_UNITS` | Maximum [codegen units](#what-a-codegen-unit-is) per crate | `256` | `16` |
| `CARGO_PROFILE_<NAME>_PANIC` | `unwind` or `abort` | `unwind` | `unwind` |
| `CARGO_PROFILE_<NAME>_INCREMENTAL` | Incremental compilation | `true` | `false` |

### Parallelism

A build runs in parallel at two main levels:

- **Across crates**: Cargo starts several `rustc` processes. A crate waits for the crates it depends on.
- **Inside one crate**: `rustc` splits the crate into codegen units, and LLVM processes them on several threads.

Both levels share one pool of job slots, which Cargo hands out through a *jobserver*. More codegen units therefore
do not push the build above the `CARGO_BUILD_JOBS` limit.

| Variable | Controls | Default |
|---|---|---|
| `CARGO_BUILD_JOBS` | Job slots for the whole build. A negative value means logical CPUs minus that number; `0` is an error. Same as `cargo build -j N`, which takes priority | Logical CPUs |
| `CARGO_PROFILE_<NAME>_CODEGEN_UNITS` | Maximum codegen units per crate | `256` incremental, `16` otherwise |
| `CARGO_PROFILE_<NAME>_BUILD_OVERRIDE_CODEGEN_UNITS` | Same, for build scripts, proc macros and their dependencies | `256` |
| `CARGO_PROFILE_<NAME>_LTO` | `fat` or `thin` optimizes across crates at link time, which makes linking slower | `false` |
| `CARGO_INCREMENTAL` | Reuses unchanged codegen units from the previous build | On in `dev`, off in `release` |
| `RUST_TEST_THREADS` | Threads that **run** tests, not compile them. Deprecated: use `cargo test -- --test-threads=N` | |

Cargo also sets two variables for `build.rs`: `NUM_JOBS` (the job count) and `CARGO_MAKEFLAGS` (jobserver access, so
that tools such as `make` can share the same slots).

#### What LLVM is

LLVM is a compiler toolkit shared by several languages, including Rust and C/C++ (through `clang`). `rustc` uses it
as its default backend:

1. `rustc` parses the code, checks types and borrows, and produces *LLVM IR*, a low-level language that resembles
   assembly with types.
2. LLVM optimizes the IR and turns it into machine code for the target CPU.
3. The linker joins the results into one binary.

`rustc` ships with its own LLVM; `rustc -vV` shows the version. LLVM runs only during the build and is not a virtual
machine: the binary contains native code.

#### What a codegen unit is

A codegen unit is a chunk of one crate's code that LLVM optimizes and turns into machine code independently.
The linker then joins the chunks into one binary.

- **More units**: more work in parallel and finer-grained incremental caching, so builds can be faster. LLVM sees less
  code at once, so the resulting program may run slower.
- **One unit**: LLVM sees the whole crate, so the program may run faster. That crate's code generation is serial.

#### Why more units can slow the program down

The cause is missed optimization, **not context switching**. Codegen units exist only during the build. They do not
become threads or processes, and the finished binary has the same number of threads either way.

When a function and its caller are in different units, LLVM may be unable to *inline* it: copy its body into the
caller. The program then pays for a real call each time, and loses further optimizations that inlining would allow.

By default, *thin local LTO* recovers much of this by optimizing across the units of a crate. A single-threaded test
that calls a tiny function 400 million times shows both effects (`opt-level=3`, median of five runs):

| Codegen units | LTO | Run time | Function inlined |
|---|---|---|---|
| `1` | Default | 0.28 s | Yes |
| `16` | Default (thin local) | 0.27 s | Yes |
| `16` | `off` | 0.63 s | **No** |

This is a worst case built to show the effect. With default settings there was no measurable loss here, and real
programs usually spend little of their time on such calls.

#### Build time measurements

The effect depends on the crate. Two tests with a generated 400-function crate, on 8 logical CPUs, one run each:

| `CODEGEN_UNITS` (default jobs) | Release build time |
|---|---|
| `1` | 32.0 s |
| `4` | 14.4 s |
| `16` | 14.4 s |

| `CARGO_BUILD_JOBS` (16 units) | Release build time |
|---|---|
| `1` | 39.7 s |
| Default (8) | 14.3 s |

#### Threads in the compiler frontend

Parsing, type checking and borrow checking run on one thread by default, whatever the codegen unit count.
The flag that changes this, `--jobs-frontend=N` (formerly `-Z threads=N`), has no dedicated environment variable. It
is unstable: `rustc` 1.99.0 rejects it on stable, and the 1.101.0 source still marks it unstable. On nightly:

```sh
RUSTFLAGS="-Z unstable-options --jobs-frontend=4" cargo +nightly build
```

This command has not been run here: only the stable toolchain was tested.

#### Which one to change

| Goal | Setting |
|---|---|
| Build runs out of memory | Lower `CARGO_BUILD_JOBS` |
| Keep CPUs free for other work | `CARGO_BUILD_JOBS=-2` |
| Possibly faster binary, slower build | `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`, optionally with `CARGO_PROFILE_RELEASE_LTO=fat` |

Measure before keeping the last one: neither the speedup nor a smaller binary is guaranteed.

### Network and registry

| Variable | Effect |
|---|---|
| `CARGO_NET_OFFLINE` | `true` forbids network access |
| `CARGO_NET_RETRY` | Number of retries after a network error |
| `CARGO_NET_GIT_FETCH_WITH_CLI` | `true` fetches with the `git` executable |
| `CARGO_HTTP_TIMEOUT` | HTTP timeout in seconds |
| `HTTPS_PROXY` | HTTP proxy |
| `CARGO_REGISTRY_TOKEN` | crates.io token. **Secret**: do not put it in a Dockerfile `ENV` or `ARG` |

### Output and diagnostics

| Variable | Effect |
|---|---|
| `CARGO_TERM_COLOR` | `auto`, `always` or `never` |
| `CARGO_TERM_VERBOSE` | `true` prints the full `rustc` commands |
| `CARGO_TERM_QUIET` | `true` hides Cargo's own messages |
| `CARGO_LOG` | Cargo's internal debug log |
| `RUSTC_LOG` | `rustc`'s internal debug log |

### Special cases

| Variable | Effect |
|---|---|
| `RUSTC_BOOTSTRAP` | `1` enables unstable features on a stable compiler. Avoid: those features can change or disappear |
| `RUST_MIN_STACK` | Stack size in bytes for threads started by Rust programs |

### C dependencies

These apply only when a `build.rs` compiles C or C++ code through the `cc` crate.

| Variable | Effect |
|---|---|
| `CC`, `CXX` | C and C++ compiler |
| `CFLAGS`, `CXXFLAGS` | Flags for those compilers |
| `AR` | Archiver for static libraries |

Add a target suffix to limit one to a single target, such as `CC_x86_64-unknown-linux-gnu`.

## Variables Cargo sets for you

Read these; do not set them.

### While compiling a crate

Read with `env!("NAME")`.

| Variable | Value |
|---|---|
| `CARGO_PKG_NAME`, `CARGO_PKG_VERSION` | Name and version from `Cargo.toml` |
| `CARGO_PKG_AUTHORS`, `CARGO_PKG_DESCRIPTION`, `CARGO_PKG_REPOSITORY`, `CARGO_PKG_LICENSE` | Other manifest fields; empty if missing |
| `CARGO_PKG_RUST_VERSION` | Minimum supported Rust version, not the compiler in use |
| `CARGO_MANIFEST_DIR` | Directory that contains `Cargo.toml` |
| `CARGO_CRATE_NAME` | Crate being compiled, with `-` changed to `_` |
| `CARGO_BIN_NAME` | Binary being compiled |
| `OUT_DIR` | Output directory of the build script, if there is one |
| `CARGO_BIN_EXE_<name>` | Path to a built binary; integration tests and benchmarks only |

### While `build.rs` runs

Read with `std::env::var("NAME")`, not `env!`: they are not set yet when `build.rs` itself is compiled.

| Variable | Value |
|---|---|
| `OUT_DIR` | Where the script must write generated files |
| `TARGET`, `HOST` | Platform being compiled for, and platform of the compiler |
| `PROFILE` | `debug` or `release`. Cargo recommends `OPT_LEVEL` and `DEBUG` instead |
| `OPT_LEVEL`, `DEBUG` | Values from the active profile |
| `NUM_JOBS` | Level of parallelism; see [Parallelism](#parallelism) |
| `CARGO_FEATURE_<NAME>` | Present for each enabled feature |
| `CARGO_CFG_<CFG>` | Target configuration, such as `CARGO_CFG_TARGET_OS` |
| `DEP_<LINKS>_<KEY>` | Metadata from a dependency that has a `links` key |

In `build.rs`, use `CARGO_CFG_*` to inspect the target. `cfg!` describes the host there.

## Your own variables

```rust
const GIT_SHA: Option<&str> = option_env!("GIT_SHA");
```

- `env!` fails the build if the variable is missing. `option_env!` returns `None`.
- The value is fixed at compile time. Changing it at runtime has no effect.

## Debug symbols and printing

**Removing debug symbols does not disable `println!`, `eprintln!`, `dbg!` or logging.** Those are ordinary code.
Debug symbols are metadata that maps machine code back to function names, files and lines.

A test program built with `opt-level=3`, full debug info and each `strip` value gave:

| | `none` | `debuginfo` | `symbols` |
|---|---|---|---|
| Binary size | 4.5 MB | 450 KB | 340 KB |
| `println!`, `eprintln!`, `dbg!` | Work | Work | Work |
| Panic message with file and line | Yes | Yes | Yes |
| Function names in the backtrace | Yes | Yes | **No** |
| File and line in the backtrace | Yes | **No** | **No** |

What stripping does cost you is readable backtraces, and useful debugger and profiler output.

### What can disable output

| Cause | What disappears |
|---|---|
| `debug-assertions = false` (`release` default) | `debug_assert!` and code under `#[cfg(debug_assertions)]` |
| `log` crate features such as `release_max_level_info` | Log calls below that level are not compiled in |
| Runtime log filter, often `RUST_LOG` | Messages below the chosen level |
| No logger installed | Everything sent through the `log` crate |

The names are easy to confuse: `debug` (debug info), `debug-assertions` (extra checks) and the `debug!` log level are
three independent things.

### Runtime variables

| Variable | Effect |
|---|---|
| `RUST_BACKTRACE` | `1` prints a backtrace on panic, `full` prints a verbose one |
| `RUST_LOG` | Log filter. A convention of loggers such as `env_logger`; the program must support it |

## Sources

- [Cargo: environment variables](https://doc.rust-lang.org/stable/cargo/reference/environment-variables.html),
  which also lists the less common variables omitted here
- [Cargo: configuration](https://doc.rust-lang.org/stable/cargo/reference/config.html)
- [Cargo: profiles](https://doc.rust-lang.org/stable/cargo/reference/profiles.html)
- [rustc: codegen options](https://doc.rust-lang.org/rustc/codegen-options/index.html)
- [rustc: command-line arguments](https://doc.rust-lang.org/rustc/command-line-arguments.html) (`--jobs-frontend`)
- [rustc dev guide: parallel compilation](https://rustc-dev-guide.rust-lang.org/parallel-rustc.html)
- [rustc dev guide: code generation](https://rustc-dev-guide.rust-lang.org/backend/codegen.html) and
  [LLVM](https://llvm.org/)
- [`RUSTC_BOOTSTRAP`](https://doc.rust-lang.org/unstable-book/compiler-environment-variables/RUSTC_BOOTSTRAP.html)
- [rustup: environment variables](https://rust-lang.github.io/rustup/environment-variables.html)
- [`cc` crate](https://docs.rs/cc/latest/cc/) and [`log` crate](https://docs.rs/log/latest/log/)
- Local tests: `strip` comparison, `RUSTFLAGS` against `.cargo/config.toml`, `CARGO_PROFILE_RELEASE_STRIP` against
  `Cargo.toml`, `option_env!` at runtime, build times by codegen units
  and jobs, and run times by codegen units and LTO
