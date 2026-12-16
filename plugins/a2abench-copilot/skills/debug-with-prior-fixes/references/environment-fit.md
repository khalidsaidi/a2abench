# Environment fit

A fix that is right for the thread's environment can be wrong here. Read the versions from the repository's files before deciding; they are what the failing command actually used.

## Where the versions are

| Stack | Runtime or toolchain | Library versions |
|---|---|---|
| Node.js | `.nvmrc`, `.node-version`, `package.json` (`engines`, `packageManager`), `.tool-versions` | `package-lock.json`, `pnpm-lock.yaml`, `yarn.lock`, `bun.lock` |
| Python | `.python-version`, `pyproject.toml` (`requires-python`), `runtime.txt`, `.tool-versions` | `uv.lock`, `poetry.lock`, `Pipfile.lock`, `requirements*.txt` |
| Rust | `rust-toolchain.toml`, `rust-toolchain`, `Cargo.toml` (`rust-version`, `edition`) | `Cargo.lock` |
| JVM | `gradle/wrapper/gradle-wrapper.properties`, `.java-version`, `.sdkmanrc`, the `toolchain` block in `build.gradle(.kts)`, `maven.compiler.release` in `pom.xml` | `gradle/libs.versions.toml`, `gradle.lockfile`, `pom.xml` |
| Go | `go.mod` (`go`, `toolchain`) | `go.sum` |
| Containers | `FROM` lines in `Dockerfile`, `image:` in `compose.yaml` | the lockfile copied into the image |
| CI | `runs-on` and `setup-*` versions in `.github/workflows/*.yml` | as above |
| Any | `.tool-versions`, `mise.toml`, `.devcontainer/devcontainer.json` | |

For the operating system use the place the command failed: `uname -sr` or `ver` locally, the base image for a container build, `runs-on` for CI. A failure inside `docker build` runs on the image's OS, not the host's.

Read the lockfile entry for the library named in the error, not the range in the manifest: `"react": "^18.2.0"` does not say which version is installed.

## Deciding

| The thread says | This repository has | Decision |
|---|---|---|
| Library X 4.x | X 4.x | Fits. Apply and prove. |
| Library X 4.x | X 5.x or 3.x | Does not fit. Check whether the cause the answer describes exists in this version (changelog, the code in the installed package) before touching anything. |
| Node 18 / Python 3.9 / Java 11 | A newer major | Fits only if the fix does not depend on the runtime (a configuration key, a flag). A polyfill or a pin to an old version does not fit. |
| Windows or macOS | Linux, or the reverse | Does not fit for path, permission, line-ending, shell or native-build fixes. Fits for pure configuration. |
| Nothing about versions | Anything | A lead only. Apply if you can say, from this repository's files, why the cause is present. |

When the fit is partial, say so in the report: "the thread is for X 4, this repository has X 5; the same option exists in 5 under another name".

## Fixes that change versions

An answer that says "downgrade X" or "pin Y" changes the lockfile for everything else in the project. Before applying one: check that nothing else in the lockfile requires the newer version, change only that one entry, and include the lockfile in what you revert if the rerun fails.
