//! Where a benchmark keeps what it reads and writes.
use std::{ffi::OsString, path::PathBuf};

/// `--root`, shared by the scenarios.
#[derive(Debug, Default, clap::Args)]
pub struct RootArg {
    /// Directory of the sample list, manifest, copies, results and lock.
    /// Default: SINEX_BENCH_HOME, then sinex/bench in the XDG data directory.
    #[arg(long, value_name = "DIR")]
    root: Option<PathBuf>,
}

impl RootArg {
    pub(super) fn resolve(self) -> Result<Root, String> {
        Root::choose(self.root, |name| std::env::var_os(name))
    }
}

/// The one directory every benchmark path comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Root(PathBuf);

impl Root {
    /// `option`, then SINEX_BENCH_HOME, then the XDG data directory. An empty
    /// variable counts as unset.
    pub(super) fn choose(
        option: Option<PathBuf>,
        variable: impl Fn(&str) -> Option<OsString>,
    ) -> Result<Self, String> {
        let set = |name: &str| {
            variable(name)
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
        };
        let (from, path) = if let Some(path) = option {
            // Relative to where the command runs, as any path argument is.
            let path = std::path::absolute(&path).map_err(|e| format!("--root: {e}"))?;
            ("--root", path)
        } else if let Some(path) = set("SINEX_BENCH_HOME") {
            ("SINEX_BENCH_HOME", path)
        } else {
            // The XDG specification has relative values ignored.
            let data = set("XDG_DATA_HOME")
                .filter(|path| path.is_absolute())
                .or_else(|| set("HOME").map(|home| home.join(".local/share")))
                .ok_or("name a benchmark directory with --root or SINEX_BENCH_HOME")?;
            ("the data directory", data.join("sinex/bench"))
        };
        if !path.is_absolute() {
            return Err(format!(
                "{from} must be an absolute path: {}",
                path.display()
            ));
        }
        Ok(Self(path))
    }

    /// The list of real inputs to sample.
    pub(super) fn sources(&self) -> PathBuf {
        self.0.join("sources.tsv")
    }

    /// Which files the sample took, and their digests.
    pub(super) fn manifest(&self) -> PathBuf {
        self.0.join("sinex-sample.json")
    }

    /// The sample's own copy of its inputs.
    pub(super) fn sample(&self) -> PathBuf {
        self.0.join("sample")
    }

    /// One directory per run.
    pub(super) fn results(&self) -> PathBuf {
        self.0.join("out")
    }

    /// Held by each process that reads the sample.
    pub(super) fn lock(&self) -> PathBuf {
        self.0.join("sample.lock")
    }
}
