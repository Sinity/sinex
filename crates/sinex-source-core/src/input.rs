//! Runtime authority for a source read. Persist only logical input names.
//! A resumed agent stage must use the grants current when it resumes.
use rustix::fs::{CWD, Mode, OFlags, ResolveFlags};
use std::fs::{File, Metadata};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum InputAccess {
    #[default]
    Local,
    Within(Arc<[PathBuf]>),
}

impl InputAccess {
    /// A file grant cannot authorize a reader to use an account or invoke
    /// a service configured by a staged file.
    pub fn require_local(&self) -> Result<(), String> {
        match self {
            Self::Local => Ok(()),
            Self::Within(_) => Err("this reader needs operator access".into()),
        }
    }

    pub fn within(roots: Vec<PathBuf>) -> Self {
        Self::Within(roots.into())
    }

    pub fn open(&self, path: &Path) -> io::Result<File> {
        match self {
            Self::Local => File::open(path),
            Self::Within(roots) => open(roots, path, OFlags::RDONLY),
        }
    }

    /// The iterator owns a descriptor for the opened directory. Join each
    /// entry name to the logical path, never to the descriptor name.
    pub fn entries(&self, path: &Path) -> io::Result<std::fs::ReadDir> {
        use std::os::fd::AsRawFd;
        if matches!(self, Self::Local) {
            return std::fs::read_dir(path);
        }
        let dir = self.open(path)?;
        std::fs::read_dir(format!("/proc/self/fd/{}", dir.as_raw_fd()))
    }

    pub fn facts(
        &self,
        clock: crate::Clock,
        path: &Path,
    ) -> io::Result<sinex_model::ObservationFacts> {
        let mut revision = self.revision(path)?;
        revision.observed_at = Some(clock());
        Ok(revision)
    }

    /// Recheck a revision without attributing another observation.
    pub fn revision(&self, path: &Path) -> io::Result<sinex_model::ObservationFacts> {
        match self {
            Self::Local => crate::drivers::file_revision(path),
            Self::Within(roots) => {
                crate::drivers::file_revision_of(&open(roots, path, OFlags::PATH)?)
            }
        }
    }

    pub fn is_dir(&self, path: &Path) -> io::Result<bool> {
        match self {
            Self::Local => Ok(path.is_dir()),
            Self::Within(_) => self.metadata(path).map(|m| m.is_dir()),
        }
    }

    pub fn symlink_metadata(&self, path: &Path) -> io::Result<Metadata> {
        match self {
            Self::Local => std::fs::symlink_metadata(path),
            Self::Within(roots) => open(roots, path, OFlags::PATH | OFlags::NOFOLLOW)?.metadata(),
        }
    }

    pub fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        match self {
            Self::Local => std::fs::metadata(path),
            Self::Within(roots) => open(roots, path, OFlags::PATH)?.metadata(),
        }
    }
}

fn open(roots: &[PathBuf], path: &Path, flags: OFlags) -> io::Result<File> {
    let refused = || {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "outside the selected input roots",
        )
    };
    if !path.is_absolute()
        || path
            .components()
            .any(|part| matches!(part, Component::ParentDir))
    {
        return Err(refused());
    }
    let root = roots
        .iter()
        .filter(|root| path.starts_with(root))
        .max_by_key(|root| root.components().count())
        .ok_or_else(refused)?;
    let relative = path.strip_prefix(root).expect("selected by prefix");
    let no_links = ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_MAGICLINKS;
    let flags = flags | OFlags::CLOEXEC;
    if relative.as_os_str().is_empty() {
        return Ok(rustix::fs::openat2(CWD, root, flags, Mode::empty(), no_links)?.into());
    }
    let directory = rustix::fs::openat2(
        CWD,
        root,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
        no_links,
    )?;
    Ok(rustix::fs::openat2(
        &directory,
        relative,
        flags,
        Mode::empty(),
        no_links | ResolveFlags::BENEATH,
    )?
    .into())
}

#[cfg(test)]
mod tests;
