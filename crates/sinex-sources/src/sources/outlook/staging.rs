//! Converted folders live in private managed directories owned by their readers.
use super::PST;
use serde_json::Value;
use sinex_model::{Class, ObservationFacts};
use sinex_source_core::DriverError;
use sinex_source_core::binding::{Binding, Reading, Settings};
use sinex_source_core::input::InputAccess;
use sinex_source_core::shared_pass::{Acquisition, Route, SharedPass, SharedReadStart};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
mod cache;

/// One folder of a converted store.
pub(super) struct ConvertedFolder {
    /// The folder's path in the store, with `.mbox` after its last
    /// component (`root.mbox` for messages outside any folder). This names
    /// the folder in its binding; it is never a scratch path.
    pub(super) identity: PathBuf,
    /// The file holding the folder's messages.
    pub(super) file: PathBuf,
}

/// Convert `pst` inside `stage`, a new directory the caller owns. The
/// converter writes its folder tree under `converted/`; each folder's
/// messages are then moved to a numbered file beside it, so no folder name
/// can collide with another folder's file.
fn convert(
    pst: &Path,
    original: Option<std::fs::File>,
    stage: &Path,
    converter: &Path,
) -> Result<Vec<ConvertedFolder>, String> {
    let out = stage.join("converted");
    std::fs::create_dir(&out).map_err(|error| format!("{}: {error}", out.display()))?;
    let mut command = Command::new(converter);
    command.args(["-r", "-8", "-q", "-b", "-o"]).arg(&out);
    if let Some(file) = original {
        // readpst needs a seekable filename. Inherit the confined descriptor
        // so the child never resolves the logical input path again.
        command.stdin(file).arg("/proc/self/fd/0");
    } else {
        command.arg(pst);
    }
    let status = command.status().map_err(|error| {
        format!(
            "readpst (libpst) is needed to read {}: {error}",
            pst.display()
        )
    })?;
    if !status.success() {
        return Err(format!("readpst failed on {}: {status}", pst.display()));
    }
    let mut found = Vec::new();
    collect(&out, &out, &mut found)?;
    found.sort();
    if let Some(pair) = found.windows(2).find(|pair| pair[0].0 == pair[1].0) {
        return Err(format!(
            "two converted folders have the identity {}",
            pair[0].0.display()
        ));
    }
    found
        .into_iter()
        .enumerate()
        .map(|(index, (identity, messages))| {
            let file = stage.join(format!("{index}.mbox"));
            std::fs::rename(&messages, &file)
                .map_err(|error| format!("{}: {error}", file.display()))?;
            Ok(ConvertedFolder { identity, file })
        })
        .collect()
}

/// Every folder's identity and the file the converter wrote for it.
fn collect(
    root: &Path,
    directory: &Path,
    found: &mut Vec<(PathBuf, PathBuf)>,
) -> Result<(), String> {
    for entry in
        std::fs::read_dir(directory).map_err(|error| format!("{}: {error}", directory.display()))?
    {
        let entry = entry.map_err(|error| error.to_string())?;
        let kind = entry.file_type().map_err(|error| error.to_string())?;
        let path = entry.path();
        if kind.is_dir() {
            collect(root, &path, found)?;
        } else if !kind.is_file() {
            return Err(format!("unexpected readpst output: {}", path.display()));
        } else if path.file_name().is_some_and(|name| name == "mbox") {
            let folder = path.parent().expect("a converted file has a parent");
            let identity = if folder == root {
                PathBuf::from("root.mbox")
            } else {
                // Appended, never substituted for an extension: `Invoices.2025`
                // and `Invoices.2026` are different folders.
                let mut name = folder
                    .strip_prefix(root)
                    .map_err(|error| error.to_string())?
                    .as_os_str()
                    .to_owned();
                name.push(".mbox");
                PathBuf::from(name)
            };
            found.push((identity, path));
        }
    }
    Ok(())
}

fn scratch() -> Result<tempfile::TempDir, String> {
    tempfile::Builder::new()
        .prefix("sinex-outlook-")
        .tempdir()
        .map_err(|error| format!("Outlook staging: {error}"))
}

fn encode(folder: &Path) -> String {
    folder
        .as_os_str()
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn folder(binding: &Binding) -> Result<PathBuf, String> {
    let prefix = format!("{}:{}#", PST.name, binding.input.display());
    let suffix = format!("@{}", binding.settings.host);
    let encoded = binding
        .name
        .strip_prefix(&prefix)
        .and_then(|name| name.strip_suffix(&suffix))
        .ok_or_else(|| format!("{}: missing converted folder", binding.name))?;
    let (input_hash, encoded) = encoded
        .split_once(':')
        .ok_or("missing original input identity")?;
    if input_hash
        != blake3::hash(binding.input.as_os_str().as_bytes())
            .to_hex()
            .as_str()
    {
        return Err("converted folder belongs to another original input".into());
    }
    if encoded.len() % 2 != 0 || !encoded.is_ascii() {
        return Err("invalid converted folder identity".into());
    }
    let bytes = (0..encoded.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&encoded[index..index + 2], 16))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("invalid converted folder identity: {e}"))?;
    let path = PathBuf::from(std::ffi::OsString::from_vec(bytes));
    if path
        .components()
        .any(|part| !matches!(part, std::path::Component::Normal(_)))
    {
        return Err("invalid converted folder path".into());
    }
    Ok(path)
}

pub(super) fn plan_with(
    walk: &mut sinex_source_core::binding::Walk,
    input: &Path,
    settings: &Settings,
    converter: &Path,
) -> Result<Vec<Binding>, String> {
    let mut bindings = Vec::new();
    for pst in walk.files(
        input,
        true,
        |path| {
            path.extension()
                .is_some_and(|extension| extension.eq_ignore_ascii_case("pst"))
        },
        &settings.inputs,
    )? {
        let conversion = cache::get(None, &pst, converter, &settings.inputs)?;
        if conversion.files.is_empty() {
            bindings.push(Binding::of(&PST, &pst, settings.clone()).named(&format!(
                "{}:",
                blake3::hash(pst.as_os_str().as_bytes()).to_hex()
            )));
        }
        for folder in &conversion.files {
            let identity = format!(
                "{}:{}",
                blake3::hash(pst.as_os_str().as_bytes()).to_hex(),
                encode(&folder.identity)
            );
            bindings.push(Binding::of(&PST, &pst, settings.clone()).named(&identity));
        }
    }
    Ok(bindings)
}

pub(super) fn reader(
    clock: sinex_source_core::Clock,
    binding: &Binding,
) -> Result<Reading, String> {
    reader_with(clock, binding, Path::new("readpst"))
}

fn reader_with(
    clock: sinex_source_core::Clock,
    binding: &Binding,
    converter: &Path,
) -> Result<Reading, String> {
    Ok(Reading::Shared(Box::new(build_folder(
        clock, binding, converter,
    )?)))
}

fn build_folder(
    clock: sinex_source_core::Clock,
    binding: &Binding,
    converter: &Path,
) -> Result<Folder, String> {
    let folder = folder(binding)?;
    let conversion = cache::get(
        Some(clock),
        &binding.input,
        converter,
        &binding.settings.inputs,
    )?;
    let mbox = if folder.as_os_str().is_empty() {
        conversion
            .empty
            .clone()
            .ok_or_else(|| format!("{}: empty conversion became nonempty", binding.name))?
    } else {
        conversion
            .files
            .iter()
            .find(|converted| converted.identity == folder)
            .map(|converted| converted.file.clone())
            .ok_or_else(|| format!("{}: converted folder disappeared", binding.name))?
    };
    let acquisition = Acquisition {
        path: binding.input.clone(),
        facts: conversion.facts.clone(),
        manifest: sinex_model::Manifest::from_json(serde_json::json!({
            "role": "original-archive", "path": binding.input.display().to_string(), "path_bytes": binding.input.as_os_str().as_bytes(), "media_type": "application/vnd.ms-outlook",
            "acquisition": {"tool": converter.display().to_string(), "version": conversion.version.as_str(), "arguments": ["-r", "-8", "-q", "-b"], "folder": folder.display().to_string(), "folder_bytes": folder.as_os_str().as_bytes()}
        })),
    };
    Ok(Folder {
        clock,
        driver: PST
            .framer
            .archive_at(binding, mbox, crate::sources::mail::is_mbox)?,
        acquisition,
        binding: binding.clone(),
        converter: converter.to_owned(),
        _conversion: conversion,
    })
}

fn same_revision(a: &ObservationFacts, b: &ObservationFacts) -> bool {
    a.size == b.size
        && a.mtime_ns == b.mtime_ns
        && a.ctime_ns == b.ctime_ns
        && a.inode == b.inode
        && a.device == b.device
}

struct Folder {
    clock: sinex_source_core::Clock,
    binding: Binding,
    converter: PathBuf,
    acquisition: Acquisition,
    driver: sinex_source_core::drivers::export_archive::ExportArchive,
    _conversion: Arc<cache::Conversion>,
}
impl SharedPass for Folder {
    fn refresh(&mut self) -> Result<(), DriverError> {
        let now = self.binding.settings.inputs.revision(&self.binding.input)?;
        if !same_revision(&now, &self.acquisition.facts) {
            *self = build_folder(self.clock, &self.binding, &self.converter)
                .map_err(DriverError::Read)?;
        }
        Ok(())
    }
    fn acquisition(&self) -> Option<&Acquisition> {
        Some(&self.acquisition)
    }
    fn path(&self) -> &Path {
        self.driver.path()
    }
    fn resume(
        &self,
        cursor: &Value,
        facts: &ObservationFacts,
        class: Class,
    ) -> Result<SharedReadStart, DriverError> {
        self.driver.resume(cursor, facts, class)
    }
    fn route(&self, cursor: Value, class: Class) -> Route {
        self.driver.route(cursor, class)
    }
}

#[cfg(test)]
mod tests;
