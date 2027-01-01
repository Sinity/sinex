//! Planning a stage: which parser reads each staged file, and the inventory
//! of everything each file holds, known before any record is parsed.
//!
//! Selection is strict ([`sinex_source_core::stage`]). With `--parser NAME`
//! the named format plans the path, as at a canonical location. Without it,
//! every file is tested against the structures formats declare: exactly one
//! match assigns the parser; none, or several, store the file as received
//! with no parser and the matching formats listed as candidates. An archive is
//! decided member by member: each member is read by the one source whose
//! binding selects it, and a member two sources would both read is read by
//! neither, so a source contesting any member reads nothing from that
//! archive. Nothing is guessed from a file name. Candidates are always format
//! names, the names `--parser` takes.
use serde::{Deserialize, Serialize};
use sinex_model::stage::{Container, FileReading, InventoryMember, Outcome};
use sinex_source_core::binding::{Binding, InputFormat, Reading, Settings};
use sinex_source_core::input::InputAccess;
use sinex_source_core::shared_pass::{ListedMember, members};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// One path given to `stage`, with the parser named for it, if any.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Item {
    pub path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parser: Option<String>,
}

/// Every staged file, in the order given (a directory's files in name order).
#[derive(Debug, Default, Serialize)]
pub struct StagePlan {
    pub files: Vec<StagedFile>,
}

/// One staged file (or a directory a named format reads as one input): how
/// it is read and what it holds.
#[derive(Debug, Serialize)]
pub struct StagedFile {
    pub path: PathBuf,
    /// The archive container, for a file that is one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub container: Option<Container>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    pub reading: FileReading,
    /// Each member exactly once, in the archive's own order; a file that is
    /// not an archive is its own one member.
    pub members: Vec<InventoryMember>,
    /// The bindings that read the file, by format.
    #[serde(skip)]
    pub bindings: Vec<(&'static InputFormat, Binding)>,
}

impl StagePlan {
    /// Every binding of every file, by format.
    pub fn bindings(&self) -> impl Iterator<Item = &(&'static InputFormat, Binding)> {
        self.files.iter().flat_map(|file| file.bindings.iter())
    }
}

/// The binding of `source` failed with `reason`: its members are failed.
pub fn mark_failed(members: &mut [InventoryMember], source: &str, reason: &str) {
    for member in members {
        if let Outcome::Read { sources } = &member.outcome
            && sources.iter().any(|s| s == source)
        {
            member.outcome = Outcome::Failed {
                sources: sources.clone(),
                reason: reason.to_owned(),
            };
        }
    }
}

/// Plan `items` against `formats` (the registry's in production). `settings`
/// are recorded with every planned binding. The input access is runtime only.
/// An agent stage cannot follow links while identifying a file.
pub fn plan(
    clock: sinex_source_core::Clock,
    formats: &[&'static InputFormat],
    items: &[Item],
    settings: &Settings,
    access: &InputAccess,
) -> Result<StagePlan, String> {
    let settings = &Settings {
        inputs: access.clone(),
        ..settings.clone()
    };
    let mut files = Vec::new();
    for item in items {
        access
            .metadata(&item.path)
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::NotFound => {
                    format!("{}: no such file or directory", item.path.display())
                }
                _ => format!("{}: {error}", item.path.display()),
            })?;
        match &item.parser {
            Some(name) => files.extend(named(clock, formats, name, &item.path, settings, access)?),
            None => {
                let mut walk = sinex_source_core::binding::Walk::default();
                let paths =
                    walk.files(&item.path, true, sinex_source_core::binding::any, access)?;
                walk.complete()?;
                for path in paths {
                    files.extend(detect(clock, formats, &path, settings, access)?);
                }
            }
        }
    }
    Ok(StagePlan { files })
}

/// The formats that plan inputs from a path.
pub fn planned_format_names(formats: &[&'static InputFormat]) -> Vec<&'static str> {
    formats
        .iter()
        .filter(|f| f.plan.is_some())
        .map(|f| f.name)
        .collect()
}

/// `path` planned by the format named `name`, one staged file per input its
/// bindings read.
fn named(
    clock: sinex_source_core::Clock,
    formats: &[&'static InputFormat],
    name: &str,
    path: &Path,
    settings: &Settings,
    access: &InputAccess,
) -> Result<Vec<StagedFile>, String> {
    let format = formats
        .iter()
        .copied()
        .find(|f| f.name == name)
        .ok_or_else(|| {
            format!(
                "no format {name}; one of {}",
                planned_format_names(formats).join(", ")
            )
        })?;
    let bindings = format.plan(path, settings)?;
    if bindings.is_empty() {
        return Err(format!(
            "{name} finds nothing to read in {}",
            path.display()
        ));
    }
    let mut inputs: Vec<PathBuf> = Vec::new();
    for binding in &bindings {
        if !inputs.contains(&binding.input) {
            inputs.push(binding.input.clone());
        }
    }
    let mut out = Vec::new();
    for input in inputs {
        let own: Vec<(&'static InputFormat, Binding)> = bindings
            .iter()
            .filter(|b| b.input == input)
            .map(|b| (format, b.clone()))
            .collect();
        let (container, listed, size) = listing(&input, access)?;
        // A driver reads a compressed or plain file whole, whatever its
        // selection says; only an archive's members are selected.
        let archive = is_archive(container);
        let selections = own
            .iter()
            .map(|(format, binding)| {
                let selection = if archive {
                    selection(clock, format, binding)?
                } else {
                    None
                };
                Ok((binding.source.clone(), selection))
            })
            .collect::<Result<Vec<_>, String>>()?;
        let members = listed
            .into_iter()
            .map(|member| {
                let sources = selecting(&selections, &member.name);
                InventoryMember {
                    name: member.name,
                    size: member.size,
                    outcome: if sources.is_empty() {
                        Outcome::StoredNotInterpreted { candidates: vec![] }
                    } else {
                        Outcome::Read { sources }
                    },
                }
            })
            .collect();
        out.push(StagedFile {
            size,
            path: input,
            container,
            reading: FileReading::Parsed {
                formats: vec![name.to_owned()],
            },
            members,
            bindings: own,
        });
    }
    Ok(out)
}

/// One file tested against every declared structure. A format that
/// recognises the file plans it, and its plan may add inputs the file names
/// (a ledger's includes).
fn detect(
    clock: sinex_source_core::Clock,
    formats: &[&'static InputFormat],
    path: &Path,
    settings: &Settings,
    access: &InputAccess,
) -> Result<Vec<StagedFile>, String> {
    let (container, listed, size) = listing(path, access)?;
    let mut probe = sinex_source_core::stage::FileProbe::new(path, access);
    let archive = is_archive(container);
    let mut whole_file: Vec<&'static InputFormat> = Vec::new();
    let mut archive_formats: Vec<&'static InputFormat> = Vec::new();
    for format in formats.iter().copied().filter(|f| f.plan.is_some()) {
        for structure in format.accepts {
            let matched = if structure.is_archive_layout() {
                archive && listed.iter().any(|m| structure.matches_member(&m.name))
            } else {
                structure.matches_file(&mut probe)?
            };
            if matched {
                let list = if structure.is_archive_layout() {
                    &mut archive_formats
                } else {
                    &mut whole_file
                };
                if !list.iter().any(|known| known.name == format.name) {
                    list.push(format);
                }
            }
        }
    }
    let names = |formats: &[&'static InputFormat]| -> Vec<String> {
        formats.iter().map(|f| f.name.to_owned()).collect()
    };
    let unparsed = |candidates: Vec<String>, listed: Vec<ListedMember>| StagedFile {
        path: path.to_path_buf(),
        container,
        size,
        reading: FileReading::Unparsed {
            candidates: candidates.clone(),
        },
        members: listed
            .into_iter()
            .map(|m| InventoryMember {
                name: m.name,
                size: m.size,
                outcome: Outcome::StoredNotInterpreted {
                    candidates: if archive { vec![] } else { candidates.clone() },
                },
            })
            .collect(),
        bindings: vec![],
    };
    match (whole_file.as_slice(), archive_formats.is_empty()) {
        ([format], true) => named(clock, formats, format.name, path, settings, access),
        ([], false) => Ok(vec![by_member(
            clock,
            &archive_formats,
            size,
            path,
            container,
            listed,
            settings,
        )?]),
        _ => {
            let mut candidates: Vec<String> = names(&whole_file);
            candidates.extend(names(&archive_formats));
            candidates.sort();
            candidates.dedup();
            Ok(vec![unparsed(candidates, listed)])
        }
    }
}

type MemberFilter = Option<fn(&str) -> bool>;

/// An archive some formats' layouts recognised, decided member by member.
fn by_member(
    clock: sinex_source_core::Clock,
    archive_formats: &[&'static InputFormat],
    size: Option<u64>,
    path: &Path,
    container: Option<Container>,
    listed: Vec<ListedMember>,
    settings: &Settings,
) -> Result<StagedFile, String> {
    let mut bindings = Vec::new();
    for format in archive_formats.iter().copied() {
        for binding in format.plan(path, settings)? {
            let selection = selection(clock, format, &binding)?;
            bindings.push((format, binding, selection));
        }
    }
    let selections: Vec<(String, MemberFilter)> = bindings
        .iter()
        .map(|(_, binding, selection)| (binding.source.clone(), *selection))
        .collect();
    // The format each source is planned by, for candidates.
    let format_of = |source: &String| -> String {
        bindings
            .iter()
            .find(|(_, binding, _)| &binding.source == source)
            .map(|(format, _, _)| format.name.to_owned())
            .expect("every selecting source has a binding")
    };
    let formats_of = |sources: &[String]| -> Vec<String> {
        let formats: BTreeSet<String> = sources.iter().map(format_of).collect();
        formats.into_iter().collect()
    };
    let per_member: Vec<Vec<String>> = listed
        .iter()
        .map(|member| selecting(&selections, &member.name))
        .collect();
    let contested: BTreeSet<&String> = per_member
        .iter()
        .filter(|sources| sources.len() > 1)
        .flatten()
        .collect();
    let readers: BTreeSet<&String> = per_member
        .iter()
        .filter(|sources| sources.len() == 1)
        .flatten()
        .filter(|source| !contested.contains(source))
        .collect();
    let members: Vec<InventoryMember> = listed
        .iter()
        .zip(&per_member)
        .map(|(member, sources)| InventoryMember {
            name: member.name.clone(),
            size: member.size,
            outcome: match sources.as_slice() {
                [source] if readers.contains(source) => Outcome::Read {
                    sources: sources.clone(),
                },
                _ => Outcome::StoredNotInterpreted {
                    candidates: if sources.len() > 1 {
                        formats_of(sources)
                    } else {
                        vec![]
                    },
                },
            },
        })
        .collect();
    let contested: Vec<String> = contested.into_iter().cloned().collect();
    let contested_formats = formats_of(&contested);
    let kept: Vec<(&'static InputFormat, Binding)> = bindings
        .into_iter()
        .filter(|(_, binding, _)| readers.contains(&binding.source))
        .map(|(format, binding, _)| (format, binding))
        .collect();
    let reading = if kept.is_empty() {
        FileReading::Unparsed {
            candidates: contested_formats,
        }
    } else {
        let mut formats: Vec<String> = Vec::new();
        for (format, _) in &kept {
            if !formats.iter().any(|f| f == format.name) {
                formats.push(format.name.to_owned());
            }
        }
        FileReading::Parsed { formats }
    };
    Ok(StagedFile {
        path: path.to_path_buf(),
        container,
        size,
        reading,
        members,
        bindings: kept,
    })
}

/// The members a binding reads: `Some` for an archive binding's selection,
/// `None` when it reads its whole input.
fn selection(
    clock: sinex_source_core::Clock,
    format: &InputFormat,
    binding: &Binding,
) -> Result<MemberFilter, String> {
    let reader = format
        .reader
        .ok_or_else(|| format!("{} is not read by a driver", format.name))?;
    Ok(match reader(clock, binding)? {
        Reading::Shared(pass) => pass.member_selection(),
        Reading::Polled(_) => None,
    })
}

/// The sources whose selection reads `member`, each once.
fn selecting(selections: &[(String, MemberFilter)], member: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (source, selection) in selections {
        if selection.is_none_or(|select| select(member)) && !out.contains(source) {
            out.push(source.clone());
        }
    }
    out
}

type Listing = (Option<Container>, Vec<ListedMember>, Option<u64>);

/// The archive container and members of `path`; a directory, a file that is
/// not an archive, or an input a plan names that does not exist yet is its
/// own one member.
fn listing(path: &Path, access: &InputAccess) -> Result<Listing, String> {
    let meta = access
        .metadata(path)
        .map_err(|error| format!("{}: {error}", path.display()))?;
    let size = meta.is_file().then_some(meta.len());
    let whole = || ListedMember {
        name: path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| path.display().to_string()),
        size,
    };
    if !meta.is_file() {
        return Ok((None, vec![whole()], size));
    }
    let (container, listed) =
        members(path, access).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(match container {
        Container::Zip | Container::Tar | Container::TarGzip => (Some(container), listed, size),
        Container::Gzip => (Some(container), vec![whole()], size),
        Container::Stateless => (None, vec![whole()], size),
    })
}

fn is_archive(container: Option<Container>) -> bool {
    matches!(
        container,
        Some(Container::Zip | Container::Tar | Container::TarGzip)
    )
}

#[cfg(test)]
mod tests;
