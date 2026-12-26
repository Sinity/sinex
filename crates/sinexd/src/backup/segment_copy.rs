//! Prepare a held prefix with shared extents or a sparse copy, and hash its logical bytes.
use super::*;
use sinex_transport::sparse::{self, data_range};
use std::io;
#[cfg(test)]
use std::io::{Seek, SeekFrom};

fn check_length(input: &File, length: u64) -> Result<()> {
    if input.metadata()?.len() < length {
        return Err(Error::bad_request("short committed segment"));
    }
    Ok(())
}

pub(super) fn copy(
    input: &mut File,
    output: &mut File,
    length: u64,
    stop: &watch::Receiver<bool>,
) -> Result<blake3::Hash> {
    stopped(stop)?;
    check_length(input, length)?;
    if clone_prefix(input, output, length)? {
        read_ranges(output, None, length, stop, data_range)
    } else {
        read_ranges(input, Some(output), length, stop, data_range)
    }
}

#[cfg(target_os = "linux")]
fn clone_prefix(input: &File, output: &File, length: u64) -> Result<bool> {
    use rustix::{fs::ioctl_ficlone, io::Errno};
    match ioctl_ficlone(output, input) {
        Ok(()) => {
            // A concurrent append may be included in the clone; only the held
            // prefix belongs to the artifact. Never extend a short clone.
            check_length(output, length)?;
            output.set_len(length)?;
            Ok(true)
        }
        Err(Errno::XDEV | Errno::NOTSUP | Errno::INVAL | Errno::NOTTY | Errno::NOSYS) => {
            output.set_len(0)?;
            Ok(false)
        }
        Err(error) => Err(std::io::Error::from(error).into()),
    }
}

#[cfg(not(target_os = "linux"))]
fn clone_prefix(_: &File, _: &File, _: u64) -> Result<bool> {
    Ok(false)
}

fn read_ranges(
    input: &mut File,
    copy_to: Option<&mut File>,
    length: u64,
    stop: &watch::Receiver<bool>,
    range: impl FnMut(&File, u64, u64) -> io::Result<(u64, u64)>,
) -> Result<blake3::Hash> {
    sparse::copy(input, copy_to, length, || stopped(stop), range)
}

#[cfg(test)]
mod tests;
