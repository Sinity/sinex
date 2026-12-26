//! Transfer a fixed file prefix. Holes count toward its logical digest but
//! consume no output bytes in a packed member or blocks in a sparse file.
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};

#[cfg(target_os = "linux")]
pub fn data_range(input: &File, position: u64, length: u64) -> io::Result<(u64, u64)> {
    use rustix::fs::{SeekFrom, seek};
    use rustix::io::Errno;
    let data = match seek(input, SeekFrom::Data(position)) {
        Ok(data) => data.min(length),
        Err(Errno::NXIO) => return Ok((length, length)),
        Err(Errno::INVAL | Errno::NOTSUP) => return Err(io::ErrorKind::Unsupported.into()),
        Err(error) => return Err(error.into()),
    };
    if data == length {
        return Ok((length, length));
    }
    match seek(input, SeekFrom::Hole(data)) {
        Ok(end) if end > data => Ok((data, end.min(length))),
        Ok(_) => Err(io::Error::other("file hole did not advance")),
        Err(Errno::INVAL | Errno::NOTSUP) => Err(io::ErrorKind::Unsupported.into()),
        Err(error) => Err(error.into()),
    }
}

#[cfg(not(target_os = "linux"))]
pub fn data_range(_: &File, _: u64, _: u64) -> io::Result<(u64, u64)> {
    Err(io::ErrorKind::Unsupported.into())
}

fn check_length(input: &File, length: u64) -> io::Result<()> {
    if input.metadata()?.len() < length {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "short file prefix",
        ));
    }
    Ok(())
}

/// Emit data at its logical offset. A packed archive supplies the same ranges
/// it declared in its header. Other callers discover them as they go.
pub fn transfer<E: From<io::Error>>(
    input: &mut File,
    length: u64,
    mut range: impl FnMut(&File, u64, u64) -> io::Result<(u64, u64)>,
    mut check: impl FnMut() -> Result<(), E>,
    mut emit: impl FnMut(u64, &[u8]) -> Result<(), E>,
) -> Result<blake3::Hash, E> {
    check()?;
    check_length(input, length)?;
    let mut buffer = vec![0; 64 * 1024];
    let mut hash = blake3::Hasher::new();
    let mut position = 0;
    while position < length {
        check()?;
        let (data, end) = match range(input, position, length) {
            Ok(range) => range,
            Err(error) if error.kind() == io::ErrorKind::Unsupported => (position, length),
            Err(error) => return Err(error.into()),
        };
        if data < position || end < data || end > length || end == position {
            return Err(io::Error::other("invalid file data range").into());
        }
        if data > position {
            // ENXIO can mean truncation as well as a trailing hole.
            check_length(input, length)?;
            buffer.fill(0);
            while position < data {
                check()?;
                let take = (data - position).min(buffer.len() as u64) as usize;
                hash.update(&buffer[..take]);
                position += take as u64;
            }
        }
        input.seek(SeekFrom::Start(position))?;
        while position < end {
            check()?;
            let take = (end - position).min(buffer.len() as u64) as usize;
            input.read_exact(&mut buffer[..take])?;
            emit(position, &buffer[..take])?;
            hash.update(&buffer[..take]);
            position += take as u64;
        }
    }
    check()?;
    check_length(input, length)?;
    Ok(hash.finalize())
}

/// The destination must be empty. Only publish its final length after the
/// complete prefix, including any trailing hole, has been verified.
pub fn copy<E: From<io::Error>>(
    input: &mut File,
    mut output: Option<&mut File>,
    length: u64,
    check: impl FnMut() -> Result<(), E>,
    range: impl FnMut(&File, u64, u64) -> io::Result<(u64, u64)>,
) -> Result<blake3::Hash, E> {
    let mut written = 0;
    let digest = transfer(input, length, range, check, |offset, bytes| {
        if let Some(file) = output.as_deref_mut() {
            if written != offset {
                file.seek(SeekFrom::Start(offset))?;
            }
            file.write_all(bytes)?;
            written = offset + bytes.len() as u64;
        }
        Ok(())
    })?;
    if let Some(file) = output {
        file.set_len(length)?;
    }
    Ok(digest)
}
