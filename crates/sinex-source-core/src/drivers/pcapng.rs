//! The little-endian pcapng profile used by binary capture spools.
//! Each block is a record. The stream owns the contents of comment metadata,
//! the section's interface table and the sequence within a capture.
pub const LINKTYPE_DBUS: u16 = 231;
/// Byte offset of the unpadded packet within an enhanced packet block.
pub const PACKET_OFFSET: usize = 28;

const SECTION: u32 = 0x0a0d0d0a;
const INTERFACE: u32 = 1;
const STATISTICS: u32 = 5;
const PACKET: u32 = 6;
const MAGIC: u32 = 0x1a2b3c4d;
const COMMENT: u16 = 1;
const TSRESOL: u16 = 9;
const PACKET_ID: u16 = 5;
const CONTINUATION: &str = "sinex.cont:";

#[derive(Debug, PartialEq, Eq)]
pub enum Block<'a> {
    Section {
        metadata: String,
    },
    Interface {
        link_type: u16,
        metadata: String,
    },
    Packet {
        interface: u32,
        timestamp_ns: u64,
        packet_id: u64,
        data: &'a [u8],
        metadata: String,
    },
    Statistics {
        interface: u32,
        timestamp_ns: u64,
        metadata: String,
    },
}

fn start(kind: u32) -> Vec<u8> {
    let mut bytes = kind.to_le_bytes().to_vec();
    bytes.extend_from_slice(&[0; 4]);
    bytes
}

fn pad(bytes: &mut Vec<u8>) {
    while !bytes.len().is_multiple_of(4) {
        bytes.push(0);
    }
}

fn option(bytes: &mut Vec<u8>, code: u16, value: &[u8]) -> Result<(), String> {
    let len =
        u16::try_from(value.len()).map_err(|e| format!("pcapng option length overflow: {e}"))?;
    bytes.extend_from_slice(&code.to_le_bytes());
    bytes.extend_from_slice(&len.to_le_bytes());
    bytes.extend_from_slice(value);
    pad(bytes);
    Ok(())
}

// Short comments remain directly readable as the stream's own metadata.
// Escape the reserved prefix using the same numbered representation. Each
// comment is valid UTF-8 in isolation, even at a multibyte boundary.
fn finish(mut bytes: Vec<u8>, mut metadata: &str) -> Result<Vec<u8>, String> {
    if metadata.len() <= u16::MAX as usize && !metadata.starts_with(CONTINUATION) {
        if !metadata.is_empty() {
            option(&mut bytes, COMMENT, metadata.as_bytes())?;
        }
    } else {
        let mut index = 0usize;
        while !metadata.is_empty() {
            let mut part = format!("{CONTINUATION}{index}:");
            let budget = u16::MAX as usize - part.len() - 2;
            let n = metadata.floor_char_boundary(budget);
            part.push_str(if n == metadata.len() { "E:" } else { "+:" });
            part.push_str(&metadata[..n]);
            option(&mut bytes, COMMENT, part.as_bytes())?;
            metadata = &metadata[n..];
            index += 1;
        }
    }
    let size = bytes
        .len()
        .checked_add(8)
        .ok_or("pcapng block length overflow")?;
    let size = u32::try_from(size).map_err(|e| format!("pcapng block length: {e}"))?;
    bytes.extend_from_slice(&[0; 4]); // opt_endofopt
    bytes[4..8].copy_from_slice(&size.to_le_bytes());
    bytes.extend_from_slice(&size.to_le_bytes());
    Ok(bytes)
}

pub fn section(metadata: &str) -> Result<Vec<u8>, String> {
    let mut bytes = start(SECTION);
    bytes.extend_from_slice(&MAGIC.to_le_bytes());
    bytes.extend_from_slice(&1u16.to_le_bytes());
    bytes.extend_from_slice(&0u16.to_le_bytes());
    bytes.extend_from_slice(&(-1i64).to_le_bytes()); // unknown section length
    finish(bytes, metadata)
}

pub fn interface(link_type: u16, metadata: &str) -> Result<Vec<u8>, String> {
    let mut bytes = start(INTERFACE);
    bytes.extend_from_slice(&link_type.to_le_bytes());
    bytes.extend_from_slice(&[0; 6]); // reserved and unlimited SnapLen
    option(&mut bytes, TSRESOL, &[9])?;
    finish(bytes, metadata)
}

fn timed(kind: u32, interface: u32, timestamp_ns: u64) -> Vec<u8> {
    let mut bytes = start(kind);
    bytes.extend_from_slice(&interface.to_le_bytes());
    // The high word comes first, regardless of section byte order.
    bytes.extend_from_slice(&((timestamp_ns >> 32) as u32).to_le_bytes());
    bytes.extend_from_slice(&(timestamp_ns as u32).to_le_bytes());
    bytes
}

pub fn packet(
    interface: u32,
    timestamp_ns: u64,
    packet_id: u64,
    data: &[u8],
    metadata: &str,
) -> Result<Vec<u8>, String> {
    let mut bytes = timed(PACKET, interface, timestamp_ns);
    let length =
        u32::try_from(data.len()).map_err(|e| format!("pcapng packet length overflow: {e}"))?;
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(data);
    pad(&mut bytes);
    option(&mut bytes, PACKET_ID, &packet_id.to_le_bytes())?;
    finish(bytes, metadata)
}

pub fn statistics(interface: u32, timestamp_ns: u64, metadata: &str) -> Result<Vec<u8>, String> {
    finish(timed(STATISTICS, interface, timestamp_ns), metadata)
}

// Call only after checking the fixed header for the block or option.
fn word(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

/// Length declared by an eight-byte block header. No allocation depends on
/// this value. A shorter prefix needs another read.
pub fn block_len(bytes: &[u8]) -> Result<Option<usize>, String> {
    if bytes.len() < 8 {
        return Ok(None);
    }
    let minimum = match word(bytes, 0) {
        SECTION => 28,
        INTERFACE => 20,
        PACKET => 32,
        STATISTICS => 24,
        kind => return Err(format!("unexpected pcapng block type {kind:#x}")),
    };
    let len = word(bytes, 4) as usize;
    if len < minimum || !len.is_multiple_of(4) {
        return Err(format!("invalid pcapng block length {len}"));
    }
    Ok(Some(len))
}

/// Frame stored bytes. A corrupt header leaves no trusted next offset, so
/// preserve the remaining suffix as one failed record for the parser.
pub fn frame(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    ranges(bytes, true)
}

/// Frame an open spool, leaving any incomplete block for the next poll.
pub fn frame_active(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    ranges(bytes, false)
}

fn ranges(bytes: &[u8], closed: bool) -> (Vec<(usize, usize)>, usize) {
    let mut records = Vec::new();
    let mut start = 0;
    while start < bytes.len() {
        let rest = &bytes[start..];
        let len = match block_len(rest) {
            Ok(Some(len)) if len <= rest.len() => len,
            Ok(_) if !closed => break,
            _ => rest.len(),
        };
        records.push((start, start + len));
        start += len;
    }
    (records, start)
}

#[derive(Default)]
struct Options {
    metadata: String,
    packet_id: Option<u64>,
    nanos: bool,
}

fn options(kind: u32, mut bytes: &[u8]) -> Result<Options, String> {
    let mut result = Options::default();
    let mut next = 0usize;
    let mut complete = false;
    while !bytes.is_empty() {
        let [a, b, c, d, rest @ ..] = bytes else {
            return Err("short pcapng option header".into());
        };
        let code = u16::from_le_bytes([*a, *b]);
        let size = u16::from_le_bytes([*c, *d]) as usize;
        bytes = rest
            .get(size.next_multiple_of(4)..)
            .ok_or("short pcapng option")?;
        let value = &rest[..size];
        match code {
            0 => {
                if size != 0 || !bytes.is_empty() {
                    return Err("invalid pcapng option terminator".into());
                }
                break;
            }
            COMMENT => {
                if complete {
                    return Err("extra pcapng metadata after completion".into());
                }
                let text = std::str::from_utf8(value)
                    .map_err(|e| format!("non-UTF-8 pcapng comment: {e}"))?;
                if let Some(part) = text.strip_prefix(CONTINUATION) {
                    let (index, part) = part.split_once(':').ok_or("missing continuation index")?;
                    if index
                        .parse::<usize>()
                        .map_err(|e| format!("pcapng continuation index: {e}"))?
                        != next
                    {
                        return Err("out-of-order pcapng metadata".into());
                    }
                    let (marker, content) =
                        part.split_once(':').ok_or("missing continuation marker")?;
                    complete = match marker {
                        "+" => false,
                        "E" => true,
                        _ => return Err("invalid pcapng continuation marker".into()),
                    };
                    result.metadata.push_str(content);
                    next += 1;
                } else if next == 0 {
                    result.metadata.push_str(text);
                    complete = true;
                } else {
                    return Err("missing pcapng continuation".into());
                }
            }
            TSRESOL if kind == INTERFACE => {
                if result.nanos || value != [9] {
                    return Err("invalid pcapng nanosecond resolution".into());
                }
                result.nanos = true;
            }
            PACKET_ID if kind == PACKET => {
                if result.packet_id.is_some() {
                    return Err("duplicate pcapng packet id".into());
                }
                result.packet_id = Some(u64::from_le_bytes(
                    value
                        .try_into()
                        .map_err(|e| format!("invalid pcapng packet id: {e}"))?,
                ));
            }
            _ => {}
        }
    }
    if next != 0 && !complete {
        return Err("incomplete pcapng metadata".into());
    }
    Ok(result)
}

/// Read one block, borrowing the exact packet bytes. Empty input is EOF;
/// a nonempty incomplete tail waits only while the segment is active.
pub fn decode(bytes: &[u8], closed: bool) -> Result<Option<(Block<'_>, usize)>, String> {
    let Some(len) = block_len(bytes)?.filter(|&n| n <= bytes.len()) else {
        return if closed && !bytes.is_empty() {
            Err("truncated pcapng block".into())
        } else {
            Ok(None)
        };
    };
    if word(bytes, len - 4) as usize != len {
        return Err("pcapng block lengths disagree".into());
    }
    let block = &bytes[..len - 4];
    let kind = word(block, 0);
    let timed_fields = || {
        (
            word(block, 8),
            (u64::from(word(block, 12)) << 32) | u64::from(word(block, 16)),
        )
    };
    let record = match kind {
        SECTION => {
            if word(block, 8) != MAGIC || word(block, 12) != 1 {
                return Err("unsupported pcapng byte order or version".into());
            }
            Block::Section {
                metadata: options(kind, &block[24..])?.metadata,
            }
        }
        INTERFACE => {
            let opts = options(kind, &block[16..])?;
            if word(block, 12) != 0 || !opts.nanos {
                return Err("pcapng spool requires unlimited snaplen and nanoseconds".into());
            }
            Block::Interface {
                link_type: u16::from_le_bytes([block[8], block[9]]),
                metadata: opts.metadata,
            }
        }
        PACKET => {
            let (interface, timestamp_ns) = timed_fields();
            let size = word(block, 20);
            if size != word(block, 24) {
                return Err("truncated pcapng packet".into());
            }
            let payload = &block[PACKET_OFFSET..];
            let padded = (size as usize)
                .checked_next_multiple_of(4)
                .ok_or("packet padding overflow")?;
            let opts = options(
                kind,
                payload
                    .get(padded..)
                    .ok_or("packet extends past pcapng block")?,
            )?;
            Block::Packet {
                interface,
                timestamp_ns,
                packet_id: opts.packet_id.ok_or("missing pcapng packet id")?,
                data: &payload[..size as usize],
                metadata: opts.metadata,
            }
        }
        STATISTICS => {
            let (interface, timestamp_ns) = timed_fields();
            Block::Statistics {
                interface,
                timestamp_ns,
                metadata: options(kind, &block[20..])?.metadata,
            }
        }
        _ => unreachable!("block_len checked the block type"),
    };
    Ok(Some((record, len)))
}

#[cfg(test)]
mod tests;
