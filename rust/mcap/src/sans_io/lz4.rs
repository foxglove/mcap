//! The built-in lz4 chunk decompressor, in pure Rust.
//!
//! [`lz4_flex`] decodes single lz4 blocks. Its frame decoder pulls bytes from a
//! [`std::io::Read`], so it cannot stop in the middle of a frame and wait for the caller to
//! supply more input. This module parses the [lz4 frame format] around the blocks instead, and
//! decodes a block once all of its bytes are available.
//!
//! [lz4 frame format]: https://github.com/lz4/lz4/blob/dev/doc/lz4_Frame_format.md
use std::hash::Hasher as _;

use lz4_flex::block::{decompress_into, decompress_into_with_dict};
use twox_hash::XxHash32;

use crate::sans_io::decompressor::{DecompressResult, Decompressor};
use crate::{McapError, McapResult};

const MAGIC: u32 = 0x184D_2204;
/// Skippable frames use the magic numbers 0x184D2A50 to 0x184D2A5F.
const SKIPPABLE_MAGIC: u32 = 0x184D_2A50;
const SKIPPABLE_MAGIC_MASK: u32 = 0xFFFF_FFF0;
/// The magic number and frame size of a skippable frame.
const SKIPPABLE_HEADER_SIZE: usize = 8;
/// The magic number, FLG and BD bytes, and header checksum: a frame header without the optional
/// content size and dictionary ID. Used as the read hint before the first call and after each
/// reset.
const MIN_HEADER_SIZE: usize = 7;
const BLOCK_HEADER_SIZE: usize = 4;
const CHECKSUM_SIZE: usize = 4;
/// How far back a block in a linked frame can reference the frame's earlier output.
const WINDOW_SIZE: usize = 64 * 1024;

const FLG_VERSION_MASK: u8 = 0b1100_0000;
const FLG_VERSION: u8 = 0b0100_0000;
const FLG_INDEPENDENT_BLOCKS: u8 = 0b0010_0000;
const FLG_BLOCK_CHECKSUMS: u8 = 0b0001_0000;
const FLG_CONTENT_SIZE: u8 = 0b0000_1000;
const FLG_CONTENT_CHECKSUM: u8 = 0b0000_0100;
const FLG_RESERVED: u8 = 0b0000_0010;
const FLG_DICT_ID: u8 = 0b0000_0001;
const BD_RESERVED: u8 = 0b1000_1111;

const BLOCK_UNCOMPRESSED: u32 = 0x8000_0000;

/// What the decoder expects next.
#[derive(Debug, Clone, Copy)]
enum State {
    /// The start of a frame.
    FrameStart,
    /// A block or the end mark of an lz4 frame.
    Block(Frame),
    /// The rest of a skippable frame, which has this many bytes left.
    Skip(usize),
}

/// The settings from an lz4 frame header.
#[derive(Debug, Clone, Copy)]
struct Frame {
    block_max_size: usize,
    linked_blocks: bool,
    block_checksums: bool,
    content_checksum: bool,
    content_size: Option<u64>,
}

impl Frame {
    /// The size of a full block with its block header and checksum, used as the read hint while
    /// the next block's size is unknown.
    fn block_read_size(&self) -> usize {
        BLOCK_HEADER_SIZE + self.block_max_size + self.block_checksum_size()
    }

    fn block_checksum_size(&self) -> usize {
        if self.block_checksums {
            CHECKSUM_SIZE
        } else {
            0
        }
    }
}

/// The built-in [`Decompressor`] for `"lz4"` chunks.
///
/// Readers register one of these by default when the `lz4` feature is enabled and the `liblz4`
/// feature is not. Constructing it allocates nothing; the block buffer is allocated when the
/// first frame header is decoded.
///
/// A block is decoded once all of its compressed bytes are in `src`, so the read hint asks for a
/// whole block. Decoded bytes that do not fit in `dst` are kept and written on later calls.
pub struct Lz4Decoder {
    state: State,
    /// Decoded blocks. In a linked frame, each block is decoded after up to [`WINDOW_SIZE`]
    /// bytes of the frame's earlier output, which the block may reference.
    buf: Vec<u8>,
    /// `buf[out_start..out_end]` is decoded output that has not been written to `dst` yet.
    out_start: usize,
    out_end: usize,
    content_hasher: XxHash32,
    content_len: u64,
    next_read_size: usize,
}

impl Lz4Decoder {
    pub fn new() -> Self {
        Lz4Decoder {
            state: State::FrameStart,
            buf: Vec::new(),
            out_start: 0,
            out_end: 0,
            content_hasher: XxHash32::with_seed(0),
            content_len: 0,
            next_read_size: MIN_HEADER_SIZE,
        }
    }

    /// Decodes the frame header, block, or end mark at the start of `src`, or skips as much of a
    /// skippable frame as `src` holds.
    ///
    /// Returns how many bytes were consumed, or `None` when `src` does not hold all of it yet.
    /// Must only be called once all decoded output has been written out.
    fn step(&mut self, src: &[u8]) -> McapResult<Option<usize>> {
        match self.state {
            State::FrameStart => self.frame_header(src),
            State::Block(frame) => self.block(frame, src),
            State::Skip(left) => {
                if src.is_empty() {
                    return self.need(left);
                }
                let n = left.min(src.len());
                self.state = if n == left {
                    State::FrameStart
                } else {
                    State::Skip(left - n)
                };
                self.next_read_size = left - n;
                Ok(Some(n))
            }
        }
    }

    fn frame_header(&mut self, src: &[u8]) -> McapResult<Option<usize>> {
        let Some(magic) = read_le(src, 0).map(u32::from_le_bytes) else {
            return self.need(MIN_HEADER_SIZE);
        };
        if magic & SKIPPABLE_MAGIC_MASK == SKIPPABLE_MAGIC {
            let Some(size) = read_le(src, 4).map(u32::from_le_bytes) else {
                return self.need(SKIPPABLE_HEADER_SIZE);
            };
            let size = size as usize;
            self.state = if size == 0 {
                State::FrameStart
            } else {
                State::Skip(size)
            };
            self.next_read_size = size;
            return Ok(Some(SKIPPABLE_HEADER_SIZE));
        }
        if magic != MAGIC {
            return Err(lz4_error(format!(
                "unknown frame magic number {magic:#010x}"
            )));
        }
        let (Some(&flg), Some(&bd)) = (src.get(4), src.get(5)) else {
            return self.need(MIN_HEADER_SIZE);
        };
        let mut header_size = MIN_HEADER_SIZE;
        if flg & FLG_CONTENT_SIZE != 0 {
            header_size += 8;
        }
        if flg & FLG_DICT_ID != 0 {
            header_size += 4;
        }
        if src.len() < header_size {
            return self.need(header_size);
        }
        if flg & FLG_VERSION_MASK != FLG_VERSION {
            return Err(lz4_error("unsupported frame version"));
        }
        if flg & FLG_RESERVED != 0 || bd & BD_RESERVED != 0 {
            return Err(lz4_error("reserved bit set in the frame header"));
        }
        if flg & FLG_DICT_ID != 0 {
            return Err(lz4_error("frames that need a dictionary are not supported"));
        }
        let block_max_size = match (bd >> 4) & 0b111 {
            4 => 64 * 1024,
            5 => 256 * 1024,
            6 => 1024 * 1024,
            7 => 4 * 1024 * 1024,
            _ => return Err(lz4_error("invalid maximum block size")),
        };
        let descriptor = &src[4..header_size - 1];
        if (XxHash32::oneshot(0, descriptor) >> 8) as u8 != src[header_size - 1] {
            return Err(lz4_error("frame header checksum mismatch"));
        }
        let content_size = if flg & FLG_CONTENT_SIZE != 0 {
            read_le(src, 6).map(u64::from_le_bytes)
        } else {
            None
        };
        let frame = Frame {
            block_max_size,
            linked_blocks: flg & FLG_INDEPENDENT_BLOCKS == 0,
            block_checksums: flg & FLG_BLOCK_CHECKSUMS != 0,
            content_checksum: flg & FLG_CONTENT_CHECKSUM != 0,
            content_size,
        };

        let window_size = if frame.linked_blocks { WINDOW_SIZE } else { 0 };
        if self.buf.len() < window_size + block_max_size {
            self.buf.resize(window_size + block_max_size, 0);
        }
        self.out_start = 0;
        self.out_end = 0;
        self.content_hasher = XxHash32::with_seed(0);
        self.content_len = 0;
        self.state = State::Block(frame);
        self.next_read_size = frame.block_read_size();
        Ok(Some(header_size))
    }

    fn block(&mut self, frame: Frame, src: &[u8]) -> McapResult<Option<usize>> {
        let Some(block_header) = read_le(src, 0).map(u32::from_le_bytes) else {
            return self.need(frame.block_read_size());
        };
        if block_header == 0 {
            return self.end_mark(frame, src);
        }
        let len = (block_header & !BLOCK_UNCOMPRESSED) as usize;
        if len > frame.block_max_size {
            return Err(lz4_error(
                "block is larger than the frame's maximum block size",
            ));
        }
        let size = BLOCK_HEADER_SIZE + len + frame.block_checksum_size();
        if src.len() < size {
            return self.need(size);
        }
        let data = &src[BLOCK_HEADER_SIZE..BLOCK_HEADER_SIZE + len];
        if frame.block_checksums
            && read_le(src, BLOCK_HEADER_SIZE + len).map(u32::from_le_bytes)
                != Some(XxHash32::oneshot(0, data))
        {
            return Err(lz4_error("block checksum mismatch"));
        }

        // A block in a linked frame may reference the last WINDOW_SIZE bytes of earlier output,
        // so move those in front of where the block is decoded.
        let mut start = 0;
        if frame.linked_blocks {
            let window_start = self.out_end.saturating_sub(WINDOW_SIZE);
            if 0 < window_start {
                self.buf.copy_within(window_start..self.out_end, 0);
            }
            start = self.out_end - window_start;
        }
        let (window, out) = self.buf.split_at_mut(start);
        let out = &mut out[..frame.block_max_size];
        let decoded = if block_header & BLOCK_UNCOMPRESSED != 0 {
            out[..len].copy_from_slice(data);
            len
        } else if window.is_empty() {
            decompress_into(data, out).map_err(lz4_error)?
        } else {
            decompress_into_with_dict(data, out, window).map_err(lz4_error)?
        };

        if frame.content_checksum {
            self.content_hasher.write(&out[..decoded]);
        }
        self.content_len += decoded as u64;
        self.out_start = start;
        self.out_end = start + decoded;
        self.next_read_size = frame.block_read_size();
        Ok(Some(size))
    }

    fn end_mark(&mut self, frame: Frame, src: &[u8]) -> McapResult<Option<usize>> {
        let content_checksum_size = if frame.content_checksum {
            CHECKSUM_SIZE
        } else {
            0
        };
        let size = BLOCK_HEADER_SIZE + content_checksum_size;
        if src.len() < size {
            return self.need(size);
        }
        if frame
            .content_size
            .is_some_and(|content_size| content_size != self.content_len)
        {
            return Err(lz4_error("frame content size mismatch"));
        }
        if frame.content_checksum
            && read_le(src, BLOCK_HEADER_SIZE).map(u32::from_le_bytes)
                != Some(self.content_hasher.finish_32())
        {
            return Err(lz4_error("content checksum mismatch"));
        }
        self.state = State::FrameStart;
        // Like the zstd decoder, accept any amount of input at a frame boundary.
        self.next_read_size = 0;
        Ok(Some(size))
    }

    /// Asks for `n` bytes of input, because `src` does not hold the next header or block yet.
    fn need(&mut self, n: usize) -> McapResult<Option<usize>> {
        self.next_read_size = n;
        Ok(None)
    }
}

impl Decompressor for Lz4Decoder {
    fn next_read_size(&self) -> usize {
        self.next_read_size
    }

    fn decompress(&mut self, src: &[u8], dst: &mut [u8]) -> McapResult<DecompressResult> {
        let mut consumed = 0;
        let mut wrote = 0;
        loop {
            let pending = &self.buf[self.out_start..self.out_end];
            let n = pending.len().min(dst.len() - wrote);
            dst[wrote..wrote + n].copy_from_slice(&pending[..n]);
            self.out_start += n;
            wrote += n;
            if wrote == dst.len() {
                break;
            }
            match self.step(&src[consumed..])? {
                Some(n) => consumed += n,
                None => break,
            }
            // Stop at the end of a frame, as liblz4 does, so that bytes after it are only read
            // if the caller asks for more output.
            if matches!(self.state, State::FrameStart) {
                break;
            }
        }
        Ok(DecompressResult { consumed, wrote })
    }

    fn reset(&mut self) -> McapResult<()> {
        self.state = State::FrameStart;
        self.out_start = 0;
        self.out_end = 0;
        self.next_read_size = MIN_HEADER_SIZE;
        Ok(())
    }

    fn name(&self) -> &'static str {
        "lz4"
    }
}

/// The `N` bytes at `at` in `src`, if `src` holds them.
fn read_le<const N: usize>(src: &[u8], at: usize) -> Option<[u8; N]> {
    src.get(at..at.checked_add(N)?)?.try_into().ok()
}

fn lz4_error(err: impl std::fmt::Display) -> McapError {
    McapError::DecompressionError(format!("lz4: {err}"))
}
