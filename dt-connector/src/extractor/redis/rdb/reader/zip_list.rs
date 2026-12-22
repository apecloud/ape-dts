use std::io::Cursor;

use anyhow::bail;
use byteorder::{BigEndian, ByteOrder, LittleEndian, ReadBytesExt};
use dt_common::error::Error;
use dt_common::meta::redis::redis_object::RedisString;

use super::rdb_reader::RdbReader;
use crate::extractor::redis::StreamReader;

const ZIP_STR_06B: u8 = 0x00;
const ZIP_STR_14B: u8 = 0x01;
const ZIP_STR_32B: u8 = 0x02;

const ZIP_INT_04B: u8 = 0x0f;

const ZIP_INT_08B: u8 = 0xfe;
const ZIP_INT_16B: u8 = 0xc0;
const ZIP_INT_24B: u8 = 0xf0;
const ZIP_INT_32B: u8 = 0xd0;
const ZIP_INT_64B: u8 = 0xe0;

pub(crate) struct ZipList {
    reader: Cursor<Vec<u8>>,
    remaining: Option<u16>,
}

impl ZipList {
    pub(crate) async fn read(reader: &mut RdbReader<'_>) -> anyhow::Result<Self> {
        let mut reader = Cursor::new(reader.read_string().await?.bytes);
        reader.set_position(8);
        let count = reader.read_u16::<LittleEndian>()?;
        // 0xffff means the count is unknown. Only 0xff at an entry boundary ends the ziplist.
        Ok(Self {
            reader,
            remaining: (count != u16::MAX).then_some(count),
        })
    }

    pub(crate) async fn next_elem(&mut self) -> anyhow::Result<Option<RedisString>> {
        let prev_len = self.reader.read_u8()?;
        let is_end = prev_len == 0xff;
        if let Some(remaining) = &mut self.remaining {
            if (*remaining == 0) != is_end {
                bail!(Error::RedisRdbError(
                    "ziplist end marker does not match declared count".into()
                ));
            }
            *remaining = remaining.saturating_sub(1);
        }
        if is_end {
            if self.reader.position() != self.reader.get_ref().len() as u64 {
                bail!(Error::RedisRdbError(
                    "trailing data after ziplist end marker".into()
                ));
            }
            return Ok(None);
        }
        Self::read_zip_list_entry(&mut self.reader, prev_len)
            .await
            .map(Some)
    }

    async fn read_zip_list_entry(
        reader: &mut Cursor<Vec<u8>>,
        prev_len: u8,
    ) -> anyhow::Result<RedisString> {
        if prev_len == 0xFE {
            let _prevlen = reader.read_u32::<LittleEndian>()?;
        }

        // read encoding
        let first_byte = reader.read_u8()?;
        let first_2_bits = (first_byte & 0xc0) >> 6; // first 2 bits of encoding
        match first_2_bits {
            ZIP_STR_06B => {
                let length = (first_byte & 0x3f) as usize; // 0x3f = 00111111
                let buf = reader.read_bytes(length).await?;
                return Ok(RedisString::from(buf));
            }

            ZIP_STR_14B => {
                let second_byte = reader.read_u8()?;
                let length = (((first_byte & 0x3f) as u16) << 8) | second_byte as u16;
                let buf = reader.read_bytes(length as usize).await?;
                return Ok(RedisString::from(buf));
            }

            ZIP_STR_32B => {
                let mut buf = reader.read_bytes(4).await?;
                let length = BigEndian::read_u32(&buf);
                buf = reader.read_bytes(length as usize).await?;
                return Ok(RedisString::from(buf));
            }

            _ => {}
        }

        match first_byte {
            ZIP_INT_08B => {
                let v = reader.read_i8()?;
                return Ok(RedisString::from(v.to_string()));
            }

            ZIP_INT_16B => {
                let v = reader.read_i16::<LittleEndian>()?;
                return Ok(RedisString::from(v.to_string()));
            }

            ZIP_INT_24B => {
                let v = reader.read_i24::<LittleEndian>()?;
                return Ok(RedisString::from(v.to_string()));
            }

            ZIP_INT_32B => {
                let v = reader.read_i32::<LittleEndian>()?;
                return Ok(RedisString::from(v.to_string()));
            }

            ZIP_INT_64B => {
                let v = reader.read_i64::<LittleEndian>()?;
                return Ok(RedisString::from(v.to_string()));
            }

            _ => {}
        }

        if first_byte >> 4 == ZIP_INT_04B {
            let v = (first_byte & 0x0f) as i8 - 1;
            if v < 0 || v > 12 {
                bail! {Error::RedisRdbError(format!(
                    "invalid zipInt04B encoding: {}",
                    v
                ))}
            }
            return Ok(RedisString::from(v.to_string()));
        }

        bail! {Error::RedisRdbError(format!(
            "invalid encoding: {}",
            first_byte
        ))}
    }
}
