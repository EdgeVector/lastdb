//! Log-entry reading and delivery cursor parsing for [`Store`].

use std::io::ErrorKind;

use relay_protocol::{error_fields, LogReadRequest};
use tokio::fs;

use crate::error::{ApiError, ApiResult};
use crate::segment::StoredLogItem;
use crate::store::{is_hex64, require_hex64, EntryKey, Store, MAX_BATCH};

impl Store {
    /// Read a device chain from `from_seq`, returning stored log items.
    pub(crate) async fn read_entries(
        &self,
        database_id: &str,
        node_key: &str,
        device_id: &str,
        from_seq: u64,
        limit: usize,
    ) -> ApiResult<(Vec<StoredLogItem>, Option<String>)> {
        require_hex64(device_id, error_fields::ENTRIES_DEVICE_ID)?;
        let limit = limit.clamp(1, MAX_BATCH);
        let mut seq = from_seq.max(1);
        if seq <= self.heads.floor(database_id, node_key, device_id) {
            return Err(ApiError::trimmed(error_fields::FROM_SEQ));
        }
        let entries = self
            .read_stream(database_id, node_key, device_id, &mut seq, limit)
            .await?;
        if entries.is_empty() && seq <= self.heads.floor(database_id, node_key, device_id) {
            return Err(ApiError::trimmed(error_fields::FROM_SEQ));
        }
        let cursor = if entries.len() == limit {
            Some(format!("d:{node_key}:{device_id}:{seq}"))
        } else {
            None
        };
        Ok((entries, cursor))
    }

    /// Read the items of one stream from `seq` on without a gap, at most `limit` of them, and
    /// move `seq` past the last one. An item is an entry or a segment; the first segment may
    /// start below `seq` when it holds `seq`.
    async fn read_stream(
        &self,
        database_id: &str,
        node_key: &str,
        device_id: &str,
        seq: &mut u64,
        limit: usize,
    ) -> ApiResult<Vec<StoredLogItem>> {
        let dir = self
            .root
            .join(format!("logs/{database_id}/{node_key}/{device_id}"));
        let path_at = |writer_seq: u64| {
            self.entry_path(&EntryKey {
                database_id: database_id.to_owned(),
                node_key: node_key.to_owned(),
                device_id: device_id.to_owned(),
                writer_seq,
            })
        };
        let mut items = Vec::new();
        // An inline entry is stored at its own seq and is read directly. Only a segment, stored at
        // its last seq, needs the listing of the stream, made at most once per page.
        let mut listed: Option<std::vec::IntoIter<u64>> = None;
        while items.len() < limit {
            let (key, bytes) = match fs::read(path_at(*seq)).await {
                Ok(bytes) => (*seq, bytes),
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    if listed.is_none() {
                        listed = Some(stored_keys(&dir, *seq).await?.into_iter());
                    }
                    let next = listed
                        .as_mut()
                        .and_then(|keys| keys.find(|key| *key >= *seq));
                    let Some(key) = next else { break };
                    match fs::read(path_at(key)).await {
                        Ok(bytes) => (key, bytes),
                        // A trim removed it after the listing.
                        Err(err) if err.kind() == ErrorKind::NotFound => break,
                        Err(_) => return Err(ApiError::unavailable(error_fields::DATA_DIR)),
                    }
                }
                Err(_) => return Err(ApiError::unavailable(error_fields::DATA_DIR)),
            };
            let item: StoredLogItem = serde_json::from_slice(&bytes)
                .map_err(|_| ApiError::invalid(error_fields::ENTRIES))?;
            let (first, last) = crate::segment::covers(key, &item);
            if first > *seq {
                break;
            }
            items.push(item);
            *seq = last + 1;
        }
        Ok(items)
    }

    /// Read every device under `writer_key`, ordered by device id then seq.
    ///
    /// Trimmed streams start after their `floor` (`relay-protocol.md`: an all-devices read
    /// returns the entries that are stored).
    pub(crate) async fn read_writer_entries(
        &self,
        database_id: &str,
        writer_key: &str,
        from_device: Option<&str>,
        from_seq: u64,
        limit: usize,
    ) -> ApiResult<(Vec<StoredLogItem>, Option<String>)> {
        require_hex64(writer_key, error_fields::WRITER_KEY)?;
        if let Some(device) = from_device {
            require_hex64(device, error_fields::CURSOR)?;
        }
        let limit = limit.clamp(1, MAX_BATCH);
        let devices = self.list_devices(database_id, writer_key).await?;
        let (start, mut resume_seq) = if let Some(device) = from_device {
            match devices.binary_search_by(|d| d.as_str().cmp(device)) {
                Ok(idx) => (idx, Some(from_seq.max(1))),
                Err(idx) => (idx, None),
            }
        } else {
            (0, Some(from_seq.max(1)))
        };
        let mut entries = Vec::new();
        for device_id in devices.iter().skip(start) {
            let floor = self.heads.floor(database_id, writer_key, device_id);
            let mut seq = resume_seq.take().unwrap_or(1).max(floor + 1).max(1);
            let want = limit - entries.len();
            let items = self
                .read_stream(database_id, writer_key, device_id, &mut seq, want)
                .await?;
            entries.extend(items);
            if entries.len() == limit {
                return Ok((entries, Some(format!("w:{writer_key}:{device_id}:{seq}"))));
            }
        }
        Ok((entries, None))
    }

    async fn list_devices(&self, database_id: &str, writer_key: &str) -> ApiResult<Vec<String>> {
        let dir = self.root.join(format!("logs/{database_id}/{writer_key}"));
        let mut rd = match fs::read_dir(&dir).await {
            Ok(rd) => rd,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(_) => return Err(ApiError::unavailable(error_fields::DATA_DIR)),
        };
        let mut devices = Vec::new();
        while let Some(ent) = rd
            .next_entry()
            .await
            .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?
        {
            if !ent
                .file_type()
                .await
                .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?
                .is_dir()
            {
                continue;
            }
            let name = ent.file_name().to_string_lossy().into_owned();
            if is_hex64(&name) {
                devices.push(name);
            }
        }
        devices.sort();
        Ok(devices)
    }
}

/// The keys of the items stored in a stream directory, at or above `min`, ascending. The key of
/// an entry is its sequence number and the key of a segment its last one, so the first key at or
/// above a sequence number is the item that holds it when one does.
pub(crate) async fn stored_keys(dir: &std::path::Path, min: u64) -> ApiResult<Vec<u64>> {
    let mut rd = match fs::read_dir(dir).await {
        Ok(rd) => rd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err(ApiError::unavailable(error_fields::DATA_DIR)),
    };
    let mut keys = Vec::new();
    while let Some(ent) = rd
        .next_entry()
        .await
        .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?
    {
        let key = ent
            .file_name()
            .to_str()
            .and_then(|name| name.strip_suffix(".json"))
            .and_then(|name| name.parse::<u64>().ok());
        if let Some(key) = key.filter(|key| *key >= min) {
            keys.push(key);
        }
    }
    keys.sort_unstable();
    Ok(keys)
}

pub(crate) enum ReadPosition {
    /// One device chain.
    Device {
        writer_key: String,
        device_id: String,
        from_seq: u64,
    },
    /// Every device under `writer_key`; cursor carries the device.
    Writer {
        writer_key: String,
        from_device: Option<String>,
        from_seq: u64,
    },
}

pub(crate) fn read_position(req: &LogReadRequest) -> ApiResult<ReadPosition> {
    if let Some(cursor) = req.cursor.as_deref() {
        if cursor.is_empty()
            || cursor.len() > relay_protocol::CURSOR_MAX_LEN
            || req.from_seq.is_some()
        {
            return Err(ApiError::invalid(error_fields::CURSOR));
        }
        let parsed = parse_cursor(cursor)?;
        if parsed.single_device == Some(false) && req.device_id.is_some() {
            return Err(ApiError::invalid(error_fields::CURSOR));
        }
        if let Some(req_writer) = req.writer_key.as_deref() {
            require_hex64(req_writer, error_fields::WRITER_KEY)?;
            if req_writer != parsed.writer_key {
                return Err(ApiError::invalid(error_fields::CURSOR));
            }
        }
        if let Some(req_device) = req.device_id.as_deref() {
            require_hex64(req_device, error_fields::DEVICE_ID)?;
            if req_device != parsed.device_id {
                return Err(ApiError::invalid(error_fields::CURSOR));
            }
        }
        let is_single = parsed.single_device.unwrap_or(req.device_id.is_some());
        return if is_single {
            Ok(ReadPosition::Device {
                writer_key: parsed.writer_key,
                device_id: parsed.device_id,
                from_seq: parsed.from_seq,
            })
        } else {
            Ok(ReadPosition::Writer {
                writer_key: parsed.writer_key,
                from_device: Some(parsed.device_id),
                from_seq: parsed.from_seq,
            })
        };
    }
    if req.from_seq == Some(0) {
        return Err(ApiError::invalid(error_fields::FROM_SEQ));
    }
    let writer_key = req
        .writer_key
        .clone()
        .ok_or_else(|| ApiError::invalid(error_fields::WRITER_KEY))?;
    require_hex64(&writer_key, error_fields::WRITER_KEY)?;
    let from_seq = req.from_seq.unwrap_or(1);
    if let Some(device_id) = req.device_id.as_deref() {
        require_hex64(device_id, error_fields::DEVICE_ID)?;
        Ok(ReadPosition::Device {
            writer_key,
            device_id: device_id.to_owned(),
            from_seq,
        })
    } else {
        Ok(ReadPosition::Writer {
            writer_key,
            from_device: None,
            from_seq,
        })
    }
}

struct ParsedCursor {
    single_device: Option<bool>,
    writer_key: String,
    device_id: String,
    from_seq: u64,
}

/// Parse an opaque delivery cursor (`d:writer:device:seq`, `w:writer:device:seq`, or `writer:device:seq`).
fn parse_cursor(cursor: &str) -> ApiResult<ParsedCursor> {
    let (single_device, rest) = if let Some(rest) = cursor.strip_prefix("d:") {
        (Some(true), rest)
    } else if let Some(rest) = cursor.strip_prefix("w:") {
        (Some(false), rest)
    } else {
        (None, cursor)
    };
    let parts: Vec<&str> = rest.splitn(3, ':').collect();
    if parts.len() != 3 {
        return Err(ApiError::invalid(error_fields::CURSOR));
    }
    let from_seq: u64 = parts[2]
        .parse()
        .map_err(|_| ApiError::invalid(error_fields::CURSOR))?;
    if from_seq < 1 {
        return Err(ApiError::invalid(error_fields::CURSOR));
    }
    require_hex64(parts[0], error_fields::CURSOR)?;
    require_hex64(parts[1], error_fields::CURSOR)?;
    Ok(ParsedCursor {
        single_device,
        writer_key: parts[0].to_owned(),
        device_id: parts[1].to_owned(),
        from_seq,
    })
}
