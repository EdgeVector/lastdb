//! Side effects of accepting an entry into [`VerifiedHistory`].

use crate::entry::{DataBody, EntryHeader, SignedEntry};
use crate::ids::EntryHash;
use crate::payload::{decode_record_payload, MaterializedRecord, RecordPosition};

use super::write_meta::WriteMeta;
use super::VerifiedHistory;

impl VerifiedHistory {
    pub(super) fn apply_effects(
        &mut self,
        entry: &SignedEntry,
        hash: EntryHash,
        position: RecordPosition,
        is_publisher: bool,
    ) {
        match entry {
            SignedEntry::Data { header, body } => {
                self.apply_data_effect(header, body, hash, position, is_publisher);
            }
            SignedEntry::Schema { header, body } => {
                let Some((namespace, definition)) = self.open_schema(header, body) else {
                    return;
                };
                self.apply_schema_effect(
                    &crate::entry::SchemaBody {
                        namespace,
                        definition,
                    },
                    hash,
                    position,
                );
            }
            SignedEntry::Heads { body, .. }
                if self
                    .publisher_heads_position
                    .is_none_or(|held| position.beats(held)) =>
            {
                self.publisher_heads_position = Some(position);
                self.publisher_heads = body.publisher_heads.clone();
            }
            SignedEntry::Relays { body, .. }
                if self.relays_position.is_none_or(|held| position.beats(held)) =>
            {
                self.relays_position = Some(position);
                self.relays = body.relays.iter().map(|r| r.url.clone()).collect();
            }
            _ => {}
        }
    }

    fn apply_schema_effect(
        &mut self,
        body: &crate::entry::SchemaBody,
        hash: EntryHash,
        position: RecordPosition,
    ) {
        let namespace = body.namespace.clone();
        if !schema_matches_namespace(&namespace, &body.definition) {
            return;
        }
        let decls = self.schema_decls.entry(namespace.clone()).or_default();
        decls.insert(
            super::write_meta::pos_key(position),
            super::SchemaDecl {
                pos: position,
                entry: hash,
                bytes: body.definition.clone(),
            },
        );
        let Some(winner) = decls.values().next_back() else {
            return;
        };
        let (win_pos, win_hash) = (winner.pos, winner.entry);
        let next_def = crate::schema_merge::fold_schema_declarations(
            decls.values().rev().map(|decl| decl.bytes.as_slice()),
        )
        .unwrap_or_default();
        self.schema_positions
            .insert(namespace.clone(), (win_pos, win_hash));
        self.schemas.insert(namespace, next_def);
    }

    fn apply_data_effect(
        &mut self,
        header: &EntryHeader,
        body: &DataBody,
        hash: EntryHash,
        position: RecordPosition,
        is_publisher: bool,
    ) {
        // Proposals count as content only after publisher incorporation.
        let Some((author, namespace, decoded)) = self.decoded_direct(header, body, is_publisher)
        else {
            if is_publisher
                && body.stream == crate::kinds::StreamKind::Direct
                && body.namespace == crate::SEALED_NAMESPACE
                && body.file.is_none()
                && body.incorporated_from.is_none()
            {
                if let Some((namespace, definition)) = self
                    .opener
                    .as_deref()
                    .and_then(|opener| opener.open_schema(header, &body.payload))
                {
                    self.apply_schema_effect(
                        &crate::entry::SchemaBody {
                            namespace,
                            definition,
                        },
                        hash,
                        position,
                    );
                }
            }
            return;
        };
        let key = (namespace, decoded.record_key);
        self.record_write_meta(
            &key,
            WriteMeta {
                position,
                author,
                tombstone: decoded.value.is_empty(),
            },
        );
        let write = MaterializedRecord {
            position,
            author,
            entry: hash,
            creator: author,
            creator_position: position,
            value: decoded.value,
        };
        self.merge_write(key, write);
    }

    /// Merge one whole-record write by payload.
    pub(crate) fn merge_data(
        &mut self,
        namespace: &str,
        payload: &[u8],
        position: RecordPosition,
        author: crate::ids::NodeKey,
        entry: EntryHash,
    ) {
        let Ok(decoded) = decode_record_payload(payload) else {
            return;
        };
        let key = (namespace.to_owned(), decoded.record_key);
        self.record_write_meta(
            &key,
            WriteMeta {
                position,
                author,
                tombstone: decoded.value.is_empty(),
            },
        );
        let write = MaterializedRecord {
            position,
            author,
            entry,
            creator: author,
            creator_position: position,
            value: decoded.value,
        };
        self.merge_write(key, write);
    }

    /// Merge one whole-record write: the higher position wins.
    pub(crate) fn merge_write(&mut self, key: (String, String), write: MaterializedRecord) {
        let position = write.position;
        let (creator, creator_position) = self
            .active_creator(&key)
            .unwrap_or((write.author, position));
        match self.records.get_mut(&key) {
            Some(existing) if !position.beats(existing.position) => {
                existing.creator = creator;
                existing.creator_position = creator_position;
            }
            _ => {
                self.records.insert(
                    key,
                    MaterializedRecord {
                        creator,
                        creator_position,
                        ..write
                    },
                );
            }
        }
    }
}

fn schema_matches_namespace(namespace: &str, bytes: &[u8]) -> bool {
    let Some(crate::json_val::JsonVal::Object(obj)) = crate::json_val::parse_json(bytes) else {
        return false;
    };
    matches!(obj.get("name"), Some(crate::json_val::JsonVal::Str(name)) if name == namespace)
}
