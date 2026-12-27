import Foundation
import LastDBUniFFI

extension LastDBNode {
    /// Write one record. Returns its revision.
    public func putRecord(_ write: RecordWrite) throws -> String {
        try node.putRecord(write: write)
    }

    /// Write one `Encodable` record as JSON fields (complete replacement, no merge).
    public func putRecord<T: Encodable>(
        database: String,
        schema: String,
        hash: String,
        range: String? = nil,
        record: T,
        file: AttachedBytes? = nil,
        inlineFile: AttachedBytes? = nil,
        encoder: JSONEncoder = JSONEncoder()
    ) throws -> String {
        let data = try encoder.encode(record)
        guard let json = String(data: data, encoding: .utf8) else {
            throw LastDBError.storage("Encodable record did not produce UTF-8 JSON")
        }
        let write = RecordWrite(
            database: database,
            schema: schema,
            hash: hash,
            range: range,
            recordJson: json,
            file: file,
            inlineFile: inlineFile
        )
        return try node.putRecord(write: write)
    }

    public func getRecord(
        database: String,
        schema: String,
        hash: String,
        range: String? = nil
    ) throws -> StoredRecord? {
        try node.getRecord(database: database, schema: schema, hash: hash, range: range)
    }

    /// Fetch and decode a record's JSON fields as `T`.
    public func getRecord<T: Decodable>(
        database: String,
        schema: String,
        hash: String,
        range: String? = nil,
        as type: T.Type = T.self,
        decoder: JSONDecoder = JSONDecoder()
    ) throws -> (StoredRecord, T)? {
        guard let stored = try node.getRecord(
            database: database,
            schema: schema,
            hash: hash,
            range: range
        ) else {
            return nil
        }
        guard let data = stored.recordJson.data(using: .utf8) else {
            throw LastDBError.storage("record_json was not UTF-8")
        }
        let value = try decoder.decode(type, from: data)
        return (stored, value)
    }

    public func deleteRecord(
        database: String,
        schema: String,
        hash: String,
        range: String? = nil
    ) throws -> Bool {
        try node.deleteRecord(database: database, schema: schema, hash: hash, range: range)
    }

    public func listRecords(database: String, schema: String) throws -> [RecordAddress] {
        try node.listRecords(database: database, schema: schema)
    }

    public func readOriginal(
        database: String,
        schema: String,
        hash: String,
        range: String? = nil
    ) throws -> Data {
        try node.readOriginal(database: database, schema: schema, hash: hash, range: range)
    }

    public func readInline(
        database: String,
        schema: String,
        hash: String,
        range: String? = nil
    ) throws -> Data? {
        try node.readInline(database: database, schema: schema, hash: hash, range: range)
    }

    // MARK: Async

    public func putRecord(_ write: RecordWrite) async throws -> String {
        let node = self.node
        return try await Task.detached(priority: .userInitiated) {
            try node.putRecord(write: write)
        }.value
    }

    public func getRecord(
        database: String,
        schema: String,
        hash: String,
        range: String? = nil
    ) async throws -> StoredRecord? {
        let node = self.node
        return try await Task.detached(priority: .userInitiated) {
            try node.getRecord(database: database, schema: schema, hash: hash, range: range)
        }.value
    }

    public func putRecord<T: Encodable & Sendable>(
        database: String,
        schema: String,
        hash: String,
        range: String? = nil,
        record: T,
        file: AttachedBytes? = nil,
        inlineFile: AttachedBytes? = nil
    ) async throws -> String {
        let node = self.node
        return try await Task.detached(priority: .userInitiated) {
            let data = try JSONEncoder().encode(record)
            guard let json = String(data: data, encoding: .utf8) else {
                throw LastDBError.storage("Encodable record did not produce UTF-8 JSON")
            }
            let write = RecordWrite(
                database: database,
                schema: schema,
                hash: hash,
                range: range,
                recordJson: json,
                file: file,
                inlineFile: inlineFile
            )
            return try node.putRecord(write: write)
        }.value
    }

    public func getRecord<T: Decodable & Sendable>(
        database: String,
        schema: String,
        hash: String,
        range: String? = nil,
        as type: T.Type = T.self
    ) async throws -> (StoredRecord, T)? {
        let node = self.node
        return try await Task.detached(priority: .userInitiated) {
            guard let stored = try node.getRecord(
                database: database,
                schema: schema,
                hash: hash,
                range: range
            ) else {
                return nil
            }
            guard let data = stored.recordJson.data(using: .utf8) else {
                throw LastDBError.storage("record_json was not UTF-8")
            }
            let value = try JSONDecoder().decode(type, from: data)
            return (stored, value)
        }.value
    }
}
