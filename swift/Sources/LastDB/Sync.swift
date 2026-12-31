import Foundation
import LastDBUniFFI

// Nothing syncs until the app calls `sync`. The app chooses when: it knows when someone is
// looking and when it is about to be suspended.
extension LastDB {
    /// Send what this device wrote and read what others wrote, in every database.
    ///
    /// Being offline does not throw. Each database reports its own outcome, how much is still
    /// unsent, and whether the time ran out before the work did. A database that is not in the
    /// report does not sync. Without a cloud connection, `sync` throws.
    public func sync(budget: Duration = .seconds(5)) throws -> SyncReport {
        try node.sync(budgetMs: budget.wholeMilliseconds)
    }

    /// Up to 500 records of `database` that changed after `after`. It reads this device only.
    ///
    /// Save `id` and `through`. Read everything again when `gap` is true or `id` is not the one
    /// you saved. While `through` is below `head`, ask again.
    public func changes(database: String, after: UInt64 = 0) throws -> ChangesPage {
        try node.changes(database: database, after: after)
    }

    /// What became of a write that returned `.pending`.
    public func writeStatus(database: String, mutationId: String) throws -> WriteState {
        try node.writeStatus(database: database, mutationId: mutationId)
    }

    public func sync(budget: Duration = .seconds(5)) async throws -> SyncReport {
        let node = self.node
        return try await onNodeThread { try node.sync(budgetMs: budget.wholeMilliseconds) }
    }

    public func changes(database: String, after: UInt64 = 0) async throws -> ChangesPage {
        let node = self.node
        return try await onNodeThread { try node.changes(database: database, after: after) }
    }

    public func writeStatus(database: String, mutationId: String) async throws -> WriteState {
        let node = self.node
        return try await onNodeThread {
            try node.writeStatus(database: database, mutationId: mutationId)
        }
    }
}

extension Duration {
    /// Never negative. A longer time than fits is the longest that does.
    fileprivate var wholeMilliseconds: UInt64 {
        let (seconds, attoseconds) = components
        guard seconds >= 0, attoseconds >= 0 else { return 0 }
        let (whole, overflow) = UInt64(seconds).multipliedReportingOverflow(by: 1000)
        return overflow ? .max : whole + UInt64(attoseconds / 1_000_000_000_000_000)
    }
}
