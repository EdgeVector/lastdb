import Foundation

/// Run one blocking node call on a thread of its own.
///
/// The node reads and writes on the stack of its caller and needs far more of it than a task or
/// a dispatch queue has.
func onNodeThread<T>(_ work: @escaping () throws -> T) async throws -> T {
    try await withCheckedThrowingContinuation { continuation in
        let thread = Thread { continuation.resume(with: Result(catching: work)) }
        thread.name = "lastdb-node"
        thread.stackSize = 64 * 1024 * 1024
        thread.qualityOfService = .userInitiated
        thread.start()
    }
}
