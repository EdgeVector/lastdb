# Direct discovery of snapshots and stream heads

A node does a signed whole-database `log.streams` listing when it first syncs.
The hosted relay checks the account, payment and read grant. A node that opts in
can receive a five-minute URL to read one private discovery file in R2. The URL
stays in memory, scoped to the relay, database, signer and device. Until it
expires the node can check R2 directly for changes, including for shared
databases. Older clients and relays continue using the signed listing.

Lambda writes the [index](../../contracts/relay_protocol/src/discovery.rs) when
the first reader requests it and refreshes it after appends. It publishes all
stream heads and the owner's latest signed snapshot in one conditional write.
The snapshot names the manifest and the position it covers on each stream.
For example, if it covers entry 50 and the stream now ends at 53, a restoring
node needs entries 51 through 53. Each new stream starts at 1. A writer's
pending proposals and a publisher's log retain their separate positions.

The index carries no download links. A node still requests authorized access to
the actual log segments, manifest and snapshot files. It verifies signatures,
digests and the chain before applying data. Snapshot publication, cleanup and
reset use the authoritative relay listing.

If a file is missing, malformed or behind a previously observed head, the node
uses the signed relay path. Concurrent publishers compare the object version
and refresh the listing on contention. A failed publication can delay discovery
until the next successful update or the end of the current URL's lifetime.
Renewal checks access again and reconciles the file with committed state.
Reset gives a recreated database a new object key.
