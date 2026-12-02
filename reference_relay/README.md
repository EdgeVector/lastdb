# LastDB-backed relay spike

Run the reference relay with `--lastdb-log-socket PATH` to use the private socket of a dedicated LastDB node for the relay's log. The relay still speaks `/relay/v1` on loopback. Provision `relay-spike/LogItem` as a HashRange schema with String range keys and String fields `value` and `file_sha256` in the backing node's personal database. Use fresh, separately owned homes for the relay and its backing node. The spike's CI workflow provisions these homes and runs the same product operations on loopback.

The hash is the relay database, writer and device. The range is the padded sequence number, with zero reserved for the trim floor. A conditional LastDB batch advances that floor, retains any signed grant rows, and deletes the covered log rows together. The relay rebuilds its heads and verified grants on startup. Files and large signed envelopes live in the relay's data directory. Preserve it alongside the backing node's home when recovering the relay.

This spike runs one active relay. The local data directory and LastDB home are both required to recover it. An ambiguous LastDB write puts the relay log out of service until restart, when it rebuilds from committed rows. Local relay blobs and the log share the reference server's existing signed-request and admission paths. Run this experiment with generated data and its loopback CI workflow.
