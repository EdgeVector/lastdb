# Offline invitation proposal withdrawn

Date: 2026-12-04. Status: **superseded; do not implement**.

The offline invitation direction was withdrawn to preserve the protections
against an untrusted cloud relay and keep ordinary publisher-signed grants.
The replacement is [publisher-online invitations](publisher-online-invites.md),
which retains one-click sharing in People and VectorPlace.

The publisher device that created an invite must be online to accept its
recipient and sign the named grant. LastDB Cloud carries encrypted requests and
responses; it has no first-claim, admission-time or membership authority.
There is no delegated invitation admission proof or `invite_accept` entry.

The withdrawn draft is retained in [PR 2238](https://github.com/EdgeVector/lastdb/pull/2238)
and [its immutable source](https://github.com/EdgeVector/lastdb/blob/1cefe34af5f1784d569ae9097c31090d444a6547/docs/designs/offline-single-use-invites.md)
as history. It was never implemented or deployed.
