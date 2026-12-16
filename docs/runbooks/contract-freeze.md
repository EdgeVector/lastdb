# Review and accept the alpha contract

The proposed baseline covers App 6, Owner 2, Cloud 5, relay 5 and homes with
writer and minimum reader 40. Use the exact source revision for every decision.
Two development builds with the same API number can predate different fixes.
The pre-freeze parent is recorded in [freeze.toml](../../contracts/freeze.toml).

## Before accepting the change

1. Review the candidate commit against that parent. A change to main requires
   a fresh review of the parent, regenerated contracts and another CI run.
   Keep production, distribution and invitations on hold. A main merge can
   start SDK publication automatically.
2. On that commit, require the generated documents to match the Rust emitters.
   Review the API surface, signed label and byte checks, schema identities,
   generated clients, home manifest and CLI definitions. Require the normal
   merge checks including valid benchmark results and uploaded artifacts.
3. In `ci-required.yml`, inspect both the workspace clients and the separately
   released Rust and TypeScript clients on the candidate node. Check the exact
   client versions and node SHA in the summary. The original 7.8.0 clients
   exercise existing operations. They predate the correction for unfamiliar
   error details. Keep new detail kinds off paths used by those clients.
4. In `log-sync-proofs.yml`, check the upgrade, restore, sharing, unknown
   label and newer-entry operations on the reference relay. An older reader
   must retain data it cannot apply, stop at the affected position, refuse
   unsafe writes and resume without gaps once upgraded. Compare the restored
   state and confirm the cleanup of temporary homes.
5. Verify the matching registry contract, Cloud request replay and legacy
   routes in their own reviews. Require an approved production rehearsal with
   disposable data and verified cleanup before admitting users. Keep the
   stable channel and existing user homes unchanged throughout review.

## Record the accepted boundary

Only the release owner can authorize acceptance and publication. The first
main commit introducing the marker is the baseline. Record the full commit,
CI links and SDK versions in the release decision. Retrieve that commit with
`git log --first-parent --diff-filter=A --format=%H origin/main -- contracts/freeze.toml`.
There must be exactly one result. Keep its parent and marker intact.

For every later change CI compares the candidate with both that commit and
the immediate base. This protects additions made after the freeze. A new
optional reply field may be ignored. Requests remain strict. Use an advertised
feature before sending new input. Reject malformed known variants, and use
the documented fallback for an unfamiliar variant. Preserve signed bytes,
stored meanings and the minimum reader. Raising a writer version requires
evidence that an older reader can safely open what the newer writer stores.

## Before inviting developers

After approval, follow the [SDK release procedure](app-sdk-release.md).
Verify the corrected packages independently in both registries before
advancing starter, example and app pins. Keep the original client lane.
Run the corrected released clients against a later node that actually sends
an additional reply member and an unfamiliar detail. Confirm the client can
still handle the error by code. Record which changes were observed. Ordinary
successful calls alone cannot establish this.

Qualify each app with the signed catalog, matching manifest, dependency locks,
fresh install, upgrade and uninstall on disposable homes. Check earlier
catalogs still resolve. Stop on missing evidence, any lost or duplicated
write, an unexpected refusal, incompatible restore or incomplete cleanup.
Resolve the discrepancy and repeat the affected operation before approval.
