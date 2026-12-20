//! Mark only the owner's exact, independently verified missing attachment.
//! Losing the race to any record edit invalidates the old cut.

use super::{attachment_read, attachment_repair::RECUT, Ctx};
use fold_db::schema::types::FileWrite;
use fold_db::storage::disk_pack::snapshot::{DatabaseSnapshot, LiveFileRef};

fn catalog(ctx: &Ctx<'_>) -> Result<Vec<String>, String> {
    let schemas = ctx
        .store
        .schema_manager()
        .get_schemas()
        .map_err(|e| e.to_string())?;
    Ok(schemas.into_keys().collect())
}

pub(super) fn schema(ctx: &Ctx<'_>, item: &LiveFileRef) -> Result<String, String> {
    resolve(&catalog(ctx)?, item).map(str::to_owned)
}

fn resolve<'a>(schemas: &'a [String], item: &LiveFileRef) -> Result<&'a str, String> {
    let mut names = schemas.iter().filter(|name| item.belongs_to(name));
    let name = names
        .next()
        .ok_or("the file's schema changed during backup")?;
    if names.next().is_some() {
        return Err("ambiguous record address during backup".into());
    }
    Ok(name)
}

pub(super) async fn mark(ctx: &Ctx<'_>, item: &LiveFileRef) -> Result<bool, String> {
    let name = schema(ctx, item)?;
    commit(ctx, &name, item, None).await
}

pub(super) fn protect_repair(ctx: &Ctx<'_>) -> Result<(), String> {
    let data = crate::host::owned::Tables::data_dir(&ctx.host.home, &ctx.database_id);
    fold_db::storage::disk_pack::require_repaired_file_reader(&data).map_err(|e| e.to_string())
}

async fn commit(
    ctx: &Ctx<'_>,
    name: &str,
    item: &LiveFileRef,
    repair: Option<FileWrite>,
) -> Result<bool, String> {
    if !ctx.may(mutation_log::Operation::DepositSegment) {
        return Err("only the owner can mark an attachment missing".into());
    }
    let Some(Ok(database)) = ctx.host.databases.find(&ctx.database_id) else {
        return Ok(false);
    };
    if !std::sync::Arc::ptr_eq(&ctx.store, &database.store)
        || !ctx.host.databases.is_serving(&database)
    {
        return Ok(false);
    }
    if repair.is_some() {
        protect_repair(ctx)?;
    }
    ctx.store
        .mutation_manager()
        .update_attachment_availability(name, item, repair)
        .await
        .map_err(|e| format!("cannot update attachment availability: {e}"))
}

/// Recutting the initial snapshot replaces the queue with the captured
/// content. Put the notifications just after that cut. Each successful
/// commit advances the stored revision, so a restart of the same frozen
/// cut cannot append the same notice a second time.
pub(super) async fn announce_first(ctx: &Ctx<'_>, cut: &DatabaseSnapshot) -> Result<(), String> {
    let missing = cut.initial_missing()?;
    if missing.is_empty() {
        return Ok(());
    }
    let names = catalog(ctx)?;
    for item in missing {
        let name = resolve(&names, &item)?;
        commit(ctx, name, &item, None).await?;
    }
    Ok(())
}

/// A different owner device may have the exact bytes that were missing
/// at the last snapshot. A marked read only checks local sources, including
/// the encrypted cache. Reissue a link in place whenever one still exists.
pub(super) async fn repair(ctx: &Ctx<'_>, cut: &DatabaseSnapshot) -> Result<(), String> {
    if !ctx.may(mutation_log::Operation::DepositSegment) {
        return Ok(());
    }
    let mut recut = false;
    let missing = cut.missing_file_refs()?;
    if missing.is_empty() {
        return Ok(());
    }
    let names = catalog(ctx)?;
    for item in missing {
        let name = resolve(&names, &item)?;
        let Some((marker, plain, original)) = attachment_read::read_attachment(
            ctx.host,
            &ctx.database_id,
            &ctx.store,
            name,
            &item.key,
            Some(&item.marker),
            true,
        )
        .await?
        else {
            continue;
        };
        let plain = zeroize::Zeroizing::new(plain);
        let records = ctx.store.db_ops().records();
        let write = match original {
            Some(path) => {
                records
                    .reference_local_file(&path, marker.name, marker.media_type)
                    .await
            }
            None => records.seal_record_file(&plain, marker.name, marker.media_type),
        }
        .map_err(|_| "cannot prepare the recovered attachment")?;
        drop(plain);
        commit(ctx, name, &item, Some(write)).await?;
        recut = true;
    }
    if recut {
        return Err(RECUT.into());
    }
    Ok(())
}
