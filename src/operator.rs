//! Commands for operators. Permission checks and the audit live in SQL.

use postgres::{Client, Error};
use uuid::Uuid;

/// Return the oldest dead events, one printable line each.
pub fn dead_events(db: &mut Client) -> Result<Vec<String>, Error> {
    let rows = db.query(
        "SELECT id, stream, kind, failures, created_at::text, blocks_key, coalesce(last_error, '')
         FROM relaybox.dead_event ORDER BY created_at, id LIMIT 50",
        &[],
    )?;
    Ok(rows
        .iter()
        .map(|row| {
            format!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}",
                row.get::<_, Uuid>(0),
                // Producers choose these, so keep control characters off the terminal.
                row.get::<_, &str>(1).escape_debug(),
                row.get::<_, &str>(2).escape_debug(),
                row.get::<_, i32>(3),
                row.get::<_, &str>(4),
                row.get::<_, bool>(5),
                row.get::<_, &str>(6).escape_debug(),
            )
        })
        .collect())
}

/// Make one dead event deliverable again, recording who did it and why.
pub fn replay(db: &mut Client, id: Uuid, reason: &str, ticket: &str) -> Result<(), Error> {
    db.execute(
        "SELECT relaybox.replay($1, $2, $3)",
        &[&id, &reason, &ticket],
    )?;
    Ok(())
}

/// Replay up to `max` dead events, oldest first, optionally of one type. Either all
/// of them are replayed and audited, or none.
pub fn replay_dead(
    db: &mut Client,
    max: i32,
    kind: Option<&str>,
    reason: &str,
    ticket: &str,
) -> Result<Vec<Uuid>, Error> {
    let rows = db.query(
        "SELECT * FROM relaybox.replay_dead($1, $2, $3, $4)",
        &[&max, &kind, &reason, &ticket],
    )?;
    Ok(rows.iter().map(|row| row.get(0)).collect())
}

/// Delete events that were done more than `days` ago, one transaction per batch.
/// Calls `progress` with the running total.
pub fn purge(db: &mut Client, days: i32, mut progress: impl FnMut(i64)) -> Result<(), Error> {
    let mut total = 0;
    loop {
        let deleted: i64 = db
            .query_one(
                "SELECT relaybox.purge_done(make_interval(days => $1), 1000)",
                &[&days],
            )?
            .get(0);
        total += deleted;
        progress(total);
        if deleted == 0 {
            return Ok(());
        }
    }
}
