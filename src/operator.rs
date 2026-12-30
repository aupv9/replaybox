//! Commands for operators. Permission checks and the audit live in `sql/002.sql`.

use postgres::{Client, Error};
use uuid::Uuid;

/// Return the oldest dead events, one printable line each.
pub fn dead_events(db: &mut Client) -> Result<Vec<String>, Error> {
    let rows = db.query(
        "SELECT id, stream, kind, failures, created_at::text
         FROM relaybox.dead_event ORDER BY created_at, id LIMIT 50",
        &[],
    )?;
    Ok(rows
        .iter()
        .map(|row| {
            format!(
                "{}\t{}\t{}\t{}\t{}",
                row.get::<_, Uuid>(0),
                // Producers choose these, so keep control characters off the terminal.
                row.get::<_, &str>(1).escape_debug(),
                row.get::<_, &str>(2).escape_debug(),
                row.get::<_, i32>(3),
                row.get::<_, &str>(4),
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
