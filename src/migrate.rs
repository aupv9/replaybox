//! Applies the numbered files in `sql/` and records them in `relaybox.migration`.
//! The files stay usable with psql or another tool, so what is in the database counts
//! as applied whether it is recorded or not.

use std::{thread, time::Duration};

use postgres::{Client, error::SqlState};

use crate::describe;

const LOCK_ATTEMPTS: u32 = 12;
const MAX_LOCK_PAUSE: Duration = Duration::from_secs(30);

/// NULL as checksum means that the file was applied with another tool.
const JOURNAL: &str = "
    CREATE TABLE IF NOT EXISTS relaybox.migration (
      version    int PRIMARY KEY,
      checksum   text,
      applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    GRANT SELECT ON relaybox.migration TO PUBLIC;";

struct Migration {
    version: i32,
    sql: &'static str,
    kind: Kind,
}

enum Kind {
    /// A file from `BEGIN;` to `COMMIT;`, and an expression that is true once it was applied.
    Transaction(&'static str),
    /// A single `CREATE INDEX CONCURRENTLY` of this index, which allows no transaction.
    Index(&'static str),
}

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        sql: include_str!("../sql/001.sql"),
        kind: Kind::Transaction("to_regclass('relaybox.event') IS NOT NULL"),
    },
    Migration {
        version: 2,
        sql: include_str!("../sql/002.sql"),
        kind: Kind::Transaction("to_regclass('relaybox.replay_audit') IS NOT NULL"),
    },
    Migration {
        version: 3,
        sql: include_str!("../sql/003.sql"),
        kind: Kind::Transaction("to_regprocedure('relaybox.unpark_next()') IS NOT NULL"),
    },
    Migration {
        version: 4,
        sql: include_str!("../sql/004.sql"),
        kind: Kind::Transaction("to_regprocedure('relaybox.guard_final_state()') IS NOT NULL"),
    },
    Migration {
        version: 5,
        sql: include_str!("../sql/005.sql"),
        kind: Kind::Index("relaybox.event_completed"),
    },
    Migration {
        version: 6,
        sql: include_str!("../sql/006.sql"),
        kind: Kind::Transaction("to_regclass('relaybox.policy') IS NOT NULL"),
    },
    Migration {
        version: 7,
        sql: include_str!("../sql/007.sql"),
        kind: Kind::Index("relaybox.event_due"),
    },
];

pub enum Error {
    Database(postgres::Error),
    /// Nothing was changed.
    Refused(String),
    Failed {
        version: i32,
        error: postgres::Error,
    },
}

impl From<postgres::Error> for Error {
    fn from(error: postgres::Error) -> Self {
        Self::Database(error)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Self::Database(error) => f.write_str(&describe(error)),
            Self::Refused(reason) => f.write_str(reason),
            Self::Failed { version, error } => write!(
                f,
                "{} failed, run migrate again once this is fixed: {}",
                name(*version),
                describe(error)
            ),
        }
    }
}

pub struct Status {
    /// In the order in which they have to be applied.
    pub pending: Vec<i32>,
    /// The version of the schema, if it is one that this binary does not know.
    pub newer: Option<i32>,
    unrecorded: Vec<i32>,
    changed: Vec<i32>,
}

pub fn name(version: i32) -> String {
    format!("sql/{version:03}.sql")
}

/// Only reads, and any login that may use the schema can do that.
pub fn status(db: &mut Client) -> Result<Status, postgres::Error> {
    let recorded = if holds(db, "to_regclass('relaybox.migration') IS NOT NULL")? {
        db.query("SELECT version, checksum FROM relaybox.migration", &[])?
    } else {
        Vec::new()
    };
    let recorded: Vec<(i32, Option<String>)> = recorded
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();

    let mut status = Status {
        pending: Vec::new(),
        newer: recorded
            .iter()
            .map(|&(version, _)| version)
            .max()
            .filter(|&version| MIGRATIONS.iter().all(|known| known.version < version)),
        unrecorded: Vec::new(),
        changed: Vec::new(),
    };
    for migration in MIGRATIONS {
        let record = recorded.iter().find(|(v, _)| *v == migration.version);
        if let Some((version, checksum)) = record {
            if let Some(checksum) = checksum
                && *checksum != sha256(db, migration.sql)?
            {
                status.changed.push(*version);
            }
        } else if migration.kind.is_applied(db)? {
            status.unrecorded.push(migration.version);
        } else {
            status.pending.push(migration.version);
        }
    }
    Ok(status)
}

/// Apply everything that is pending. Several instances may do this at once.
pub fn run(db: &mut Client) -> Result<(), Error> {
    // Building an index can take long, whatever the login's default is. Waiting for old
    // transactions there blocks nobody, and the files that do block set a limit themselves.
    db.batch_execute("SET statement_timeout = 0; SET lock_timeout = 0")?;
    wait_for_turn(db)?;

    let status = status(db)?;
    if let Some(version) = status.newer {
        return Err(Error::Refused(format!(
            "the schema is at version {version}, which is newer than this binary; nothing was changed"
        )));
    }
    if let Some(&version) = status.changed.first() {
        return Err(Error::Refused(format!(
            "{} is not the file that was applied to this database; nothing was changed",
            name(version)
        )));
    }
    for version in status.unrecorded {
        db.batch_execute(JOURNAL)?;
        record(db, version, None)?;
        eprintln!("{} had been applied before", name(version));
    }
    for migration in MIGRATIONS {
        if status.pending.contains(&migration.version) {
            migration.apply(db).map_err(|error| Error::Failed {
                version: migration.version,
                error,
            })?;
            eprintln!("{} applied", name(migration.version));
        }
    }
    eprintln!("schema is up to date");
    Ok(())
}

/// The SQL of one file, or of all of them in order.
pub fn print(only: Option<i32>) -> Option<String> {
    let selected: Vec<_> = MIGRATIONS
        .iter()
        .filter(|migration| only.is_none_or(|version| version == migration.version))
        .map(|migration| format!("-- relaybox {}\n{}", name(migration.version), migration.sql))
        .collect();
    (!selected.is_empty()).then(|| selected.join("\n"))
}

/// Held until the connection ends. Polls, because a statement that waits for the lock
/// keeps a snapshot, and CREATE INDEX CONCURRENTLY waits for all older snapshots.
fn wait_for_turn(db: &mut Client) -> Result<(), postgres::Error> {
    let mut waiting = false;
    // Two arguments, because enqueue() uses the locks with one.
    while !holds(
        db,
        "pg_try_advisory_lock(hashtext('relaybox'), hashtext('migration'))",
    )? {
        if !waiting {
            eprintln!("waiting for another migration to finish");
            waiting = true;
        }
        thread::sleep(Duration::from_millis(500));
    }
    Ok(())
}

fn holds(db: &mut Client, expression: &str) -> Result<bool, postgres::Error> {
    Ok(db.query_one(&format!("SELECT {expression}"), &[])?.get(0))
}

fn sha256(db: &mut Client, sql: &str) -> Result<String, postgres::Error> {
    let query = "SELECT encode(sha256(convert_to($1, 'UTF8')), 'hex')";
    Ok(db.query_one(query, &[&sql])?.get(0))
}

fn record(db: &mut Client, version: i32, checksum: Option<String>) -> Result<(), postgres::Error> {
    db.execute(
        "INSERT INTO relaybox.migration (version, checksum) VALUES ($1, $2)",
        &[&version, &checksum],
    )?;
    Ok(())
}

impl Kind {
    fn is_applied(&self, db: &mut Client) -> Result<bool, postgres::Error> {
        match self {
            Self::Transaction(expression) => holds(db, expression),
            Self::Index(index) => holds(
                db,
                &format!(
                    "coalesce((SELECT indisvalid FROM pg_index
                               WHERE indexrelid = to_regclass('{index}')), false)"
                ),
            ),
        }
    }
}

impl Migration {
    fn apply(&self, db: &mut Client) -> Result<(), postgres::Error> {
        let checksum = sha256(db, self.sql)?;
        if let Kind::Index(index) = self.kind {
            // An interrupted build leaves an index that slows writes and serves no query.
            db.batch_execute(&format!("DROP INDEX CONCURRENTLY IF EXISTS {index}"))?;
            db.batch_execute(self.sql)?;
            db.batch_execute(JOURNAL)?;
            return record(db, self.version, Some(checksum));
        }
        let mut attempt = 1;
        loop {
            match self.in_transaction(db, &checksum) {
                Err(error)
                    if error.code() == Some(&SqlState::LOCK_NOT_AVAILABLE)
                        && attempt < LOCK_ATTEMPTS =>
                {
                    // Producers that queued behind this attempt get through meanwhile.
                    let pause = Duration::from_secs(1 << attempt).min(MAX_LOCK_PAUSE);
                    eprintln!(
                        "{}: a long transaction holds the table, trying again in {}s",
                        name(self.version),
                        pause.as_secs()
                    );
                    thread::sleep(pause);
                    attempt += 1;
                }
                result => return result,
            }
        }
    }

    /// Record the file in its own transaction, so that neither exists without the other.
    fn in_transaction(&self, db: &mut Client, checksum: &str) -> Result<(), postgres::Error> {
        let applied = db
            .batch_execute(self.without_commit())
            .and_then(|()| db.batch_execute(JOURNAL))
            .and_then(|()| record(db, self.version, Some(checksum.to_owned())))
            .and_then(|()| db.batch_execute("COMMIT"));
        if applied.is_err() {
            // On a lost connection the server does this itself.
            let _ = db.batch_execute("ROLLBACK");
        }
        applied
    }

    fn without_commit(&self) -> &'static str {
        self.sql
            .trim_end()
            .strip_suffix("COMMIT;")
            .expect("checked by a test")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_file_is_embedded_and_can_be_applied() {
        let mut files: Vec<_> = std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/sql"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|file| file.starts_with(|first: char| first.is_ascii_digit()))
            .collect();
        files.sort();
        assert_eq!(files.len(), MIGRATIONS.len());
        for (index, (migration, file)) in MIGRATIONS.iter().zip(files).enumerate() {
            assert_eq!(migration.version, index as i32 + 1);
            assert_eq!(name(migration.version), format!("sql/{file}"));
            let statements: Vec<_> = migration
                .sql
                .lines()
                .filter(|line| !line.starts_with("--"))
                .collect();
            match migration.kind {
                Kind::Transaction(_) => {
                    assert_eq!(statements[0], "BEGIN;", "{file}");
                    assert_eq!(statements.last(), Some(&"COMMIT;"), "{file}");
                    assert_eq!(migration.sql.matches("COMMIT;").count(), 1, "{file}");
                }
                Kind::Index(index) => {
                    let (_, index) = index.split_once('.').unwrap();
                    let start = format!("CREATE INDEX CONCURRENTLY {index} ON relaybox.");
                    assert!(statements[0].starts_with(&start), "{file}");
                    assert_eq!(migration.sql.matches(';').count(), 1, "{file}");
                }
            }
        }
    }
}
