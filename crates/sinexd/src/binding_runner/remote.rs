//! Rounds over the inputs that wait for a service on the network. One such
//! round runs at a time, in a task and on a database connection of its own,
//! while the local rounds go on. It owns the readers it reads until it ends,
//! so no binding is ever read by both.
use super::{Bindings, Reads};
use crate::binding_reader::coverage::{self, Coverage};
use crate::binding_reader::{BindingReader, Rounds};
use crate::{Error, Result};
use sqlx::{Connection, PgConnection};
use tokio::task::{JoinError, JoinSet};

/// What remote rounds keep from one to the next.
#[derive(Default)]
struct Kept {
    conn: Option<PgConnection>,
    /// Its coverage is that of the bindings being read, and otherwise empty.
    rounds: Rounds,
}

struct Round {
    kept: Kept,
    readers: Vec<BindingReader>,
}

pub(super) struct RemoteReads {
    database: String,
    /// Not here while a round runs.
    kept: Option<Kept>,
    /// Dropping it stops the round.
    running: JoinSet<Round>,
}

impl RemoteReads {
    pub(super) fn new(database: String) -> Self {
        Self {
            database,
            kept: Some(Kept::default()),
            running: JoinSet::new(),
        }
    }

    /// Start a round over the remote readers of `bindings` unless one runs.
    /// Returns how many of its readers, the first ones, are local.
    pub(super) fn start(
        &mut self,
        reads: &Reads,
        bindings: &mut Bindings,
        coverage: &mut Coverage,
    ) -> usize {
        bindings.readers.sort_by_key(BindingReader::remote);
        let local = bindings.readers.partition_point(|reader| !reader.remote());
        if local < bindings.readers.len()
            && let Some(mut kept) = self.kept.take()
        {
            let readers = bindings.readers.split_off(local);
            bindings.away = readers
                .iter()
                .map(|reader| reader.binding.clone())
                .collect();
            kept.rounds.coverage.take(coverage, |binding| {
                bindings.away.iter().any(|away| away.name == binding)
            });
            let round = Round { kept, readers };
            self.running
                .spawn(round.read(reads.clone(), self.database.clone()));
        }
        local
    }

    /// Give the readers and coverage of a round that ended back. Returns
    /// whether one had. A round that panicked is reported as the failure of
    /// every binding it held, and the next plan reads those from what they
    /// committed.
    pub(super) async fn take_back(
        &mut self,
        conn: &mut PgConnection,
        host: &str,
        bindings: &mut Bindings,
        coverage: &mut Coverage,
    ) -> bool {
        let Some(ended) = self.running.try_join_next() else {
            return false;
        };
        let away = std::mem::take(&mut bindings.away);
        match ended {
            Ok(Round { mut kept, readers }) => {
                bindings.readers.extend(readers);
                coverage.take(&mut kept.rounds.coverage, |_| true);
                self.kept = Some(kept);
            }
            Err(error) => {
                bindings.say("remote", format!("sinexd: {}", stopped(&error)));
                match Coverage::stored(conn, host).await {
                    Ok(mut stored) => coverage.take(&mut stored, |binding| {
                        away.iter().any(|away| away.name == binding)
                    }),
                    Err(error) => {
                        bindings.say("remote", format!("sinexd: stored coverage: {error}"));
                    }
                }
                let at = sinex_model::Timestamp::now();
                for binding in &away {
                    coverage.observe(coverage::outcome(binding, at, &Err(stopped(&error))), None);
                }
                self.kept = Some(Kept::default());
            }
        }
        true
    }

    /// Wait for the running round and end the runs its rounds started.
    pub(super) async fn end(mut self) -> Result<()> {
        if let Some(ended) = self.running.join_next().await {
            self.kept = Some(ended.map_err(|error| stopped(&error))?.kept);
        }
        match self.kept {
            Some(Kept {
                conn: Some(mut conn),
                rounds,
            }) => rounds.end(&mut conn).await,
            _ => Ok(()),
        }
    }
}

fn stopped(error: &JoinError) -> Error {
    Error::internal(format!("the round reading remote inputs stopped: {error}"))
}

impl Round {
    async fn read(mut self, reads: Reads, database: String) -> Self {
        let kept = &mut self.kept;
        let open = match &mut kept.conn {
            Some(conn) => conn.ping().await.is_ok(),
            None => false,
        };
        if !open {
            kept.conn = match PgConnection::connect(&database).await {
                Ok(conn) => Some(conn),
                Err(error) => {
                    let error = Error::from(error);
                    for reader in &self.readers {
                        reads
                            .said
                            .outcome(&reads.status, &reader.binding.name, Some(&error));
                    }
                    None
                }
            };
        }
        if let Some(conn) = &mut kept.conn {
            let mut index = 0;
            while index < self.readers.len() {
                let reader = &mut self.readers[index];
                if let Err(error) = start_provider(conn, reader).await {
                    reads
                        .said
                        .outcome(&reads.status, &reader.binding.name, Some(&error));
                    kept.rounds.coverage.observe(
                        coverage::outcome(
                            &reader.binding,
                            sinex_model::Timestamp::now(),
                            &Err(error),
                        ),
                        None,
                    );
                    // Rediscover on the next plan. Never poll from the beginning.
                    self.readers.remove(index);
                } else {
                    index += 1;
                }
            }
            reads.round(conn, &mut kept.rounds, &mut self.readers).await;
        }
        self
    }
}

/// Keep network I/O off the local discovery and reading path.
pub(super) async fn start_provider(
    conn: &mut PgConnection,
    reader: &mut BindingReader,
) -> Result<()> {
    let Some(bytes) = reader.pending_provider else {
        return Ok(());
    };
    let stored = super::waiting_binding(&reader.binding)?;
    let cursor = reader
        .follow_from()
        .await?
        .ok_or_else(|| Error::internal("no provider position"))?;
    sinex_store::waiting_histories::hold(conn, &stored, bytes, Ok(cursor.clone())).await?;
    reader.start_from(Some(cursor));
    reader.pending_provider = None;
    Ok(())
}
