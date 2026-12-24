//! Single writer. A returned cursor follows sync_all. On restart an external
//! owner supplies the last acknowledged cursor and independent inventory.
//! A torn tail blocks recovery, including when the prefix was acknowledged.
//! Private files are never reconstructed from management snapshots.
use loom_core::deployment::record::observation::{GrantObservation, Observation, Registration};
use loom_core::deployment::{
    Reject, Status,
    record::{Action, Instance, Inventory, Owner, Record, checksum},
};
use loom_core::deployment::{Stage, StageExit, record::Nomination, replicas::Comparison};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Write},
    path::Path,
};

const LIMIT: u64 = 16 * 1024 * 1024;
const LINE: usize = 32 * 1024;

#[derive(Debug)]
pub enum Error {
    Storage(io::Error),
    Conflict,
    Invalid,
    Limit,
    Rejected(Reject),
}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Self::Storage(value)
    }
}
impl From<Reject> for Error {
    fn from(value: Reject) -> Self {
        Self::Rejected(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub sequence: u64,
    pub digest: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Data {
    Start(Inventory),
    Change(Record),
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    sequence: u64,
    previous: String,
    data: Data,
    digest: String,
}

fn digest(sequence: u64, previous: &str, data: &Data) -> Result<String, Error> {
    let bytes = serde_json::to_vec(&(sequence, previous, data)).map_err(|_| Error::Invalid)?;
    if bytes.len() > LINE {
        return Err(Error::Limit);
    }
    checksum(&bytes).map_err(Into::into)
}

fn start() -> Cursor {
    Cursor {
        sequence: 0,
        digest: String::new(),
    }
}

pub struct Journal {
    file: File,
    owner: Owner,
    cursor: Cursor,
    poisoned: bool,
    length: u64,
}

impl Journal {
    /// Only create a fresh file for a newly admitted term. Missing data
    /// on restart is not an empty inventory.
    pub fn create(path: &Path, inventory: Inventory) -> Result<Self, Error> {
        let owner = Owner::new(&inventory)?;
        let parent = File::open(
            path.parent()
                .filter(|s| !s.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?;
        let mut opts = OpenOptions::new();
        opts.create_new(true).append(true).read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let file = opts.open(path)?;
        file.try_lock().map_err(|_| Error::Conflict)?;
        let mut this = Self {
            file,
            owner,
            cursor: start(),
            poisoned: false,
            length: 0,
        };
        this.persist(Data::Start(inventory))?;
        parent.sync_all()?;
        Ok(this)
    }

    pub fn recover(
        path: &Path,
        expected: &Inventory,
        acknowledged: &Cursor,
        now: u64,
    ) -> Result<Self, Error> {
        if !fs::symlink_metadata(path)?.is_file() || acknowledged.sequence == 0 {
            return Err(Error::Invalid);
        }
        let file = OpenOptions::new().append(true).read(true).open(path)?;
        file.try_lock().map_err(|_| Error::Conflict)?;
        let meta = file.metadata()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.nlink() != 1 || meta.mode() & 0o077 != 0 {
                return Err(Error::Invalid);
            }
        }
        let length = meta.len();
        if !meta.is_file() || length > LIMIT {
            return Err(Error::Limit);
        }
        let mut owner = Owner::new(expected)?;
        let mut cursor = start();
        let mut known = false;
        let mut src = BufReader::new((&file).take(LIMIT + 1));
        let mut buf = Vec::new();
        loop {
            buf.clear();
            if (&mut src)
                .take((LINE + 1) as u64)
                .read_until(b'\n', &mut buf)?
                == 0
            {
                break;
            }
            if buf.len() > LINE || buf.last() != Some(&b'\n') {
                return Err(Error::Invalid);
            }
            let e: Entry = serde_json::from_slice(&buf).map_err(|_| Error::Invalid)?;
            if e.sequence != cursor.sequence + 1
                || e.previous != cursor.digest
                || e.digest != digest(e.sequence, &e.previous, &e.data)?
            {
                return Err(Error::Invalid);
            }
            match e.data {
                Data::Start(i) if e.sequence == 1 && i == *expected => (),
                Data::Change(record) if e.sequence > 1 => owner.apply(&record)?,
                _ => return Err(Error::Invalid),
            }
            cursor = Cursor {
                sequence: e.sequence,
                digest: e.digest,
            };
            known |= cursor == *acknowledged;
        }
        if !known {
            return Err(Error::Conflict);
        }
        let mut this = Self {
            file,
            owner,
            cursor,
            poisoned: false,
            length,
        };
        this.record(Record {
            at_ms: now,
            action: Action::Restart,
        })?;
        Ok(this)
    }

    pub fn cursor(&self) -> &Cursor {
        &self.cursor
    }

    /// Journal deployment changes only. Never write this log for token steps.
    pub fn record(&mut self, entry: Record) -> Result<Cursor, Error> {
        if self.poisoned {
            return Err(Error::Conflict);
        }
        self.owner.apply(&entry)?;
        self.persist(Data::Change(entry))?;
        Ok(self.cursor.clone())
    }

    fn persist(&mut self, data: Data) -> Result<(), Error> {
        // On any I/O failure no more answers are allowed until replay.
        self.poisoned = true;
        let sequence = self.cursor.sequence + 1;
        let previous = self.cursor.digest.clone();
        let digest = digest(sequence, &previous, &data)?;
        let entry = Entry {
            sequence,
            previous,
            data,
            digest,
        };
        let mut buf = serde_json::to_vec(&entry).map_err(|_| Error::Invalid)?;
        buf.push(b'\n');
        if buf.len() > LINE || self.length + buf.len() as u64 > LIMIT {
            return Err(Error::Limit);
        }
        if self.file.metadata()?.len() != self.length {
            return Err(Error::Conflict);
        }
        self.file.write_all(&buf)?;
        self.file.sync_all()?;
        self.length += buf.len() as u64;
        self.cursor = Cursor {
            sequence,
            digest: entry.digest,
        };
        self.poisoned = false;
        Ok(())
    }

    pub fn observe(
        &mut self,
        key: Instance,
        now: u64,
        rows: &[Registration],
        grant: Option<&GrantObservation>,
    ) -> Result<Observation, Error> {
        if self.poisoned {
            return Err(Error::Conflict);
        }
        self.owner
            .observe(key, now, rows, grant)
            .map_err(Into::into)
    }

    pub fn status(&mut self, id: Instance, now: u64) -> Result<Status, Error> {
        if self.poisoned {
            return Err(Error::Conflict);
        }
        self.owner.status(id, now).map_err(Into::into)
    }
}

impl Journal {
    /// Only the caller's authorized hot-path set. A crash fences the entire
    /// old set. The admission owner retains run identities across restarts.
    pub fn dispatch(
        &mut self,
        stage: Stage,
        candidates: &[Nomination],
        now: u64,
    ) -> Result<Comparison, Error> {
        if self.poisoned {
            return Err(Error::Conflict);
        }
        self.owner
            .dispatch(stage, candidates, now)
            .map_err(Into::into)
    }

    pub fn finish(&mut self, key: Instance, exit: StageExit) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Conflict);
        }
        self.owner.finish(key, exit).map_err(Into::into)
    }
}
