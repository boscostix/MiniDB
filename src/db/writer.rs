use std::{
    collections::{HashMap, VecDeque},
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    sync::{Condvar, Mutex, MutexGuard, PoisonError, mpsc},
};

use crate::wal::WalGroup;
#[cfg(test)]
use crate::wal::WalStage;

use super::{Entry, Error, FlushStage, Manifest, MemTable, Result, Shared};

const MAX_PENDING_REQUESTS: usize = 128;
const MAX_PENDING_BYTES: usize = 8 * 1024 * 1024;
const MAX_GROUP_REQUESTS: usize = 32;
const MAX_GROUP_BYTES: usize = 4 * 1024 * 1024;

#[cfg(test)]
type WalHook = Box<dyn FnMut(WalStage) -> std::io::Result<()> + Send>;

struct Mutation {
    key: Vec<u8>,
    entry: Entry,
    #[cfg(test)]
    hook: Option<WalHook>,
}

enum Operation {
    Mutation(Mutation),
    Flush,
}

struct Request<T> {
    operation: T,
    respond: mpsc::Sender<Result<()>>,
}

#[derive(Default)]
struct Pending {
    requests: VecDeque<Request<Operation>>,
    bytes: usize,
    closed: bool,
}

#[derive(Default)]
pub(super) struct WriterQueue {
    pending: Mutex<Pending>,
    ready: Condvar,
    space: Condvar,
}

impl WriterQueue {
    pub(super) fn mutate(
        &self,
        key: &[u8],
        value: Option<&[u8]>,
        #[cfg(test)] hook: Option<WalHook>,
    ) -> Result<()> {
        let bytes = key.len().saturating_add(value.map_or(0, <[u8]>::len));
        self.submit(bytes, || {
            Operation::Mutation(Mutation {
                key: key.to_vec(),
                entry: value.map_or(Entry::Tombstone, |value| Entry::Value(value.to_vec())),
                #[cfg(test)]
                hook,
            })
        })
    }

    pub(super) fn flush(&self) -> Result<()> {
        self.submit(0, || Operation::Flush)
    }

    fn submit(&self, bytes: usize, operation: impl FnOnce() -> Operation) -> Result<()> {
        let mut pending = self.lock();
        while !pending.closed && !pending.can_admit(bytes) {
            pending = self
                .space
                .wait(pending)
                .unwrap_or_else(PoisonError::into_inner);
        }
        if pending.closed {
            return Err(Error::FlushWorkerPanicked);
        }
        // Wait for capacity before copying any request payload.
        let (respond, result) = mpsc::channel();
        pending.requests.push_back(Request {
            operation: operation(),
            respond,
        });
        pending.bytes += bytes;
        self.ready.notify_one();
        drop(pending);
        result.recv().unwrap_or(Err(Error::FlushWorkerPanicked))
    }

    fn recv(&self) -> Option<Request<Operation>> {
        let mut pending = self.lock();
        while !pending.closed && pending.requests.is_empty() {
            pending = self
                .ready
                .wait(pending)
                .unwrap_or_else(PoisonError::into_inner);
        }
        let request = pending.pop_front()?;
        self.space.notify_all();
        Some(request)
    }

    fn take_group(
        &self,
        first: Request<Mutation>,
        memtable: &MemTable,
        flush_threshold: usize,
    ) -> Vec<Request<Mutation>> {
        let mut pending = self.lock();
        let count = pending.group_len(&first.operation, memtable, flush_threshold);
        let mut group = Vec::with_capacity(count);
        group.push(first);
        for _ in 1..count {
            let Request { operation, respond } = pending.pop_front().expect("selected mutation");
            let Operation::Mutation(operation) = operation else {
                unreachable!("flush requests delimit WAL groups");
            };
            group.push(Request { operation, respond });
        }
        if count > 1 {
            self.space.notify_all();
        }
        group
    }

    pub(super) fn close(&self) {
        let mut pending = self.lock();
        pending.closed = true;
        pending.requests.clear();
        pending.bytes = 0;
        self.ready.notify_one();
        self.space.notify_all();
    }

    fn lock(&self) -> MutexGuard<'_, Pending> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(super) fn pending_len(&self) -> usize {
        self.lock().requests.len()
    }
}

impl Pending {
    fn can_admit(&self, bytes: usize) -> bool {
        // A valid oversized request can enter an otherwise empty queue.
        self.requests.is_empty()
            || (self.requests.len() < MAX_PENDING_REQUESTS
                && self.bytes.saturating_add(bytes) <= MAX_PENDING_BYTES)
    }

    fn pop_front(&mut self) -> Option<Request<Operation>> {
        let request = self.requests.pop_front()?;
        if let Operation::Mutation(mutation) = &request.operation {
            self.bytes -= mutation.payload_bytes();
        }
        Some(request)
    }

    fn group_len(&self, first: &Mutation, memtable: &MemTable, flush_threshold: usize) -> usize {
        if !matches!(
            self.requests.front(),
            Some(Request {
                operation: Operation::Mutation(_),
                ..
            })
        ) {
            return 1;
        }

        let mut sizes = HashMap::new();
        let mut count = 0;
        let mut bytes: usize = 0;
        let mut projected = memtable.approximate_bytes();
        let pending = self
            .requests
            .iter()
            .map_while(|request| match &request.operation {
                Operation::Mutation(mutation) => Some(mutation),
                Operation::Flush => None,
            });
        for mutation in std::iter::once(first)
            .chain(pending)
            .take(MAX_GROUP_REQUESTS)
        {
            bytes = bytes.saturating_add(mutation.payload_bytes());
            if count > 0 && bytes > MAX_GROUP_BYTES {
                break;
            }
            let key = mutation.key.as_slice();
            let new_size = MemTable::entry_storage_bytes(key.len(), mutation.entry.payload_len());
            let old_size = sizes.insert(key, new_size).unwrap_or_else(|| {
                memtable.get(key).map_or(0, |entry| {
                    MemTable::entry_storage_bytes(key.len(), entry.payload_len())
                })
            });
            count += 1;
            projected = projected - old_size + new_size;
            // Finish at the exact mutation that triggers the automatic flush.
            if projected >= flush_threshold {
                break;
            }
        }
        count
    }
}

impl Mutation {
    fn payload_bytes(&self) -> usize {
        self.key.len().saturating_add(self.entry.payload_len())
    }

    fn append(&mut self, wal: &mut WalGroup<'_>) -> Result<()> {
        let value = match &self.entry {
            Entry::Value(value) => Some(value.as_slice()),
            Entry::Tombstone => None,
        };
        #[cfg(test)]
        let header_written = |stage| self.hook.as_mut().map_or(Ok(()), |hook| hook(stage));
        #[cfg(not(test))]
        let header_written = |_| Ok(());
        wal.append(&self.key, value, header_written)
    }

    fn publish(&mut self, memtable: &mut MemTable) {
        memtable.insert(
            std::mem::take(&mut self.key),
            std::mem::replace(&mut self.entry, Entry::Tombstone),
        );
    }
}

pub(super) fn run(
    queue: &WriterQueue,
    shared: &Shared,
    directory: &Path,
    flush_hook: impl Fn(FlushStage) -> Result<()>,
    flush_threshold: usize,
) {
    struct CloseOnDrop<'a>(&'a WriterQueue);

    impl Drop for CloseOnDrop<'_> {
        fn drop(&mut self) {
            self.0.close();
        }
    }

    let _close = CloseOnDrop(queue);
    let flush = || {
        // Keep the durable-mutation result distinguishable even if its flush panics.
        catch_unwind(AssertUnwindSafe(|| {
            shared.flush_with(directory, &flush_hook, Manifest::publish)
        }))
        .unwrap_or_else(|_| {
            shared.lock().flush_worker_failed = true;
            Err(Error::FlushWorkerPanicked)
        })
    };

    while let Some(Request { operation, respond }) = queue.recv() {
        match operation {
            Operation::Flush => {
                let _ = respond.send(flush());
            }
            Operation::Mutation(operation) => commit_group(
                queue,
                shared,
                flush_threshold,
                Request { operation, respond },
                &flush,
            ),
        }
    }
}

fn commit_group(
    queue: &WriterQueue,
    shared: &Shared,
    flush_threshold: usize,
    first: Request<Mutation>,
    flush: &impl Fn() -> Result<()>,
) {
    let mut state = match prepare_group(shared, flush_threshold, flush) {
        Ok(state) => state,
        Err(error) => {
            let _ = first.respond.send(Err(error));
            return;
        }
    };

    let mut group = queue.take_group(first, &shared.read_view().memtable, flush_threshold);
    let mut append = || {
        let mut wal = state.wal.begin_group()?;
        for request in &mut group {
            request.operation.append(&mut wal)?;
        }
        wal.sync(|_stage| {
            #[cfg(test)]
            for request in &mut group {
                if let Some(hook) = &mut request.operation.hook {
                    hook(_stage)?;
                }
            }
            Ok(())
        })
    };
    if let Err(error) = append() {
        for request in group {
            let _ = request.respond.send(Err(error.clone()));
        }
        return;
    }

    let auto_flush = {
        let mut view = shared.write_view();
        let memtable = std::sync::Arc::get_mut(&mut view.memtable)
            .expect("the writer serializes WAL commits and flushes");
        for request in &mut group {
            request.operation.publish(memtable);
        }
        should_flush(memtable, flush_threshold)
    };
    drop(state);
    let last = group.pop().expect("nonempty WAL group");
    for request in group {
        let _ = request.respond.send(Ok(()));
    }
    let result = if auto_flush {
        flush().map_err(|cause| Error::AutoFlushFailed {
            cause: Box::new(cause),
        })
    } else {
        Ok(())
    };
    let _ = last.respond.send(result);
}

fn prepare_group<'a>(
    shared: &'a Shared,
    flush_threshold: usize,
    flush: &impl Fn() -> Result<()>,
) -> Result<MutexGuard<'a, super::State>> {
    let mut state = shared.lock();
    state.ensure_writable()?;
    if should_flush(&shared.read_view().memtable, flush_threshold) {
        drop(state);
        flush()?;
        state = shared.lock();
        state.ensure_writable()?;
    }
    Ok(state)
}

fn should_flush(memtable: &MemTable, threshold: usize) -> bool {
    !memtable.is_empty() && memtable.approximate_bytes() >= threshold
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mutation(value_bytes: usize) -> Mutation {
        Mutation {
            key: b"key".to_vec(),
            entry: Entry::Value(vec![0; value_bytes]),
            hook: None,
        }
    }

    fn fill(pending: &mut Pending, count: usize, value_bytes: usize) {
        for _ in 0..count {
            let mutation = mutation(value_bytes);
            pending.bytes += mutation.payload_bytes();
            pending.requests.push_back(Request {
                operation: Operation::Mutation(mutation),
                respond: mpsc::channel().0,
            });
        }
    }

    #[test]
    fn queue_admission_limits_count_and_bytes_and_allows_a_lone_oversized_write() {
        let mut pending = Pending::default();
        assert!(pending.can_admit(MAX_PENDING_BYTES + 1));
        fill(&mut pending, 1, MAX_PENDING_BYTES + 1);
        assert!(!pending.can_admit(0));
        pending.pop_front().unwrap();
        assert_eq!(pending.bytes, 0);
        fill(&mut pending, 1, MAX_PENDING_BYTES - b"key".len());
        assert!(!pending.can_admit(1));
        pending.pop_front().unwrap();
        fill(&mut pending, MAX_PENDING_REQUESTS, 1);
        assert!(!pending.can_admit(0));
        pending.pop_front().unwrap();
        assert!(pending.can_admit(1));
    }

    #[test]
    fn group_selection_limits_count_and_bytes() {
        let memtable = MemTable::default();
        let mut pending = Pending::default();
        fill(&mut pending, MAX_GROUP_REQUESTS, 1);
        assert_eq!(
            pending.group_len(&mutation(1), &memtable, usize::MAX),
            MAX_GROUP_REQUESTS
        );
        assert_eq!(
            pending.group_len(&mutation(MAX_GROUP_BYTES), &memtable, usize::MAX),
            1
        );
        let mut pending = Pending::default();
        fill(&mut pending, 2, MAX_GROUP_BYTES / 2 - b"key".len());
        let first = mutation(MAX_GROUP_BYTES / 2 - b"key".len());
        assert_eq!(pending.group_len(&first, &memtable, usize::MAX), 2);
    }
}
