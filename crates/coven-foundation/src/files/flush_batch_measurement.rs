//! What a staged batch costs as the files area fills, under three layouts of
//! its copies: the crate's `measure` program runs it. Unix only: Windows
//! syncs no folder.

use super::{test_store, BatchFolder, FlushBatch};
use crate::files::{FileArea, FileName, StoreDirAccess};

/// How the app-provided copies' files are laid out in the area's folder.
#[derive(Clone, Copy)]
enum Layout {
    /// Every copy at the top of `files/`.
    Flat,
    /// Each batch's copies in a folder of its own, made as a staging
    /// makes it.
    FolderPerBatch,
    /// 256 folders in `files/`, a copy in the one its name's first two hex
    /// digits name.
    Fanout,
}

const COPIES: usize = 12;

/// The folder of the 256 a name's first two hex digits choose.
fn fanout(name: &str) -> String {
    name[..2].to_owned()
}

/// Put `count` one-byte copies in `area`, laid out by `layout`. Each is
/// synced as it is made, and the folders and the drive's cache after, so
/// no write-back of the filling is still running while a batch is timed.
fn fill(area: &std::path::Path, layout: Layout, count: usize) {
    let mut folder = area.to_owned();
    let mut folders = std::collections::BTreeSet::from([area.to_owned()]);
    for made in 0..count {
        let name = uuid::Uuid::new_v4().to_string();
        let path = match layout {
            Layout::Flat => area.join(&name),
            Layout::FolderPerBatch => {
                if made % COPIES == 0 {
                    folder = area.join(uuid::Uuid::new_v4().to_string());
                    std::fs::create_dir(&folder).unwrap();
                }
                folder.join(&name)
            }
            Layout::Fanout => area.join(fanout(&name)).join(&name),
        };
        let mut file = std::fs::File::create_new(&path).unwrap();
        std::io::Write::write_all(&mut file, b"x").unwrap();
        rustix::fs::fsync(&file).unwrap();
        folders.insert(path.parent().unwrap().to_owned());
    }
    for folder in &folders {
        let folder = BatchFolder::open(folder.clone(), None).unwrap();
        rustix::fs::fsync(&*folder.handle).unwrap();
    }
    #[cfg(target_vendor = "apple")]
    {
        let area = BatchFolder::open(area.to_owned(), None).unwrap();
        rustix::fs::fcntl_fullfsync(&*area.handle).unwrap();
    }
}

/// One batch's steps, timed apart.
struct Sample {
    /// Making, writing and syncing every copy, with its folder for a
    /// folder per batch.
    copies: std::time::Duration,
    /// Syncing each folder a copy was made in, and `files/` when the batch
    /// made a folder there.
    folders: std::time::Duration,
    /// Flushing each device's cache once.
    cache: std::time::Duration,
}

/// Make one batch of copies of `bytes` laid out by `layout`, and flush it
/// through the batch's own steps, timing each.
fn sample(
    store: &crate::files::StoreDir,
    layout: Layout,
    folders: &std::collections::BTreeMap<String, crate::files::WriterFolder>,
    bytes: &[u8],
) -> Sample {
    let mut batch = FlushBatch::new(crate::task::HeardBugs::shared());
    let name = || FileName::new(uuid::Uuid::new_v4().to_string()).unwrap();
    let started = std::time::Instant::now();
    match layout {
        Layout::Flat => {
            for _ in 0..COPIES {
                folders[""].write_whole(&name(), bytes, &mut batch).unwrap();
            }
        }
        Layout::FolderPerBatch => {
            let folder = store.staging_folder(&name(), &mut batch).unwrap();
            for _ in 0..COPIES {
                folder.write_whole(&name(), bytes, &mut batch).unwrap();
            }
        }
        Layout::Fanout => {
            for _ in 0..COPIES {
                let name = name();
                folders[&fanout(name.as_str())].write_whole(&name, bytes, &mut batch).unwrap();
            }
        }
    }
    let copies = started.elapsed();
    let started = std::time::Instant::now();
    batch.sync_folders().unwrap();
    let folders = started.elapsed();
    let started = std::time::Instant::now();
    #[cfg(target_vendor = "apple")]
    batch.flush_devices().unwrap();
    let cache = started.elapsed();
    Sample { copies, folders, cache }
}

/// One store whose batches are timed, laid out by `layout`, with the
/// folders its copies are made in held open as staging holds them.
struct Measured {
    label: String,
    _root: tempfile::TempDir,
    store: crate::files::StoreDir,
    layout: Layout,
    folders: std::collections::BTreeMap<String, crate::files::WriterFolder>,
    samples: Vec<Sample>,
}

/// A new store holding `count` copies laid out by `layout`.
fn measured(layout: Layout, count: usize, label: &str) -> Measured {
    let root = tempfile::tempdir().unwrap();
    let store = test_store(&root);
    let area = store.area_path(FileArea::AppProvided);
    let mut folders = std::collections::BTreeMap::new();
    match layout {
        Layout::Flat => {
            folders.insert(String::new(), store.writer_folder(FileArea::AppProvided).unwrap());
        }
        Layout::FolderPerBatch => {}
        Layout::Fanout => {
            for digits in 0..=255u8 {
                let name = format!("{digits:02x}");
                std::fs::create_dir(area.join(&name)).unwrap();
                let folder = crate::files::WriterFolder::open(
                    &area.join(&name),
                    std::sync::Arc::new(store.lock_read_only().unwrap()),
                    crate::task::HeardBugs::shared(),
                )
                .unwrap();
                folders.insert(name, folder);
            }
        }
    }
    fill(&area, layout, count);
    Measured { label: label.to_owned(), _root: root, store, layout, folders, samples: Vec::new() }
}

impl Measured {
    fn sample(&self, bytes: &[u8]) -> Sample {
        sample(&self.store, self.layout, &self.folders, bytes)
    }

    /// Print each step's median and the batch's middle half, and return the
    /// batch's median.
    fn report(&self) -> std::time::Duration {
        let sorted = |step: &dyn Fn(&Sample) -> std::time::Duration| {
            let mut times: Vec<_> = self.samples.iter().map(step).collect();
            times.sort();
            times
        };
        let ms = |time: std::time::Duration| time.as_secs_f64() * 1e3;
        let median = |times: &[std::time::Duration]| times[times.len() / 2];
        let batch = sorted(&|sample| sample.copies + sample.folders + sample.cache);
        println!(
            "{:<34} per copy {:>6.1} µs  folders {:>5.2} ms  cache {:>5.2} ms  \
             batch {:>5.2} ms ({:.2} to {:.2})",
            self.label,
            median(&sorted(&|sample| sample.copies)).as_secs_f64() * 1e6 / COPIES as f64,
            ms(median(&sorted(&|sample| sample.folders))),
            ms(median(&sorted(&|sample| sample.cache))),
            ms(median(&batch)),
            ms(batch[batch.len() / 4]),
            ms(batch[batch.len() * 3 / 4]),
        );
        median(&batch)
    }
}

/// What one batch of 12 staged copies of 64 KiB costs as the app-provided
/// files' folder fills, and at 240,000 files in two other layouts: a folder
/// per batch, and 256 folders chosen by the name's first two hex digits
/// (the names are random, as hashing a name makes them). Each batch makes
/// its copies through the real writer, as staging does, a folder per
/// batch through the real staging folder, and flushes them
/// through the batch's own steps, timing apart making, writing and syncing
/// each copy, syncing the folders, and flushing the drive's cache. The
/// stores take turns, a batch each, so a machine busy with other work
/// slows them alike, after 3 rounds that warm them. Prints the median of
/// 21 batches each, and the middle half of the batch's times. Returns each
/// store's label and median batch.
pub fn staged_batch_cost() -> Vec<(String, std::time::Duration)> {
    let mut stores = vec![
        measured(Layout::Flat, 0, "one folder, 0 files"),
        measured(Layout::Flat, 60_000, "one folder, 60000 files"),
        measured(Layout::Flat, 240_000, "one folder, 240000 files"),
        measured(Layout::FolderPerBatch, 240_000, "a folder per batch, 240000 files"),
        measured(Layout::Fanout, 240_000, "256 folders, 240000 files"),
    ];
    let bytes = vec![7; 64 * 1024];
    for round in 0..24 {
        for measured in &mut stores {
            let sample = measured.sample(&bytes);
            if round >= 3 {
                measured.samples.push(sample);
            }
        }
    }
    stores.iter().map(|measured| (measured.label.clone(), measured.report())).collect()
}
