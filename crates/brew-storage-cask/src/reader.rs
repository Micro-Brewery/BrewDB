//! Cask format reader, page pool, catalog loader, and column scan paths.

use super::*;

/// One column's frequency synopsis as values with their row counts, shared by every clone of a
/// reader.
pub(crate) type Synopsis = Arc<Vec<(Value, u64)>>;

/// The share of the sampled rows each pattern kept, by column, function and pattern. See
/// [`Reader::matched`].
pub(crate) type Matched = HashMap<(usize, String, String), f64>;

/// The key values of the rows each condition kept, by column, function, pattern and key column. See
/// [`Reader::picked`].
pub(crate) type Picked = HashMap<(usize, String, String, usize), Option<Vec<Value>>>;

/// Reads committed Cask column pages without holding the table in memory.
#[derive(Debug, Clone)]
pub struct Reader {
    pub(crate) file: Arc<File>,
    /// The file mapped, shared with the catalog. See [`Catalog`].
    pub(crate) map: Option<Arc<Mapped>>,
    /// Keeps the runs this table owns at the generation it was opened at from being written over,
    /// see [`free`]. Every page and dictionary that reads them later takes a clone.
    pub(crate) hold: Arc<free::Hold>,
    pub(crate) table: Arc<Table>,
    pub(crate) dictionaries: Arc<Vec<OnceLock<Arc<Vector>>>>,
    /// Held while a global dictionary is being opened, one per column.
    ///
    /// The [`OnceLock`] above says whether one has been opened, which is the question a reader that
    /// already has it needs answered and is free. It does not say whether one is being opened, and
    /// the difference matters because every worker of a scan wants the same dictionary at the same
    /// moment. Without this they all miss, all read the page, all verify it and all decode it, and
    /// all but one throw the answer away. ClickBench 38 reads the URL dictionary, which is 515,958
    /// entries, and was paying for it twice.
    pub(crate) loading: Arc<Vec<Mutex<()>>>,
    /// Each column's frequency synopsis as values, the first time anything asks for it. See
    /// [`Reader::decode_frequencies`].
    pub(crate) frequency_values: Arc<Vec<OnceLock<Synopsis>>>,
    /// Stored frequency sections are decoded once per open table. A small directory can hold the
    /// summary inline, but a larger one otherwise rereads and decodes the same section on every
    /// plan and every summary-backed aggregate.
    pub(crate) frequency_summaries: Arc<Vec<OnceLock<Arc<FrequencySummary>>>>,
    /// The entries of each stored synopsis and the bound on what they leave out, read without the
    /// row ordinals behind them. A one column count reads only these, and the ordinals of a column
    /// like `UserID` are most of a megabyte.
    pub(crate) frequency_heads: Arc<Vec<OnceLock<Arc<FrequencyHead>>>>,
    /// Each column's summary, the first time anything asks for it. See `stats::held_summary`.
    pub(crate) summaries: Arc<Vec<OnceLock<Option<Arc<brew_storage::stats::Summary>>>>>,
    /// The distinct counts, orders and widths the planner reads off the table, gathered the first
    /// time a plan asks. See [`facts`].
    pub(crate) facts: Arc<OnceLock<Arc<brew_common::ColumnFacts>>>,
    /// What share of the sampled rows each pattern a plan asked about kept, by column, function and
    /// pattern. See [`Reader::matched`].
    pub(crate) matched: Arc<Mutex<Matched>>,
    /// The key values of the rows each condition a plan asked about kept, by column, function,
    /// pattern and key column. See [`Reader::picked`].
    pub(crate) picked: Arc<Mutex<Picked>>,
    /// How many global dictionaries have been opened. A scan of a dictionary column should open its
    /// dictionary once however many workers it has, and the test that says so is the only thing
    /// keeping it that way.
    pub(crate) opened: Arc<AtomicUsize>,
    /// The membership sieves of one stripe of one column, by column and then by stripe, read the
    /// first time a probe asks about them. A query filters on one or two columns and never looks at
    /// the rest, so reading these at open would be the whole index for the sake of a fraction of it.
    /// A column's slots are made the first time it is asked about, for the same reason.
    pub(crate) sieves: Arc<Vec<OnceLock<Box<[SieveSlot]>>>>,
    /// The per part ranges of one stripe of one column, by column and then by stripe, read the
    /// first time something compares that column and kept after that.
    pub(crate) part_ranges: Arc<Vec<OnceLock<Box<[RangeSlot]>>>>,
    /// Which stripe and which part of it every part of the table is, by table wide part number.
    pub(crate) places: Arc<Vec<Place>>,
    pub(crate) cache: Arc<Shelf>,
    /// Where the pages above are counted against the database's budget. See [`PagePool`].
    pub(crate) pool: PagePool,
    /// How many whole stripe pages have been read, which is what the sharing above is judged on. A
    /// scan of a column should read each of its stripes once however many workers it has.
    pub(crate) pages: Arc<AtomicUsize>,
    /// How many index sections have been read. A scan of a column should read each of its stripes
    /// once here too, and the test that says so is the only thing keeping it that way.
    pub(crate) indexes: Arc<AtomicUsize>,
    /// Which parts of which columns have matched their checksums, a bit per part of the table for
    /// each column in turn.
    ///
    /// A part is written once and a later generation writes its parts somewhere else, so bytes
    /// that matched once match for as long as this reader is open. The page cache keeps the same
    /// promise for as long as it holds a page, and this one outlives the page. A scan the graph
    /// layer reduces reads a part at the rows it keeps and not the stripe's page, and each of those
    /// reads hashed the whole part again: on TPC-H q21, which reads `lineitem` three times, that was
    /// 4 percent of the query.
    pub(crate) verified: Arc<Vec<AtomicU64>>,
    /// How many parts of each stripe's page of each column are still to be read out of the mapped
    /// file before the page is let go, stripe by stripe and each column in turn.
    ///
    /// A page and not a part at a time, because letting go of mapped pages is a call that stops
    /// every thread of the process to flush what it had mapped, and a part at a time that was twice
    /// the kernel instructions on ClickBench 10. A stripe's page is let go by whichever worker
    /// reads its last part. See [`Mapped::release`].
    pub(crate) unreleased: Arc<Vec<AtomicU32>>,
    /// Each text column's [`grams`] sketch in row id order, read the first time a `LIKE` asks
    /// about the column, and `None` when the table carries none for it.
    pub(crate) text_grams: Arc<Vec<OnceLock<Option<Vec<u64>>>>>,
    /// Each coded text column's [`postings`] section, read the first time a filter asks about the
    /// column, and `None` when the table carries none for it.
    pub(crate) value_rows: Arc<Vec<OnceLock<Option<Arc<postings::ValueRows>>>>>,
    /// The row id of every part's first row, by table wide part number.
    pub(crate) firsts: Arc<Vec<usize>>,
    /// The rows a delete took out of the table, when any were. See [`GoneRows`].
    pub(crate) gone: Option<Arc<GoneRows>>,
    /// The key maps, links and adjacencies of this table, each decoded the first time a plan asks.
    /// See [`graph::Decoded`].
    pub(crate) graph: Arc<graph::Decoded>,
    /// The file's size when it was opened, for [`Reader::layout`].
    pub(crate) size: u64,
    /// The committed directory's size, for [`Reader::layout`].
    pub(crate) directory: u64,
    /// What opening the file cost, which is a number rather than a claim.
    pub(crate) opening: Opening,
    /// Where the directory and the gone rows this reader was opened from sit. See
    /// [`Reader::filed`].
    pub(crate) filed: Filed,
    /// Backing database file path, when opened from a path on disk.
    pub(crate) path: Option<Arc<PathBuf>>,
}

pub use brew_storage::persisted::Filed;

/// What [`Reader::open`] read before it returned.
///
/// `docs/specs/stats/04-in-memory.md` section 4.2 says opening a table reads the header and the directory
/// and nothing else, and once that document's statistics are in the file the tempting change is to
/// load a column summary or two on the way past, because they are small and the next query will
/// want them. A hundred milliseconds of that is a hundred milliseconds nobody asked for, and an
/// embedded database is opened by processes that are about to run one trivial query.
///
/// So the claim gets a number. Both of these are fixed by the schema and the stripe count and are
/// independent of how many rows the file holds, and the test that says so is what stops the
/// tempting change from landing quietly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Opening {
    /// How many times the file was read. The header, then each directory slot that looked valid
    /// enough to check, so three at the most.
    pub reads: u32,
    /// How many bytes those reads asked for.
    pub bytes: u64,
}

/// What a reader has read, while it was being opened and since.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Reads {
    /// What opening cost, before any query had been planned.
    pub opening: Opening,
    /// Whole stripe pages read since.
    pub pages: usize,
    /// Index sections read since.
    pub indexes: usize,
    /// Global dictionaries opened since. One per dictionary column that a query touched, however
    /// many workers touched it, which is a claim only a test can keep true.
    pub dictionaries: usize,
}

/// Where one table wide part number lands.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Place {
    pub(crate) stripe: u32,
    pub(crate) part: u32,
    pub(crate) rows: u32,
}

/// One part's bytes inside one column page.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PartSpan {
    pub(crate) start: usize,
    pub(crate) length: usize,
    pub(crate) hash: u64,
    /// Whether `hash` is a [`part_checksum`] rather than a [`checksum`].
    pub(crate) wide: bool,
}

impl PartSpan {
    /// The hash of `bytes` the way this span's hash was made.
    pub(crate) fn sum(&self, bytes: &[u8]) -> u64 {
        if self.wide { part_checksum(bytes) } else { checksum(bytes) }
    }
}

/// What a reader holds for one stripe of one column.
///
/// The index is small and is loaded whether the caller wants the whole page or one part of it. The
/// page is loaded only by a scan, because a sparse fetch that wants a thousand rows out of sixty
/// four thousand would be reading sixty four times what it uses.
#[derive(Debug, Clone)]
pub(crate) struct CachedColumn {
    pub(crate) stripe: usize,
    pub(crate) index: Arc<Vec<PartSpan>>,
    pub(crate) page: Option<Arc<HeldPage>>,
}

/// One stripe's page of one column, with which of its parts have already matched their checksums.
///
/// The bytes never change once they are read, so a part that matched once matches for as long as
/// the page is held. Hashing it again on every read was 3.5% of a `GROUP BY CounterID` over the
/// held pages of the ClickBench sample, run seventy times in one process. A part read without its
/// page is still checked every time, since those bytes come fresh off the file.
#[derive(Debug)]
pub(crate) struct HeldPage {
    pub(crate) bytes: PageBytes,
    pub(crate) checked: Vec<AtomicBool>,
    /// How many more parts are read out of a mapped page before its pages are let go.
    ///
    /// Holding a mapped page keeps its index and its place in the pool, and it used to keep every
    /// page of the file under it mapped into the process too, for as long as the pool kept it. A
    /// scan reads each part and decodes it into memory of its own, so once it has read as many parts
    /// as the page has, nothing reads those bytes again soon. They go the way an unheld page's go in
    /// [`Reader::read_impl`], and the count starts over, so a page read again later faults back in
    /// from the page cache at a fault per sixteen pages. On ClickBench q24 the `URL` pages a `LIKE`
    /// held were 38 MB of a 102 MB peak.
    pub(crate) left: AtomicUsize,
}

/// A range of the mapped file that bytes are read out of in place. See [`Reader::held_payload`].
pub(crate) struct MappedRange {
    pub(crate) map: Arc<Mapped>,
    pub(crate) offset: u64,
    pub(crate) len: usize,
}

impl AsRef<[u8]> for MappedRange {
    fn as_ref(&self) -> &[u8] {
        // The range was inside the mapping when it was made, and a mapping never shrinks.
        self.map.get(self.offset, self.len).unwrap_or_default()
    }
}

/// Where a held page's bytes are: read into memory of its own, or a range of the mapped file.
#[derive(Debug)]
pub(crate) enum PageBytes {
    Read(Vec<u8>),
    /// The hold keeps the range from being written over by a later commit while this page is
    /// still read, however long it outlives the reader that took it.
    Mapped {
        map: Arc<Mapped>,
        offset: u64,
        length: usize,
        _hold: Arc<free::Hold>,
    },
}

impl PageBytes {
    pub(crate) fn bytes(&self) -> &[u8] {
        match self {
            Self::Read(bytes) => bytes,
            // The range was checked against the mapping when the page was taken.
            Self::Mapped { map, offset, length, .. } => {
                map.get(*offset, *length).unwrap_or_default()
            }
        }
    }

    /// The memory of its own this holds, which for a range of the mapped file is none.
    pub(crate) fn held(&self) -> usize {
        match self {
            Self::Read(bytes) => bytes.capacity(),
            Self::Mapped { .. } => 0,
        }
    }
}

/// A mapped page lets its pages go when the last holder does.
///
/// A page read part by part is let go once its last part is read, but
/// a page held whole was never let go at all, so every page a scan held stayed mapped into the
/// process until the file closed. A `LIKE` holds each `URL` page whole, because it asks a part
/// whether it can answer and then reads it, and on ClickBench 21 that was 23 MB of a 49 MB peak.
/// Nothing reads a dropped page through this holder again, and a reader that maps the same range
/// later faults it back in from the page cache.
impl Drop for PageBytes {
    fn drop(&mut self) {
        if let Self::Mapped { map, offset, length, .. } = self {
            map.release(*offset, *length);
        }
    }
}

impl HeldPage {
    pub(crate) fn bytes(&self) -> &[u8] {
        self.bytes.bytes()
    }

    /// Counts one part of the page as read, and lets a mapped page's pages go once as many have
    /// been as it has parts. See [`Self::left`].
    pub(crate) fn read_one(&self) {
        let PageBytes::Mapped { map, offset, length, .. } = &self.bytes else { return };
        let parts = self.checked.len();
        let before = self.left.fetch_update(Atomic::Relaxed, Atomic::Relaxed, |left| {
            Some(if left <= 1 { parts } else { left - 1 })
        });
        if before == Ok(1) {
            map.release(*offset, *length);
        }
    }

    /// The bytes of part `part`, checked against `span` the first time anyone asks for them.
    pub(crate) fn part(&self, part: usize, span: PartSpan) -> Result<&[u8]> {
        let bytes = part_bytes(self.bytes(), span)?;
        let checked = self.checked.get(part).ok_or_else(|| invalid("part index out of range"))?;
        if !checked.load(Atomic::Relaxed) {
            verify_part(bytes, span)?;
            checked.store(true, Atomic::Relaxed);
        }
        Ok(bytes)
    }
}

/// Checks one part's bytes against the hash its index carries for them.
pub(crate) fn verify_part(bytes: &[u8], span: PartSpan) -> Result<()> {
    let got = span.sum(bytes);
    if got != span.hash {
        return Err(invalid(&format!(
            "column page checksum differs, part at {}+{} bytes, wanted {:016x} and got {got:016x}",
            span.start, span.length, span.hash,
        )));
    }
    Ok(())
}

/// One column's stripes a reader holds, and which of them somebody is reading right now.
///
/// The pages are one slot per stripe of the table rather than a list of the ones being kept, so
/// finding a page is an index and not a walk. That matters because the walk happened under the
/// lock, once per part per column, and a scan that gives a whole stripe to each of thirty two
/// workers keeps enough pages that walking them was the longest thing the lock was held for. The
/// slots cost a pointer per stripe per column, which on the ClickBench file is eight kilobytes
/// against the forty megabytes of pages they point at. `order` is which of them are filled, oldest
/// first, because that is the one thing the slots cannot say by themselves.
///
/// `loading` is what keeps a scan from reading the same page once per worker. It is a list and not
/// a set because it holds at most one stripe per worker on the column and is walked far less often
/// than a hash of it would be built.
///
/// `index` is every index this reader has ever read for the column, one slot per stripe, and it is
/// never evicted. An index is a few hundred bytes and a page is a quarter of a megabyte, so the two
/// do not belong under the same budget. Riding in the page cache meant a worker that came back to a
/// stripe after its page had been evicted read the index again with it, which on the full
/// ClickBench file was about thirteen hundred reads out of a hundred and fourteen thousand.
///
/// `touched` is which parts of each stripe have been read, a bit a part. A part is read on its own
/// the first time and the stripe's page is read whole only when one of its parts is asked for again.
/// That is the rule [`CaskText`] follows for its decoded blocks: a page earns its memory by being
/// wanted a second time. A process that runs one statement, which is how a script or a benchmark
/// uses the engine, wants each part once, and holding whole pages for it is what its peak was made
/// of. On ClickBench 32 the pages of `WatchID` and `ClientIP`, each two megabytes a stripe, were half
/// of the 108 MB the query peaked at, and ClickBench 41 held a stripe of every filter column to use
/// a handful of parts out of each. Read a part at a time a scan costs more calls to read the same
/// bytes, which on the whole suite was lost in the noise.
///
/// A page read whole goes into the pool when every part of its stripe had been read before, which
/// is a second scan. When only some had, it is one scan asking for a part twice, the way a `LIKE`
/// asks a compressed text part whether it can answer and then reads it, and `passing` holds those
/// pages, oldest first, down to the column's floor. That is what keeps ClickBench 21 from pooling
/// every page of `URL` for a second scan that never comes.
///
/// The slots by stripe are empty until the column is first read, because a table as wide as the
/// ClickBench one has a hundred columns a query never reads, and a slot for every stripe of each of
/// them was most of a megabyte a process paid at open.
/// `paged` is which stripes have had their page read whole, a bit a stripe, and a page read whole
/// the second time goes into the pool too. A scan narrowed by a join reads most parts of a stripe
/// and seldom all of them, so its stripes were never read through, and every run of it read each
/// page whole again and let it go. On JOB 3a that was 44 percent of the time, spent copying and
/// faulting in pages of `movie_info` that the run before had just thrown away.
#[derive(Debug, Default)]
pub(crate) struct Cached {
    pub(crate) pages: Vec<Option<Resident>>,
    pub(crate) loading: Vec<usize>,
    pub(crate) index: Vec<Option<Arc<Vec<PartSpan>>>>,
    pub(crate) touched: Vec<Vec<u64>>,
    pub(crate) paged: Vec<u64>,
    pub(crate) passing: VecDeque<usize>,
}

/// How many rows of a whole unpack one integer unpacked on its own costs, about. Past one row in
/// this many [`decode_at`] unpacks the whole part instead, and a read at positions pays this much a
/// row toward holding its part. See [`paid_at`].
pub(crate) const SPARSE_RENT: usize = 8;

/// How many rows toward holding its part a read at positions of a packed integer pays for each row
/// it wants. This is well past [`SPARSE_RENT`], the most such a read costs, because what it saves
/// is not one decode but every sparse read of the part that would come after. On JOB the probes
/// into `cast_info.movie_id` and the other foreign keys come back into the same parts on every
/// warm run, a few hundred rows a time, and paying only what each read cost left them unpacking
/// the same units again until the rent ran out. Held after the first read, the suite at one
/// thread went from 26.5 G to 23.7 G user cycles, and peak memory from 2.02 GB to 2.28 GB.
pub(crate) const HOLD_RENT: usize = 8192;

/// One part of one column as decoding left it, held so that the next scan of it does not decode it
/// again.
///
/// A warm query over a file spends most of its time turning the same bytes into the same vectors
/// it turned them into on the run before. On JOB, decoding was 28 percent of all the CPU the 113
/// queries spent warm, and allocating and zeroing what it decoded into was most of another 10.
/// Holding the pages saves the read and not the decode. So the decoded part is held too, in the
/// same pool and under the same budget as the pages, and a page nobody reads any more because its
/// parts are all held here goes first when the pool is over.
///
/// A part is held by the first read after the reads before it have between them decoded as many
/// rows as it has. Until then each read decodes the rows it wants and no more and adds them to the
/// count, and a read that wants all of it adds all of them. Decoding the part whole on its second
/// read, which is what this did first, took JOB 3a's second run from 1.4 to 4.2 billion
/// instructions, since it decompressed all of `movie_info.info` to use a few rows of it. Counting
/// rows is the ski rental answer: a part is never decoded whole before sparse reads have already
/// paid about what that costs, so the most it can cost over decoding only what is asked is about
/// double. The rent is counted in what a read cost rather than in the rows it wanted, see
/// [`paid_at`]. With all of that the 113 queries ran on well under two thirds of the instructions.
///
/// A whole read holds the part at once, and a read at positions holds it when its own share of the
/// rent brings the count to the part's rows rather than leaving that to the read after it. Both
/// used to only pay rent, which put every part's decode on the second run of a query and none on
/// the third: across JOB the second run of each query cost 60 billion cycles against 35 for the
/// third. Holding on the read that paid for the part moved 19a's second run from 1.65 to 0.83
/// billion. It costs memory for a query that runs once, and the pool's budget is what bounds that.
#[derive(Debug, Default)]
pub(crate) enum PartSlot {
    #[default]
    Unseen,
    /// The rows reads have decoded so far.
    Seen(usize),
    Held {
        vector: Arc<Vector>,
        used: Arc<AtomicBool>,
    },
    /// A part of compressed text with its runs read, so that a read of a few of its rows
    /// decompresses those and reads nothing else, and the rows reads have decoded so far. See
    /// [`Reader::runs`].
    Indexed {
        runs: Arc<string::Runs>,
        seen: usize,
        used: Arc<AtomicBool>,
    },
}

impl PartSlot {
    /// The rows reads have decoded so far, or `None` when the part is held.
    pub(crate) fn seen(&self) -> Option<usize> {
        match self {
            Self::Unseen => Some(0),
            Self::Seen(seen) | Self::Indexed { seen, .. } => Some(*seen),
            Self::Held { .. } => None,
        }
    }

    /// Adds `rows` to what reads have decoded, unless the part is held.
    pub(crate) fn pay(&mut self, rows: usize) {
        match self {
            Self::Unseen => *self = Self::Seen(rows),
            Self::Seen(seen) | Self::Indexed { seen, .. } => *seen = seen.saturating_add(rows),
            Self::Held { .. } => {}
        }
    }
}

/// What [`Reader::decoded`] says a read of a part it does not hold should do.
#[derive(Debug)]
pub(crate) enum Undecoded {
    /// Read the part's pages, at the positions when there are some.
    Read,
    /// Decode the part whole and hold it.
    Keep,
    /// Read the rows at the positions through the part's kept runs, which the read has paid for.
    Through(Arc<string::Runs>),
}

/// One page a reader holds, and whether anyone has read it since the pool last looked.
#[derive(Debug, Clone)]
pub(crate) struct Resident {
    pub(crate) page: Arc<HeldPage>,
    pub(crate) used: Arc<AtomicBool>,
}

/// A column laid end to end for a link join, with the flag that says whether it is still held.
pub(crate) type Whole = (Arc<Vector>, Arc<AtomicBool>);

/// Every column's pages of one reader, with how many each column holds and the floor under that.
#[derive(Debug)]
pub(crate) struct Shelf {
    pub(crate) columns: Vec<Mutex<Cached>>,
    /// Every part of each column as decoding left it, made [`SLOT_GROUP`] parts at a time the first
    /// time a read of one of them asks, since a query reads a few of a table's columns and a slot
    /// for every part of every one of them came to 9 MB on ClickBench's hits before the query read
    /// a row. Made a column at a time it was still 12 MB on q24, which reads the ten rows it keeps
    /// out of all 105 columns, ten parts of each out of 2867. See [`PartSlot`].
    pub(crate) parts: Vec<OnceLock<Box<[SlotGroup]>>>,
    /// How many parts the table has, which is how many slots a column gets.
    pub(crate) places: usize,
    /// How many pages each column holds right now. Counted outside the column locks so that the
    /// pool can tell whether a column is at its floor without taking a lock it might be under.
    pub(crate) held: Vec<AtomicUsize>,
    /// How many stripes of one column are kept whatever the budget says. See
    /// [`CACHED_STRIPES_PER_COLUMN`] for what sets it and [`Reader::keep_stripes`] for who raises it.
    pub(crate) kept: AtomicUsize,
    /// Each column laid end to end the way a link join gathers out of it, once a statement has done
    /// that and asked for it to be held. See [`Reader::hold_whole`].
    pub(crate) wholes: Vec<Mutex<Option<Whole>>>,
}

/// How many neighbouring parts of a column have their slots made together. See [`Shelf::parts`].
pub(crate) const SLOT_GROUP: usize = 32;

/// The slots of [`SLOT_GROUP`] neighbouring parts of a column, made when a read first asks for one.
pub(crate) type SlotGroup = OnceLock<Box<[Mutex<PartSlot>]>>;

impl Shelf {
    /// The slot of part `part` of `column`, if a read of the part's group has made its slots.
    pub(crate) fn slot(&self, column: usize, part: usize) -> Option<&Mutex<PartSlot>> {
        self.parts.get(column)?.get()?.get(part / SLOT_GROUP)?.get()?.get(part % SLOT_GROUP)
    }

    /// The slot of part `part` of `column`, making the slots of its group if no read has yet.
    pub(crate) fn made(&self, column: usize, part: usize) -> Option<&Mutex<PartSlot>> {
        let groups = self.parts.get(column)?.get_or_init(|| {
            (0..self.places.div_ceil(SLOT_GROUP)).map(|_| OnceLock::new()).collect()
        });
        let first = part / SLOT_GROUP * SLOT_GROUP;
        let slots = groups.get(part / SLOT_GROUP)?.get_or_init(|| {
            (first..self.places.min(first + SLOT_GROUP))
                .map(|_| Mutex::new(PartSlot::Unseen))
                .collect()
        });
        slots.get(part - first)
    }
}

/// The pages every reader of one database keeps, under one budget in bytes.
///
/// A reader lives as long as the database does, so the pages it holds are what the next query finds
/// already in memory. They used to be four stripes a column, oldest out first, which on TPC-H SF1
/// meant every query read every page of lineitem off the file again and paid the system call for
/// it. Keeping every page there costs 38 MB and took a third of the system time off the suite.
///
/// So the question is no longer how many stripes a column keeps but how many bytes the database
/// does, and one budget answers it for every reader at once. A table nobody queries gives its pages
/// up to one that is being queried, which a count per column cannot do.
///
/// Pages leave by the clock. Each has a bit a read sets, and when the pool is over budget it walks
/// from the oldest: a page with the bit set loses the bit and goes round again, and a page without
/// it goes. That keeps what is read over and over and lets a page one scan read once go first.
///
/// The old count is still a floor. A column never gives up a page while it holds four or fewer,
/// because a scan whose workers evict each other's pages reads a quarter of a megabyte for every
/// part it takes, and a budget of zero is the cache as it was before the pool existed.
#[derive(Debug, Clone, Default)]
pub struct PagePool {
    pub(crate) ring: Arc<Mutex<Ring>>,
    pub(crate) budget: Arc<AtomicUsize>,
    /// Set when the pool should hold pages only and never a decoded part, which is how the tests
    /// that count pages see the pages on their own.
    pub(crate) pages_only: Arc<AtomicBool>,
    /// Set when the statement running now is the last one anything will read through this pool.
    /// See [`PagePool::last_statement`].
    pub(crate) last: Arc<AtomicBool>,
    /// Set by [`PagePool::last_statement`] and never cleared, so that [`PagePool::rereads`] can put
    /// `last` back for a statement that reads nothing twice.
    pub(crate) told: Arc<AtomicBool>,
    /// The columns the statement running now reads more than once, as the table and the column in
    /// lower case, which are the ones whose parts are still held in the last statement. See
    /// [`PagePool::rereads`].
    pub(crate) reread: Arc<RwLock<Vec<(String, String)>>>,
}

#[derive(Debug, Default)]
pub(crate) struct Ring {
    pub(crate) held: VecDeque<Held>,
    pub(crate) bytes: usize,
}

/// One page in the pool, pointing back at the reader that holds it.
///
/// Weak, because a reader that has gone, which every reader does at a checkpoint, should take its
/// pages with it and not have them kept alive by the pool.
#[derive(Debug)]
pub(crate) struct Held {
    pub(crate) shelf: Weak<Shelf>,
    pub(crate) column: usize,
    pub(crate) stripe: usize,
    /// The part of the column in [`Shelf::parts`] when this is a decoded part rather than a page,
    /// and [`WHOLE`] when it is the column in [`Shelf::wholes`].
    pub(crate) part: Option<usize>,
    pub(crate) bytes: usize,
    pub(crate) used: Arc<AtomicBool>,
}

impl PagePool {
    /// A pool that keeps up to `budget` bytes of pages beyond each column's floor.
    #[must_use]
    pub fn new(budget: usize) -> Self {
        let pool = Self::default();
        pool.budget.store(budget, Atomic::Relaxed);
        pool
    }

    /// Whether the pool keeps anything past each column's floor, which a budget of zero says it
    /// does not.
    pub(crate) fn keeps(&self) -> bool {
        self.budget.load(Atomic::Relaxed) > 0 && !self.pages_only.load(Atomic::Relaxed)
    }

    /// Says that no statement after the one about to run will read through this pool, so a read
    /// holds what it decoded only when this statement reads it again.
    ///
    /// A read holds a part the first time it decodes it whole, and a dictionary sweep keeps the
    /// blocks it decodes, so that the next statement asking the same question does not decode them
    /// again. When there is no next statement that is memory for nothing. A shell running a file
    /// knows when it has reached the last statement in it, and ClickBench runs each query that way,
    /// one process a query. A part this statement reads twice is still held on the second read.
    pub fn last_statement(&self) {
        self.told.store(true, Atomic::Relaxed);
        self.last.store(true, Atomic::Relaxed);
    }

    /// Says whether the statement about to run reads some table more than once, so that after
    /// [`PagePool::last_statement`] its reads hold what they decode the way every statement before
    /// the last one does.
    ///
    /// The statement after is not the only one a held part serves. TPC-H q22 reads `customer` once
    /// for the average balance and once for the answer, q02 reads `partsupp` and the suppliers of a
    /// region twice and q20 reads `lineitem` and `part` twice. Holding a part only on its second read
    /// decoded every phone number twice in q22, 19 M instructions of decompression becoming 39 M.
    ///
    /// It is said by column, because holding is only worth it for the column read twice. TPC-H q07
    /// and q08 read `nation` twice, and when that held every part of `lineitem` and `orders` they
    /// read once, each part decoded went into memory of its own that stayed taken to the end, and
    /// the kernel faulting in and zeroing those pages cost about what the query's own work did.
    /// Let go after the chunk, the next part decodes into the same memory. Said by table, q21 held
    /// every part of `lineitem`'s order key that its first scan read, since the table is read three
    /// times, and the walks that read it again never read the key.
    pub fn rereads<S: AsRef<str>>(&self, columns: &[(S, S)]) {
        let columns: Vec<(String, String)> = columns
            .iter()
            .map(|(table, column)| {
                (table.as_ref().to_ascii_lowercase(), column.as_ref().to_ascii_lowercase())
            })
            .collect();
        self.last.store(self.told.load(Atomic::Relaxed) && columns.is_empty(), Atomic::Relaxed);
        *self.reread.write().unwrap_or_else(PoisonError::into_inner) = columns;
    }

    /// A pool with no budget of its own that hears [`PagePool::last_statement`] when `other`
    /// does, for a file a database reads beside its own, the way it reads a Parquet file's mirror.
    #[must_use]
    pub fn following(other: &Self) -> Self {
        Self {
            last: Arc::clone(&other.last),
            told: Arc::clone(&other.told),
            reread: Arc::clone(&other.reread),
            ..Self::default()
        }
    }

    /// Whether [`PagePool::last_statement`] has been said and this statement reads `column` of
    /// `table` once, so that a read of it holds nothing it decodes. See [`PagePool::rereads`].
    pub(crate) fn is_last_for(&self, table: &str, column: &str) -> bool {
        self.told.load(Atomic::Relaxed)
            && !self.reread.read().unwrap_or_else(PoisonError::into_inner).iter().any(|reread| {
                reread.0.eq_ignore_ascii_case(table) && reread.1.eq_ignore_ascii_case(column)
            })
    }

    /// Whether no statement after the one running reads through this pool, whether or not this one
    /// reads a table twice. See [`paid_at`].
    pub(crate) fn is_final(&self) -> bool {
        self.told.load(Atomic::Relaxed)
    }

    /// A pool that keeps up to `budget` bytes of pages and no decoded parts.
    #[must_use]
    pub fn pages_only(budget: usize) -> Self {
        let pool = Self::new(budget);
        pool.pages_only.store(true, Atomic::Relaxed);
        pool
    }

    /// The bytes of pages the pool is counting now.
    ///
    /// # Panics
    ///
    /// If the pool's lock is poisoned, which takes a panic while it was held.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.ring.lock().map_or(0, |ring| ring.bytes)
    }

    /// Counts a page a reader has just taken in, and lets pages go until the pool is back under its
    /// budget or it has looked at every page once.
    ///
    /// Called with no column lock held. The pages that go are chosen under the pool's lock and
    /// dropped under their column's lock afterwards, so no thread ever holds both.
    pub(crate) fn admit(&self, held: Held) {
        let budget = self.budget.load(Atomic::Relaxed);
        let mut gone = Vec::new();
        {
            let Ok(mut ring) = self.ring.lock() else { return };
            ring.bytes += held.bytes;
            ring.held.push_back(held);
            // One lap and no more. A page read since the last pass loses its bit on this one and
            // can only go on a later one, which is the second chance the clock is named for.
            let mut looked = 0;
            let limit = ring.held.len();
            while ring.bytes > budget && looked < limit {
                looked += 1;
                let Some(entry) = ring.held.pop_front() else { break };
                let Some(shelf) = entry.shelf.upgrade() else {
                    ring.bytes -= entry.bytes;
                    continue;
                };
                if entry.used.swap(false, Atomic::Relaxed) {
                    ring.held.push_back(entry);
                    continue;
                }
                if entry.part.is_some() {
                    ring.bytes -= entry.bytes;
                    gone.push((shelf, entry));
                    continue;
                }
                let count = &shelf.held[entry.column];
                if count.load(Atomic::Relaxed) <= shelf.kept.load(Atomic::Relaxed).max(1) {
                    ring.held.push_back(entry);
                    continue;
                }
                count.fetch_sub(1, Atomic::Relaxed);
                ring.bytes -= entry.bytes;
                gone.push((shelf, entry));
            }
            // A reader that has gone leaves its entries behind, and with a budget nobody reaches
            // they would pile up one checkpoint after another. The front is where the oldest are.
            while ring.held.front().is_some_and(|entry| entry.shelf.strong_count() == 0) {
                if let Some(entry) = ring.held.pop_front() {
                    ring.bytes -= entry.bytes;
                }
            }
        }
        for (shelf, entry) in gone {
            if entry.part == Some(WHOLE) {
                let Some(Ok(mut held)) = shelf.wholes.get(entry.column).map(Mutex::lock) else {
                    continue;
                };
                if held.as_ref().is_some_and(|(_, used)| Arc::ptr_eq(used, &entry.used)) {
                    let _vector = held.take();
                    drop(held);
                }
                continue;
            }
            if let Some(part) = entry.part {
                let Some(Ok(mut held)) = shelf.slot(entry.column, part).map(Mutex::lock) else {
                    continue;
                };
                match &*held {
                    PartSlot::Held { used, .. } if Arc::ptr_eq(used, &entry.used) => {
                        // Dropped after the lock is let go, since the last holder frees the vector.
                        let _vector = std::mem::take(&mut *held);
                        drop(held);
                    }
                    // The runs go and what reads have paid stays.
                    PartSlot::Indexed { seen, used, .. } if Arc::ptr_eq(used, &entry.used) => {
                        let seen = *seen;
                        let _runs = std::mem::replace(&mut *held, PartSlot::Seen(seen));
                        drop(held);
                    }
                    _ => {}
                }
                continue;
            }
            let Ok(mut cached) = shelf.columns[entry.column].lock() else { continue };
            if let Some(slot) = cached.pages.get_mut(entry.stripe)
                && slot.as_ref().is_some_and(|slot| Arc::ptr_eq(&slot.used, &entry.used))
            {
                *slot = None;
            }
        }
    }
}

/// The part a [`Held`] names when what it holds is a whole column rather than one part of it.
pub(crate) const WHOLE: usize = usize::MAX;

/// Stripes of one column a reader keeps the bytes of, when nobody has asked for more.
///
/// This has to hold at least as many stripes as a column has workers in it at once, or the workers
/// evict each other's pages and read them again. Four is what a scan that hands parts out in order
/// needs, because then every worker is within a few parts of every other and at most a couple of
/// stripes are open at a time. A scan that hands a whole stripe to each worker has one stripe open
/// per worker for the length of that stripe, and it says so with [`Reader::keep_stripes`] rather
/// than paying for sixteen slots on every table that is read one part at a time.
///
/// It multiplies by the page size, which is a quarter of a megabyte for a four byte column, and by
/// the number of columns a query touches.
pub(crate) const CACHED_STRIPES_PER_COLUMN: usize = 4;

/// The sieves of one stripe of one column, once somebody has asked for them.
pub(crate) type SieveSlot = OnceLock<Arc<Vec<Option<Sieve>>>>;

pub(crate) type RangeSlot = OnceLock<Arc<Vec<Range>>>;

/// How many values of a dictionary each row asked about stands for before the dictionary turns its
/// sorted order round for a grouped min or max.
///
/// The map is four bytes a value. A row read out of the payload instead decodes the block of values
/// it is in, which is kept, and a block of a thousand ClickBench URLs is about seventy kilobytes. So
/// the map holds less once the rows come to about one for every seventeen thousand values, which is
/// what q23 showed: its 1091 rows over 2.6 million URLs held 22 MB more read out of the payload than
/// with the map. A power of two under that.
pub(crate) const RANKS_WORTH: usize = 16384;

#[derive(Debug)]
pub(crate) struct CaskText {
    pub(crate) file: Arc<File>,
    /// What keeps the payload from being written over while a vector over this still reads it.
    pub(crate) _hold: Arc<free::Hold>,
    /// How many values the dictionary holds.
    pub(crate) values: usize,
    /// Where each value ends inside its payload block, packed at `offset_bits` in runs of
    /// [`TEXT_OFFSET_RUN`].
    ///
    /// Ends rather than starts, because then a block of 1,024 values is 1,024 numbers rather than
    /// 1,025: the start of a value is the end of the one before it, and the first value of a block
    /// starts at zero by construction. Relative to the block rather than to the payload, because a
    /// reader decodes a whole block and slices it, so an offset into the payload is a number it
    /// would have to subtract a base from anyway.
    ///
    /// The bytes are the index as it was read, or its range of the mapped file, so the offsets
    /// start after the header, and [`Self::packed`] is where they are read from.
    ///
    /// Mapped where the file is. On a dictionary of millions of values the offsets are megabytes,
    /// `URL` and `Referer` on ClickBench six apiece, and a query reading a few hundred rows of a
    /// column touches a few pages of them. Read into memory they were all resident from the moment
    /// the column was opened, 12 MB of the 54 MB heap of ClickBench q40, which reads 600 rows. Left
    /// in the page cache they cost the pages a read lands in.
    pub(crate) offsets: PageBytes,
    /// Bits one offset is packed at, which is what the largest block of this column spans and is the
    /// same for every block of it.
    pub(crate) offset_bits: usize,
    /// The same ends unpacked, built once enough readers have asked for one at a time.
    ///
    /// Reading one offset out of the packed form costs about fifty instructions: a division to find
    /// the run, a bounds check to slice it, a shift to reach the bit the value starts at and a
    /// narrowing on the way out. That is the right price for a reader that wants a handful. It is
    /// the wrong price for `STRLEN` over a column, which asks for one per row and nothing else, and
    /// where a million of them was a third of ClickBench 28.
    ///
    /// With the ends unpacked every read is a load, and a vector of lengths is one loop over them.
    /// The table is built only once the reads say it will be used, which is what
    /// [`Self::ends_worth_unpacking`] decides and [`Self::ends_asked`] counts towards, because a
    /// table built for a reader that wanted three values is four bytes a value spent on nothing.
    pub(crate) value_ends: OnceLock<Option<Vec<u32>>>,
    /// The length of every value, worked out of [`Self::value_ends`] the first time a vector of
    /// lengths is asked for.
    ///
    /// A length out of the ends is two loads, a test for whether the value opens its block and a
    /// check that it does not end before it starts, which came to thirteen instructions a row on
    /// ClickBench 28. Out of this it is one load. The order is checked once for the whole table
    /// while it is built, and a column that fails it gets no table and goes on reading the ends,
    /// which is where the error is reported. Two bytes a value where every value is short enough,
    /// four otherwise, and only for a column something has asked the length of a vector at a time.
    pub(crate) value_lens: OnceLock<Option<Lengths>>,
    /// How many single offset reads have come in while the table is not built.
    ///
    /// Relaxed, and read only against a threshold, so two threads racing here means the table is
    /// built one read early or one read late. Counting stops the moment the table exists, because
    /// [`OnceLock::get`] settles it before this is touched.
    pub(crate) ends_asked: AtomicUsize,
    /// How many entries the sorted order has, which is the value count.
    pub(crate) ranks: usize,
    /// Where the sorted order starts in the file. It is read a block at a time and only when
    /// something searches it, so a query that never compares this column against a literal never
    /// touches it at all.
    pub(crate) rank_at: u64,
    /// Where each block of the sorted order ends, as a byte offset from `rank_at`. A block is packed
    /// at whatever width its own heads need, so unlike the entries it replaced its length is not
    /// arithmetic on the block number.
    pub(crate) rank_ends: Vec<u64>,
    pub(crate) rank_hashes: Vec<u64>,
    pub(crate) rank_blocks: Vec<OnceLock<Result<Vec<u8>>>>,
    /// Bits one code is packed at, which is what the value count needs and is the same for every
    /// block of the column.
    pub(crate) code_bits: usize,
    /// The sorted order turned round, built the first time a reader asks for it.
    ///
    /// Four bytes per value against the four the offsets already hold, so a column that has this is
    /// carrying half again what it carried before rather than something of a new order. It is built
    /// only when something asks, which is a grouped min or max over this column and nothing else,
    /// and that reader was going to read the payload of this column once per row otherwise.
    pub(crate) code_ranks: OnceLock<Option<Vec<u32>>>,
    /// How many rows grouped readers have asked the rank of while [`Self::code_ranks`] is not
    /// built, which [`TextSource::code_ranks_for`] weighs against [`RANKS_WORTH`].
    pub(crate) ranks_asked: AtomicUsize,
    /// Where each block of the payload starts in the file, and how many stored bytes it is.
    ///
    /// Absolute rather than an offset from a base the blocks share, because a block is written the
    /// moment it fills and what comes after it in the file is whatever the load wrote next. A file
    /// old enough to have them back to back is read into these same two lists by adding the base to
    /// the ends it carries, so nothing below here knows which kind of file it came from.
    pub(crate) starts: Vec<u64>,
    pub(crate) lengths: Vec<u64>,
    pub(crate) hashes: Vec<u64>,
    /// Conservative four-byte substring signatures, read only by a compatible LIKE filter.
    pub(crate) grams: Option<CaskGrams>,
    /// The payload, read and decoded a block at a time and kept after that.
    pub(crate) blocks: Vec<OnceLock<Result<Vec<u8>>>>,
    /// The length in characters of every value of a block, worked out the first time `length` asks
    /// for a value in that block.
    ///
    /// Kept instead of the block it was counted out of. `length` reads every row of a column, and
    /// reading the bytes through [`Self::payload_block`] kept every block it touched, which is every
    /// distinct value of the column decoded: seven string columns of ClickBench held 13.9 GB to
    /// answer seven `max(length(...))`. The counts are four bytes a value, so the same scan keeps
    /// the counts and decodes each block once, the same number of times it did before.
    pub(crate) char_lens: Vec<OnceLock<Box<[u32]>>>,
    /// How many decoded payload bytes this column keeps before a sweep stops keeping what it reads.
    /// [`TEXT_KEEP_BUDGET`] everywhere but in the test of the ceiling.
    pub(crate) keep_budget: usize,
    /// The pool's word that no statement after this one reads the column, which has a sweep keep a
    /// block only when it decodes it a second time. See [`PagePool::last_statement`].
    pub(crate) last: Arc<AtomicBool>,
    /// Roughly how many decoded payload bytes are being kept, which is what [`TEXT_KEEP_BUDGET`]
    /// is measured against.
    ///
    /// Roughly, because two threads that keep the same block at the same time both add its length
    /// while [`OnceLock`] keeps one of the two. That makes the count read high and the budget bind
    /// a little early, which is the harmless direction, and it costs one relaxed add a block rather
    /// than a lock on the path every scan of a string column goes through.
    pub(crate) payload_kept: AtomicUsize,
    /// How many times a sweep or a visit has decoded each payload block, counted up to two.
    ///
    /// A sweep keeps a block the first time it decodes it, and a visit the second time. Keeping
    /// nothing on the first sweep held a `URL LIKE` on ten million rows at 97 MB rather than 396,
    /// but it also made the second run of every JOB query that sweeps `name` decode it all again,
    /// and a sweep reads each block once and whole, so what it keeps is what the next statement
    /// reads. [`TEXT_KEEP_BUDGET`] bounds what a column keeps either way.
    pub(crate) swept: Vec<AtomicU8>,
    /// How many blocks [`TextSource::visit_at`] has decoded and dropped because the column was
    /// already holding its [`TEXT_KEEP_BUDGET`].
    ///
    /// A sweep reads the dictionary in order and touches a block once, so dropping what it reads
    /// past the budget costs one decode a block and bounds the column. A visit reads a vector of
    /// codes, and the codes of a scan land all over the dictionary: on ten million rows of
    /// ClickBench each vector of two thousand `URL`s touches about a hundred and forty of its two
    /// and a half thousand blocks, and so does the next one. A cache holding a tenth of the column
    /// still misses half of those, and dropping every block past the budget would decode the
    /// column hundreds of times over to answer one `lower(URL)`. So a visit drops past the budget
    /// only until it has dropped as many blocks as the column has, which is what a read whose codes
    /// are few or clustered never reaches, and keeps what it reads after that, the way a row at a
    /// time read always did. That bounds what a visit can cost over the old read at one more decode
    /// of the column.
    pub(crate) visit_dropped: AtomicUsize,
    /// The boundaries this dictionary has already been searched for, by the value searched for.
    ///
    /// A search is the expensive thing this type does. It settles a probe on the stored head where
    /// it can and reads a value where it cannot, and reading a value decodes the payload block it
    /// sits in, so one search can cost several blocks. The thing that makes remembering worth it is
    /// that the same search comes back: a top N asks once a chunk whether anything left can beat its
    /// worst candidate, and the worst candidate settles long before the chunks run out.
    ///
    /// Shared across the instances of a scan rather than kept per instance, because each of them has
    /// its own worst candidate and all of them are searching the same dictionary. One lock per chunk
    /// is nothing next to a probe of a file.
    ///
    /// Bounded by [`TEXT_SEARCH_MEMO`] and emptied rather than evicted when it is full. What fills
    /// it is a top N improving its bound, which happens a few dozen times and then stops, so the
    /// bound is there for the filter that searches for a different literal every chunk rather than
    /// for anything this is meant to help.
    pub(crate) searched: Mutex<HashMap<Vec<u8>, (usize, bool)>>,
}

#[derive(Debug)]
pub(crate) struct CaskGrams {
    pub(crate) start: u64,
    pub(crate) length: usize,
    /// How long one block's signature is.
    pub(crate) width: usize,
    pub(crate) hash: u64,
    /// For each literal asked about lately, whether each block might hold it.
    ///
    /// The answer for every block at once, worked out by one pass over the signatures a window at a
    /// time, rather than the signatures read in and kept. On ClickBench `URL` they are 21 MB for
    /// ten million rows and a verdict is 2,650 flags, and a filter asks the same question of every
    /// block, so the pass is paid once and what stays resident is the flags.
    pub(crate) verdicts: Mutex<Vec<Verdict>>,
}

/// A literal and whether each block might hold it.
pub(crate) type Verdict = (Vec<u8>, Arc<[bool]>);

/// How many literals a column remembers the verdicts of.
pub(crate) const GRAM_VERDICTS: usize = 8;

impl CaskGrams {
    /// Whether each block might hold `literal`, remembered or worked out now.
    ///
    /// The lock is held over the pass so that the threads of one scan, which all ask about the
    /// same literal at the start, read the signatures once between them.
    pub(crate) fn verdicts(&self, file: &File, literal: &[u8]) -> Result<Arc<[bool]>> {
        let mut held = self.verdicts.lock().map_err(|_| invalid("a poisoned signature verdict"))?;
        if let Some((_, verdict)) = held.iter().find(|(asked, _)| asked == literal) {
            return Ok(Arc::clone(verdict));
        }
        let wanted = literal.windows(4).map(|gram| gram_bits(gram, self.width)).collect::<Vec<_>>();
        let mut verdict = Vec::with_capacity(self.length / self.width);
        let window = GRAM_WINDOW / self.width * self.width;
        let hash = walk_checksummed(file, self.start, self.length, window, |bytes| {
            verdict.extend(bytes.chunks(self.width).map(|bits| {
                wanted
                    .iter()
                    .flatten()
                    .all(|&bit| bits.get(bit / 8).is_some_and(|byte| byte & (1 << (bit % 8)) != 0))
            }));
            Ok(())
        })?;
        if hash != self.hash {
            return Err(invalid("global dictionary substring signatures checksum differs"));
        }
        let verdict: Arc<[bool]> = verdict.into();
        if held.len() >= GRAM_VERDICTS {
            held.remove(0);
        }
        held.push((literal.to_vec(), Arc::clone(&verdict)));
        Ok(verdict)
    }

    pub(crate) fn footprint(&self) -> usize {
        self.verdicts.lock().map_or(0, |held| {
            held.iter().map(|(asked, verdict)| asked.capacity() + verdict.len()).sum()
        })
    }
}

/// How many searched for values a column's dictionary remembers the boundary of.
///
/// See [`CaskText::searched`]. Small because the case it is for repeats one value, not because a
/// larger one would be wrong.
pub(crate) const TEXT_SEARCH_MEMO: usize = 64;

/// How a read borrows a block of a string column's dictionary, which decides whether a block it
/// decodes is kept. See [`CaskText::loaned_block`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Loan {
    /// A read of values in order. It keeps a block the first time it decodes it before the last
    /// statement, since the next statement is likely to read it again, and in the last statement
    /// the third time.
    ///
    /// Not the second. A caller that reads in order remembers what it made of the values, a `LIKE`
    /// or a `regexp_replace` a group at a time, and a second decode in one statement is mostly that
    /// caller deciding the rest of a group it first asked a few values of. It does not come back
    /// after that. Keeping the block on that decode held 50 MB of `Title` and `URL` in ClickBench
    /// q23 that nothing read again. A third decode is something else reading the block, an arm of
    /// an `OR` of patterns over the same column, and that keeps it for the arms still to come.
    InOrder,
    /// A read by code rather than in order. It keeps only on the second decode, and stops dropping
    /// once it has dropped a column's worth of blocks, for the reason
    /// [`CaskText::visit_dropped`] gives.
    Scattered,
    /// A read of every value in the block by a caller that remembers what it made of each one.
    ///
    /// That caller will not ask for the block again, so in the last statement there is no one left
    /// to keep it for, even when it is the block's second decode. A `LIKE` deciding a whole group
    /// the second time a chunk lands in it is this read, and keeping the block because it was the
    /// second decode held 80 MB of `Title` and `URL` in ClickBench q23 for a filter already
    /// answered.
    Whole,
}

/// How many values of a dictionary go in one block of the payload.
///
/// The block is the unit the string cascade encodes, the unit a checksum covers, and the unit a
/// reader has to decode to get at a single value, so it is the one number the payload format turns
/// on. Blocking by values rather than by bytes is what keeps a value out of two blocks at once: the
/// block holding a code is `code / TEXT_PAYLOAD_VALUES` and nothing has to be stitched.
///
/// A probe on the five ClickBench columns that have a dictionary worth the name, written up on
/// #347, measured the ratio and the decode speed at 128, 256, 512, 1,024 and 4,096 values. Both get
/// better all the way up, because front coding and the LZ matcher have more to look back at and
/// because the per chunk setup is spread over more values. What stops it is the point read: a query
/// that wants ten values has to decode ten blocks, so the block is what a lookup costs. At 1,024
/// values a block is between 67 KB and 394 KB decoded across those five columns, and the ratios are
/// 2.3 to 4.5. Going up to 4,096 buys two to six percent more and makes a block as much as 1.5 MB.
/// Going down to 512 gives up five to nine percent.
pub(crate) const TEXT_PAYLOAD_VALUES: usize = 1024;

/// Eight KiB per payload block, which is what makes a four-byte substring a useful negative test on
/// a column of URLs.
///
/// Two KiB was the first answer and on ClickBench `URL` it proved almost nothing. A block of 1,024
/// sorted URLs holds about seventeen thousand distinct four-byte grams, and at two bits each that
/// set nine in ten of the sixteen thousand bits there were, so `LIKE '%google%'` passed most blocks
/// it had no match in and decoded them. At eight KiB four bits in ten are set, and of the 2,650
/// blocks of `URL` in ten million rows a needle that is in none of them passes 36. The signatures
/// are not read into memory, see [`CaskGrams::verdicts`], so the width costs file and not
/// resident memory.
pub(crate) const TEXT_GRAM_BYTES: usize = 8192;

/// The signature width of a format 28 file, which is still read.
pub(crate) const NARROW_GRAM_BYTES: usize = 2048;

/// How much of a column's signatures a verdict reads at a time.
pub(crate) const GRAM_WINDOW: usize = 256 << 10;

/// A fast mixing step for exactly four bytes, shared by load and query, into a signature of
/// `width` bytes.
pub(crate) fn gram_bits(bytes: &[u8], width: usize) -> [usize; 2] {
    let original = u32::from_le_bytes(bytes.try_into().expect("a four-byte gram"));
    let mut first = original ^ (original >> 16);
    first = first.wrapping_mul(0x7feb_352d);
    first ^= first >> 15;
    let mut second = original ^ (original >> 17);
    second = second.wrapping_mul(0x846c_a68b);
    second ^= second >> 16;
    let mask = width * 8 - 1;
    [(first as usize) & mask, (second as usize) & mask]
}

/// How many decoded payload bytes one dictionary keeps before a sweep stops keeping what it reads.
///
/// A sweep of the whole dictionary decodes every block whatever it does, and the only question is
/// whether it hangs on to them. Keeping all of them is 4.2 GB on ClickBench `URL` at a hundred
/// million rows, which is what #997 was right to stop. Keeping none of them means the next query
/// asking the same thing decodes all of it again, and on the same column at a million rows that
/// took a `LIKE` from 2.7 ms to 16.2 ms, because the decode used to be paid once by a session and
/// is now paid by every statement in it. Neither end is the answer. A bound is.
///
/// So a sweep keeps what it decodes until the column is holding this much and decodes without
/// keeping after that. At a million rows the five ClickBench string columns decode to between 8 MB
/// and 85 MB, so they sit inside it and a repeated `LIKE` reads a decoded block rather than a
/// stored one. At a hundred million rows `URL` fills it and the rest of that column is read and
/// dropped, which is the old cost on the part that does not fit and none of the old footprint.
///
/// Two hundred and fifty six megabytes a column is a number and not a policy, and the policy is
/// what should replace it: this wants to be a buffer pool over the whole database, sized against
/// the memory limit the session was given, with the blocks of every column competing for it and the
/// least useful one evicted. That is F2 work. What is here is the part of it that can be written
/// without an eviction order, which is a ceiling.
pub(crate) const TEXT_KEEP_BUDGET: usize = 256 * 1024 * 1024;

/// The length of every value of a column, as narrow as the longest of them allows.
///
/// The table is read at the codes a vector holds, which on a column the size of ClickBench `URL`
/// land all over it, so what a length costs is whether its line is in cache. Half a million URLs
/// are two megabytes at four bytes a length and one at two, which is the difference between the
/// table sitting in the second level cache or not.
#[derive(Debug)]
pub(crate) enum Lengths {
    /// Every length fits in sixteen bits.
    Narrow(Vec<u16>),
    /// Some value is longer than that.
    Wide(Vec<u32>),
}

impl Lengths {
    /// The lengths at `indices`, appended to `into`, and zero for a position past the end, which
    /// is what a row at a time read says.
    pub(crate) fn extend_at(&self, indices: &[u32], into: &mut Vec<i64>) {
        match self {
            Lengths::Narrow(lens) => into.extend(
                indices
                    .iter()
                    .map(|&index| lens.get(index as usize).map_or(0, |&len| i64::from(len))),
            ),
            Lengths::Wide(lens) => into.extend(
                indices
                    .iter()
                    .map(|&index| lens.get(index as usize).map_or(0, |&len| i64::from(len))),
            ),
        }
    }

    /// The bytes the table holds on to.
    pub(crate) fn footprint(&self) -> usize {
        match self {
            Lengths::Narrow(lens) => lens.capacity() * size_of::<u16>(),
            Lengths::Wide(lens) => lens.capacity() * size_of::<u32>(),
        }
    }
}

/// The length of every value out of where each one ends inside its payload block, or `None` for
/// ends that go backwards somewhere inside a block.
///
/// A value that opens a block starts at zero and every other one starts where the value before it
/// ends, so a block is a run of differences.
///
/// Built at two bytes a length straight away, and built again at four only when some value turns
/// out too long for that, which is rare enough that the second pass is not worth avoiding.
pub(crate) fn lengths_of(ends: &[u32]) -> Option<Lengths> {
    match lengths_as::<u16>(ends)? {
        Some(narrow) => Some(Lengths::Narrow(narrow)),
        None => lengths_as::<u32>(ends)?.map(Lengths::Wide),
    }
}

/// [`lengths_of`] at one width: `None` for ends that go backwards, and `Some(None)` for a length
/// that does not fit in `T`.
pub(crate) fn lengths_as<T: TryFrom<u32>>(ends: &[u32]) -> Option<Option<Vec<T>>> {
    let mut lens = Vec::with_capacity(ends.len());
    for block in ends.chunks(TEXT_PAYLOAD_VALUES) {
        let mut start = 0;
        for &end in block {
            let Ok(len) = T::try_from(end.checked_sub(start)?) else {
                return Some(None);
            };
            lens.push(len);
            start = end;
        }
    }
    Some(Some(lens))
}

/// How many offsets go in one packed run.
///
/// A payload block holds 1,024 values and `bitpack::pack_tail` takes fewer than 1,024 at a time,
/// since a whole unit of that many belongs in the transposed layout instead. So the offsets of a
/// block go in two runs. Five hundred and twelve values at any width is a whole number of bytes, so
/// a run starts where a multiply says it does and nothing is padded.
pub(crate) const TEXT_OFFSET_RUN: usize = 512;

/// Bytes at the front of a global dictionary index: the value count, the values a payload block
/// holds, the block count and the bits an offset is packed at.
pub(crate) const DICTIONARY_HEADER: usize = 16;

/// Set beside the offset width in the fourth word of a global dictionary index, meaning each
/// payload block says where in the file it starts and how long it is, rather than sitting directly
/// behind the block before it.
///
/// In that word rather than in a word of its own because the width is at most 32 and lives in a
/// `u32`, so the top of it has never been anything. A build old enough not to know the flag reads
/// the file's format before it reads any of this and refuses it there, and if it somehow did get
/// here it would find an offset width of two billion and say so.
///
/// The point of the flag is that a block written the moment it fills does not know what will be
/// written after it, so the payload of a column cannot be one run of bytes unless the whole column
/// is held until the file is closed. That is the memory the load cannot afford. What it costs is
/// eight bytes a block, against the block being a thousand values.
pub(crate) const DICTIONARY_SCATTERED: u32 = 1 << 31;
/// The dictionary index carries one four-byte substring signature per payload block.
pub(crate) const DICTIONARY_GRAMS: u32 = 1 << 30;
/// Each signature is [`TEXT_GRAM_BYTES`] long rather than the [`NARROW_GRAM_BYTES`] a format 28
/// file wrote.
pub(crate) const DICTIONARY_WIDE_GRAMS: u32 = 1 << 29;
/// Every flag the width word of a dictionary can carry above the offset width.
pub(crate) const DICTIONARY_FLAGS: u32 =
    DICTIONARY_SCATTERED | DICTIONARY_GRAMS | DICTIONARY_WIDE_GRAMS;

/// How many entries of a dictionary's sorted order sit in one block that is read and checked as a
/// unit.
///
/// Five hundred and twelve entries is between two and three kilobytes on the ClickBench string
/// columns, which is well under a page. A binary search over half a million entries makes nineteen
/// probes, and the first ten land in ten different blocks while the last nine land in the one block
/// that holds the answer, so the whole search reads about thirty kilobytes of a megabyte of order. A
/// smaller block would save a little on the early probes, cost a checksum and an end list four times
/// as long, and give the heads less to share a base with. A larger one would read more than it uses
/// on every probe.
pub(crate) const TEXT_RANK_BLOCK: usize = 512;

/// Bytes at the front of a rank block, which is the base of its heads and the width they are packed
/// at.
///
/// An entry used to be twelve bytes flat, eight for the head and four for the code, and on the five
/// ClickBench columns that have a dictionary worth the name that was 744 MB of a 12.2 GB file. Both
/// halves of it are nearly empty. The heads are the first eight bytes of the values in sorted order,
/// so a block of five hundred and twelve of them spans a tiny slice of the column, and on a column of
/// URLs they are all `http://w` and the block holds one distinct head. The codes are positions in a
/// dictionary of eighteen million, which is twenty five bits and not thirty two.
///
/// So a block now writes the smallest head in it, the bits the largest is above that, and the heads
/// and the codes packed at the width each needs. A block where every head agrees costs nine bytes
/// and the codes.
pub(crate) const RANK_BLOCK_HEADER: usize = size_of::<u64>() + 1;

impl CaskText {
    /// One block of the payload, read and decoded the first time anything asks for a value in it.
    ///
    /// The bytes handed back are the values of the block laid end to end, which is what the offsets
    /// describe, so a caller slices it with the offsets it already has. Where the block sits in the
    /// file is the only thing the caller cannot work out for itself, because the stored form is
    /// shorter than the decoded one and by a different amount in every block.
    pub(crate) fn payload_block(&self, block: usize) -> Result<Option<&[u8]>> {
        let Some(slot) = self.blocks.get(block) else { return Ok(None) };
        let bytes = slot.get_or_init(|| self.decode_block(block)).as_ref().map_err(Clone::clone)?;
        Ok(Some(bytes.as_slice()))
    }

    /// The character length of every value in one block, counted the first time it is asked for.
    ///
    /// The block is read out of [`Self::blocks`] where something already kept it and decoded and
    /// dropped where nothing did, so counting never adds a block to what this column holds. Two
    /// threads asking for the same block at once both count it and one of the two answers is kept,
    /// which costs a decode and is cheaper than a lock on every lookup.
    pub(crate) fn block_chars(&self, block: usize) -> Result<&[u32]> {
        let slot = self
            .char_lens
            .get(block)
            .ok_or_else(|| invalid("a block past the global dictionary"))?;
        if let Some(lens) = slot.get() {
            return Ok(lens);
        }
        let decoded;
        let bytes: &[u8] = match self.blocks.get(block).and_then(OnceLock::get) {
            Some(Ok(kept)) => kept,
            _ => {
                decoded = self.decode_block(block)?;
                &decoded
            }
        };
        let first = block * TEXT_PAYLOAD_VALUES;
        let last = (first + TEXT_PAYLOAD_VALUES).min(self.values);
        let ends = self.ends_within(first, last)?;
        if ends.len() != last - first {
            return Err(invalid("global dictionary offsets are short"));
        }
        let mut lens = Vec::with_capacity(ends.len());
        let mut start = u64::from(self.start_within(first)?);
        for &end in &ends {
            let value = usize::try_from(start)
                .ok()
                .zip(usize::try_from(end).ok())
                .and_then(|(from, to)| bytes.get(from..to))
                .ok_or_else(|| invalid("global dictionary value is past its block"))?;
            // A continuation byte of UTF-8 is `0b10xx_xxxx` and every other byte starts a
            // character, so the bytes that are not continuations are the characters.
            let characters = value.iter().filter(|byte| (**byte as i8) >= -0x40).count();
            lens.push(u32::try_from(characters).unwrap_or(u32::MAX));
            start = end;
        }
        Ok(slot.get_or_init(|| lens.into_boxed_slice()))
    }

    /// Reads and decodes one block of the payload, without deciding who keeps it.
    ///
    /// [`Self::payload_block`] keeps it forever, which is what a point read wants and what a walk
    /// of the whole dictionary must not do. Both call this and they differ in nothing else.
    ///
    /// The stored block is read into a buffer the thread keeps, since it is dropped as soon as it
    /// is decoded. A walk of the whole dictionary decodes thousands of blocks, and each one used to
    /// take and zero an allocation of its own to read into.
    pub(crate) fn decode_block(&self, block: usize) -> Result<Vec<u8>> {
        self.decode_leading(block, TEXT_PAYLOAD_VALUES)
    }

    /// [`Self::decode_block`] for the first `count` values of the block alone, which is all a read
    /// that keeps nothing wants when the values it asks for are all near the front.
    ///
    /// A block's values are rebuilt in order, so the bytes of a value come out of the decode no
    /// sooner than every value before it, and none after it are needed. The sample a plan runs a
    /// pattern over lands one row in each of thousands of blocks of `URL` and `Title`, and decoding
    /// each of those whole to read one value from it was a sixth of ClickBench q21 to q24.
    pub(crate) fn decode_leading(&self, block: usize, count: usize) -> Result<Vec<u8>> {
        thread_local! {
            static STORED: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
        }
        let len = usize::try_from(self.lengths[block])
            .map_err(|_| invalid("global dictionary block does not fit in memory"))?;
        let first = block * TEXT_PAYLOAD_VALUES;
        let held = TEXT_PAYLOAD_VALUES.min(self.values - first);
        let count = count.min(held);
        if count == 0 {
            return Ok(Vec::new());
        }
        let want = self.end_within(first + count - 1)? as usize;
        let bytes = STORED.with_borrow_mut(|stored| {
            if stored.len() < len {
                stored.resize(len, 0);
            }
            let stored = &mut stored[..len];
            read_at(&self.file, self.starts[block], stored)?;
            if checksum(stored) != self.hashes[block] {
                return Err(invalid("global dictionary payload checksum differs"));
            }
            if count < held {
                return string::decode_leading(stored, count);
            }
            let values = string::decode_flat(stored)?;
            if values.len() != held {
                return Err(invalid("global dictionary block holds the wrong value count"));
            }
            Ok(values.into_bytes())
        })?;
        if bytes.len() != want {
            return Err(invalid("global dictionary block decodes to the wrong length"));
        }
        Ok(bytes)
    }

    /// The block holding a value that a read hands over on loan, kept or decoded for the call.
    ///
    /// A block something already kept is read where it is. One nothing kept is kept the second
    /// time a loaned read decodes it while the column is holding less than [`Self::keep_budget`],
    /// and decoded into `decoded` and dropped with it otherwise, which is the policy
    /// [`TextSource::sweep`] explains, with the exceptions [`Loan`] lists.
    ///
    /// Only the first `count` values of a block decoded for the call are there, see
    /// [`Self::decode_leading`]. A block kept or read where it is kept has all of them.
    pub(crate) fn loaned_block<'a>(
        &'a self,
        block: usize,
        count: usize,
        decoded: &'a mut Vec<u8>,
        loan: Loan,
    ) -> Result<&'a [u8]> {
        let kept = self.blocks.get(block).and_then(OnceLock::get);
        if let Some(Ok(kept)) = kept {
            return Ok(kept);
        }
        let before = match (kept, self.swept.get(block)) {
            (None, Some(swept)) => swept
                .fetch_update(Atomic::Relaxed, Atomic::Relaxed, |count| {
                    (count < 2).then_some(count + 1)
                })
                .unwrap_or_else(|count| count),
            _ => 0,
        };
        let last = self.last.load(Atomic::Relaxed);
        let scattered = loan == Loan::Scattered;
        let wanted = match loan {
            Loan::InOrder => before >= 2 || !last,
            Loan::Scattered => before >= 1,
            Loan::Whole => !last,
        };
        let keep = wanted
            && (self.payload_kept.load(Atomic::Relaxed) < self.keep_budget
                || (scattered && self.visit_dropped.load(Atomic::Relaxed) >= self.blocks.len()));
        if keep {
            let kept = self
                .payload_block(block)?
                .ok_or_else(|| invalid("global dictionary block is past the payload"))?;
            self.payload_kept.fetch_add(kept.len(), Atomic::Relaxed);
            return Ok(kept);
        }
        *decoded = self.decode_leading(block, count)?;
        if scattered && before >= 1 {
            self.visit_dropped.fetch_add(1, Atomic::Relaxed);
        }
        Ok(decoded)
    }

    /// How many single offset reads make [`Self::value_ends`] worth building.
    ///
    /// As many reads as the dictionary has values. Building the table costs about thirty
    /// instructions a value once the fresh pages it lands in are counted, and a read out of it saves
    /// about thirty five, so it repays itself after roughly one read per value. The reads so far are
    /// the only guess there is at the reads to come, and waiting until they match the size of the
    /// dictionary is betting that a column read that much will be read that much again.
    ///
    /// A sixteenth was the first answer, from counting the unpacking alone at three instructions a
    /// value. ClickBench 38 showed what that missed: it reads about twenty thousand titles a
    /// statement out of a dictionary of three hundred and fifty thousand, crossed a sixteenth in its
    /// second statement and was two percent slower for a table it did not read enough to repay. A
    /// scan asking for the length of every row crosses it part way through its first statement on
    /// ClickBench, where a string column has about two rows for every value, and a filter that keeps
    /// a few thousand rows never does. The floor is there
    /// because a short dictionary would otherwise build a table for a handful of reads.
    pub(crate) fn ends_worth_unpacking(&self) -> usize {
        self.values.max(TEXT_PAYLOAD_VALUES)
    }

    /// The unpacked ends, if they are built or if this read is the one that makes them worth it.
    pub(crate) fn value_ends(&self) -> Option<&[u32]> {
        if let Some(built) = self.value_ends.get() {
            return built.as_deref();
        }
        if self.ends_asked.fetch_add(1, Atomic::Relaxed) < self.ends_worth_unpacking() {
            return None;
        }
        self.value_ends.get_or_init(|| self.unpack_ends()).as_deref()
    }

    /// Every end of the column, a run at a time.
    ///
    /// `None` rather than an error on anything wrong, because this is a cache in front of a reader
    /// that answers the same question. A column whose offsets are short or whose ends do not fit in
    /// four bytes gets no table and the same error it would have got, from the read that wanted it.
    pub(crate) fn unpack_ends(&self) -> Option<Vec<u32>> {
        let mut ends = vec![0u32; self.values];
        for (run, into) in ends.chunks_mut(TEXT_OFFSET_RUN).enumerate() {
            let bytes = self.packed().get(run * TEXT_OFFSET_RUN / 8 * self.offset_bits..)?;
            bitpack::unpack_tail_into(bytes, self.offset_bits, into, |bits| {
                u32::try_from(bits).unwrap_or(u32::MAX)
            })
            .ok()?;
        }
        // An end that did not fit was stored as the sentinel, and a real one cannot reach it because
        // a payload block is far smaller than four gigabytes. So the column keeps the packed reader.
        if ends.contains(&u32::MAX) { None } else { Some(ends) }
    }

    /// Every length of the column, out of the ends a run at a time.
    ///
    /// The same lengths [`lengths_of`] takes out of [`Self::unpack_ends`], without the table of
    /// every end in between. That table is four bytes a value held while the lengths are made, and
    /// on q28 it was 10 MB of `URL` ends beside the 5 MB of lengths, at the query's peak. `None`
    /// for the same columns that gets `None` there.
    pub(crate) fn unpack_lens(&self) -> Option<Lengths> {
        let mut narrow = Vec::with_capacity(self.values);
        let mut wide: Option<Vec<u32>> = None;
        let mut ends = [0_u32; TEXT_OFFSET_RUN];
        let mut start = 0_u32;
        for (run, first) in (0..self.values).step_by(TEXT_OFFSET_RUN).enumerate() {
            let into = &mut ends[..TEXT_OFFSET_RUN.min(self.values - first)];
            let bytes = self.packed().get(run * TEXT_OFFSET_RUN / 8 * self.offset_bits..)?;
            bitpack::unpack_tail_into(bytes, self.offset_bits, into, |bits| {
                u32::try_from(bits).unwrap_or(u32::MAX)
            })
            .ok()?;
            for (index, &end) in (first..).zip(into.iter()) {
                if end == u32::MAX {
                    return None;
                }
                if index % TEXT_PAYLOAD_VALUES == 0 {
                    start = 0;
                }
                let len = end.checked_sub(start)?;
                start = end;
                if let Some(wide) = &mut wide {
                    wide.push(len);
                } else if let Ok(len) = u16::try_from(len) {
                    narrow.push(len);
                } else {
                    let mut lens = Vec::with_capacity(self.values);
                    lens.extend(narrow.iter().copied().map(u32::from));
                    lens.push(len);
                    narrow = Vec::new();
                    wide = Some(lens);
                }
            }
        }
        Some(wide.map_or(Lengths::Narrow(narrow), Lengths::Wide))
    }

    /// The packed offsets, which is the index past its header.
    pub(crate) fn packed(&self) -> &[u8] {
        self.offsets.bytes().get(DICTIONARY_HEADER..).unwrap_or_default()
    }

    /// Where the value at `index` ends inside its payload block.
    pub(crate) fn end_within(&self, index: usize) -> Result<u32> {
        if let Some(ends) = self.value_ends() {
            return ends
                .get(index)
                .copied()
                .ok_or_else(|| invalid("global dictionary offsets are short"));
        }
        self.packed_end(index)
    }

    /// [`Self::end_within`] read out of the packed offsets, whether or not the table is built.
    pub(crate) fn packed_end(&self, index: usize) -> Result<u32> {
        let run = index / TEXT_OFFSET_RUN;
        let bytes = self
            .packed()
            .get(run * TEXT_OFFSET_RUN / 8 * self.offset_bits..)
            .ok_or_else(|| invalid("global dictionary offsets are short"))?;
        let end = bitpack::tail_at(bytes, self.offset_bits, index % TEXT_OFFSET_RUN)
            .map_err(|_| invalid("global dictionary offsets are short"))?;
        u32::try_from(end).map_err(|_| invalid("global dictionary offset is past the payload"))
    }

    /// Where every value in `first..last` ends inside its payload block, in one pass over the runs.
    ///
    /// [`Self::end_within`] answers for one value and pays for it twice over: it shifts a window to
    /// the bit the value starts at, and the copy that fills that window is a length the compiler does
    /// not know, so it is a call to `memcpy` rather than a load. A sweep asked for two of those per
    /// value, one for the end and one for the start that is the end before it, and on the ClickBench
    /// `URL` dictionary of eighteen million that was most of the half second a `LIKE` over it took.
    ///
    /// [`bitpack::unpack_tail_into`] walks the run instead, which makes the window a fixed width and
    /// so an unaligned load, and reads the bit position off a counter. A run is five hundred and
    /// twelve values and a block is two of them, so a block of a thousand and twenty four values
    /// costs two calls here and nothing per value.
    ///
    /// The answer is written straight into the result. A run that is wanted from its first value,
    /// which is every run but the one the sweep starts in, unpacks into its own window of the result
    /// and is never copied. Only a run joined part way through needs the scratch buffer, and there is
    /// at most one of those per sweep, so the buffer is allocated the first time one turns up.
    pub(crate) fn ends_within(&self, first: usize, last: usize) -> Result<Vec<u64>> {
        let mut ends = vec![0u64; last.saturating_sub(first)];
        let mut scratch = Vec::new();
        let mut at = first;
        while at < last {
            let run = at / TEXT_OFFSET_RUN;
            let stop = ((run + 1) * TEXT_OFFSET_RUN).min(last);
            let held = self.values.saturating_sub(run * TEXT_OFFSET_RUN).min(TEXT_OFFSET_RUN);
            let bytes = self
                .packed()
                .get(run * TEXT_OFFSET_RUN / 8 * self.offset_bits..)
                .ok_or_else(|| invalid("global dictionary offsets are short"))?;
            let from = at % TEXT_OFFSET_RUN;
            let upto = stop - run * TEXT_OFFSET_RUN;
            if upto > held || bytes.len() < bitpack::tail_len(held, self.offset_bits) {
                return Err(invalid("global dictionary offsets are short"));
            }
            let into = &mut ends[at - first..stop - first];
            if from == 0 {
                bitpack::unpack_tail_into(bytes, self.offset_bits, into, |bits| bits)
                    .map_err(|_| invalid("global dictionary offsets are short"))?;
            } else {
                scratch.resize(held, 0);
                bitpack::unpack_tail_into(bytes, self.offset_bits, &mut scratch, |bits| bits)
                    .map_err(|_| invalid("global dictionary offsets are short"))?;
                into.copy_from_slice(&scratch[from..upto]);
            }
            at = stop;
        }
        Ok(ends)
    }

    /// Where the value at `index` starts inside its payload block, which is where the value before
    /// it ended unless it is the first of the block.
    pub(crate) fn start_within(&self, index: usize) -> Result<u32> {
        if index.is_multiple_of(TEXT_PAYLOAD_VALUES) { Ok(0) } else { self.end_within(index - 1) }
    }

    /// Where the value at `index` starts and ends inside its payload block.
    ///
    /// The two offsets sit next to each other in the same run unless the value opens one, and a run
    /// of seventeen bit offsets, which is what a block of a thousand strings needs, puts a pair of
    /// them inside one eight byte load. So the common case reads the packed bytes once rather than
    /// twice and does the bounds arithmetic once. This is asked once per string a text column hands
    /// out, and on ClickBench 27 the two reads together were a quarter of the query.
    pub(crate) fn span_within(&self, index: usize) -> Result<(u32, u32)> {
        if let Some(ends) = self.value_ends() {
            let end =
                *ends.get(index).ok_or_else(|| invalid("global dictionary offsets are short"))?;
            // The value before it in the same block, and zero where there is no value before it.
            // `index` is inside the table, so the one under it is too.
            let start = if index.is_multiple_of(TEXT_PAYLOAD_VALUES) { 0 } else { ends[index - 1] };
            if start > end {
                return Err(invalid("global dictionary value ends before it starts"));
            }
            return Ok((start, end));
        }
        self.packed_span(index)
    }

    /// [`Self::span_within`] read out of the packed offsets, whether or not the table is built.
    pub(crate) fn packed_span(&self, index: usize) -> Result<(u32, u32)> {
        let within = index % TEXT_OFFSET_RUN;
        let (start, end) = if within == 0 {
            let start = if index.is_multiple_of(TEXT_PAYLOAD_VALUES) {
                0
            } else {
                self.packed_end(index - 1)?
            };
            (start, self.packed_end(index)?)
        } else {
            let run = index / TEXT_OFFSET_RUN;
            let bytes = self
                .packed()
                .get(run * TEXT_OFFSET_RUN / 8 * self.offset_bits..)
                .ok_or_else(|| invalid("global dictionary offsets are short"))?;
            let (start, end) = bitpack::tail_pair(bytes, self.offset_bits, within)
                .map_err(|_| invalid("global dictionary offsets are short"))?;
            let ends = u32::try_from(end)
                .map_err(|_| invalid("global dictionary offset is past the payload"))?;
            let starts = u32::try_from(start)
                .map_err(|_| invalid("global dictionary offset is past the payload"))?;
            (starts, ends)
        };
        if start > end {
            return Err(invalid("global dictionary value ends before it starts"));
        }
        Ok((start, end))
    }

    /// The block of the sorted order that holds `rank`, and where in it that rank sits.
    ///
    /// The block is read from the file and checked against the hash the index carries for it the
    /// first time anything asks, and kept after that, the same way a payload block is. A search
    /// makes about as many probes as the order has bits, so the whole search reads a handful of
    /// these and never the rest.
    pub(crate) fn rank_parts(&self, rank: usize) -> Result<(&[u8], usize)> {
        let slot = self
            .rank_blocks
            .get(rank / TEXT_RANK_BLOCK)
            .ok_or_else(|| invalid("global dictionary rank is past the order"))?;
        let block = slot
            .get_or_init(|| {
                let mut bytes = Vec::new();
                self.read_rank_block(rank / TEXT_RANK_BLOCK, &mut bytes)?;
                Ok(bytes)
            })
            .as_ref()
            .map_err(Clone::clone)?;
        Ok((block.as_slice(), rank % TEXT_RANK_BLOCK))
    }

    /// Reads block `which` of the sorted order into `bytes`, checked against the hash the index
    /// carries for it.
    pub(crate) fn read_rank_block(&self, which: usize, bytes: &mut Vec<u8>) -> Result<()> {
        let start = if which == 0 { 0 } else { self.rank_ends[which - 1] };
        let end = self.rank_ends[which];
        bytes.clear();
        bytes.resize((end - start) as usize, 0);
        read_at(&self.file, self.rank_at + start, bytes)?;
        let expected = self
            .rank_hashes
            .get(which)
            .ok_or_else(|| invalid("global dictionary rank block has no checksum"))?;
        if checksum(bytes) != *expected {
            return Err(invalid("global dictionary rank checksum differs"));
        }
        Ok(())
    }

    /// The first eight bytes of the value at `rank`, as the integer a comparison reads.
    pub(crate) fn head_at(&self, rank: usize) -> Result<u64> {
        let (block, within) = self.rank_parts(rank)?;
        let (base, width, packed) = rank_heads(block)?;
        let above = bitpack::tail_at(packed, width, within)
            .map_err(|_| invalid("global dictionary rank block is short of heads"))?;
        Ok(base.wrapping_add(above))
    }

    /// The packed codes of one rank block, which follow the heads on the next byte boundary.
    pub(crate) fn rank_codes<'block>(
        &self,
        block: &'block [u8],
        count: usize,
    ) -> Result<&'block [u8]> {
        let (_, width, packed) = rank_heads(block)?;
        packed
            .get(bitpack::tail_len(count, width)..)
            .ok_or_else(|| invalid("global dictionary rank block is short of codes"))
    }

    /// How many entries the block holding `rank` has, which is a full block except at the end.
    pub(crate) fn rank_block_len(&self, rank: usize) -> usize {
        let first = rank / TEXT_RANK_BLOCK * TEXT_RANK_BLOCK;
        TEXT_RANK_BLOCK.min(self.ranks - first)
    }
}

/// The base, the width and the packed bytes of one rank block's heads.
pub(crate) fn rank_heads(block: &[u8]) -> Result<(u64, usize, &[u8])> {
    let header = block
        .get(..RANK_BLOCK_HEADER)
        .ok_or_else(|| invalid("global dictionary rank block is short"))?;
    let base = u64::from_le_bytes(header[..8].try_into().expect("eight bytes"));
    let width = header[8] as usize;
    if width > 64 {
        return Err(invalid("global dictionary rank block packs heads past a word"));
    }
    Ok((base, width, &block[RANK_BLOCK_HEADER..]))
}

/// Bits one offset of a dictionary takes, which is what its widest payload block spans.
///
/// One width for the whole column rather than one a block. A block is 1,024 values of the same
/// column, so the blocks of a column are within a factor of two of each other on every ClickBench
/// string column, and a width a block would save a fraction of a bit and cost a byte a block plus
/// the arithmetic that finds where a block starts.
pub(crate) fn offset_width(ends: &[u32]) -> usize {
    // The ends are already relative to the block the value is in, so the last end of a block is that
    // block's total and the largest end anywhere is the widest block. There is no subtraction left
    // to do and no need to walk the blocks to find where one starts.
    let span = ends.iter().copied().max().unwrap_or(0);
    (u32::BITS - span.leading_zeros()) as usize
}

/// How many bytes `values` offsets take at `bits`, which is what the reader has to know before it
/// has read any of them.
pub(crate) fn offset_bytes(values: usize, bits: usize) -> usize {
    let full = values / TEXT_OFFSET_RUN;
    let rest = values % TEXT_OFFSET_RUN;
    full * TEXT_OFFSET_RUN / 8 * bits + bitpack::tail_len(rest, bits)
}

/// The end of every value within its payload block, packed a run at a time.
/// A run never straddles a block, because [`TEXT_OFFSET_RUN`] divides [`TEXT_PAYLOAD_VALUES`], which
/// is what lets this be a walk of the ends rather than arithmetic against a per block base.
pub(crate) fn encode_offsets(ends: &[u32], bits: usize, out: &mut Vec<u8>) -> Result<()> {
    let mut run = Vec::with_capacity(TEXT_OFFSET_RUN);
    for chunk in ends.chunks(TEXT_OFFSET_RUN) {
        run.clear();
        run.extend(chunk.iter().map(|&end| u64::from(end)));
        bitpack::pack_tail(&run, bits, out)
            .map_err(|_| invalid("global dictionary offsets do not pack"))?;
    }
    Ok(())
}

/// How many bits a code of a dictionary of `values` entries takes.
pub(crate) fn code_width(values: usize) -> usize {
    match u64::try_from(values).unwrap_or(u64::MAX) {
        0 | 1 => 0,
        last => (u64::BITS - (last - 1).leading_zeros()) as usize,
    }
}

impl TextSource for CaskText {
    fn len(&self) -> usize {
        self.values
    }

    fn might_contain(&self, first: usize, literal: &[u8]) -> Result<bool> {
        let Some(grams) = &self.grams else { return Ok(true) };
        if literal.len() < 4 || first >= self.values {
            return Ok(true);
        }
        let verdict = grams.verdicts(&self.file, literal)?;
        Ok(verdict.get(first / TEXT_PAYLOAD_VALUES).copied().unwrap_or(true))
    }

    fn bytes_at(&self, index: usize) -> Result<Option<&[u8]>> {
        if index >= self.values {
            return Ok(None);
        }
        let (start, end) = self.span_within(index)?;
        if start == end {
            return Ok(Some(&[]));
        }
        // A block holds a fixed number of values rather than a fixed number of bytes, so the value
        // is in one block and the offsets already say where in it.
        let block = index / TEXT_PAYLOAD_VALUES;
        let Some(bytes) = self.payload_block(block)? else { return Ok(None) };
        Ok(bytes.get(start as usize..end as usize))
    }

    fn bytes_len_at(&self, index: usize) -> Result<Option<usize>> {
        if index >= self.values {
            return Ok(None);
        }
        let (start, end) = self.span_within(index)?;
        Ok(Some((end - start) as usize))
    }

    /// Every length out of the unpacked ends in one loop, which is the point of having them.
    ///
    /// The whole run of positions counts towards [`Self::ends_worth_unpacking`] at once, because a
    /// caller asking for a vector of lengths has said how many it wants, and a vector of them is
    /// usually enough on its own. Until the table is worth building this is the row at a time read,
    /// the same as the default.
    fn bytes_lens_at(&self, indices: &[u32], into: &mut Vec<i64>) -> Result<()> {
        into.reserve(indices.len());
        // Once the table is built the count has nothing left to decide, and every thread of a scan
        // adding to the one counter moves its cache line from core to core on every chunk.
        if let Some(Some(lens)) = self.value_lens.get() {
            lens.extend_at(indices, into);
            return Ok(());
        }
        // The lengths are built out of ends unpacked for the purpose and dropped, not out of the
        // table of ends. That table is four bytes a value and the lengths are two, and a column
        // that is only asked for lengths would keep both. On q29 that was 11 MB of `Referer` ends
        // held for `STRLEN` alone.
        let asked = self.ends_asked.fetch_add(indices.len(), Atomic::Relaxed) + indices.len();
        let lens = match self.value_ends.get() {
            Some(Some(ends)) => self.value_lens.get_or_init(|| lengths_of(ends)).as_ref(),
            _ if asked >= self.ends_worth_unpacking() => {
                self.value_lens.get_or_init(|| self.unpack_lens()).as_ref()
            }
            _ => None,
        };
        if let Some(lens) = lens {
            lens.extend_at(indices, into);
            return Ok(());
        }
        for &index in indices {
            let index = index as usize;
            // Past the end is no value and so no length, which is what a row at a time read says.
            if index >= self.values {
                into.push(0);
                continue;
            }
            let (start, end) = self.packed_span(index)?;
            into.push(i64::from(end - start));
        }
        Ok(())
    }

    /// Every length in characters out of the counts kept a block at a time, which is what keeps a
    /// scan of `length` from holding the column decoded. See [`CaskText::char_lens`].
    fn chars_lens_at(&self, indices: &[u32], into: &mut Vec<i64>) -> Result<()> {
        into.reserve(indices.len());
        for &index in indices {
            let index = index as usize;
            // Past the end is no value and so no length, which is what a row at a time read says.
            if index >= self.values {
                into.push(0);
                continue;
            }
            let lens = self.block_chars(index / TEXT_PAYLOAD_VALUES)?;
            let len = lens
                .get(index % TEXT_PAYLOAD_VALUES)
                .ok_or_else(|| invalid("global dictionary block holds the wrong value count"))?;
            into.push(i64::from(*len));
        }
        Ok(())
    }

    /// The rest of the block holding `first`, decoded into a buffer that may die with the call.
    ///
    /// A block is the unit this format decodes, so a walk that wants every value is going to decode
    /// every block whatever it does. The question is whether it keeps them, and both answers are
    /// wrong on their own. [`Self::payload_block`] keeps every block it is asked for, so a reader
    /// that walked the whole dictionary through `bytes_at` ended up holding the whole dictionary
    /// decoded, 4.2 GB on ClickBench `URL`. Keeping none of them makes the next statement asking
    /// the same question decode all of it again, which on the same column at a million rows is a
    /// `LIKE` going from 2.7 ms to 16.2 ms.
    ///
    /// So a sweep keeps what it decodes for the second time while the column is under
    /// [`TEXT_KEEP_BUDGET`] and drops it after that. A block already in hand is used where it is there and costs nothing either way.
    fn sweep(
        &self,
        first: usize,
        limit: usize,
        body: &mut dyn FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<usize> {
        let limit = limit.min(self.values);
        if first >= limit {
            return Ok(first);
        }
        let block = first / TEXT_PAYLOAD_VALUES;
        let last = ((block + 1) * TEXT_PAYLOAD_VALUES).min(limit);
        let mut decoded = Vec::new();
        let bytes = self.loaned_block(
            block,
            last - block * TEXT_PAYLOAD_VALUES,
            &mut decoded,
            Loan::InOrder,
        )?;
        let ends = self.ends_within(first, last)?;
        if ends.len() != last - first {
            return Err(invalid("global dictionary offsets are short"));
        }
        let mut start = u64::from(self.start_within(first)?);
        // row at a time: the caller is handed one value after another, and what it does with one is
        // its own business, so there is no shape here for anything but a walk.
        for (index, &end) in (first..last).zip(&ends) {
            let value = usize::try_from(start)
                .ok()
                .zip(usize::try_from(end).ok())
                .and_then(|(from, to)| bytes.get(from..to))
                .ok_or_else(|| invalid("global dictionary value is past its block"))?;
            body(index, value)?;
            start = end;
        }
        Ok(last)
    }

    /// The rest of the block holding `first`, handed over where it lies with the ends of its values
    /// counted from the start of the run.
    fn sweep_runs(&self, first: usize, limit: usize, body: &mut Runs<'_>) -> Result<Option<usize>> {
        let limit = limit.min(self.values);
        if first >= limit {
            return Ok(Some(first));
        }
        let block = first / TEXT_PAYLOAD_VALUES;
        let last = ((block + 1) * TEXT_PAYLOAD_VALUES).min(limit);
        // A run is searched where it lies by a caller that remembers what it made of each value,
        // a `LIKE` deciding a group, so a run that is the whole block is the read [`Loan::Whole`]
        // describes. Read in order instead, the third decode of a block kept it, and a block the
        // sparse rows of a chunk had already been decoded twice for was kept after the group that
        // needed it was decided. That held 40 MB of `Title` in ClickBench q23 that nothing read.
        let whole = first == block * TEXT_PAYLOAD_VALUES
            && last == ((block + 1) * TEXT_PAYLOAD_VALUES).min(self.values);
        let loan = if whole { Loan::Whole } else { Loan::InOrder };
        let mut decoded = Vec::new();
        let bytes =
            self.loaned_block(block, last - block * TEXT_PAYLOAD_VALUES, &mut decoded, loan)?;
        let ends = self.ends_within(first, last)?;
        if ends.len() != last - first {
            return Err(invalid("global dictionary offsets are short"));
        }
        let start = u64::from(self.start_within(first)?);
        let mut before = start;
        let mut within = Vec::with_capacity(ends.len());
        for &end in &ends {
            if end < before {
                return Err(invalid("global dictionary value is past its block"));
            }
            within.push(usize::try_from(end - start).map_err(|_| invalid("offset overflow"))?);
            before = end;
        }
        let run = usize::try_from(start)
            .ok()
            .zip(usize::try_from(before).ok())
            .and_then(|(from, to)| bytes.get(from..to))
            .ok_or_else(|| invalid("global dictionary value is past its block"))?;
        body(first, run, &within)?;
        Ok(Some(last))
    }

    /// The values at `indices` a block at a time, each block read once for the call.
    ///
    /// The positions are put in code order first, because the codes of a vector are in row order
    /// and land all over the dictionary, and read in that order each block a vector touches would
    /// be looked up once for every row in it. Whether a block is kept is
    /// [`CaskText::loaned_block`]'s decision, which keeps at most the budget of this column
    /// until the reads have shown they come back to the same blocks too often for dropping them to
    /// be cheap.
    fn visit_at(
        &self,
        indices: &[u32],
        body: &mut dyn FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut order = (0..indices.len()).collect::<Vec<_>>();
        order.sort_unstable_by_key(|&at| indices[at]);
        let block_of = |at: usize| {
            let index = indices[at] as usize;
            (index < self.values).then_some(index / TEXT_PAYLOAD_VALUES)
        };
        let mut decoded = Vec::new();
        let mut run = 0;
        while run < order.len() {
            let Some(block) = block_of(order[run]) else {
                // Past the end is no value, and every position after this one is past it too.
                for &at in &order[run..] {
                    body(at, &[])?;
                }
                break;
            };
            let upto = run + order[run..].partition_point(|&at| block_of(at) == Some(block));
            let count = indices[order[upto - 1]] as usize + 1 - block * TEXT_PAYLOAD_VALUES;
            let bytes = self.loaned_block(block, count, &mut decoded, Loan::Scattered)?;
            for &at in &order[run..upto] {
                let (start, end) = self.span_within(indices[at] as usize)?;
                let value = bytes
                    .get(start as usize..end as usize)
                    .ok_or_else(|| invalid("global dictionary value is past its block"))?;
                body(at, value)?;
            }
            run = upto;
        }
        Ok(())
    }

    /// Each block the indices land in, decoded once for the call, or read where it is already kept.
    ///
    /// Kept the way [`Self::sweep`] keeps, the second time a block is decoded and under the budget,
    /// so a read that comes once keeps nothing. A call that asks for every value of a block is the
    /// exception in the last statement, for the reason [`Loan::Whole`] gives. A synopsis turned into values is turned once and
    /// remembered by the reader as values. A `LIKE` is not: the memo it fills belongs to its
    /// statement, so the same blocks are asked for again by the next statement, and by each arm of
    /// an `OR` of patterns in the same one. Never keeping them had JOB 14b decode the blocks of
    /// `title` its three patterns touch three times a run, a quarter of the query.
    fn visit(
        &self,
        indices: &[usize],
        body: &mut dyn FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut at = 0;
        let mut decoded = Vec::new();
        while at < indices.len() {
            let block = indices[at] / TEXT_PAYLOAD_VALUES;
            let upto =
                at + indices[at..].partition_point(|&index| index / TEXT_PAYLOAD_VALUES == block);
            let wanted = &indices[at..upto];
            if wanted.iter().any(|&index| index >= self.values) {
                return Err(invalid("a visited value is past the global dictionary"));
            }
            let whole =
                wanted.len() == TEXT_PAYLOAD_VALUES.min(self.values - block * TEXT_PAYLOAD_VALUES);
            let loan = if whole { Loan::Whole } else { Loan::InOrder };
            let count = wanted[wanted.len() - 1] + 1 - block * TEXT_PAYLOAD_VALUES;
            let bytes = self.loaned_block(block, count, &mut decoded, loan)?;
            for (offset, &index) in wanted.iter().enumerate() {
                let (start, end) = self.span_within(index)?;
                let value = bytes
                    .get(start as usize..end as usize)
                    .ok_or_else(|| invalid("global dictionary value is past its block"))?;
                body(at + offset, value)?;
            }
            at = upto;
        }
        Ok(())
    }

    fn ranks(&self) -> Option<usize> {
        (self.ranks > 0).then_some(self.ranks)
    }

    /// The boundary for `wanted`, out of [`Self::searched`] where it is there and put there where
    /// it is not.
    ///
    /// The lock is held over the search rather than dropped and taken again, so that two threads
    /// asking for the same value at the same time do the work once between them. That is the shape
    /// the scan actually arrives in: sixteen instances of a top N, all reading the same column, all
    /// improving their bound over the same early chunks.
    fn below(&self, ranks: usize, wanted: &[u8]) -> Result<(usize, bool)> {
        let mut memo = self.searched.lock().map_err(|_| invalid("a poisoned dictionary search"))?;
        if let Some(&answer) = memo.get(wanted) {
            return Ok(answer);
        }
        let answer = search_below(self, ranks, wanted)?;
        if memo.len() >= TEXT_SEARCH_MEMO {
            memo.clear();
        }
        memo.insert(wanted.to_vec(), answer);
        Ok(answer)
    }

    fn compare_rank(&self, rank: usize, wanted: &[u8]) -> Result<Ordering> {
        // The head settles the probe unless the two values start with the same eight bytes, and
        // only then is a value read. On a column of URLs that is the difference between a search
        // that touches one block of the payload and a search that touches nineteen of them.
        let settled = self.head_at(rank)?.cmp(&head(wanted));
        if settled != Ordering::Equal {
            return Ok(settled);
        }
        let code = self.code_at_rank(rank)?;
        let bytes = self
            .bytes_at(code as usize)?
            .ok_or_else(|| invalid("global dictionary order names a code it does not have"))?;
        Ok(bytes.cmp(wanted))
    }

    fn code_at_rank(&self, rank: usize) -> Result<u32> {
        let (block, within) = self.rank_parts(rank)?;
        let codes = self.rank_codes(block, self.rank_block_len(rank))?;
        let code = bitpack::tail_at(codes, self.code_bits, within)
            .map_err(|_| invalid("global dictionary rank block is short of codes"))?;
        let code = u32::try_from(code)
            .map_err(|_| invalid("global dictionary order names a code it does not have"))?;
        if code as usize >= self.len() {
            return Err(invalid("global dictionary order names a code it does not have"));
        }
        Ok(code)
    }

    /// The map once the rows asked about come to a [`RANKS_WORTH`] share of the values.
    ///
    /// The map is four bytes a value and a read of the whole sorted order, and a reader that looks
    /// up a few rows gets their text out of the payload for less. ClickBench q22 takes `MIN(URL)`
    /// over 44 rows and turned round the order of 2.6 million URLs for them, 10 MB of the 55 MB it
    /// held at its peak. q23 asks about 1091 rows and q29 about 2.7 million, and both build it.
    fn code_ranks_for(&self, rows: usize) -> Option<&[u32]> {
        if self.code_ranks.get().is_none() {
            let asked = self.ranks_asked.fetch_add(rows, Atomic::Relaxed).saturating_add(rows);
            if asked < self.len() / RANKS_WORTH {
                return None;
            }
        }
        self.code_ranks()
    }

    fn code_ranks(&self) -> Option<&[u32]> {
        // The order is a permutation of the positions, so inverting it needs every position to be
        // named exactly once. Anything else and the slice would have holes, and a caller indexing
        // it by a code would read a rank that belongs to nothing.
        if self.ranks == 0 || self.ranks != self.len() {
            return None;
        }
        self.code_ranks
            .get_or_init(|| {
                let mut ranks = vec![u32::MAX; self.ranks];
                // A block at a time rather than a rank at a time, because reading it per rank pays
                // for the bounds check, the division and the lock on every one of them.
                //
                // A block nothing has read yet is read into one buffer that is reused, rather than
                // through `rank_parts`, which would keep every block of the order once this is
                // done with it. The inverse is all anything wants after this, and on the `Referer`
                // column of the ClickBench file the blocks are tens of megabytes held for nothing.
                let mut scratch = Vec::new();
                let mut codes = vec![0u64; TEXT_RANK_BLOCK];
                for first in (0..self.ranks).step_by(TEXT_RANK_BLOCK) {
                    let which = first / TEXT_RANK_BLOCK;
                    let block = match self.rank_blocks.get(which)?.get() {
                        Some(kept) => kept.as_ref().ok()?.as_slice(),
                        None => {
                            self.read_rank_block(which, &mut scratch).ok()?;
                            scratch.as_slice()
                        }
                    };
                    let count = self.rank_block_len(first);
                    let packed = self.rank_codes(block, count).ok()?;
                    let codes = codes.get_mut(..count)?;
                    bitpack::unpack_tail_into(packed, self.code_bits, codes, |bits| bits).ok()?;
                    for (within, &code) in codes.iter().enumerate() {
                        let code = usize::try_from(code).ok()?;
                        *ranks.get_mut(code)? = u32::try_from(first + within).ok()?;
                    }
                }
                if ranks.contains(&u32::MAX) {
                    return None;
                }
                Some(ranks)
            })
            .as_deref()
    }

    fn footprint(&self) -> usize {
        self.offsets.held()
            + self
                .value_ends
                .get()
                .and_then(Option::as_ref)
                .map_or(0, |ends| ends.capacity() * size_of::<u32>())
            + self.value_lens.get().and_then(Option::as_ref).map_or(0, Lengths::footprint)
            + self
                .code_ranks
                .get()
                .and_then(Option::as_ref)
                .map_or(0, |ranks| ranks.capacity() * size_of::<u32>())
            + self.rank_hashes.capacity() * size_of::<u64>()
            + self.rank_ends.capacity() * size_of::<u64>()
            + self.rank_blocks.capacity() * size_of::<OnceLock<Result<Vec<u8>>>>()
            + self
                .rank_blocks
                .iter()
                .filter_map(OnceLock::get)
                .filter_map(|result| result.as_ref().ok())
                .map(Vec::capacity)
                .sum::<usize>()
            + self.blocks.capacity() * size_of::<OnceLock<Result<Vec<u8>>>>()
            + self.char_lens.capacity() * size_of::<OnceLock<Box<[u32]>>>()
            + self
                .char_lens
                .iter()
                .filter_map(OnceLock::get)
                .map(|lens| lens.len() * size_of::<u32>())
                .sum::<usize>()
            + self.hashes.capacity() * size_of::<u64>()
            + self.starts.capacity() * size_of::<u64>()
            + self.lengths.capacity() * size_of::<u64>()
            + self.grams.as_ref().map_or(0, CaskGrams::footprint)
            + self
                .blocks
                .iter()
                .filter_map(OnceLock::get)
                .filter_map(|result| result.as_ref().ok())
                .map(Vec::capacity)
                .sum::<usize>()
    }
}

/// Every table wide part number in order, with the stripe it belongs to.
pub(crate) fn places(table: &Table) -> Result<Vec<Place>> {
    let mut places = Vec::with_capacity(table.stripes.len().saturating_mul(STRIPE_PARTS));
    for (at, stripe) in table.stripes.iter().enumerate() {
        let index = u32::try_from(at).map_err(|_| invalid("too many stripes"))?;
        for (part, &rows) in stripe.parts.iter().enumerate() {
            places.push(Place {
                stripe: index,
                part: u32::try_from(part).map_err(|_| invalid("too many parts in a stripe"))?,
                rows,
            });
        }
    }
    Ok(places)
}

/// Reads one column's section of a stripe's index page.
///
/// The section carries its own checksum, so a reader that wants one column out of a hundred and
/// five preads a few hundred bytes and still knows that what it got is what was written.
pub(crate) fn read_index<F: Positional + ?Sized>(
    file: &F,
    stripe: &Stripe,
    column: usize,
) -> Result<Vec<PartSpan>> {
    let page = stripe.pages.get(column).ok_or_else(|| invalid("stripe page is missing"))?;
    read_index_span(file, stripe.index, *page, stripe.parts.len(), column)
}

pub(crate) fn read_index_span<F: Positional + ?Sized>(
    file: &F,
    index: Span,
    page: Span,
    parts: usize,
    column: usize,
) -> Result<Vec<PartSpan>> {
    let section = index_section(parts)?;
    let at = column.checked_mul(section).ok_or_else(|| invalid("index page offset overflow"))?;
    let end = at.checked_add(section).ok_or_else(|| invalid("index page offset overflow"))?;
    if end > index.length as usize {
        return Err(invalid("index page is shorter than its columns"));
    }
    let mut bytes = vec![0; section];
    let offset =
        index.offset.checked_add(at as u64).ok_or_else(|| invalid("index page offset overflow"))?;
    read_at(file, offset, &mut bytes)?;
    let entries = section - size_of::<u64>();
    let stored = u64::from_le_bytes(bytes[entries..].try_into().expect("eight bytes"));
    if checksum(&bytes[..entries]) != stored {
        // With where it was read from, because the two ways this fires look identical from the
        // message alone: a file somebody damaged, and a file we wrote to the wrong offset.
        return Err(invalid(&format!(
            "index page section checksum differs, column {column} of {parts} parts at {offset}, \
             wanted {stored:016x} and got {:016x}",
            checksum(&bytes[..entries]),
        )));
    }
    let mut spans = Vec::with_capacity(parts);
    let mut start = 0_usize;
    for part in 0..parts {
        let at = part * INDEX_ENTRY;
        let length = u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"));
        let wide = length & WIDE_PART != 0;
        let length = (length & !WIDE_PART) as usize;
        let hash = u64::from_le_bytes(bytes[at + 4..at + 12].try_into().expect("eight bytes"));
        spans.push(PartSpan { start, length, hash, wide });
        start = start.checked_add(length).ok_or_else(|| invalid("column page length overflow"))?;
    }
    if start != page.length as usize {
        return Err(invalid("column page length differs from its index"));
    }
    Ok(spans)
}

/// Which rows of a string column `function` keeps against the constant `pattern`, for
/// [`Reader::matched`] and [`Reader::picked`].
///
/// An equality and the four orderings are compared here a value at a time, byte by byte the way
/// the comparison in a query orders two strings, and the `LIKE` family goes to the kernel. A null
/// is kept by none of them. The orderings are here because a range over a string is the condition
/// the bounds cannot read: two strings have no distance between them, so `mi_idx.info > '5.0'` in
/// JOB was charged the constant fifth until something counted it.
pub(crate) fn passing(
    values: &Vector,
    function: &str,
    pattern: &str,
    eval: VectorPredicate<'_>,
) -> Option<Vec<bool>> {
    let wanted = |order: Ordering| match function {
        "=" => Some(order == Ordering::Equal),
        "<" => Some(order == Ordering::Less),
        "<=" => Some(order != Ordering::Greater),
        ">" => Some(order == Ordering::Greater),
        ">=" => Some(order != Ordering::Less),
        _ => None,
    };
    if wanted(Ordering::Equal).is_some() {
        return Some(
            (0..values.len())
                .map(|row| match values.value_at(row) {
                    Value::Varchar(value) => wanted(value.as_str().cmp(pattern)).unwrap_or(false),
                    _ => false,
                })
                .collect(),
        );
    }
    eval(values)
}

/// How many distinct values of a sample [`passing_coded`] hands the kernel at a time.
///
/// Fewer than a block holds, which is what the kernel takes for a sparse read and answers by
/// deciding only the values it is handed. Handed the whole sample at once it took it for a scan and
/// decided each block a value landed in whole, which is a whole decode of nearly every block of
/// `URL` for one value apiece.
pub(crate) const SAMPLE_RUN: usize = TEXT_PAYLOAD_VALUES / 2;

/// How many of a sample's rows `function` keeps, for a sample whose rows are codes into the
/// column's dictionary.
///
/// Each distinct value is asked about once, weighted by the rows that hold it, and the values are
/// asked about in the dictionary's order a run at a time under one recipe. In that order each block
/// is read once for the values that land in it, and only as far as the last of them.
pub(crate) fn passing_coded(
    values: &Vector,
    codes: &[u32],
    dictionary: &Arc<Vector>,
    function: &str,
    pattern: &str,
    eval: VectorPredicate<'_>,
) -> Option<usize> {
    let mut held: Vec<u32> = (0..values.len())
        .filter(|&row| !values.is_null_at(row))
        .map(|row| codes.get(row).copied())
        .collect::<Option<_>>()?;
    held.sort_unstable();
    let mut distinct = Vec::new();
    let mut weights = Vec::new();
    for code in held {
        if distinct.last() == Some(&code) {
            *weights.last_mut()? += 1;
        } else {
            distinct.push(code);
            weights.push(1_usize);
        }
    }
    let mut kept = 0;
    for (run, weights) in distinct.chunks(SAMPLE_RUN).zip(weights.chunks(SAMPLE_RUN)) {
        let run = Vector::stable_dictionary(run.to_vec(), Arc::clone(dictionary)).ok()?;
        let passed = passing(&run, function, pattern, eval)?;
        kept += passed
            .iter()
            .zip(weights)
            .filter(|(passed, _)| **passed)
            .map(|(_, &n)| n)
            .sum::<usize>();
    }
    Some(kept)
}

/// One part's bytes out of a whole column page.
pub(crate) fn part_bytes(page: &[u8], span: PartSpan) -> Result<&[u8]> {
    let end = span.start.checked_add(span.length).ok_or_else(|| invalid("part range overflow"))?;
    page.get(span.start..end).ok_or_else(|| invalid("part exceeds its column page"))
}

/// Marks stripe `stripe` as having had its page read whole, and says whether it had been before.
pub(crate) fn paged(bits: &mut [u64], stripe: usize) -> bool {
    let (word, bit) = (stripe / 64, 1_u64 << (stripe % 64));
    let Some(held) = bits.get_mut(word) else { return false };
    let before = *held & bit != 0;
    *held |= bit;
    before
}

/// Marks part `part` of a stripe of `parts` parts read, and says whether it had been read before and
/// whether every part of the stripe had been before this one was asked for again.
pub(crate) fn touch(bits: &mut Vec<u64>, part: usize, parts: usize) -> (bool, bool) {
    if bits.is_empty() {
        bits.resize(parts.div_ceil(64).max(1), 0);
    }
    let (word, bit) = (part / 64, 1_u64 << (part % 64));
    let Some(held) = bits.get_mut(word) else { return (false, false) };
    let again = *held & bit != 0;
    *held |= bit;
    let through = bits.iter().map(|word| word.count_ones() as usize).sum::<usize>() >= parts;
    (again, again && through)
}

/// Puts one stripe of one column in the cache, and hands back the page for the pool to count when
/// it is a page the column did not already hold.
///
/// The index goes in its own slot and stays. Only the page is under the budget, and the pool is
/// what enforces it, once the caller has let go of the column's lock.
pub(crate) fn remember(
    cached: &mut Cached,
    held: &CachedColumn,
) -> Option<(usize, Arc<AtomicBool>)> {
    if let Some(slot) = cached.index.get_mut(held.stripe)
        && slot.is_none()
    {
        *slot = Some(Arc::clone(&held.index));
    }
    let page = held.page.clone()?;
    let slot = cached.pages.get_mut(held.stripe)?;
    if slot.is_some() {
        return None;
    }
    let bytes = page.bytes().len();
    // Set, so that the page a worker has just paid to read is not the one the pass it pays for
    // lets go of before the worker has read a part out of it.
    let used = Arc::new(AtomicBool::new(true));
    *slot = Some(Resident { page, used: Arc::clone(&used) });
    Some((bytes, used))
}

/// Every table a Cask file holds, without the directory of any of them.
///
/// This is what opening a database reads. It is the small level of the directory, so the cost is
/// proportional to how many tables there are rather than to how much data they hold, and a session
/// that touches two tables of eight decodes two table directories.
///
/// The file handle is shared with every reader this hands out. Eight tables in one file is one open
/// file descriptor, not eight, which is the other thing one file buys over a file per table.
#[derive(Debug, Clone)]
pub struct Catalog {
    pub(crate) file: Arc<File>,
    pub(crate) size: u64,
    /// The file as [`free`] knows it, and the generation this read.
    pub(crate) key: Arc<PathBuf>,
    pub(crate) generation: u64,
    /// Keeps everything this generation names from being written over while a table of it can
    /// still be opened, see [`free`].
    pub(crate) _hold: Arc<free::Hold>,
    /// The file as it was at open, mapped, so a reader takes a page's bytes where the page cache
    /// holds them instead of copying them out. `None` where the file cannot be mapped.
    pub(crate) map: Option<Arc<Mapped>>,
    pub(crate) entries: Arc<Vec<Entry>>,
    /// The views the file holds, whole, since a view has no second level to read later.
    pub(crate) views: Arc<Vec<ViewEntry>>,
    /// How much of the log the file holds.
    pub(crate) anchor: Option<Arc<LogAnchor>>,
    pub(crate) opening: Opening,
    /// Where every reader this hands out counts its pages.
    pub(crate) pool: PagePool,
}

/// Signed integer sums and non-null counts for selected columns, plus total table rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertifiedSums {
    pub columns: Vec<(i128, u64)>,
    pub rows: u64,
}

/// Exact ends of an integer or date column, including a certified all-null column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntegerExtremes {
    Null,
    Values { low: i128, high: i128 },
}

/// A complete numeric value-to-row-count synopsis; `None` represents SQL NULL.
pub type NumericFrequencies = Vec<(Option<i128>, u64)>;

impl Catalog {
    /// Reads the highest valid catalog slot and nothing under it.
    ///
    /// The readers it hands out keep pages in a pool of their own with no budget, so each column
    /// holds its floor of four stripes and no more. A database opens with [`Catalog::open_in`].
    ///
    /// # Errors
    ///
    /// If the file has no valid committed catalog or a catalog pointer is out of bounds.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_in(path, &PagePool::default())
    }

    /// The same, with every reader it hands out keeping its pages in `pool`.
    ///
    /// # Errors
    ///
    /// If the file has no valid committed catalog or a catalog pointer is out of bounds.
    pub fn open_in(path: impl AsRef<Path>, pool: &PagePool) -> Result<Self> {
        let path = path.as_ref();
        let (file, size, slot, bytes, opening) = slot_bytes(path)?;
        Self::from_slot(path, pool, file, size, slot, &bytes, opening)
    }

    /// Read the private generation through its file handle. Register the hold
    /// under the final path even when the inode still has a scratch name.
    pub(super) fn staged(path: &Path, target: &Path, slot: Slot, bytes: &[u8]) -> Result<Self> {
        let file = File::open(path).map_err(io)?;
        let size = file.metadata().map_err(io)?.len();
        let target = if path == target {
            target.to_owned()
        } else {
            free::key(path)
                .with_file_name(target.file_name().ok_or_else(|| invalid("missing file name"))?)
        };
        Self::from_slot(&target, &PagePool::default(), file, size, slot, bytes, Opening::default())
    }

    fn from_slot(
        path: &Path,
        pool: &PagePool,
        file: File,
        size: u64,
        slot: Slot,
        bytes: &[u8],
        opening: Opening,
    ) -> Result<Self> {
        let (entries, views, card, anchor, _) = decode_catalog(bytes, size)?;
        remember_card(path, card.as_ref());
        let map = Mapped::open_until(&file, size, Arc::clone(&pool.told)).map(Arc::new);
        // Until this and the last reader of this generation are gone, no commit writes into a run
        // they could read.
        let key = free::key(path);
        let hold = free::hold(&key, slot.generation, 0);
        Ok(Self {
            anchor: anchor.map(Arc::new),
            file: Arc::new(file),
            size,
            key: Arc::new(key),
            generation: slot.generation,
            _hold: hold,
            map,
            entries: Arc::new(entries),
            views: Arc::new(views),
            opening,
            pool: pool.clone(),
        })
    }

    /// The tables in the file, in the order they were written.
    pub fn names(&self) -> impl ExactSizeIterator<Item = &str> {
        self.entries.iter().map(|entry| entry.name.as_str())
    }

    /// The same tables with how many rows each of them holds.
    ///
    /// The names alone answer which tables the file has, which is what a checkpoint needs to know.
    /// A load asks a second question: whether a table already in the file is really in the way of
    /// the one it wants to write. A table with no rows is not, because it has no pages the next
    /// generation would have to carry, so the count has to come out of the catalog beside the name.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = (&str, usize)> {
        self.entries.iter().map(|entry| (entry.name.as_str(), entry.rows))
    }

    /// The bytes the table called `name` takes in the file: the runs its directory says it owns and
    /// the directory itself. Nothing for a name the file does not hold.
    ///
    /// A checkpoint after a drop weighs this against what the tables it keeps hold, to tell a
    /// staging table that was a small share of the file from a drop that leaves it mostly dead.
    ///
    /// # Errors
    ///
    /// If the table's directory cannot be read or does not checksum.
    pub fn held_bytes(&self, name: &str) -> Result<u64> {
        let Some(entry) = self.entries.iter().find(|entry| entry.name == name) else {
            return Ok(0);
        };
        let owned = owned_by(&*self.file, entry, self.size)?;
        let runs = owned.iter().map(|(_, length)| *length).sum::<u64>();
        Ok(runs.saturating_add(u64::from(entry.directory.length)))
    }

    /// The views in the file, in the order they were written.
    ///
    /// Whole, unlike [`Catalog::names`], which hands back names and makes the caller ask for a table
    /// by one. A view is a few strings and a column list and it was all read at open, so there is
    /// nothing left to go and fetch and no reason to make the caller ask twice.
    pub fn views(&self) -> impl ExactSizeIterator<Item = &ViewEntry> {
        self.views.iter()
    }

    /// How much of the log the file holds, or `None` for a file no log was ever anchored in.
    #[must_use]
    pub fn log_anchor(&self) -> Option<&LogAnchor> {
        self.anchor.as_deref()
    }

    /// How many tables the file holds.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the file holds no table at all, which is what [`Writer::empty`] writes and what a
    /// database somebody dropped the last table out of comes back as.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Opens one table by name, decoding its directory now.
    ///
    /// # Errors
    ///
    /// If there is no table by that name, or its directory is torn or points outside the file.
    pub fn table(&self, name: &str) -> Result<Reader> {
        let entry = self
            .entries
            .iter()
            .find(|entry| entry.name == name)
            .ok_or_else(|| invalid(&format!("the file holds no table called {name}")))?;
        // Checked and then decoded a window at a time, so that the directory's own bytes are never
        // all in memory beside the table they decode into. It is read twice, and the second read
        // comes out of the page cache the first one filled.
        let (offset, length) = (entry.directory.offset, entry.directory.length as usize);
        if file_checksum(&self.file, offset, length)? != entry.directory.hash {
            return Err(invalid(&format!("the directory of table {name} does not checksum")));
        }
        let mut opening = self.opening;
        opening.reads += 1;
        opening.bytes += u64::from(entry.directory.length);
        let mut reader = Reader::build(
            Arc::clone(&self.file),
            self.map.clone(),
            self.size,
            read_directory(Cursor::over(&self.file, offset, length), self.size, Some(offset))?,
            u64::from(entry.directory.length),
            opening,
            self.pool.clone(),
            free::hold(&self.key, self.generation, free::tag(name)),
        )?;
        reader.filed = filed(entry);
        reader.path = Some(Arc::clone(&self.key));
        if let Some(page) = &entry.gone {
            let mut bytes = vec![0; page.length as usize];
            read_at(&*self.file, page.offset, &mut bytes)?;
            if checksum(&bytes) != page.hash {
                return Err(invalid(&format!("the gone rows of table {name} do not checksum")));
            }
            let size = self.size;
            let file = &self.file;
            let mut read = |page: &Page| -> Result<Vec<u8>> {
                let end = page
                    .offset
                    .checked_add(u64::from(page.length))
                    .ok_or_else(|| invalid("patched page offset overflow"))?;
                if page.offset < HEADER || end > size || page.length as usize > MAX_PAGE {
                    return Err(invalid("patched page range is outside the file"));
                }
                let mut bytes = vec![0; page.length as usize];
                read_at(&**file, page.offset, &mut bytes)?;
                Ok(bytes)
            };
            let fields = reader.table.fields.clone();
            let patched = entry.patched.then_some((&fields[..], &mut read as PageRead<'_>));
            let gone = decode_gone_rows(&bytes, &reader.places, patched)?;
            if !gone.sums.is_empty() && gone.sums.len() != reader.table.fields.len() {
                return Err(invalid("gone row sums differ from the table's columns"));
            }
            reader.gone = Some(Arc::new(gone));
        }
        Ok(reader)
    }

    /// Where the file has the table `name`, see [`Filed`], or `None` when it holds no table by
    /// that name.
    #[must_use]
    pub fn filed(&self, name: &str) -> Option<Filed> {
        self.entries.iter().find(|entry| entry.name == name).map(filed)
    }

    /// The entry of a table no row was deleted from, which is the only kind whose counts the
    /// catalog can answer without reading the table's gone rows.
    pub(crate) fn whole(&self, name: &str) -> Result<Option<&Entry>> {
        let entry = self
            .entries
            .iter()
            .find(|entry| entry.name == name)
            .ok_or_else(|| invalid(&format!("the file holds no table called {name}")))?;
        Ok(entry.gone.is_none().then_some(entry))
    }

    /// Counts one signed integer column from its encoded parts without building metadata for
    /// unrelated columns. The counts are computed from row encodings when this is called.
    /// Nullable and non-cascade parts use the ordinary decoder for that part.
    ///
    /// # Errors
    ///
    /// If the directory, selected page index, checksum, or encoded integer is invalid.
    pub fn integer_tally(&self, name: &str, column: usize) -> Result<Option<Vec<(i64, u64)>>> {
        let mut counts = BTreeMap::<i64, u64>::new();
        let Some(()) = self.integer_fold(name, column, |value, count| {
            let held = counts.entry(value).or_default();
            *held = held.checked_add(count).ok_or_else(|| invalid("integer count overflow"))?;
            Ok(())
        })?
        else {
            return Ok(None);
        };
        Ok(Some(counts.into_iter().collect()))
    }

    /// Visits a signed integer column's row values without building per-part or table-wide count
    /// maps. The caller combines the emitted counts for its query at runtime.
    ///
    /// # Errors
    ///
    /// If the selected file data is invalid or the callback rejects a count.
    pub fn integer_fold(
        &self,
        name: &str,
        column: usize,
        mut emit: impl FnMut(i64, u64) -> Result<()>,
    ) -> Result<Option<()>> {
        let Some(entry) = self.whole(name)? else { return Ok(None) };
        let field =
            entry.fields.get(column).ok_or_else(|| invalid("integer column index out of range"))?;
        if !signed_integer(&field.ty) {
            return Ok(None);
        }
        let (offset, length) = (entry.directory.offset, entry.directory.length as usize);
        if file_checksum(&self.file, offset, length)? != entry.directory.hash {
            return Err(invalid(&format!("the directory of table {name} does not checksum")));
        }
        quick_integer_fold(
            &self.file,
            Cursor::over(&self.file, offset, length),
            entry,
            self.size,
            column,
            &mut emit,
        )?;
        Ok(Some(()))
    }

    /// Counts non-null, nonzero values from generic column frequencies when complete. For an
    /// older file or a partial catalog synopsis, reads the validated Cask directory without
    /// building a reader for every stripe. Returns `None` when the bounded frequency synopsis
    /// cannot prove the count, so callers can use the ordinary query path.
    pub fn nonzero_count(&self, name: &str, column: usize) -> Result<Option<u64>> {
        let Some(entry) = self.whole(name)? else { return Ok(None) };
        let Some(field) = entry.fields.get(column) else {
            return Err(invalid("frequency column index out of range"));
        };
        if !matches!(
            field.ty,
            LogicalType::TinyInt
                | LogicalType::SmallInt
                | LogicalType::Integer
                | LogicalType::BigInt
                | LogicalType::UTinyInt
                | LogicalType::USmallInt
                | LogicalType::UInteger
                | LogicalType::UBigInt
        ) {
            return Ok(None);
        }
        let (offset, length) = (entry.directory.offset, entry.directory.length as usize);
        if file_checksum(&self.file, offset, length)? != entry.directory.hash {
            return Err(invalid(&format!("the directory of table {name} does not checksum")));
        }
        if let Some(Some(frequencies)) = entry.frequencies.get(column) {
            return frequencies
                .iter()
                .filter(|(value, _)| value.is_some_and(|value| value != 0))
                .try_fold(0_u64, |total, (_, count)| total.checked_add(*count))
                .map(Some)
                .ok_or_else(|| invalid("numeric frequency count overflow"));
        }
        quick_nonzero(
            Cursor::over(&self.file, offset, length),
            &entry.name,
            &entry.fields,
            entry.rows,
            column,
        )
    }

    /// Exact signed-integer sums and non-null counts from the small catalog. The table directory
    /// checksum is still checked once before any certificate can answer a query.
    pub fn aggregate_sums(&self, name: &str, columns: &[usize]) -> Result<Option<CertifiedSums>> {
        let Some(entry) = self.whole(name)? else { return Ok(None) };
        let mut sums = Vec::with_capacity(columns.len());
        for &column in columns {
            let Some(field) = entry.fields.get(column) else {
                return Err(invalid("aggregate column index out of range"));
            };
            if !signed_integer(&field.ty) {
                return Ok(None);
            }
            let Some(sum) = entry.aggregates[column] else {
                return Ok(None);
            };
            sums.push(sum);
        }
        let (offset, length) = (entry.directory.offset, entry.directory.length as usize);
        if file_checksum(&self.file, offset, length)? != entry.directory.hash {
            return Err(invalid(&format!("the directory of table {name} does not checksum")));
        }
        Ok(Some(CertifiedSums { columns: sums, rows: entry.rows as u64 }))
    }

    /// Exact non-null distinct count from the small catalog, after checking the table directory.
    pub fn distinct_count(&self, name: &str, column: usize) -> Result<Option<u64>> {
        let Some(entry) = self.whole(name)? else { return Ok(None) };
        let Some(count) = entry.distincts.get(column).copied() else {
            return Err(invalid("distinct column index out of range"));
        };
        let Some(count) = count else { return Ok(None) };
        let (offset, length) = (entry.directory.offset, entry.directory.length as usize);
        if file_checksum(&self.file, offset, length)? != entry.directory.hash {
            return Err(invalid(&format!("the directory of table {name} does not checksum")));
        }
        Ok(Some(count))
    }

    /// Exact integer or date ends from the small catalog after checking the table directory.
    pub fn integer_extremes(&self, name: &str, column: usize) -> Result<Option<IntegerExtremes>> {
        let Some(entry) = self.whole(name)? else { return Ok(None) };
        let Some(extremes) = entry.extremes.get(column).copied() else {
            return Err(invalid("extremes column index out of range"));
        };
        let Some(extremes) = extremes else { return Ok(None) };
        let (offset, length) = (entry.directory.offset, entry.directory.length as usize);
        if file_checksum(&self.file, offset, length)? != entry.directory.hash {
            return Err(invalid(&format!("the directory of table {name} does not checksum")));
        }
        Ok(Some(match extremes {
            None => IntegerExtremes::Null,
            Some((low, high)) => IntegerExtremes::Values { low, high },
        }))
    }

    /// Complete numeric frequencies from the small catalog, after checking the table directory.
    pub fn exact_numeric_frequencies(
        &self,
        name: &str,
        column: usize,
    ) -> Result<Option<NumericFrequencies>> {
        let Some(entry) = self.whole(name)? else { return Ok(None) };
        let Some(frequencies) = entry.frequencies.get(column).cloned() else {
            return Err(invalid("numeric frequency column index out of range"));
        };
        let Some(frequencies) = frequencies else { return Ok(None) };
        let (offset, length) = (entry.directory.offset, entry.directory.length as usize);
        if file_checksum(&self.file, offset, length)? != entry.directory.hash {
            return Err(invalid(&format!("the directory of table {name} does not checksum")));
        }
        Ok(Some(frequencies))
    }

    /// The schema copied into the small file catalog, available without opening the table directory.
    ///
    /// `None` for a table some of whose rows a delete took out, as well as for one the file does not
    /// hold. What asks for this goes on to read the table's stripes as they are, and those still hold
    /// the gone rows. See [`GoneRows`].
    pub fn table_fields(&self, name: &str) -> Option<&[Field]> {
        self.entries
            .iter()
            .find(|entry| entry.name == name && entry.gone.is_none())
            .map(|entry| entry.fields.as_slice())
    }
}

/// Where the slot naming `generation` goes, which is the one the generation before it did not use.
///
/// Generation 1 takes the slot at 16, so a file written once is byte for byte the file this wrote
/// before there was a second generation to write.
pub(crate) fn slot_offset(generation: u64) -> u64 {
    16 + (generation - 1) % 2 * SLOT_BYTES as u64
}

/// The header and the bytes the highest valid slot points at.
///
/// Both levels of the directory are reached this way, so the magic check, the version check and the
/// choice between the two slots live here rather than being written out twice.
pub(crate) fn slot_bytes(path: impl AsRef<Path>) -> Result<(File, u64, Slot, Vec<u8>, Opening)> {
    let file = File::open(path).map_err(io)?;
    let size = file.metadata().map_err(io)?.len();
    let (slot, bytes, opening) = committed_slot(&file, size)?;
    Ok((file, size, slot, bytes, opening))
}

/// The committed slot of a file that is `size` bytes long, and the catalog it points at.
///
/// The half of [`slot_bytes`] that does not care how the file was opened. A reader comes here with
/// the `std::fs::File` it goes on to share between its threads, and a writer with the `brew_io`
/// file it is about to append to.
pub(crate) fn committed_slot<F: Positional + ?Sized>(
    file: &F,
    size: u64,
) -> Result<(Slot, Vec<u8>, Opening)> {
    if size < HEADER {
        return Err(invalid("file is shorter than its header"));
    }
    let mut header = [0; HEADER as usize];
    read_at(file, 0, &mut header)?;
    let mut opening = Opening { reads: 1, bytes: HEADER };
    let version = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
    // The two halves are worth telling apart. A wrong magic is a file that was never ours and
    // the answer is to look at the path. A wrong version is our own file from another build,
    // and the number this build wants is the only thing that tells the reader whether to
    // rebuild the file or to go back to the binary that wrote it.
    if &header[..8] != MAGIC {
        return Err(invalid("the header does not begin with the Cask magic bytes"));
    }
    if !READABLE.contains(&version) {
        return Err(invalid(&format!(
            "the file is format {version} and this build reads format {FORMAT}, so it has to \
                 be written again"
        )));
    }
    let mut selected = None;
    for start in [16, 16 + SLOT_BYTES] {
        let slot = Slot::read(&header[start..start + SLOT_BYTES]);
        if slot.generation == 0 || slot.length == 0 || slot.length as usize > MAX_DIRECTORY {
            continue;
        }
        let Some(end) = slot.offset.checked_add(u64::from(slot.length)) else { continue };
        if slot.offset < HEADER || end > size {
            continue;
        }
        let mut bytes = vec![0; slot.length as usize];
        read_at(file, slot.offset, &mut bytes)?;
        opening.reads += 1;
        opening.bytes += u64::from(slot.length);
        if checksum(&bytes) == slot.hash
            && selected
                .as_ref()
                .is_none_or(|(old, _): &(Slot, Vec<u8>)| old.generation < slot.generation)
        {
            selected = Some((slot, bytes));
        }
    }
    let (slot, bytes) = selected.ok_or_else(|| invalid("no committed directory slot is valid"))?;
    Ok((slot, bytes, opening))
}

impl Reader {
    /// Opens a file that holds exactly one table.
    ///
    /// # Errors
    ///
    /// If the file has no valid committed directory, a directory pointer is out of bounds, or the
    /// file holds more than one table, which is a file that has to be opened by name.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let catalog = Catalog::open(path)?;
        let mut names = catalog.names();
        let name = names.next().ok_or_else(|| invalid("the file holds no table"))?.to_string();
        if names.next().is_some() {
            return Err(invalid(
                "the file holds more than one table, so it has to be opened by name",
            ));
        }
        catalog.table(&name)
    }

    /// Builds a reader over one decoded table directory.
    #[expect(
        clippy::too_many_arguments,
        reason = "what an open file and its catalog hand a reader"
    )]
    pub(crate) fn build(
        file: Arc<File>,
        map: Option<Arc<Mapped>>,
        size: u64,
        table: Table,
        directory: u64,
        opening: Opening,
        pool: PagePool,
        hold: Arc<free::Hold>,
    ) -> Result<Self> {
        let places = places(&table)?;
        let dictionaries = (0..table.fields.len()).map(|_| OnceLock::new()).collect();
        let table_fields = table.fields.len();
        let columns = (0..table_fields).map(|_| Mutex::new(Cached::default())).collect::<Vec<_>>();
        let cache = Shelf {
            columns,
            parts: (0..table_fields).map(|_| OnceLock::new()).collect(),
            places: places.len(),
            held: (0..table_fields).map(|_| AtomicUsize::new(0)).collect(),
            kept: AtomicUsize::new(CACHED_STRIPES_PER_COLUMN),
            wholes: (0..table_fields).map(|_| Mutex::new(None)).collect(),
        };
        let sieves = (0..table_fields).map(|_| OnceLock::new()).collect();
        let part_ranges = (0..table_fields).map(|_| OnceLock::new()).collect();
        let verified = (places.len() * table_fields).div_ceil(64);
        let unreleased = table
            .stripes
            .iter()
            .flat_map(|stripe| {
                let parts = u32::try_from(stripe.parts.len()).unwrap_or(u32::MAX);
                (0..table_fields).map(move |_| AtomicU32::new(parts))
            })
            .collect();
        let firsts = places
            .iter()
            .scan(0, |first, place| {
                let at = *first;
                *first += place.rows as usize;
                Some(at)
            })
            .collect();
        Ok(Self {
            file,
            map,
            hold,
            table: Arc::new(table),
            dictionaries: Arc::new(dictionaries),
            loading: Arc::new((0..table_fields).map(|_| Mutex::new(())).collect()),
            frequency_values: Arc::new((0..table_fields).map(|_| OnceLock::new()).collect()),
            frequency_summaries: Arc::new((0..table_fields).map(|_| OnceLock::new()).collect()),
            frequency_heads: Arc::new((0..table_fields).map(|_| OnceLock::new()).collect()),
            summaries: Arc::new((0..table_fields).map(|_| OnceLock::new()).collect()),
            facts: Arc::new(OnceLock::new()),
            matched: Arc::default(),
            picked: Arc::default(),
            opened: Arc::new(AtomicUsize::new(0)),
            sieves: Arc::new(sieves),
            part_ranges: Arc::new(part_ranges),
            places: Arc::new(places),
            cache: Arc::new(cache),
            pool,
            pages: Arc::new(AtomicUsize::new(0)),
            indexes: Arc::new(AtomicUsize::new(0)),
            verified: Arc::new((0..verified).map(|_| AtomicU64::new(0)).collect()),
            unreleased: Arc::new(unreleased),
            text_grams: Arc::new((0..table_fields).map(|_| OnceLock::new()).collect()),
            value_rows: Arc::new((0..table_fields).map(|_| OnceLock::new()).collect()),
            firsts: Arc::new(firsts),
            gone: None,
            graph: Arc::default(),
            size,
            directory,
            opening,
            filed: (0, None),
            path: None,
        })
    }

    /// Backing database file path, if this reader was opened from a path on disk.
    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref().map(PathBuf::as_path)
    }

    /// What this reader has read so far, and what opening it cost.
    ///
    /// Public because the claim of `docs/specs/stats/04-in-memory.md` section 4.2 is about this number
    /// and a claim nobody can check is a comment. A caller that wants to know whether opening a
    /// file touched the data asks here, and gets an answer that does not depend on what the page
    /// cache happened to hold.
    #[must_use]
    pub fn reads(&self) -> Reads {
        Reads {
            opening: self.opening,
            pages: self.pages.load(Atomic::Relaxed),
            indexes: self.indexes.load(Atomic::Relaxed),
            dictionaries: self.opened.load(Atomic::Relaxed),
        }
    }

    /// Where the directory and the gone rows this reader was opened from sit in the file, see
    /// [`Filed`]. A reader the file no longer has at that place is of a version of the table a
    /// later commit replaced.
    #[must_use]
    pub fn filed(&self) -> Filed {
        self.filed
    }

    /// Where the file's bytes went, from the directory alone.
    ///
    /// No page is read, so this costs the same on a 45 GB table as on an empty one. See [`Layout`]
    /// for what is charged where and for why the three things that are not columns stay separate.
    #[must_use]
    pub fn layout(&self) -> Layout {
        let table = &self.table;
        let stripes = table.stripes.as_slice();
        let columns = table
            .fields
            .iter()
            .enumerate()
            .map(|(at, field)| ColumnLayout {
                name: field.name.clone(),
                kind: field.ty.to_string(),
                pages: sum(stripes.iter().map(|stripe| span_bytes(&stripe.pages, at))),
                memberships: sum(stripes.iter().map(|stripe| stripe.memberships.bytes(at))),
                sieves: sum(stripes.iter().map(|stripe| stripe.sieves.bytes(at))),
                part_ranges: sum(stripes.iter().map(|stripe| stripe.part_ranges.bytes(at))),
                dictionary: dictionary_bytes(table, at),
            })
            .collect();
        Layout {
            file: self.size,
            rows: table.rows,
            stripes: stripes.len(),
            parts: self.places.len(),
            columns,
            indexes: sum(stripes.iter().map(|stripe| u64::from(stripe.index.length))),
            directory: self.directory,
            header: HEADER,
        }
    }

    /// What every part of one column is stored as, which is what `pragma_storage_info` reports.
    ///
    /// Unlike [`Self::layout`] this reads the data, because the encoder's choice is in the page and
    /// nowhere else. The directory says how many bytes a column took and says nothing about what
    /// shape they are in, and the shape is the question worth asking: the same rows in a different
    /// order come back bit packed on one file and plain on another, and that is the difference a
    /// clustered load makes to a scan.
    ///
    /// One read per stripe rather than one per part. A part is a few kilobytes out of a page that
    /// is a quarter of a megabyte, so asking part by part would read the same page sixty four
    /// times. Nothing is put in the page cache, because a caller asking what a file looks like is
    /// not about to scan it and evicting the pages a real query wants would be a poor trade.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema, or a page, index section or checksum is invalid.
    pub fn stored(&self, column: usize) -> Result<Vec<StoredPart>> {
        let field = self
            .table
            .fields
            .get(column)
            .ok_or_else(|| invalid("stored column index out of range"))?;
        let mut stored = Vec::with_capacity(self.places.len());
        let mut row = 0;
        for (at, stripe) in self.table.stripes.iter().enumerate() {
            let page = stripe.pages.get(column).ok_or_else(|| invalid("stripe page is missing"))?;
            let index = read_index(&self.file, stripe, column)?;
            let mut bytes = vec![0; page.length as usize];
            read_at(&self.file, page.offset, &mut bytes)?;
            let ranges = self.stripe_part_ranges(at, column);
            for (part, &rows) in stripe.parts.iter().enumerate() {
                let span = *index.get(part).ok_or_else(|| invalid("part index out of range"))?;
                let held = part_bytes(&bytes, span)?;
                let range = ranges.and_then(|held| held.get(part));
                stored.push(StoredPart {
                    stripe: at,
                    part,
                    row,
                    rows: rows as usize,
                    encoding: page_encoding(&field.ty, rows as usize, held),
                    bytes: span.length as u64,
                    page: page.offset,
                    offset: span.start as u64,
                    low: range
                        .and_then(|range| range.low.clone())
                        .and_then(|bound| bound.into_value(&field.ty)),
                    high: range
                        .and_then(|range| range.high.clone())
                        .and_then(|bound| bound.into_value(&field.ty)),
                    nulls: range.map(|range| range.nulls),
                });
                row += rows as usize;
            }
        }
        Ok(stored)
    }

    /// How many parts the table has, which is how many chunks a scan of it reads.
    #[must_use]
    pub fn parts(&self) -> usize {
        self.places.len()
    }

    /// `column` laid end to end, when a statement before this one did that and the pool still holds
    /// it. See [`Self::hold_whole`].
    #[must_use]
    pub fn held_whole(&self, column: usize) -> Option<Arc<Vector>> {
        let held = self.cache.wholes.get(column)?.lock().ok()?;
        let (vector, used) = held.as_ref()?;
        used.store(true, Atomic::Relaxed);
        Some(Arc::clone(vector))
    }

    /// Holds `vector` as the whole of `column` for the statements after this one, under the pool's
    /// budget the way a decoded part is held.
    ///
    /// A link join whose children reach most of its parent's parts reads each projected column of
    /// the parent whole, lays the parts end to end and packs the result over the column's range, so
    /// that a gather is one load into something that fits in cache. That is a function of the file
    /// and not of the query, and it was being done again by every statement: on TPC-H q09 the
    /// `ps_supplycost` of every `partsupp` row, 39 million instructions a run out of 366. The parts
    /// it was built from stay held as they were, since a scan reads those.
    pub fn hold_whole(&self, column: usize, vector: &Arc<Vector>) {
        if !self.pool.keeps() || self.last_for(column) {
            return;
        }
        let Some(Ok(mut held)) = self.cache.wholes.get(column).map(Mutex::lock) else { return };
        if held.is_some() {
            return;
        }
        let used = Arc::new(AtomicBool::new(false));
        *held = Some((Arc::clone(vector), Arc::clone(&used)));
        drop(held);
        self.pool.admit(Held {
            shelf: Arc::downgrade(&self.cache),
            column,
            stripe: 0,
            part: Some(WHOLE),
            bytes: vector.footprint(),
            used,
        });
    }

    /// The rows of every part and the two ends of `column` in it, in the order a scan reads the
    /// parts, which is what the reclusterer measures how far the parts of a clustered table overlap
    /// by. The ends are `None` for a part that wrote none down, which is a part of nulls, and for
    /// one whose page of ends could not be read.
    ///
    /// The ends come off the same pages [`Self::skips`] reads and are kept with them, so asking
    /// again at the next checkpoint reads nothing.
    #[must_use]
    pub fn part_ends(&self, column: usize) -> Vec<(usize, Option<(Bound, Bound)>)> {
        let mut ends = Vec::with_capacity(self.places.len());
        for (at, stripe) in self.table.stripes.iter().enumerate() {
            let ranges = self.stripe_part_ranges(at, column);
            for (part, &rows) in stripe.parts.iter().enumerate() {
                let range = ranges.and_then(|held| held.get(part));
                let pair = range.and_then(|range| Some((range.low.clone()?, range.high.clone()?)));
                ends.push((rows as usize, pair));
            }
        }
        ends
    }

    /// The share of a sample of a string column's rows that `function` keeps, one of the `LIKE`
    /// family, `=` or one of the four orderings, called with the column and `pattern`.
    ///
    /// A pattern says nothing a bound or a frequency count can read, so a plan used to charge it a
    /// fifth of the rows. That is wrong both ways and JOB shows both: `'%Downey%Robert%'` keeps a
    /// handful of the four million names and `'%(co-production)%'` keeps a tenth of the companies,
    /// and in 6d the fifth made `name` look dearer than `cast_info` and put it after. So the pattern
    /// is run over a stride of rows of `STRATA` parts spread across the table, see `Self::sample`,
    /// read the way a sparse scan reads them so no page is kept for it, and a pattern nothing in the
    /// sample matched is charged half a row of the sample rather than none. The answer is kept for
    /// as long as the reader is, so a statement run again asks the file nothing.
    ///
    /// The parts' rows are laid end to end and the pattern is run over them once. Run a part at a
    /// time, each run was a new pattern with a memo of its own, and a part's 256 rows are too few to
    /// decide a dictionary block whole, so every run decoded the blocks its rows landed in. On a
    /// column of millions of values the rows land in a different block apiece, and the 16 thousand
    /// of them decoded each block of `Title` and `URL` about six times to plan ClickBench q23, which
    /// was a third of the query, and pushed every block past the count at which a later read keeps
    /// it. Once over all of them decides a block whole the first time a row lands in it, and a
    /// block whose stored signature rules the pattern out is not decoded at all.
    #[must_use]
    pub fn matched_with(
        &self,
        column: usize,
        function: &str,
        pattern: &str,
        eval: VectorPredicate<'_>,
    ) -> Option<f64> {
        let key = (column, function.to_owned(), pattern.to_owned());
        if let Some(&share) = self.matched.lock().ok()?.get(&key) {
            return Some(share);
        }
        let field = self.table.fields.get(column)?;
        if field.ty != LogicalType::Varchar {
            return None;
        }
        let taken = self.sampled_parts();
        let mut pieces = Vec::with_capacity(taken);
        for at in 0..taken {
            let Some(chunk) = self.sample(at, taken, column)? else { continue };
            pieces.push(chunk.column(0).ok()?.clone());
        }
        let laid = match pieces.as_slice() {
            [] | [_] => None,
            _ => brew_vector::assemble::concat(&LogicalType::Varchar, &pieces).ok().flatten(),
        };
        let runs = match &laid {
            Some(laid) => slice::from_ref(laid),
            None => pieces.as_slice(),
        };
        let (mut rows, mut kept) = (0_usize, 0_usize);
        for piece in runs {
            rows += piece.len();
            kept += match piece.stable_dictionary_parts() {
                Some((codes, dictionary)) => {
                    passing_coded(piece, codes, dictionary, function, pattern, eval)?
                }
                None => passing(piece, function, pattern, eval)?
                    .iter()
                    .filter(|&&passed| passed)
                    .count(),
            };
        }
        if rows == 0 {
            return None;
        }
        #[expect(clippy::cast_precision_loss, reason = "a share of a sample of a few parts")]
        let share = (kept as f64).max(0.5) / rows as f64;
        self.matched.lock().ok()?.insert(key, share);
        Some(share)
    }

    /// How many parts [`Self::sample`] is taken over.
    pub(crate) fn sampled_parts(&self) -> usize {
        self.parts().min(STRATA)
    }

    /// The `at`th of `taken` parts spread evenly over the table, read at a stride of its rows so
    /// that the whole sample is about [`STRATA_ROWS`] rows, or whole where that is every row.
    ///
    /// A stride of many parts rather than a few parts whole, because a table laid out by the column
    /// holds each value in a narrow stretch of it. In JOB `name` is in the order of the names, and
    /// four parts whole held no name that starts with a B, so `n.name LIKE 'B%'` was put at 63 rows
    /// and keeps 343,399.
    pub(crate) fn sample(&self, at: usize, taken: usize, column: usize) -> Option<Option<Chunk>> {
        let parts = self.parts();
        let part = (at * parts + parts / 2) / taken;
        let held = self.places.get(part)?.rows as usize;
        let step = (held * taken).div_ceil(STRATA_ROWS).max(1);
        if step == 1 {
            return self.read_sparse(part, &[column]).ok().map(Some);
        }
        let positions: Vec<u32> = (step / 2..held)
            .step_by(step)
            .map(|row| u32::try_from(row).ok())
            .collect::<Option<_>>()?;
        if positions.is_empty() {
            return Some(None);
        }
        self.read_rows(part, &[column], &positions, false).ok().map(Some)
    }

    /// How many rows of the table hold a value of `column` any of `branches` keeps, run over every
    /// row when the table has no more than `PICKED_PARTS` parts, the tables `Self::picked` runs
    /// a condition over whole. `None` for a larger table and for a column that is not a string.
    /// Kept for as long as the reader is, as `Self::matched` keeps its shares.
    #[must_use]
    pub fn counted_with(
        &self,
        column: usize,
        branches: &[(&str, &str)],
        evals: &[VectorPredicate<'_>],
    ) -> Option<u64> {
        let key = (column, "every".to_owned(), format!("{branches:?}"));
        if let Some(&count) = self.matched.lock().ok()?.get(&key) {
            #[expect(clippy::cast_possible_truncation, reason = "a count stored as an f64")]
            #[expect(clippy::cast_sign_loss, reason = "a count stored as an f64")]
            return Some(count as u64);
        }
        let field = self.table.fields.get(column)?;
        if field.ty != LogicalType::Varchar
            || branches.is_empty()
            || branches.len() != evals.len()
            || self.parts() > PICKED_PARTS
        {
            return None;
        }
        let mut kept = 0_u64;
        for part in 0..self.parts() {
            let chunk = self.read_sparse(part, &[column]).ok()?;
            let values = chunk.column(0).ok()?;
            let mut held = vec![false; values.len()];
            for (&(function, pattern), &eval) in branches.iter().zip(evals) {
                let passed = passing(values, function, pattern, eval)?;
                for (held, passed) in held.iter_mut().zip(passed) {
                    *held |= passed;
                }
            }
            kept += held.iter().filter(|&&held| held).count() as u64;
        }
        #[expect(clippy::cast_precision_loss, reason = "a row count of a small table")]
        self.matched.lock().ok()?.insert(key, kept as f64);
        Some(kept)
    }

    /// The values of `key` in every row of the table `function` keeps, run as [`Self::matched_with`]
    /// runs it, when the table has no more than `PICKED_PARTS` parts and the rows kept are no more
    /// than `most`.
    ///
    /// The whole table rather than a sample, because the answer is which rows and not how many. A
    /// dimension table a query names a value of is small: `keyword` is 134,170 rows in seventeen
    /// parts and `info_type` one part, so this is at most a quarter of a million strings read once
    /// per condition per open table. `None` for a larger table, for a condition that keeps more,
    /// and for a column that is not a string.
    #[must_use]
    pub fn picked_with(
        &self,
        column: usize,
        function: &str,
        pattern: &str,
        key: usize,
        most: usize,
        eval: VectorPredicate<'_>,
    ) -> Option<Vec<Value>> {
        let cached = (column, function.to_owned(), pattern.to_owned(), key);
        if let Some(values) = self.picked.lock().ok()?.get(&cached) {
            return values.as_ref().filter(|values| values.len() <= most).cloned();
        }
        let field = self.table.fields.get(column)?;
        if field.ty != LogicalType::Varchar
            || key >= self.table.fields.len()
            || self.parts() > PICKED_PARTS
        {
            return None;
        }
        let mut kept = Vec::new();
        let mut whole = true;
        for part in 0..self.parts() {
            let chunk = self.read_sparse(part, &[column, key]).ok()?;
            let values = chunk.column(0).ok()?;
            let keys = chunk.column(1).ok()?;
            let passed = passing(values, function, pattern, eval)?;
            kept.extend(
                passed
                    .iter()
                    .enumerate()
                    .filter(|&(_, &passed)| passed)
                    .map(|(row, _)| keys.value_at(row)),
            );
            // Past the most any caller asks for, the values are no use to anyone and the count is
            // what [`Self::matched`] is for.
            if kept.len() > MOST_PICKED {
                whole = false;
                break;
            }
        }
        let kept = whole.then_some(kept);
        self.picked.lock().ok()?.insert(cached, kept.clone());
        kept.filter(|values| values.len() <= most)
    }

    /// The share of a sample of the column's rows that hold one of `values`, run over the parts
    /// `Self::matched` runs a pattern over, and half a row of the sample where none of them did.
    /// Kept for as long as the reader is, as that is.
    #[must_use]
    pub fn holding(&self, column: usize, values: &[Bound]) -> Option<f64> {
        let key = (column, "in".to_owned(), format!("{values:?}"));
        if let Some(&share) = self.matched.lock().ok()?.get(&key) {
            return Some(share);
        }
        self.table.fields.get(column)?;
        let taken = self.sampled_parts();
        let (mut rows, mut kept) = (0_usize, 0_usize);
        for at in 0..taken {
            let Some(chunk) = self.sample(at, taken, column)? else { continue };
            let held = chunk.column(0).ok()?;
            rows += held.len();
            kept += (0..held.len())
                .filter(|&row| {
                    Bound::of_value(&held.value_at(row))
                        .is_some_and(|bound| values.contains(&bound))
                })
                .count();
        }
        if rows == 0 {
            return None;
        }
        #[expect(clippy::cast_precision_loss, reason = "a share of a sample of a few parts")]
        let share = (kept as f64).max(0.5) / rows as f64;
        self.matched.lock().ok()?.insert(key, share);
        Some(share)
    }

    /// How many pairs of a value of the column and a part holding it the table has, from the values
    /// a sample of its parts hold, the ones [`Self::holding`] reads. Kept for as long as the reader
    /// is.
    #[must_use]
    pub fn placed(&self, column: usize) -> Option<f64> {
        let key = (column, "placed".to_owned(), String::new());
        if let Some(&pairs) = self.matched.lock().ok()?.get(&key) {
            return Some(pairs);
        }
        self.table.fields.get(column)?;
        let parts = self.parts();
        let taken = parts.min(SAMPLED_PARTS);
        let mut held = 0_usize;
        for at in 0..taken {
            let part = (at * parts + parts / 2) / taken;
            let chunk = self.read_sparse(part, &[column]).ok()?;
            let column = chunk.column(0).ok()?;
            let mut values = (0..column.len())
                .filter_map(|row| match Bound::of_value(&column.value_at(row))? {
                    Bound::Int(value) => Some(Some(value)),
                    _ => Some(None),
                })
                .collect::<Option<Vec<i128>>>()?;
            values.sort_unstable();
            values.dedup();
            held += values.len();
        }
        if taken == 0 {
            return None;
        }
        #[expect(
            clippy::cast_precision_loss,
            reason = "a count of parts and values is a weight here"
        )]
        let pairs = held as f64 * parts as f64 / taken as f64;
        self.matched.lock().ok()?.insert(key, pairs);
        Some(pairs)
    }

    /// The parts of each stripe, in table wide part numbers.
    ///
    /// A scan that wants one worker to own the page it reads hands work out in these runs. The
    /// stripes are contiguous in part numbering and all but the last hold sixty four parts, but a
    /// stripe can be flushed early when rows arrive out of order, so the runs are read off the
    /// directory rather than worked out from a constant.
    #[must_use]
    pub fn stripe_parts(&self) -> Vec<std::ops::Range<usize>> {
        let mut runs = Vec::with_capacity(self.table.stripes.len());
        let mut start = 0;
        for stripe in &self.table.stripes {
            let end = start + stripe.parts.len();
            runs.push(start..end);
            start = end;
        }
        runs
    }

    /// How many rows one stripe holds, in the numbering [`Self::stripe_parts`] hands back.
    ///
    /// Off the directory, which is already in memory, rather than by the caller asking for each
    /// part in turn through the catalog. Nothing past the end holds any rows.
    #[must_use]
    pub fn stripe_rows(&self, stripe: usize) -> usize {
        self.table.stripes.get(stripe).map_or(0, |held| held.rows)
    }

    /// Asks the page cache to keep `stripes` stripes of every column instead of the default.
    ///
    /// This only ever raises the number. A scan that gives each worker a whole stripe has one page
    /// per column per worker open at once, and a cache smaller than that is worse than no cache at
    /// all: every worker's page is evicted by the others before it has finished its stripe, so it
    /// reads a quarter of a megabyte for every part it takes out of it.
    pub fn keep_stripes(&self, stripes: usize) {
        self.cache.kept.fetch_max(stripes, Atomic::Relaxed);
    }

    /// The rows a delete took out of this table, when any were. A part reads back with them in it,
    /// and dropping them is the caller's to do. See [`GoneRows`].
    #[must_use]
    pub fn gone(&self) -> Option<&GoneRows> {
        self.gone.as_deref()
    }

    /// Rows in one part, or zero when the part number is past the table.
    #[must_use]
    pub fn part_rows(&self, at: usize) -> usize {
        self.places.get(at).map_or(0, |place| place.rows as usize)
    }

    /// The committed table directory.
    #[must_use]
    pub fn table(&self) -> &Table {
        &self.table
    }

    /// Exact leading frequencies when the stored synopsis proves a count-descending prefix.
    ///
    /// The returned list can be longer than `top`. Keeping the stored tail lets a later TopN apply
    /// additional ordering keys without losing a value tied with the requested boundary.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema or a stored value does not fit its declared type.
    pub fn top_frequencies(&self, column: usize, top: usize) -> Result<Option<Vec<(Value, u64)>>> {
        let field = self
            .table
            .fields
            .get(column)
            .ok_or_else(|| invalid("frequency column index out of range"))?;
        let Some((entries, omitted_max)) = self.frequency_head(column)? else {
            return Ok(None);
        };
        if top == 0 || entries.len() < top {
            return Ok(None);
        }
        let boundary = entries[top - 1].count;
        if boundary <= omitted_max {
            return Ok(None);
        }
        self.decode_frequencies(column, &field.ty, &entries).map(|values| Some(Vec::clone(&values)))
    }

    /// Exact leading counts for a numeric key paired with a stable-dictionary string key.
    ///
    /// Legacy pair summaries are parsed for file compatibility but never used as query output.
    ///
    /// # Errors
    ///
    /// If either column is outside the schema.
    pub fn top_pair_frequencies(
        &self,
        first: usize,
        second: usize,
        _top: usize,
    ) -> Result<Option<PairFrequencyCounts>> {
        if first >= self.table.fields.len() || second >= self.table.fields.len() {
            return Err(invalid("pair frequency column index out of range"));
        }
        Ok(None)
    }

    /// Every value of one column with the number of rows holding it, when the synopsis is complete.
    ///
    /// The heavy hitter pass keeps a bounded set of candidates and decrements them all when it runs
    /// out of room, so what it usually ends with is the leading values and a bound on everything it
    /// dropped. `omitted_max` of zero says that never happened: no candidate was ever decremented and
    /// the entries did not overflow the stored budget, so the list is every distinct value of the
    /// column with an exact count, and a null counts as a value of its own rather than being skipped.
    ///
    /// That makes a whole class of question answerable without reading a row. How many rows hold a
    /// value, how many do not, and what a `GROUP BY` of that column with a count over it produces are
    /// all in here. It is only ever true of a column with few enough distinct values, which is the
    /// case worth having, because that is exactly the column a grouping or an equality filter would
    /// otherwise walk every row to answer.
    ///
    /// `None` when the column has no synopsis, or has one that dropped anything.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema or a stored value does not fit its declared type.
    pub fn exact_frequencies(&self, column: usize) -> Result<Option<Vec<(Value, u64)>>> {
        let Some(prefix) = self.frequency_prefix(column)? else {
            return Ok(None);
        };
        Ok((prefix.omitted_max == 0).then_some(prefix.entries))
    }

    /// Every value the synopsis lists with the number of rows holding it, and a bound on the rest.
    ///
    /// The counts are exact whether or not the list is complete. The heavy hitter pass keeps a
    /// bounded candidate set and then recounts only the candidates that survived it, so a value that
    /// made it into the list carries the number of rows that really hold it rather than whatever the
    /// pass had left over. What the pass loses is values, not counts.
    ///
    /// `omitted_max` is how many rows the most common value left out can hold, and zero says nothing
    /// was left out at all, which is what [`exact_frequencies`] asks for. Above zero the list is the
    /// leading values of the column and everything else is somewhere between no rows and that bound.
    ///
    /// That prefix is worth reading on its own. A column with a value in half its rows and a long
    /// tail behind it has no complete synopsis and never will, and it is the column where dividing
    /// the rows by the distinct count is furthest from the truth.
    ///
    /// `None` when the column has no synopsis.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema or a stored value does not fit its declared type.
    ///
    /// [`exact_frequencies`]: Self::exact_frequencies
    pub fn frequency_prefix(&self, column: usize) -> Result<Option<FrequencyPrefix>> {
        Ok(self.held_prefix(column)?.map(|(entries, omitted_max)| FrequencyPrefix {
            entries: Vec::clone(&entries),
            omitted_max,
        }))
    }

    /// One column's [`QUANTILES`] buckets, and none for a column the block does not name.
    pub(crate) fn quantiles(&self, column: usize) -> &[Bucket] {
        self.table.quantiles.get(column).map_or(&[], Vec::as_slice)
    }

    /// [`Self::frequency_prefix`] as the reader holds it, shared rather than copied.
    ///
    /// The planner asks for a column's synopsis for every estimate that touches it, on every
    /// statement, and the list of a string column is a few hundred strings, so copying it each time
    /// was a hundred allocations for an answer nothing changes.
    pub(crate) fn held_prefix(&self, column: usize) -> Result<Option<(Synopsis, u64)>> {
        let field = self
            .table
            .fields
            .get(column)
            .ok_or_else(|| invalid("frequency column index out of range"))?;
        let Some((entries, omitted_max)) = self.frequency_head(column)? else {
            return Ok(None);
        };
        let entries = self.decode_frequencies(column, &field.ty, &entries)?;
        Ok(Some((entries, omitted_max)))
    }

    /// One column's synopsis entries and the bound on what they leave out. A synopsis left in the
    /// file is read only as far as its entries go, unless all of it was already read.
    pub(crate) fn frequency_head(
        &self,
        column: usize,
    ) -> Result<Option<(Cow<'_, [FrequencyEntry]>, u64)>> {
        let (span, count) = match self.table.frequencies.get(column) {
            None | Some(None) => return Ok(None),
            Some(Some(Frequencies::Held(summary))) => {
                return Ok(Some((Cow::Borrowed(&summary.entries), summary.omitted_max)));
            }
            Some(Some(Frequencies::Stored { span, entries, .. })) => (span, *entries),
        };
        if let Some(summary) = self.frequency_summaries.get(column).and_then(OnceLock::get) {
            return Ok(Some((Cow::Borrowed(&summary.entries), summary.omitted_max)));
        }
        let slot = self
            .frequency_heads
            .get(column)
            .ok_or_else(|| invalid("frequency column index out of range"))?;
        if slot.get().is_none() {
            let field = self
                .table
                .fields
                .get(column)
                .ok_or_else(|| invalid("frequency column index out of range"))?;
            // A tag, the bound, the entry count, and then at most a tag, sixteen value bytes and
            // an eight byte count for each entry.
            let length = (span.length as usize).min(13 + count * 25);
            let mut bytes = vec![0; length];
            read_at(&self.file, span.offset, &mut bytes)?;
            let head = decode_summary_head(&mut Cursor::new(&bytes), field, self.table.rows)?
                .ok_or_else(|| invalid("a stored synopsis is missing"))?;
            if head.0.len() != count {
                return Err(invalid("a stored synopsis differs from its directory span"));
            }
            let _ = slot.set(Arc::new(head));
        }
        let (entries, omitted_max) = slot.get().expect("the synopsis head was stored").as_ref();
        Ok(Some((Cow::Borrowed(entries), *omitted_max)))
    }

    /// One column's synopsis, read back from the file when the directory left it there.
    pub(crate) fn frequency_summary(
        &self,
        column: usize,
    ) -> Result<Option<Cow<'_, FrequencySummary>>> {
        Ok(match self.table.frequencies.get(column) {
            None | Some(None) => None,
            Some(Some(Frequencies::Held(summary))) => Some(Cow::Borrowed(summary)),
            Some(Some(Frequencies::Stored { span, values, entries })) => {
                let slot = self
                    .frequency_summaries
                    .get(column)
                    .ok_or_else(|| invalid("frequency column index out of range"))?;
                if let Some(summary) = slot.get() {
                    return Ok(Some(Cow::Borrowed(summary.as_ref())));
                }
                let field = self
                    .table
                    .fields
                    .get(column)
                    .ok_or_else(|| invalid("frequency column index out of range"))?;
                let mut bytes = vec![0; span.length as usize];
                read_at(&self.file, span.offset, &mut bytes)?;
                let mut cur = Cursor::new(&bytes);
                let summary = decode_summary(&mut cur, field, self.table.rows, *values)?;
                let summary = summary.ok_or_else(|| invalid("a stored synopsis is missing"))?;
                if !cur.done() || summary.entries.len() != *entries {
                    return Err(invalid("a stored synopsis differs from its directory span"));
                }
                let _ = slot.set(Arc::new(summary));
                Some(Cow::Borrowed(slot.get().expect("the decoded summary was stored").as_ref()))
            }
        })
    }

    /// Turns stored frequency entries into values of the column's own type.
    ///
    /// Remembered per column, because the planner asks once for every estimate that touches the
    /// column and the executor asks again, and the answer is a few hundred values. The codes of a
    /// string column are read through [`Vector::try_values_visited`], which does not keep the blocks
    /// it decodes, so what a query answered out of the synopsis holds is those values and not the
    /// hundred or so dictionary blocks they are scattered over.
    pub(crate) fn decode_frequencies(
        &self,
        column: usize,
        ty: &LogicalType,
        entries: &[FrequencyEntry],
    ) -> Result<Synopsis> {
        if let Some(values) = self.frequency_values.get(column).and_then(OnceLock::get) {
            return Ok(Arc::clone(values));
        }
        let values = Arc::new(self.decode_frequencies_once(column, ty, entries)?);
        if let Some(slot) = self.frequency_values.get(column) {
            let _ = slot.set(Arc::clone(&values));
        }
        Ok(values)
    }

    /// One column's frequency texts, read back from the file when the directory left them there.
    ///
    /// The spellings are checked here, the way they were checked at open before they were left in
    /// the file, and only for the one column a query asked about.
    pub(crate) fn stored_texts(&self, column: usize) -> Result<Option<Vec<Option<Vec<u8>>>>> {
        let Some(span) = self.table.text_spans.get(column).copied().flatten() else {
            return Ok(None);
        };
        let mut bytes = vec![0; span.length as usize];
        read_at(&self.file, span.offset, &mut bytes)?;
        let mut cur = Cursor::new(&bytes);
        let mut texts = Vec::new();
        while !cur.done() {
            texts.push(match cur.u8()? {
                0 => None,
                1 => {
                    let length = cur.u32()? as usize;
                    let bytes = cur.take(length)?.to_vec();
                    if self
                        .table
                        .fields
                        .get(column)
                        .is_some_and(|field| field.ty == LogicalType::Varchar)
                    {
                        std::str::from_utf8(&bytes)
                            .map_err(|_| invalid("frequency text is not UTF-8"))?;
                    }
                    Some(bytes)
                }
                _ => return Err(invalid("frequency text tag differs")),
            });
        }
        Ok(Some(texts))
    }

    pub(crate) fn decode_frequencies_once(
        &self,
        column: usize,
        ty: &LogicalType,
        entries: &[FrequencyEntry],
    ) -> Result<Vec<(Value, u64)>> {
        let read = self.stored_texts(column)?;
        let stored_texts = read
            .as_ref()
            .or_else(|| self.table.frequency_texts.get(column).filter(|texts| !texts.is_empty()));
        if stored_texts.is_some_and(|texts| texts.len() != entries.len()) {
            return Err(invalid("frequency text count differs from its synopsis"));
        }
        let dictionary =
            if coded_type(ty) && stored_texts.is_none() { self.dictionary(column)? } else { None };
        let mut codes = entries
            .iter()
            .filter_map(|entry| match entry.value {
                FrequencyValue::Code(code) => Some(code as usize),
                _ => None,
            })
            .collect::<Vec<_>>();
        codes.sort_unstable();
        codes.dedup();
        let texts = match &dictionary {
            Some(dictionary) if !codes.is_empty() => dictionary.try_values_visited(&codes)?,
            _ => Vec::new(),
        };
        let mut out = Vec::with_capacity(entries.len());
        for (entry_at, entry) in entries.iter().enumerate() {
            let value = match entry.value {
                FrequencyValue::Null => {
                    if stored_texts.and_then(|texts| texts[entry_at].as_ref()).is_some() {
                        return Err(invalid("a null frequency entry has text"));
                    }
                    Value::Null
                }
                FrequencyValue::Integer(value) => match *ty {
                    LogicalType::TinyInt => Value::TinyInt(
                        i8::try_from(value)
                            .map_err(|_| invalid("frequency TINYINT is out of range"))?,
                    ),
                    LogicalType::UTinyInt => Value::UTinyInt(
                        u8::try_from(value)
                            .map_err(|_| invalid("frequency UTINYINT is out of range"))?,
                    ),
                    LogicalType::USmallInt => Value::USmallInt(
                        u16::try_from(value)
                            .map_err(|_| invalid("frequency USMALLINT is out of range"))?,
                    ),
                    LogicalType::UInteger => Value::UInteger(
                        u32::try_from(value)
                            .map_err(|_| invalid("frequency UINTEGER is out of range"))?,
                    ),
                    LogicalType::UBigInt => Value::UBigInt(
                        u64::try_from(value)
                            .map_err(|_| invalid("frequency UBIGINT is out of range"))?,
                    ),
                    LogicalType::SmallInt => Value::SmallInt(
                        i16::try_from(value)
                            .map_err(|_| invalid("frequency SMALLINT is out of range"))?,
                    ),
                    LogicalType::Integer => Value::Integer(
                        i32::try_from(value)
                            .map_err(|_| invalid("frequency INTEGER is out of range"))?,
                    ),
                    LogicalType::BigInt => Value::BigInt(
                        i64::try_from(value)
                            .map_err(|_| invalid("frequency BIGINT is out of range"))?,
                    ),
                    LogicalType::Date => Value::Date(
                        i32::try_from(value)
                            .map_err(|_| invalid("frequency DATE is out of range"))?,
                    ),
                    LogicalType::Timestamp => Value::Timestamp(
                        i64::try_from(value)
                            .map_err(|_| invalid("frequency TIMESTAMP is out of range"))?,
                    ),
                    _ => return Err(invalid("integer frequency belongs to another type")),
                },
                FrequencyValue::Code(code) => {
                    if let Some(text) = stored_texts.and_then(|texts| texts[entry_at].as_ref()) {
                        if *ty == LogicalType::Blob {
                            Value::Blob(text.clone())
                        } else {
                            Value::Varchar(
                                String::from_utf8(text.clone())
                                    .map_err(|_| invalid("frequency text is not UTF-8"))?,
                            )
                        }
                    } else {
                        if dictionary.is_none() {
                            return Err(invalid("frequency code has no dictionary or stored text"));
                        }
                        let at = codes
                            .binary_search(&(code as usize))
                            .map_err(|_| invalid("frequency code was not among the codes read"))?;
                        texts[at].clone()
                    }
                }
            };
            out.push((value, entry.count));
        }
        Ok(out)
    }

    /// Sparse rows belonging to the bounded numeric frequency candidate set.
    ///
    /// The list is omitted when collecting it would exceed the fixed storage budget. A composite
    /// aggregate may accept a result over these rows only when its requested boundary is strictly
    /// greater than `omitted_max`.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema.
    pub fn frequency_occurrences(&self, column: usize) -> Result<Option<FrequencyOccurrences>> {
        let field = self
            .table
            .fields
            .get(column)
            .ok_or_else(|| invalid("frequency column index out of range"))?;
        let Some(summary) = self.frequency_summary(column)? else {
            return Ok(None);
        };
        if summary.ordinals.is_empty() {
            return Ok(None);
        }
        let (anchors, anchor_indices) = if summary.ordinal_entries.len() == summary.ordinals.len() {
            let entries = self.decode_frequencies(column, &field.ty, &summary.entries)?;
            (
                entries.iter().map(|(value, _)| value.clone()).collect(),
                summary.ordinal_entries.clone(),
            )
        } else {
            (Vec::new(), Vec::new())
        };
        // The rows kept may be those of the leading entries alone, and then a value outside them is
        // bounded by the first entry left out rather than by the synopsis.
        let stored = self.table.ordinal_bounds.get(column).copied().unwrap_or(0);
        Ok(Some(FrequencyOccurrences {
            omitted_max: summary.omitted_max.max(summary.ordinal_bound).max(stored),
            ordinals: summary.ordinals.clone(),
            anchors,
            anchor_indices,
        }))
    }

    /// One dictionary column's synopsis as the codes its parts carry, with the bound on every
    /// value it left out.
    ///
    /// The entries are in the order and hold the counts [`Self::frequency_prefix`] lists, with
    /// `None` for a listed null, so a caller can find the rows of the listed values in the parts
    /// without comparing a string. `None` when the column has no synopsis or is not written
    /// against a dictionary.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema or its synopsis cannot be read.
    pub fn frequency_codes(&self, column: usize) -> Result<Option<FrequencyCodes>> {
        let Some((entries, omitted_max)) = self.frequency_head(column)? else {
            return Ok(None);
        };
        let mut codes = Vec::with_capacity(entries.len());
        for entry in entries.iter() {
            let code = match entry.value {
                FrequencyValue::Null => None,
                FrequencyValue::Code(code) => Some(code),
                FrequencyValue::Integer(_) => return Ok(None),
            };
            codes.push((code, entry.count));
        }
        Ok(Some(FrequencyCodes { entries: codes, omitted_max }))
    }

    /// How many distinct values one column holds, counting a null as no value.
    ///
    /// A string column of this format is written against one dictionary that covers the whole table.
    /// A code is handed out the first time a value is seen and nothing ever removes one, so the
    /// number of codes is the number of distinct values exactly rather than an estimate. That makes
    /// `COUNT(DISTINCT column)` over a whole table a question the directory already knows the answer
    /// to, and the alternative is a hash table with a row per distinct value built from a pass over
    /// every row.
    ///
    /// A null in the column used to make this `None` and no longer does. A null row is written as
    /// the code for the empty string, so a nullable column's dictionary can hold an empty string
    /// that no row of it actually has, and the dictionary on its own does not say which case it is.
    /// The writer does know, because it counts the non-null rows that use each code on its way to
    /// the frequency summary, so it records how many codes any row holds and the directory carries
    /// that number. This reads it rather than the size of the dictionary, which also means the
    /// dictionary page is not opened to answer.
    ///
    /// An integer column has no dictionary, and its count comes from the set the writer keeps on its
    /// numeric frequency pass instead, which is exact up to a cap. `None` for a column past that cap
    /// and for every column that is neither, where a sketch would answer approximately and SQL asked
    /// for the exact number.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema.
    pub fn distinct_values(&self, column: usize) -> Result<Option<u64>> {
        self.table
            .distincts
            .get(column)
            .copied()
            .ok_or_else(|| invalid("distinct column index out of range"))
    }

    /// How many rows of one column are null, added up over the stripes.
    ///
    /// Every stripe records this exactly when it is written, because a null count is not a bound
    /// that is allowed to be wide the way a minimum and a maximum are: a filter that reads one too
    /// many is slow and a `COUNT` that reads one too many is wrong. Adding up a few hundred numbers
    /// already in memory is what makes `COUNT(column)` over a whole table free.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema.
    pub fn null_count(&self, column: usize) -> Result<u64> {
        if column >= self.table.fields.len() {
            return Err(invalid("null count column index out of range"));
        }
        let mut nulls = 0_u64;
        for stripe in &self.table.stripes {
            let range = stripe
                .zone
                .column(column)
                .ok_or_else(|| invalid("stripe zone is narrower than the schema"))?;
            nulls = nulls
                .checked_add(range.nulls as u64)
                .ok_or_else(|| invalid("null count overflow"))?;
        }
        Ok(nulls)
    }

    /// The smallest and the largest value of one string column, from the order beside its values.
    ///
    /// The dictionary holds exactly the values the column holds, so the first and the last of them
    /// in sorted order are the column's minimum and maximum. Two reads of a rank block settle what
    /// otherwise walks a million rows.
    ///
    /// `None` when the column is not a string, when the file was written before version 9 and so has
    /// no order, when the column has no values at all, or when it has a null in it, which is the
    /// placeholder again: the empty string a null is written as would sort ahead of every real
    /// value and be reported as the minimum.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema, or a rank names a code the dictionary does not have.
    pub fn text_extremes(&self, column: usize) -> Result<Option<(Value, Value)>> {
        if self.null_count(column)? > 0 || self.demoted(column) {
            return Ok(None);
        }
        let Some(dictionary) = self.dictionary(column)? else { return Ok(None) };
        let Some(ranks) = dictionary.ranks() else { return Ok(None) };
        if ranks == 0 {
            return Ok(None);
        }
        let low = text_at_rank(&dictionary, 0)?;
        let high = text_at_rank(&dictionary, ranks - 1)?;
        Ok(Some((low, high)))
    }

    /// The smallest and the largest value of one column, when every stripe wrote exact ends.
    ///
    /// A stripe's ends are allowed to be wider than the truth, because a bound that rules out a
    /// chunk that could not match is still correct when it rules out nothing. That is what makes
    /// them cheap to write for a bit packed or a dictionary column, and it is also what stops them
    /// answering a `MIN`. So each stripe says which of the two it wrote, and this answers only when
    /// all of them walked their rows.
    ///
    /// `None` for a column with no ends, for an empty table, and for a column any stripe of which
    /// guessed. Nulls need no special case, because the ends skip them the same way `MIN` does.
    ///
    /// One case is given up on that did not have to be. A stripe merges the ends of its sixty four
    /// parts, and a part with no ends at all erases the merged ones, because a part whose rows are
    /// not covered by the stripe's ends is a stripe that would skip rows it should keep. A part of
    /// nothing but nulls has no rows to cover and so did not need to erase anything, but the merge
    /// cannot tell that part from a part whose layout it could not read. So a column with a chunk
    /// of nothing but nulls in the middle of it goes and reads the rows. That is slow and right,
    /// and the fix is a row count per part rather than anything here.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema.
    pub fn exact_extremes(&self, column: usize) -> Result<Option<(Bound, Bound)>> {
        if column >= self.table.fields.len() {
            return Err(invalid("extremes column index out of range"));
        }
        let mut low: Option<Bound> = None;
        let mut high: Option<Bound> = None;
        for stripe in &self.table.stripes {
            let range = stripe
                .zone
                .column(column)
                .ok_or_else(|| invalid("stripe zone is narrower than the schema"))?;
            if !range.exact {
                return Ok(None);
            }
            // A stripe of nothing but nulls has no ends and says nothing about the column's, which
            // is why this skips it rather than giving up on the whole column. A stripe that has
            // rows and still has no end is a layout whose values this cannot see, and skipping that
            // one would answer with an end taken from the other stripes, so it gives up instead.
            let (Some(small), Some(large)) = (range.low.as_ref(), range.high.as_ref()) else {
                if stripe.rows > range.nulls {
                    return Ok(None);
                }
                continue;
            };
            low = Some(low.map_or_else(|| small.clone(), |held| held.smaller(small.clone())));
            high = Some(high.map_or_else(|| large.clone(), |held| held.larger(large.clone())));
        }
        Ok(low.zip(high))
    }

    /// The sum of one integer column and how many rows went into it, when every stripe wrote one.
    ///
    /// The count beside the sum is the non-null rows, because that is what a `SUM` adds up and what
    /// an `AVG` divides by, and a caller that had to work it out from the row count and the null
    /// count would be doing the same walk twice.
    ///
    /// `None` for anything that is not an integer column, for a file written by something that did
    /// not record it, and when adding the stripes together would overflow.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema.
    pub fn exact_sum(&self, column: usize) -> Result<Option<(i128, u64)>> {
        if column >= self.table.fields.len() {
            return Err(invalid("sum column index out of range"));
        }
        let mut total = 0_i128;
        let mut rows = 0_u64;
        for stripe in &self.table.stripes {
            let range = stripe
                .zone
                .column(column)
                .ok_or_else(|| invalid("stripe zone is narrower than the schema"))?;
            let Some(part) = range.sum else { return Ok(None) };
            let Some(sum) = total.checked_add(part) else { return Ok(None) };
            total = sum;
            rows = rows.saturating_add(stripe.rows as u64 - range.nulls as u64);
        }
        Ok(Some((total, rows)))
    }

    /// For each column, the sum and non-null count of the values the rows of `gone` held, for a
    /// checkpoint to write down with them, see [`GoneRows::sums`].
    ///
    /// The rows `before` recorded are counted already, so when it has sums only the rows gone
    /// since are read, and a part no new row went from is not read at all. A column is counted
    /// when it is a signed integer whose sum the file keeps, since that sum is the one the counts
    /// are taken from, and is `None` otherwise.
    ///
    /// # Errors
    ///
    /// If a part of the file does not read back.
    ///
    /// # Panics
    ///
    /// If a thread counting parts panics.
    pub fn gone_sums(
        &self,
        gone: &GoneRows,
        before: Option<&GoneRows>,
    ) -> Result<Vec<Option<(i128, u64)>>> {
        let width = self.table.fields.len();
        let before = before.filter(|before| before.sums.len() == width);
        let mut sums = Vec::with_capacity(width);
        for column in 0..width {
            let counted =
                signed_integer(&self.table.fields[column].ty) && self.exact_sum(column)?.is_some();
            sums.push(match before {
                _ if !counted => None,
                Some(before) => before.sums[column],
                None => Some((0, 0)),
            });
        }
        let columns: Vec<usize> = (0..width).filter(|&column| sums[column].is_some()).collect();
        if columns.is_empty() {
            return Ok(sums);
        }
        // Each part's rows gone since `before`, as row numbers.
        let fresh: Vec<(usize, Vec<u32>)> = gone
            .parts
            .iter()
            .filter_map(|(part, bits)| {
                let old = before.and_then(|before| before.bits(*part));
                let mut rows = Vec::new();
                for (at, &word) in bits.iter().enumerate() {
                    let mut word = word & !old.and_then(|old| old.get(at)).copied().unwrap_or(0);
                    while word != 0 {
                        rows.push(at as u32 * 64 + word.trailing_zeros());
                        word &= word - 1;
                    }
                }
                (!rows.is_empty()).then_some((*part, rows))
            })
            .collect();
        let workers =
            std::thread::available_parallelism().map_or(1, usize::from).min(fresh.len().max(1));
        let share = fresh.len().div_ceil(workers).max(1);
        let pieces = std::thread::scope(|scope| {
            let handles: Vec<_> = fresh
                .chunks(share)
                .map(|parts| {
                    let columns = &columns;
                    scope.spawn(move || -> Result<Vec<Option<(i128, u64)>>> {
                        let mut sums = vec![Some((0_i128, 0_u64)); columns.len()];
                        for (part, rows) in parts {
                            let chunk = self.read(*part, columns)?;
                            for (at, sum) in sums.iter_mut().enumerate() {
                                let Some((total, count)) = *sum else { continue };
                                let taken = chunk.column(at)?.gather(rows)?;
                                let range = Range::of(&taken);
                                *sum = range.sum.and_then(|part| {
                                    let valid = (rows.len() - range.nulls) as u64;
                                    Some((total.checked_add(part)?, count + valid))
                                });
                            }
                        }
                        Ok(sums)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("a gone sum worker does not panic"))
                .collect::<Result<Vec<_>>>()
        })?;
        for piece in pieces {
            for (&column, part) in columns.iter().zip(piece) {
                sums[column] = match (sums[column], part) {
                    (Some((total, count)), Some((more, added))) => {
                        total.checked_add(more).map(|total| (total, count + added))
                    }
                    _ => None,
                };
            }
        }
        Ok(sums)
    }

    /// Legacy derived host groups are parsed for file compatibility but never used as query output.
    pub fn host_groups(
        &self,
        column: usize,
        _minimum_count: u64,
    ) -> Result<Option<Vec<host::HostEntry>>> {
        if column >= self.table.fields.len() {
            return Err(invalid("host group column index out of range"));
        }
        Ok(None)
    }

    /// Whether the column's dictionary stopped taking values partway through the load, and so
    /// decodes the stripes written before that and says nothing about the column as a whole. See
    /// `DEMOTED`.
    #[must_use]
    pub fn demoted(&self, column: usize) -> bool {
        self.table.demoted.get(column).copied().unwrap_or(false)
    }

    /// The table wide dictionary of a column, or `None` for a column without one.
    ///
    /// # Errors
    ///
    /// If the dictionary page cannot be read or does not decode.
    pub fn global_dictionary(&self, column: usize) -> Result<Option<Arc<Vector>>> {
        if column >= self.table.fields.len() {
            return Ok(None);
        }
        self.dictionary(column)
    }

    /// The column's [`postings`] section, read once, or `None` when the table carries none.
    #[must_use]
    pub fn value_rows(&self, column: usize) -> Option<Arc<postings::ValueRows>> {
        self.value_rows
            .get(column)?
            .get_or_init(|| postings::value_rows(self, column).map(Arc::new))
            .clone()
    }

    /// Every row's table wide code in part `part` of `column`, `None` for a null, or `None` for
    /// the whole part when its page is not coded against the table wide dictionary.
    ///
    /// # Errors
    ///
    /// If the part cannot be read or its page does not decode.
    pub fn stable_codes(&self, part: usize, column: usize) -> Result<Option<Vec<Option<u32>>>> {
        if self.table.dictionaries.get(column).is_none_or(Option::is_none) {
            return Ok(None);
        }
        let rows = self.part_rows(part);
        let positions = (0..rows).collect::<Vec<_>>();
        self.with_part(part, column, |bytes| {
            let mut out = Vec::with_capacity(rows);
            Ok(decode_selected_stable_codes(rows, bytes, &positions, &mut out)?.then_some(out))
        })
    }

    /// The global dictionary of a column, opened once however many workers ask for it at once.
    ///
    /// The unlocked look is first because it is the answer every time after the first and it costs a
    /// load. Everybody who misses it queues on [`Self::loading`] and looks again on the way in, so
    /// the one who arrived first does the reading and the rest take what it left. Waiting is the
    /// cheaper thing to do: the work behind the lock is a page read, a checksum and the decode of a
    /// dictionary that can hold half a million entries, and the alternative is every worker of the
    /// scan doing all of it and all but one dropping the result on the floor.
    pub(crate) fn dictionary(&self, column: usize) -> Result<Option<Arc<Vector>>> {
        let Some(page) = self.table.dictionaries[column] else { return Ok(None) };
        if let Some(dictionary) = self.dictionaries[column].get() {
            return Ok(Some(Arc::clone(dictionary)));
        }
        let _queued = self.loading[column].lock().map_err(|_| invalid("a poisoned dictionary"))?;
        if let Some(dictionary) = self.dictionaries[column].get() {
            return Ok(Some(Arc::clone(dictionary)));
        }
        self.opened.fetch_add(1, Atomic::Relaxed);
        let dictionary = Arc::new(open_global_dictionary(
            Arc::clone(&self.file),
            self.map.as_ref(),
            page,
            &self.table.fields[column].ty,
            TEXT_KEEP_BUDGET,
            Arc::clone(&self.pool.last),
            Arc::clone(&self.hold),
        )?);
        let _ = self.dictionaries[column].set(Arc::clone(&dictionary));
        Ok(Some(dictionary))
    }

    /// Reads one section's extent table and checks it against the entry that names it.
    ///
    /// # Errors
    ///
    /// If the entry points outside the file, the table does not checksum, or it does not decode as
    /// a run of extents in element order.
    pub fn extents(&self, of: &Section) -> Result<Vec<section::Extent>> {
        if of.extent_bytes == 0 {
            return Ok(Vec::new());
        }
        let mut bytes = vec![0; of.extent_bytes as usize];
        read_at(&self.file, of.extent_page, &mut bytes)?;
        if checksum(&bytes) != of.hash {
            return Err(invalid("a section's extent table does not checksum"));
        }
        let extents = section::decode_extents(&bytes)?;
        if extents.len() != of.extents as usize {
            return Err(invalid("a section's extent table is not the length the entry says"));
        }
        Ok(extents)
    }

    /// Reads and verifies one extent of a section.
    ///
    /// This is what section 3.2's second rule is for. A reduction that needs one extent of a two
    /// gigabyte forward link reads and checksums that extent and nothing else, which is the whole
    /// difference between a structure that works at SF100 and issue #745.
    ///
    /// # Errors
    ///
    /// If the extent points outside the file, or its bytes do not checksum.
    pub fn extent(&self, of: &section::Extent) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.extent_into(of, &mut bytes)?;
        Ok(bytes)
    }

    /// Read a verified extent into a caller-owned buffer so repeated extents can reuse its pages.
    pub(crate) fn extent_into(&self, of: &section::Extent, bytes: &mut Vec<u8>) -> Result<()> {
        bytes.resize(of.length as usize, 0);
        self.extent_in_place(of, bytes)
    }

    /// Reads and verifies one extent into `bytes`, which is exactly its length.
    pub(crate) fn extent_in_place(&self, of: &section::Extent, bytes: &mut [u8]) -> Result<()> {
        let end = of
            .offset
            .checked_add(u64::from(of.length))
            .ok_or_else(|| invalid("an extent overflows the file"))?;
        if of.offset < HEADER || end > self.size || bytes.len() != of.length as usize {
            return Err(invalid("an extent is outside the file"));
        }
        read_at(&self.file, of.offset, bytes)?;
        let sum = if of.wide { part_checksum(bytes) } else { checksum(bytes) };
        if sum != of.hash {
            return Err(invalid("an extent does not checksum"));
        }
        Ok(())
    }

    /// Reads the first `len` bytes of a section's payload, or all of it when it is shorter, without
    /// checking them.
    ///
    /// Only the extent table is checked, because an extent's checksum is over the whole extent and
    /// checking it is reading the whole of it, which is what this is here to avoid. It is for a
    /// kind-specific header that a planner reads to decide what to plan, and never for bytes a
    /// query's answer is made of: a reader that goes on to use the structure reads it again through
    /// [`Self::payload`], and a header that was torn is found there.
    ///
    /// # Errors
    ///
    /// If the extent table fails its check or the first extent points outside the file.
    pub fn payload_head(&self, of: &Section, len: usize) -> Result<Vec<u8>> {
        let extents = self.extents(of)?;
        let Some(first) = extents.first() else { return Ok(Vec::new()) };
        let end = first
            .offset
            .checked_add(u64::from(first.length))
            .ok_or_else(|| invalid("an extent overflows the file"))?;
        if first.offset < HEADER || end > self.size {
            return Err(invalid("an extent is outside the file"));
        }
        let mut bytes = vec![0; len.min(first.length as usize)];
        read_at(&self.file, first.offset, &mut bytes)?;
        Ok(bytes)
    }

    /// Reads a whole section's payload, every extent of it, in order.
    ///
    /// For a structure that is resident anyway, which a key map is. Anything large enough that the
    /// split matters should be walking [`Reader::extents`] and taking the one it needs.
    ///
    /// Each extent is read where it goes in the payload. Read into a buffer of its own and copied
    /// over, every byte of a section went to fresh memory twice, and in TPC-H q21 loading the
    /// sections was half the page faults of a query whose system time was as large as its user time.
    ///
    /// # Errors
    ///
    /// If the extent table or any extent fails its check.
    pub fn payload(&self, of: &Section) -> Result<Vec<u8>> {
        let extents = self.extents(of)?;
        let total = usize::try_from(sum(extents.iter().map(|one| u64::from(one.length))))
            .map_err(|_| invalid("a section longer than fits in memory"))?;
        let mut bytes = vec![0; total];
        let mut at = 0;
        for one in &extents {
            if one.first != at as u64 {
                return Err(invalid("a section's extents do not join up"));
            }
            let end = at + one.length as usize;
            self.extent_in_place(one, &mut bytes[at..end])?;
            at = end;
        }
        // The same exception `write_section` makes: a budget record has no bytes, so its
        // `header_bytes` is a size rather than a header and there is nothing for it to run past.
        if !bytes.is_empty() && of.header_bytes as usize > bytes.len() {
            return Err(invalid("a section's header is longer than its payload"));
        }
        Ok(bytes)
    }

    /// A whole section's payload, as [`Self::payload`] reads it, left where the mapped file holds
    /// it when it can be.
    ///
    /// A graph section is read whole and kept for as long as the reader is, and reading it into a
    /// buffer of its own is a fresh page zeroed and filled for every four kilobytes of it. On the
    /// first run of JOB 20c the `cast_info` adjacency was 117 MB of that, about a quarter of the
    /// query's time, every one of it in the kernel. A section whose extents lie one after another
    /// in the file is checked where the mapping has it and handed out as that range, so its pages
    /// are the page cache's own and a fault maps sixteen of them at once. Anything else is read the
    /// way [`Self::payload`] reads it.
    ///
    /// The pages stay mapped for as long as the bytes are held, which is what a buffer of their own
    /// did too. A release of a neighbouring range can let some of them go, and the next read of
    /// them faults them back in from the page cache, the same bytes.
    ///
    /// # Errors
    ///
    /// If the extent table or any extent fails its check.
    pub fn held_payload(&self, of: &Section) -> Result<graph_model::Held> {
        let read = || -> Result<graph_model::Held> { Ok(Arc::new(self.payload(of)?)) };
        let Some(map) = self.map.as_ref() else { return read() };
        let extents = self.extents(of)?;
        let Some(start) = extents.first().map(|first| first.offset) else { return read() };
        let mut end = start;
        for one in &extents {
            if one.offset != end || one.first != end - start {
                return read();
            }
            end = end
                .checked_add(u64::from(one.length))
                .ok_or_else(|| invalid("an extent overflows the file"))?;
        }
        if start < HEADER || end > self.size {
            return Err(invalid("an extent is outside the file"));
        }
        let Ok(len) = usize::try_from(end - start) else { return read() };
        let Some(bytes) = map.get(start, len) else { return read() };
        map.will_need(start, len);
        for one in &extents {
            let at = usize::try_from(one.offset - start)
                .map_err(|_| invalid("an extent overflows the file"))?;
            let extent = &bytes[at..at + one.length as usize];
            let sum = if one.wide { part_checksum(extent) } else { checksum(extent) };
            if sum != one.hash {
                return Err(invalid("an extent does not checksum"));
            }
        }
        if len > 0 && of.header_bytes as usize > len {
            return Err(invalid("a section's header is longer than its payload"));
        }
        Ok(Arc::new(MappedRange { map: Arc::clone(map), offset: start, len }))
    }

    /// Reads only the named columns from one part.
    ///
    /// The whole stripe page each column lives in is read and kept once a scan has been through the
    /// stripe before, because a session that scans a table again asks for the parts of a stripe one
    /// after another and this is what turns sixty four reads into one. The first time through, the
    /// part is read alone. See `Cached`.
    ///
    /// # Errors
    ///
    /// If a part, column, page, or checksum is invalid.
    pub fn read(&self, part: usize, columns: &[usize]) -> Result<Chunk> {
        self.read_impl(part, columns, true, None)
    }

    /// Reads named columns from one part without keeping the stripe page it came out of.
    ///
    /// This is for sparse row fetches after a selective TopN or filter, which reach a few parts of
    /// a stripe rather than all of them. A caller that will read most of a stripe should use
    /// [`Self::read`] instead, because this reads and discards the page index every time.
    ///
    /// # Errors
    ///
    /// If a part, column, page, or checksum is invalid.
    pub fn read_sparse(&self, part: usize, columns: &[usize]) -> Result<Chunk> {
        self.read_impl(part, columns, false, None)
    }

    /// Counts one signed integer part from its encoded row values when it uses an all-valid
    /// cascade. Sparse and run-length cascades are folded without expanding their rows. Other
    /// page forms return `None` so the caller can use the ordinary reader.
    ///
    /// # Errors
    ///
    /// If a part, column, page checksum, or encoded integer is invalid.
    pub fn integer_tally(&self, part: usize, column: usize) -> Result<Option<Vec<(i64, u64)>>> {
        let place = *self.places.get(part).ok_or_else(|| invalid("part index out of range"))?;
        let field =
            self.table.fields.get(column).ok_or_else(|| invalid("column index out of range"))?;
        if !matches!(
            field.ty,
            LogicalType::TinyInt
                | LogicalType::SmallInt
                | LogicalType::Integer
                | LogicalType::BigInt
        ) {
            return Ok(None);
        }
        let (rows, counts) = match self.with_part(part, column, |bytes| {
            if bytes.first() != Some(&5) || bytes.get(1) != Some(&0) {
                return Ok(None);
            }
            integer::tally(&bytes[2..]).map(Some)
        })? {
            Some(tallied) => tallied,
            None => return Ok(None),
        };
        if rows != place.rows as usize {
            return Err(invalid("encoded integer part holds the wrong number of rows"));
        }
        for &(value, _) in &counts {
            let fits = match field.ty {
                LogicalType::TinyInt => i8::try_from(value).is_ok(),
                LogicalType::SmallInt => i16::try_from(value).is_ok(),
                LogicalType::Integer => i32::try_from(value).is_ok(),
                LogicalType::BigInt => true,
                _ => false,
            };
            if !fits {
                return Err(invalid("encoded integer value is outside its column type"));
            }
        }
        Ok(Some(counts))
    }

    /// The rows of one text part that hold the pieces of one of `sequences` in order, or with
    /// `negated` the rows that hold none of them, answered on the compressed page without
    /// decompressing it. Nulls are in neither.
    /// `None` for a part that is not compressed text, which the caller reads the usual way.
    ///
    /// For a scan whose filter is the only thing that reads the column, which then never has the
    /// strings at all. In TPC-H q13 that is `o_comment NOT LIKE '%special%requests%'`, and
    /// decompressing the comments and searching them was most of the orders scan.
    ///
    /// Without a sketch to pass over most rows this walks every code of the part, which beats
    /// decoding the part once and loses to a part decoded and held. So it pays the rent of a whole
    /// read and steps aside once the part is held, the way [`Reader::rows_equal`] does. On JOB a
    /// warm `count(*)` of `name` with `LIKE '%Downey%Robert%'` walked the codes in 100 to 130 ms
    /// where the held names took 40 to 48 ms.
    ///
    /// # Errors
    ///
    /// If a part, column, page, or checksum is invalid.
    pub fn rows_holding(
        &self,
        part: usize,
        column: usize,
        sequences: &[Sequence],
        negated: bool,
    ) -> Result<Option<Vec<u32>>> {
        let place = *self.places.get(part).ok_or_else(|| invalid("part index out of range"))?;
        let field =
            self.table.fields.get(column).ok_or_else(|| invalid("column index out of range"))?;
        if field.ty != LogicalType::Varchar {
            return Ok(None);
        }
        let rows = place.rows as usize;
        // Whether there is a sketch is asked of the file's sections, and the sketch itself is only
        // read once a part turns out to be compressed text, since a column coded with dictionaries
        // never walks one and the sketch is eight bytes a row of the whole table.
        let sketched = self.text_grams.get(column).is_some_and(|slot| {
            slot.get().map_or_else(|| grams::has_text_grams(self, column), Option::is_some)
        });
        if !sketched
            && let Some(Ok(slot)) = self.cache.made(column, part).map(Mutex::lock)
            && slot.seen().is_none_or(|before| before >= rows)
        {
            return Ok(None);
        }
        self.with_part(part, column, |bytes| {
            if bytes.first() != Some(&6) {
                return Ok(None);
            }
            // A row whose sketch lacks a bit the pieces need cannot hold them, so only the rest
            // are walked, for each pattern. See `grams`.
            let first = self.firsts.get(part).copied().unwrap_or_default();
            let sketch = self
                .text_grams
                .get(column)
                .filter(|_| sketched)
                .and_then(|slot| slot.get_or_init(|| grams::text_grams(self, column)).as_deref())
                .and_then(|words| words.get(first..first + rows));
            if sketch.is_none() {
                self.pay(part, column, rows);
            }
            let mut cur = Cursor::new(bytes);
            cur.u8()?;
            let mask = match cur.u8()? {
                0 => None,
                1 => return Ok(Some(Vec::new())),
                2 => {
                    let from = cur.at;
                    cur.take(rows.div_ceil(8))?;
                    Some(&bytes[from..cur.at])
                }
                _ => return Err(invalid("page validity tag differs")),
            };
            // The rows that hold some pattern, in order.
            let mut held = Vec::new();
            for sequence in sequences {
                let needs = sequence.needs();
                let count = match sketch {
                    Some(words) => string::holds_in_rows(
                        &bytes[cur.at..],
                        sequence,
                        (0..rows).filter(|&row| words[row] & needs == needs),
                        &mut held,
                    )?,
                    None => string::holds_in_rows(&bytes[cur.at..], sequence, 0..rows, &mut held)?,
                };
                match count {
                    None => return Ok(None),
                    Some(count) if count != rows => {
                        return Err(invalid("compressed text page holds the wrong number of rows"));
                    }
                    Some(_) => {}
                }
            }
            if sequences.len() > 1 {
                held.sort_unstable();
                held.dedup();
            }
            let valid = |row: u32| {
                let row = row as usize;
                mask.is_none_or(|mask| mask[row / 8] >> (row % 8) & 1 == 1)
            };
            if !negated {
                held.retain(|&row| valid(row));
                return Ok(Some(held));
            }
            // With `NOT LIKE` nearly every row is kept, so the rows go in as runs between the held
            // ones when there are no nulls to take out, and otherwise every row is written and the
            // count moves only past the kept ones, so there is no branch a row.
            let mut kept = vec![0_u32; rows];
            let mut count = 0;
            let mut from = 0;
            if mask.is_none() {
                for &row in held.iter().chain([&(rows as u32)]) {
                    let run = row as usize - from;
                    kept[count..count + run]
                        .iter_mut()
                        .zip(from as u32..)
                        .for_each(|(slot, row)| *slot = row);
                    count += run;
                    from = row as usize + 1;
                }
            } else {
                let mut next = held.iter().copied().peekable();
                for row in 0..rows as u32 {
                    let is_held = next.next_if_eq(&row).is_some();
                    kept[count] = row;
                    count += usize::from(!is_held & valid(row));
                }
            }
            kept.truncate(count);
            Ok(Some(kept))
        })
    }

    /// The rows of one text part whose value is one of `literals`, nulls not among them, answered
    /// on the compressed page by comparing codes. `None` for a part that is not compressed text,
    /// which the caller reads the usual way. See [`string::equals_in`].
    ///
    /// # Errors
    ///
    /// If a part, column, page, or checksum is invalid.
    pub fn rows_equal(
        &self,
        part: usize,
        column: usize,
        literals: &[&[u8]],
    ) -> Result<Option<Vec<u32>>> {
        let place = *self.places.get(part).ok_or_else(|| invalid("part index out of range"))?;
        let field =
            self.table.fields.get(column).ok_or_else(|| invalid("column index out of range"))?;
        if field.ty != LogicalType::Varchar {
            return Ok(None);
        }
        let rows = place.rows as usize;
        // Comparing codes beats decoding the part once, and loses to a part decoded and held. So
        // this pays the rent of a whole read, see [`PartSlot`], and steps aside for the usual read
        // once the part is held or the next whole read would hold it. JOB 18a compared the codes of
        // `cast_info.note` on every warm run and spent half again what the held strings cost.
        if let Some(Ok(slot)) = self.cache.made(column, part).map(Mutex::lock)
            && slot.seen().is_none_or(|before| before >= rows)
        {
            return Ok(None);
        }
        self.with_part(part, column, |bytes| {
            if bytes.first() != Some(&6) {
                return Ok(None);
            }
            self.pay(part, column, rows);
            let mut cur = Cursor::new(bytes);
            cur.u8()?;
            let mask = match cur.u8()? {
                0 => None,
                1 => return Ok(Some(Vec::new())),
                2 => {
                    let from = cur.at;
                    cur.take(rows.div_ceil(8))?;
                    Some(&bytes[from..cur.at])
                }
                _ => return Err(invalid("page validity tag differs")),
            };
            let Some(held) = string::equals_in(&bytes[cur.at..], literals)? else {
                return Ok(None);
            };
            if held.len() != rows {
                return Err(invalid("compressed text page holds the wrong number of rows"));
            }
            let valid = |row: usize| mask.is_none_or(|mask| mask[row / 8] >> (row % 8) & 1 == 1);
            Ok(Some(
                (0..rows).filter(|&row| held[row] && valid(row)).map(|row| row as u32).collect(),
            ))
        })
    }

    /// Whether part and column `bit`, numbered as [`Reader::verified`] numbers them, has matched its
    /// checksum since this reader was opened.
    pub(crate) fn is_verified(&self, bit: usize) -> bool {
        self.verified
            .get(bit / 64)
            .is_some_and(|word| word.load(Atomic::Relaxed) >> (bit % 64) & 1 == 1)
    }

    /// Remembers that part and column `bit` matched its checksum.
    pub(crate) fn set_verified(&self, bit: usize) {
        if let Some(word) = self.verified.get(bit / 64) {
            word.fetch_or(1 << (bit % 64), Atomic::Relaxed);
        }
    }

    /// Runs `read` over the stored bytes of one column of one part, out of the stripe's page when
    /// it is held and out of the mapping or off the file when it is not.
    ///
    /// The checksum is asked once per reader, the way [`Self::read_impl`] asks it, and not once per
    /// held page or once per read. A LIKE answered on the compressed text comes through here, and
    /// on TPC-H q13 it hashed every `o_comment` part again on every run of the query.
    pub(crate) fn with_part<T>(
        &self,
        part: usize,
        column: usize,
        read: impl FnOnce(&[u8]) -> Result<T>,
    ) -> Result<T> {
        let place = *self.places.get(part).ok_or_else(|| invalid("part index out of range"))?;
        let stripe_index = place.stripe as usize;
        let stripe = self
            .table
            .stripes
            .get(stripe_index)
            .ok_or_else(|| invalid("stripe index out of range"))?;
        let page = stripe.pages.get(column).ok_or_else(|| invalid("stripe page is missing"))?;
        let held = self.held(stripe_index, place.part as usize, stripe, column, true)?;
        let span = *held
            .index
            .get(place.part as usize)
            .ok_or_else(|| invalid("part index out of range"))?;
        let bit = part * self.table.fields.len() + column;
        let owned;
        let bytes = match &held.page {
            Some(held) if self.is_verified(bit) => part_bytes(held.bytes(), span)?,
            Some(held) => {
                held.part(place.part as usize, span).inspect(|_| self.set_verified(bit))?
            }
            None => {
                let offset = page
                    .offset
                    .checked_add(span.start as u64)
                    .ok_or_else(|| invalid("part range overflow"))?;
                let bytes = match self.map.as_deref().and_then(|map| map.get(offset, span.length)) {
                    Some(bytes) => bytes,
                    None => {
                        let mut bytes = vec![0; span.length];
                        read_at(&self.file, offset, &mut bytes)?;
                        owned = bytes;
                        owned.as_slice()
                    }
                };
                if !self.is_verified(bit) {
                    verify_part(bytes, span)?;
                    self.set_verified(bit);
                }
                bytes
            }
        };
        let answer = read(bytes);
        if let Some(page) = &held.page {
            page.read_one();
        }
        answer
    }

    /// Reads named columns from one part, only at the rows `positions` names.
    ///
    /// For a scan that already knows which rows of the part it keeps, from the columns it read
    /// first. A compressed string page decompresses only those rows, and every other page is
    /// decoded whole and gathered, which is what reading it and narrowing it costs anyway. With
    /// `whole` the stripe's pages are kept the way [`Self::read`] keeps them, and without it they
    /// are not, the way [`Self::read_sparse`] does.
    ///
    /// # Errors
    ///
    /// If a part, column, page, or checksum is invalid, or the positions do not rise or run past
    /// the end of the part.
    pub fn read_rows(
        &self,
        part: usize,
        columns: &[usize],
        positions: &[u32],
        whole: bool,
    ) -> Result<Chunk> {
        self.read_impl(part, columns, whole, Some(positions))
    }

    /// Whether an exact global-code membership index proves that the stripe holding a part cannot
    /// contain any of the sorted candidate codes.
    ///
    /// # Errors
    ///
    /// If the part, column, index page, checksum, or delta stream is invalid.
    pub fn skips_codes(&self, part: usize, column: usize, candidates: &[u32]) -> Result<bool> {
        // A demoted column's later stripes hold values the dictionary never coded, so no list of
        // codes can prove a stripe of it holds none of a value.
        if self.demoted(column) {
            return Ok(false);
        }
        if candidates.is_empty() {
            return Ok(true);
        }
        if candidates.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(Error::internal(
                "Cask dictionary code candidates are not sorted and unique",
            ));
        }
        let stripe = self.stripe_of(part)?;
        let Some(page) = stripe.memberships.get(column) else {
            return Ok(false);
        };
        let mut bytes = vec![0; page.length as usize];
        read_at(&self.file, page.offset, &mut bytes)?;
        if checksum(&bytes) != page.hash {
            return Err(invalid("membership page checksum differs"));
        }
        let codes = decode_membership(&bytes)?;
        let mut left = 0;
        let mut right = 0;
        while left < codes.len() && right < candidates.len() {
            match codes[left].cmp(&candidates[right]) {
                Ordering::Less => left += 1,
                Ordering::Greater => right += 1,
                Ordering::Equal => return Ok(false),
            }
        }
        Ok(true)
    }

    pub(crate) fn stripe_of(&self, part: usize) -> Result<&Stripe> {
        let place = self.places.get(part).ok_or_else(|| invalid("part index out of range"))?;
        self.table
            .stripes
            .get(place.stripe as usize)
            .ok_or_else(|| invalid("stripe index out of range"))
    }

    /// The page index of one column of one stripe, and its page when the caller wants all of it.
    ///
    /// A scan hands parts out in order, so every worker on a column crosses into a new stripe within
    /// a few parts of the others and they all want the same page at the same moment. This used to
    /// let all of them read it, which cost the scan as many copies of every page as it had workers.
    /// On the full ClickBench file a `MIN(EventDate), MAX(EventDate)` moved 3.2 GB off the disk to
    /// look at 400 MB of column.
    ///
    /// A worker that finds the page it wants already being read neither waits for it nor reads it
    /// again. It comes back with the index alone, which sends [`Reader::read_impl`] down the path
    /// that reads the one part it came for, a few kilobytes against a quarter of a megabyte, and it
    /// picks the page up from the cache on its next part. Waiting would be the other way to avoid
    /// the duplicate read and it is worse: the pages that matter are the wide string ones, they take
    /// milliseconds to copy even warm, and every other worker would be stopped for all of it.
    ///
    /// The file is never read under the lock.
    pub(crate) fn held(
        &self,
        at: usize,
        part: usize,
        stripe: &Stripe,
        column: usize,
        whole: bool,
    ) -> Result<CachedColumn> {
        let cache =
            self.cache.columns.get(column).ok_or_else(|| invalid("column index out of range"))?;
        let mut cached = cache.lock().map_err(|_| invalid("column page cache is poisoned"))?;
        if cached.index.is_empty() {
            let stripes = self.table.stripes.len();
            cached.pages = (0..stripes).map(|_| None).collect();
            cached.index = vec![None; stripes];
            cached.touched = vec![Vec::new(); stripes];
            cached.paged = vec![0; stripes.div_ceil(64)];
        }
        let known = cached.index.get(at).and_then(Clone::clone);
        let page = cached.pages.get(at).and_then(Option::as_ref).map(|slot| {
            slot.used.store(true, Atomic::Relaxed);
            Arc::clone(&slot.page)
        });
        // Whole only for a part asked for before, see [`Cached`].
        let (again, through) = match cached.touched.get_mut(at) {
            Some(bits) if whole && page.is_none() => touch(bits, part, stripe.parts.len()),
            _ => (false, false),
        };
        let whole = whole && again;
        // A page read whole for a second time goes to the pool as well, see [`Cached`].
        let through = through || (whole && page.is_none() && paged(&mut cached.paged, at));
        if let Some(index) = known.clone()
            && (!whole || page.is_some())
        {
            return Ok(CachedColumn { stripe: at, index, page });
        }
        if cached.loading.contains(&at) {
            drop(cached);
            // The index is almost always already here, because somebody read this stripe to get
            // into the loading list in the first place, so this branch usually costs no read at
            // all and the one part read in `read_impl` is all the losing worker pays for.
            if let Some(index) = known {
                return Ok(CachedColumn { stripe: at, index, page: None });
            }
            let held = self.page_of(stripe, column, at, false, None)?;
            let mut cached = cache.lock().map_err(|_| invalid("column page cache is poisoned"))?;
            remember(&mut cached, &held);
            return Ok(held);
        }
        cached.loading.push(at);
        drop(cached);

        let read = self.page_of(stripe, column, at, whole, known);

        // The stripe leaves the loading list and its page enters the cache under one lock. Doing
        // them separately would leave a moment where another worker sees neither and reads the
        // page a second time, which is the whole thing this is here to stop.
        let mut cached = cache.lock().map_err(|_| invalid("column page cache is poisoned"))?;
        if let Some(position) = cached.loading.iter().position(|loading| *loading == at) {
            cached.loading.remove(position);
        }
        let held = read?;
        let taken = remember(&mut cached, &held);
        if taken.is_some() && !through {
            let floor = self.cache.kept.load(Atomic::Relaxed).max(1);
            cached.passing.push_back(at);
            while cached.passing.len() > floor {
                let Some(old) = cached.passing.pop_front() else { break };
                if let Some(slot) = cached.pages.get_mut(old) {
                    *slot = None;
                }
            }
            return Ok(held);
        }
        drop(cached);
        if let Some((bytes, used)) = taken {
            self.cache.held[column].fetch_add(1, Atomic::Relaxed);
            self.pool.admit(Held {
                shelf: Arc::downgrade(&self.cache),
                column,
                stripe: at,
                part: None,
                bytes,
                used,
            });
        }
        Ok(held)
    }

    /// Reads one stripe's index for a column, and its page when the caller wants all of it.
    ///
    /// `known` is the index when the reader has already read it, which after the first worker
    /// through a stripe it always has, because [`remember`] keeps every index for the life of the
    /// reader. Without that a scan reads the index again on every part that misses the page cache.
    pub(crate) fn page_of(
        &self,
        stripe: &Stripe,
        column: usize,
        at: usize,
        whole: bool,
        known: Option<Arc<Vec<PartSpan>>>,
    ) -> Result<CachedColumn> {
        let index = match known {
            Some(index) => index,
            None => {
                self.indexes.fetch_add(1, Atomic::Relaxed);
                Arc::new(read_index(&self.file, stripe, column)?)
            }
        };
        let page = if whole {
            self.pages.fetch_add(1, Atomic::Relaxed);
            let span = stripe.pages.get(column).ok_or_else(|| invalid("stripe page is missing"))?;
            let length = span.length as usize;
            let bytes = match &self.map {
                Some(map) if map.get(span.offset, length).is_some() => PageBytes::Mapped {
                    map: Arc::clone(map),
                    offset: span.offset,
                    length,
                    _hold: Arc::clone(&self.hold),
                },
                _ => {
                    let mut bytes = vec![0; length];
                    read_at(&self.file, span.offset, &mut bytes)?;
                    PageBytes::Read(bytes)
                }
            };
            let checked = index.iter().map(|_| AtomicBool::new(false)).collect();
            let left = AtomicUsize::new(index.len());
            Some(Arc::new(HeldPage { bytes, checked, left }))
        } else {
            None
        };
        Ok(CachedColumn { stripe: at, index, page })
    }

    pub(crate) fn read_impl(
        &self,
        at: usize,
        columns: &[usize],
        whole: bool,
        positions: Option<&[u32]>,
    ) -> Result<Chunk> {
        let place = *self.places.get(at).ok_or_else(|| invalid("part index out of range"))?;
        let index = place.stripe as usize;
        let stripe =
            self.table.stripes.get(index).ok_or_else(|| invalid("stripe index out of range"))?;
        let rows = place.rows as usize;
        let mut picked = Vec::with_capacity(columns.len());
        let keeps = self.pool.keeps();
        for &column in columns {
            // Whether this read decodes the part whole and keeps it, when it is not held already.
            let mut keeping = false;
            // The part's kept runs, when this read goes through them and has paid already.
            let mut through = None;
            if keeps {
                match self.decoded(at, column, positions, rows) {
                    Ok(vector) => {
                        picked.push(match positions {
                            None => Arc::unwrap_or_clone(vector),
                            Some(positions) => vector.gather(positions)?,
                        });
                        continue;
                    }
                    Err(Undecoded::Keep) => keeping = true,
                    Err(Undecoded::Read) => {}
                    Err(Undecoded::Through(runs)) => through = Some(runs),
                }
            }
            let field = self
                .table
                .fields
                .get(column)
                .ok_or_else(|| invalid("column index out of range"))?;
            let page = stripe.pages.get(column).ok_or_else(|| invalid("stripe page is missing"))?;
            let held = self.held(index, place.part as usize, stripe, column, whole)?;
            let span = *held
                .index
                .get(place.part as usize)
                .ok_or_else(|| invalid("part index out of range"))?;
            let owned;
            let mut mapped = false;
            let bit = at * self.table.fields.len() + column;
            let bytes = match &held.page {
                Some(held) if self.is_verified(bit) => part_bytes(held.bytes(), span),
                Some(held) => {
                    held.part(place.part as usize, span).inspect(|_| self.set_verified(bit))
                }
                None => {
                    let offset = page
                        .offset
                        .checked_add(span.start as u64)
                        .ok_or_else(|| invalid("part range overflow"))?;
                    let bytes =
                        match self.map.as_deref().and_then(|map| map.get(offset, span.length)) {
                            Some(bytes) => {
                                mapped = true;
                                bytes
                            }
                            None => {
                                let mut bytes = vec![0; span.length];
                                read_at(&self.file, offset, &mut bytes)?;
                                owned = bytes;
                                owned.as_slice()
                            }
                        };
                    if self.is_verified(bit) {
                        Ok(bytes)
                    } else {
                        verify_part(bytes, span).map(|()| {
                            self.set_verified(bit);
                            bytes
                        })
                    }
                }
            }
            .map_err(|error| {
                invalid(&format!(
                    "{}, column {column} part {} of the page at {}",
                    error.message(),
                    place.part,
                    page.offset,
                ))
            })?;
            let dictionary = self.dictionary(column)?;
            // Held as a page, because a column that came out of a file is handed out more than
            // once. A group by clones its key columns out of the chunk so the keys outlive it, a
            // projection of a bare column name does the same, and a cut of a flat run copies unless
            // the run is a page. One `Arc` per column per part buys all of those, and it moves the
            // run into the `Arc` without touching a value.
            // Whether this read went through the part's kept runs, which touch only the pages of the
            // rows it wants.
            let mut indexed = false;
            let mut vector = match positions {
                Some(positions) if through.is_some() => {
                    indexed = true;
                    decode_at(&field.ty, rows, bytes, dictionary, positions, through.as_deref())?
                }
                Some(positions) if !keeping => {
                    let paid = paid_at(rows, bytes, positions, self.pool.is_final());
                    let runs = if keeps { self.runs(at, column, rows, bytes)? } else { None };
                    indexed = runs.is_some();
                    let runs = runs.as_deref();
                    if keeps && self.last_for(column) {
                        self.pay(at, column, paid);
                        decode_at(&field.ty, rows, bytes, dictionary, positions, runs)?
                    } else if keeps && self.pay_or_hold(at, column, paid, rows) {
                        keeping = true;
                        indexed = false;
                        decode(&field.ty, rows, bytes, dictionary)?
                    } else {
                        decode_at(&field.ty, rows, bytes, dictionary, positions, runs)?
                    }
                }
                _ => decode(&field.ty, rows, bytes, dictionary)?,
            };
            // What was decoded is in memory of its own now, so once every part of the page has
            // been, nothing this scan does reads the page again. A part read twice counts twice
            // and lets the page go early, which costs the reads after it a fault and no more.
            //
            // A read at positions lets its own part go as well. That is how a filtered scan reads
            // the columns after its filter and how a late materialization reads a row, and either
            // one skips the parts with no rows it wants, so the count of a page it reads may never
            // come down to zero. On ClickBench q24 those parts were 23 MB of the peak, fetching ten
            // rows of every column and `EventTime` where `URL` matched.
            if mapped && let Some(map) = self.map.as_deref() {
                let left = self.unreleased.get(index * self.table.fields.len() + column);
                if left.is_some_and(|left| {
                    left.fetch_update(Atomic::Relaxed, Atomic::Relaxed, |left| left.checked_sub(1))
                        == Ok(1)
                }) {
                    map.release(page.offset, page.length as usize);
                } else if positions.is_some() && !keeping && !indexed {
                    // A read through the part's runs is one that comes back to the part, and
                    // letting the pages go had every point read fault them in again.
                    map.release(page.offset + span.start as u64, span.length);
                }
            }
            if let Some(page) = &held.page {
                page.read_one();
            }
            // A demoted column's codes are not the column's codes, only the codes of the stripes
            // written before the demotion, so they are not handed out as if they were. They still
            // name the right values inside the part, so the part goes out as a dictionary that
            // promises nothing across parts rather than as plain strings. Flattening it copied
            // every string of the part out of the global dictionary, and on JOB that was nearly all
            // of the time of every query that filters `movie_info.info`. See [`DEMOTED`].
            if self.demoted(column) {
                vector = vector.loosened();
            }
            let vector = vector.into_pages();
            if keeping {
                let vector = self.keep(at, column, vector, positions.map(<[u32]>::len));
                picked.push(match positions {
                    None => Arc::unwrap_or_clone(vector),
                    Some(positions) => vector.gather(positions)?,
                });
                continue;
            }
            picked.push(vector);
        }
        Chunk::with_rows(picked, positions.map_or(rows, <[u32]>::len))
    }

    /// Part `at` of `column` as it was decoded before, or, when it is not held, how this read
    /// should go about it. See [`PartSlot`].
    pub(crate) fn decoded(
        &self,
        at: usize,
        column: usize,
        positions: Option<&[u32]>,
        rows: usize,
    ) -> std::result::Result<Arc<Vector>, Undecoded> {
        let Some(Ok(mut held)) = self.cache.made(column, at).map(Mutex::lock) else {
            return Err(Undecoded::Read);
        };
        // A read at positions of a part whose runs are kept pays what it costs here, which is its
        // rows, so that it takes the slot's lock once rather than three times. See [`Self::runs`].
        if let (PartSlot::Indexed { runs, seen, used }, Some(positions)) = (&mut *held, positions) {
            let paid = positions.len();
            if !self.last_for(column) && seen.saturating_add(paid) >= rows {
                return Err(Undecoded::Keep);
            }
            *seen = seen.saturating_add(paid);
            used.store(true, Atomic::Relaxed);
            return Err(Undecoded::Through(Arc::clone(runs)));
        }
        match &*held {
            PartSlot::Held { vector, used } => {
                used.store(true, Atomic::Relaxed);
                Ok(Arc::clone(vector))
            }
            PartSlot::Unseen | PartSlot::Seen(_) | PartSlot::Indexed { .. } => {
                let before = held.seen().unwrap_or_default();
                // A whole read holds the part at once. It has decoded all of it anyway, so what
                // holding costs is the memory and not the time, and the run after it is the one
                // that pays otherwise: on JOB the second run of each query cost 60 billion cycles
                // across the suite against 35 for the third, nearly all of it decoding again the
                // parts the first run had decoded and let go.
                if before >= rows || (positions.is_none() && !self.last_for(column)) {
                    return Err(Undecoded::Keep);
                }
                // With no statement after this one, a whole read only counts its rows, and a
                // second read of the part in this statement is the one that holds it.
                if positions.is_none() {
                    held.pay(rows);
                }
                // A read at positions counts what it cost once it knows how the part is coded.
                // See [`Self::pay`].
                Err(Undecoded::Read)
            }
        }
    }

    /// Whether this statement reads `column` of this table once and no statement after it reads
    /// through the pool, so a read of it holds nothing. See [`PagePool::rereads`].
    pub(crate) fn last_for(&self, column: usize) -> bool {
        let name = self.table.fields.get(column).map_or("", |field| field.name.as_str());
        self.pool.is_last_for(&self.table.name, name)
    }

    /// Adds `paid` to what reads of part `at` of `column` have paid, or answers that this read
    /// should decode the part whole and hold it, which is when the rent with this read's share in
    /// it comes to the whole part.
    ///
    /// The share is counted before the read rather than after. Counted after, a read that costs the
    /// whole part anyway, which is every read of a page [`decode_at`] decodes whole, paid for the
    /// part and let it go, and the next run of the query decoded it whole a second time to hold it:
    /// on JOB 19a that second run cost twice what the third did.
    pub(crate) fn pay_or_hold(&self, at: usize, column: usize, paid: usize, rows: usize) -> bool {
        let Some(Ok(mut held)) = self.cache.slot(column, at).map(Mutex::lock) else {
            return false;
        };
        let Some(before) = held.seen() else { return false };
        if before.saturating_add(paid) >= rows {
            return true;
        }
        held.pay(paid);
        false
    }

    /// Adds `rows` to what reads of part `at` of `column` have paid, unless it is held already.
    pub(crate) fn pay(&self, at: usize, column: usize, rows: usize) {
        let Some(Ok(mut held)) = self.cache.slot(column, at).map(Mutex::lock) else { return };
        held.pay(rows);
    }

    /// The runs of part `at` of `column` when it is compressed text, read the second time a read
    /// at positions comes to the part and kept for the reads after.
    ///
    /// A read at positions of a compressed part parsed the symbol table and decoded every run's
    /// length to find the few it wanted. A point read on a YCSB table reads eleven such parts and
    /// that was nearly all of what it cost, 1.4 million instructions a read at 20,000 rows and
    /// more the longer the part. With the runs kept a row is one run decompressed. The first read
    /// does not keep them, since a scan that reads each part at positions once would pay for an
    /// index nothing reads. What the runs hold is counted against the pool, which lets them go the
    /// way it lets a held part go.
    pub(crate) fn runs(
        &self,
        at: usize,
        column: usize,
        rows: usize,
        bytes: &[u8],
    ) -> Result<Option<Arc<string::Runs>>> {
        let Some(body) = body_of(6, rows, bytes).filter(|body| string::pointed(body)) else {
            return Ok(None);
        };
        let Some(Ok(mut slot)) = self.cache.slot(column, at).map(Mutex::lock) else {
            return Ok(None);
        };
        let seen = match &*slot {
            PartSlot::Indexed { runs, used, .. } => {
                used.store(true, Atomic::Relaxed);
                return Ok(Some(Arc::clone(runs)));
            }
            PartSlot::Unseen | PartSlot::Held { .. } => return Ok(None),
            PartSlot::Seen(seen) => *seen,
        };
        let Some(runs) = string::Runs::of(body)? else { return Ok(None) };
        let runs = Arc::new(runs);
        let bytes = runs.footprint();
        let used = Arc::new(AtomicBool::new(false));
        *slot = PartSlot::Indexed { runs: Arc::clone(&runs), seen, used: Arc::clone(&used) };
        drop(slot);
        self.pool.admit(Held {
            shelf: Arc::downgrade(&self.cache),
            column,
            stripe: 0,
            part: Some(at),
            bytes,
            used,
        });
        Ok(Some(runs))
    }

    /// Holds `vector` as part `at` of `column` and counts it against the pool, and answers what the
    /// read goes on with, which is the one already held if another worker got there first.
    ///
    /// A part kept by a read of many of its rows is held flat. It is one a join or a filter gathers
    /// from, and a gather out of a packed part unpacks the rows it wants every time. A part kept by a
    /// read of all of it stays packed, since the kernels that read whole parts work on the codes and
    /// the packed part is a fraction of the memory. The slot is asked first, so a part another worker
    /// already holds is not written out flat for nothing.
    ///
    /// A part kept by a read of fewer than one row in [`SPARSE_RENT`] stays packed too. Such a read
    /// lands a row or two in each line of a flat part, so what it pays is the memory the part spans
    /// and not the unpacking, and a flat part spans eight bytes a row against the few bits a packed
    /// one does. On TPC-H q09 the green parts keep one `lineitem` row in twenty, the flat parts of
    /// the five columns read there came to 240 MB, and the gathers out of them were a fifth of the
    /// query, waiting on memory. That is a cost an instruction count does not see.
    ///
    /// In the last statement a part is kept packed either way. What it is gathered from after this
    /// read is at most the statement's own second read, and writing out a whole part to save a few
    /// unpacks there cost more than it saved: TPC-H q17 reads three rows a part of `lineitem`, and
    /// writing its held parts out flat was a third of the query, most of it page faults.
    pub(crate) fn keep(
        &self,
        at: usize,
        column: usize,
        vector: Vector,
        wanted: Option<usize>,
    ) -> Arc<Vector> {
        let Some(Ok(mut held)) = self.cache.slot(column, at).map(Mutex::lock) else {
            return Arc::new(vector);
        };
        if let PartSlot::Held { vector, .. } = &*held {
            return Arc::clone(vector);
        }
        let dense = wanted.is_some_and(|wanted| wanted.saturating_mul(SPARSE_RENT) > vector.len());
        // Held as pages, because every statement after this one reads the part through a clone of
        // what is held, and a clone of an owned body copies every value of it.
        let vector =
            if dense && !self.pool.is_final() { vector.unpacked_to_hold() } else { vector };
        let vector = vector.into_pages();
        let bytes = vector.footprint();
        let vector = Arc::new(vector);
        let used = Arc::new(AtomicBool::new(false));
        *held = PartSlot::Held { vector: Arc::clone(&vector), used: Arc::clone(&used) };
        drop(held);
        self.pool.admit(Held {
            shelf: Arc::downgrade(&self.cache),
            column,
            stripe: 0,
            part: Some(at),
            bytes,
            used,
        });
        vector
    }

    /// Whether persisted statistics prove that a part cannot match the predicates.
    ///
    /// Three of them, asked cheapest first.
    ///
    /// The stripe's bounds are in memory already, so they are free, and they are also the coarsest:
    /// every part of a stripe gets the same answer and a scan that skips one part that way skips all
    /// sixty four. Then the part's own bounds, which are a read of one page per column per stripe
    /// and are sixty four times finer. Then the sieves, which are per part and answer equality, the
    /// test bounds are worst at: a column of identifiers has every stripe and nearly every part
    /// covering the whole of its type, so bounds keep them all and the sieve keeps the ones that
    /// really hold the value.
    ///
    /// The middle one is what an ordered comparison on a column the rows are not sorted by needs. On
    /// ClickBench 24 the stripe bounds leave eight stripes of sixteen alive, which is half the file,
    /// and the part bounds leave thirty parts of nine hundred and seventy four.
    #[must_use]
    pub fn skips(&self, part: usize, probes: &[Probe]) -> bool {
        let Some(place) = self.places.get(part).copied() else { return false };
        let Some(stripe) = self.table.stripes.get(place.stripe as usize) else { return false };
        if stripe.zone.skips(probes) {
            return true;
        }
        probes.iter().any(|probe| self.outside(place, probe) || self.sifted(place, probe))
    }

    /// Whether `rule` rules out a part from what the stored range of one column says about it.
    ///
    /// The same two steps as [`Self::skips`] without the sieve, for a test no [`Probe`] can write.
    /// A probe is one comparison against one constant, and the keys a join's build side holds are a
    /// set, which rules a part out when none of them falls inside the part's two ends. Handing the
    /// range to the caller is what lets the set stay with the join that knows what it is.
    #[must_use]
    pub fn ruled_by(&self, part: usize, column: usize, rule: impl Fn(&Range) -> bool) -> bool {
        let Some(place) = self.places.get(part).copied() else { return false };
        let Some(stripe) = self.table.stripes.get(place.stripe as usize) else { return false };
        if stripe.zone.column(column).is_some_and(|range| rule(&range)) {
            return true;
        }
        self.stripe_part_ranges(place.stripe as usize, column)
            .and_then(|ranges| ranges.get(place.part as usize))
            .is_some_and(rule)
    }

    /// The stored range of one column over one part, the part's own where its stripe kept one and
    /// the stripe's where it did not, which is wider but still holds every row of the part.
    #[must_use]
    pub fn part_range(&self, part: usize, column: usize) -> Option<Range> {
        let place = self.places.get(part).copied()?;
        let own = self
            .stripe_part_ranges(place.stripe as usize, column)
            .and_then(|ranges| ranges.get(place.part as usize));
        own.cloned().or_else(|| self.table.stripes.get(place.stripe as usize)?.zone.column(column))
    }

    /// The half of [`Self::ruled_by`] that reads nothing, asked about a whole stripe.
    #[must_use]
    pub fn stripe_ruled_by(
        &self,
        stripe: usize,
        column: usize,
        rule: impl Fn(&Range) -> bool,
    ) -> bool {
        self.table
            .stripes
            .get(stripe)
            .and_then(|held| held.zone.column(column))
            .is_some_and(|range| rule(&range))
    }

    /// Whether the bounds of one part rule out one probe.
    ///
    /// The part's own two ends, which are narrower than the stripe's and cost a page read the first
    /// time this is asked about a column. A column with no page here answers `false`, which is the
    /// answer a caller got before there were any.
    pub(crate) fn outside(&self, place: Place, probe: &Probe) -> bool {
        match self.stripe_part_ranges(place.stripe as usize, probe.column) {
            Some(ranges) => ranges
                .get(place.part as usize)
                .is_some_and(|range| range.excludes(probe.op, &probe.value)),
            None => false,
        }
    }

    /// The per part ranges of one stripe of one column, read once and kept.
    ///
    /// `None` when the column has no page in that stripe and when the page is damaged, on the same
    /// reasoning as the sieves: this is an index over data that is still there, so a caller that
    /// cannot read one reads the rows and gets the right answer slowly.
    pub(crate) fn stripe_part_ranges(&self, stripe: usize, column: usize) -> Option<&[Range]> {
        let slot = self
            .part_ranges
            .get(column)?
            .get_or_init(|| self.table.stripes.iter().map(|_| OnceLock::new()).collect())
            .get(stripe)?;
        if let Some(held) = slot.get() {
            return Some(held);
        }
        let page = self.table.stripes.get(stripe)?.part_ranges.get(column)?;
        let mut bytes = vec![0; page.length as usize];
        read_at(&self.file, page.offset, &mut bytes).ok()?;
        if checksum(&bytes) != page.hash {
            return None;
        }
        let ranges = Arc::new(decode_part_ranges(&bytes).ok()?);
        let _ = slot.set(ranges);
        slot.get().map(|held| held.as_slice())
    }

    /// Whether persisted statistics prove that every row of a part matches the predicates.
    ///
    /// Only the bounds. The sieves say nothing here, because a sieve that holds a value is a sieve
    /// that may be holding somebody else's hash, so it can rule a part out and can never wave one
    /// through.
    ///
    /// The stripe first and the part after it, the same two steps and in the same order as
    /// [`Self::skips`]. The stripe's bounds are in memory already and its null count covers sixty
    /// four parts rather than one, so a stripe that answers is an answer for nothing, and the part's
    /// own bounds are only read for the probes it could not settle. Both directions are safe: a
    /// stretch where everything passes contains no narrower stretch where something fails, and a
    /// stripe with no nulls has no nulls in any of its parts.
    ///
    /// A string end a part recorded is cut down to its first few bytes, so a part's stretch can be
    /// wider than its rows really are as well. That is the same safe direction for the same reason,
    /// and it is why this asks the two ends rather than anything `exact` says.
    #[must_use]
    pub fn certain(&self, part: usize, probes: &[Probe]) -> bool {
        let Some(place) = self.places.get(part).copied() else { return false };
        let Some(stripe) = self.table.stripes.get(place.stripe as usize) else { return false };
        if stripe.zone.certain(probes) {
            return true;
        }
        probes
            .iter()
            .all(|probe| stripe.zone.certain(slice::from_ref(probe)) || self.inside(place, probe))
    }

    /// Whether one part's own two ends prove that every row of it passes `probe`.
    ///
    /// The mirror of [`Self::outside`], reading the same page. `false` for a part whose stripe wrote
    /// no range page, which is a stripe of one part, because there the stripe's own bounds are the
    /// part's and the caller has already asked them.
    pub(crate) fn inside(&self, place: Place, probe: &Probe) -> bool {
        match self.stripe_part_ranges(place.stripe as usize, probe.column) {
            Some(ranges) => ranges
                .get(place.part as usize)
                .is_some_and(|range| range.certain(probe.op, &probe.value)),
            None => false,
        }
    }

    /// Whether the bounds of one stripe prove that none of its parts can match the predicates.
    ///
    /// The cheap half of [`Self::skips`], asked about a whole stripe at once. The bounds live in the
    /// directory and are already in memory, so this answers without touching the file, and that is
    /// the reason it is worth having on its own: a caller that wants to know roughly where the work
    /// is before it starts any workers can ask this about sixteen stripes for nothing, where asking
    /// [`Self::skips`] about nine hundred parts would read and decode a sieve page per stripe first.
    ///
    /// It keeps stripes that [`Self::skips`] would rule out part by part, which is the right way for
    /// it to be wrong: the parts are still checked when they are read.
    #[must_use]
    pub fn stripe_skips(&self, stripe: usize, probes: &[Probe]) -> bool {
        self.table.stripes.get(stripe).is_some_and(|held| held.zone.skips(probes))
    }

    /// Whether the sieve of one part rules out one probe.
    ///
    /// Only equality. An ordered comparison is what the bounds are for and a sieve says nothing
    /// about it, and a read that cannot answer keeps the part, which is the answer a caller with no
    /// sieve gets anyway.
    pub(crate) fn sifted(&self, place: Place, probe: &Probe) -> bool {
        if probe.op != Op::Equal {
            return false;
        }
        match self.stripe_sieves(place.stripe as usize, probe.column) {
            Some(sieves) => sieves
                .get(place.part as usize)
                .and_then(Option::as_ref)
                .is_some_and(|sieve| sieve.excludes(&probe.value)),
            None => false,
        }
    }

    /// The sieves of one stripe of one column, read once and kept.
    ///
    /// `None` when the column has no sieves in that stripe, when the page is damaged, and when the
    /// bytes are not a page this version can read. A sieve is an index over data that is still there
    /// and a caller that cannot read one reads the rows, so this is the one place in the file where
    /// a bad checksum is a slow query rather than an error.
    pub(crate) fn stripe_sieves(&self, stripe: usize, column: usize) -> Option<&[Option<Sieve>]> {
        let slot = self
            .sieves
            .get(column)?
            .get_or_init(|| self.table.stripes.iter().map(|_| OnceLock::new()).collect())
            .get(stripe)?;
        if let Some(held) = slot.get() {
            return Some(held);
        }
        let page = self.table.stripes.get(stripe)?.sieves.get(column)?;
        let mut bytes = vec![0; page.length as usize];
        read_at(&self.file, page.offset, &mut bytes).ok()?;
        if checksum(&bytes) != page.hash {
            return None;
        }
        let sieves = Arc::new(decode_sieves(&bytes).ok()?);
        let _ = slot.set(sieves);
        slot.get().map(|held| held.as_slice())
    }
}

/// The value sitting at one position of a dictionary's sorted order.
pub(crate) fn text_at_rank(dictionary: &Vector, rank: usize) -> Result<Value> {
    let code = dictionary.code_at_rank(rank)? as usize;
    if dictionary.logical_type() == &LogicalType::Blob {
        let bytes = dictionary
            .try_bytes_at(code)?
            .ok_or_else(|| invalid("global dictionary order names a code it does not have"))?;
        return Ok(Value::Blob(bytes.to_vec()));
    }
    let text = dictionary
        .try_text_at(code)?
        .ok_or_else(|| invalid("global dictionary order names a code it does not have"))?;
    Ok(Value::Varchar(text.into()))
}

/// Reads one span of a file at an offset, without moving a cursor anybody else can see.
///
/// Every reader of a table shares one [`File`] behind an [`Arc`], and a grouped aggregate reads its
/// pages from several threads at once, so this has to be positional. Seeking and then reading is
/// two calls with a gap in the middle, and in that gap another thread's seek lands and the read
/// comes back with somebody else's bytes.
///
/// The writer reads back through here too, out of the `brew_io` file it writes through, which is
/// why this takes anything [`Positional`] rather than a [`File`].
pub(crate) fn read_at<F: Positional + ?Sized>(
    file: &F,
    offset: u64,
    bytes: &mut [u8],
) -> Result<()> {
    file.fill_at(offset, bytes)
}

/// Something a span of bytes can be read out of by offset.
///
/// There are two of these. The reader holds a `std::fs::File`, because it shares it between its
/// threads behind an [`Arc`] and every read it makes is on the hot path of a scan. The writer holds
/// an `brew_io::File`, because everything it does to the file has to be something the simulated
/// filesystem can stop and crash. The few helpers both of them use, [`read_index`] and the choice
/// of committed slot, are written once over this rather than once for each.
pub(crate) trait Positional {
    /// Fills `bytes` from `offset`, or fails if the file ends first.
    ///
    /// Both kinds can come back short, so both loop. A read of zero bytes before the span is filled
    /// means the file stops earlier than the directory said it does.
    fn fill_at(&self, offset: u64, bytes: &mut [u8]) -> Result<()>;
}

impl<T: Positional + ?Sized> Positional for &T {
    fn fill_at(&self, offset: u64, bytes: &mut [u8]) -> Result<()> {
        (**self).fill_at(offset, bytes)
    }
}

impl<T: Positional + ?Sized> Positional for Arc<T> {
    fn fill_at(&self, offset: u64, bytes: &mut [u8]) -> Result<()> {
        (**self).fill_at(offset, bytes)
    }
}

impl<T: Positional + ?Sized> Positional for Box<T> {
    fn fill_at(&self, offset: u64, bytes: &mut [u8]) -> Result<()> {
        (**self).fill_at(offset, bytes)
    }
}

impl Positional for dyn brew_io::File + '_ {
    fn fill_at(&self, mut offset: u64, mut bytes: &mut [u8]) -> Result<()> {
        while !bytes.is_empty() {
            let read = self.read_at(offset, bytes)?;
            if read == 0 {
                return Err(invalid("column page ends before its declared length"));
            }
            offset += read as u64;
            bytes = &mut bytes[read..];
        }
        Ok(())
    }
}

impl Positional for File {
    #[cfg(unix)]
    fn fill_at(&self, mut offset: u64, mut bytes: &mut [u8]) -> Result<()> {
        use std::os::unix::fs::FileExt;
        while !bytes.is_empty() {
            let read = self.read_at(bytes, offset).map_err(io)?;
            if read == 0 {
                return Err(invalid("column page ends before its declared length"));
            }
            offset += read as u64;
            bytes = &mut bytes[read..];
        }
        Ok(())
    }

    /// The same read, on the call Windows spells differently.
    ///
    /// `seek_read` is one `ReadFile` carrying the offset with it, so two of them cannot interleave
    /// the way a seek and a read can. It does leave the shared cursor somewhere afterwards, which is
    /// why nothing in this file may read that cursor.
    #[cfg(windows)]
    fn fill_at(&self, mut offset: u64, mut bytes: &mut [u8]) -> Result<()> {
        use std::os::windows::fs::FileExt;
        while !bytes.is_empty() {
            let read = self.seek_read(bytes, offset).map_err(io)?;
            if read == 0 {
                return Err(invalid("column page ends before its declared length"));
            }
            offset += read as u64;
            bytes = &mut bytes[read..];
        }
        Ok(())
    }

    /// Somewhere that is neither, where the cursor is all there is.
    ///
    /// This one does race, and there is no way to write it so it does not. Nothing we build for
    /// runs here, so it exists to keep the crate compiling rather than to be correct under threads.
    #[cfg(not(any(unix, windows)))]
    fn fill_at(&self, offset: u64, bytes: &mut [u8]) -> Result<()> {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = self.try_clone().map_err(io)?;
        file.seek(SeekFrom::Start(offset)).map_err(io)?;
        file.read_exact(bytes).map_err(io)
    }
}

/// Overwrites one span of a file in place, which is how the tests damage a file on purpose.
///
/// The writer does not come through here. It writes through `brew_io`, and this is a
/// `std::fs::File` opened by a test beside it.
#[cfg(test)]
pub(crate) fn write_at(file: &File, offset: u64, bytes: &[u8]) -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let mut file = file;
    file.seek(SeekFrom::Start(offset)).map_err(io)?;
    file.write_all(bytes).map_err(io)
}
