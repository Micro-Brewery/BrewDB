//! Cask format writer, stripe builder, and atomic checkpoint commit.

use super::*;
use brew_storage::persisted::LoadPublication;

/// Appends pages and commits a new directory.
///
/// One writer covers a whole file rather than one table. [`Writer::next`] closes the table it is on
/// and opens another over the same file, and [`Writer::finish`] commits every table it has closed in
/// one generation. That is what makes a checkpoint atomic across tables: there is one slot write at
/// the end of it and a reader sees every table at the generation before it or every table at the
/// generation after it.
#[derive(Debug)]
pub struct Writer {
    /// The file, through `brew-io` rather than `std::fs`, so that a test can hand the writer a
    /// simulated filesystem and crash a load at every call it makes.
    pub(crate) file: Box<dyn brew_io::File>,
    /// Where the next write goes, counted here rather than asked of the file: into a run an
    /// earlier commit gave back, or onto the end. See [`free`].
    ///
    /// The file's own cursor is not ours. Building the numeric frequencies reads pages back through
    /// [`read_at`], and a positional read is only positional about where it reads from: `pread`
    /// leaves the cursor alone, and the call Windows has for it moves the cursor to the end of what
    /// it read. A writer that asked the file where it was would then write the directory over a
    /// page it had already written, which is what it did.
    pub(crate) space: free::Space,
    /// How many bytes this writer has written, wherever they went, for the load profile.
    pub(crate) wrote: u64,
    /// The runs placed for the table the writer is on, which its directory lists, see
    /// [`Table::owned`].
    pub(crate) owned: Vec<(u64, u64)>,
    /// How far into the file the kernel has been asked to start writing, see [`WRITEBACK_STRETCH`].
    pub(crate) written_back: u64,
    /// Whether parts are checked with [`part_checksum`], which is every file but one opened to
    /// append to that an older build wrote, see [`FORMAT`].
    pub(crate) wide: bool,
    pub(crate) table: Table,
    pub(crate) generation: u64,
    /// Only this exact slot establishes that a failed switch left the file unchanged.
    previous_slot: Option<Slot>,
    /// The first and the last source position in every stripe, in the order the stripes were
    /// written.
    pub(crate) order: Vec<((u64, u64), (u64, u64))>,
    pub(crate) next_order: u64,
    pub(crate) dictionaries: Vec<Option<GlobalDictionary>>,
    /// Which columns still have a global dictionary, shared with every [`Preparer`] this writer
    /// hands out so that a stripe prepared after a column lost its dictionary is not coded for it.
    pub(crate) coded: Arc<prepare::Coding>,
    /// One per column, folding the rows into a summary and a sketch as they go past.
    ///
    /// `None` for a column with no hash rule, which is the interval and the nested types. See
    /// [`stats::Gather`] for why the statistics are built here rather than by reading the file back
    /// once it is committed.
    pub(crate) gathers: Vec<Option<stats::Gather>>,
    /// The dictionaries and the statistics while a [`Merger`] has them, which is from
    /// [`Writer::merger`] until the table is closed. `dictionaries` and `gathers` are empty then.
    pub(crate) lent: Option<Arc<Lent>>,
    pub(crate) pending: Vec<PendingChunk>,
    /// What a table this writer is extending keeps of the directory it had, see
    /// [`Writer::extend`]. `None` for a table written from nothing.
    pub(crate) carried: Option<Carried>,
    /// The tables already closed in this generation, in the order they were written.
    pub(crate) closed: Vec<Entry>,
    /// The views the next commit writes down, which [`Writer::with_views`] sets.
    ///
    /// Carried forward from the committed generation by [`Writer::open`], so a writer that was only
    /// opened to append a table does not have to know about views to avoid dropping them.
    pub(crate) views: Vec<ViewEntry>,
    /// The device card the next commit writes down, which is [`card_for`] the file.
    pub(crate) card: Option<KeptCard>,
    /// The log anchor the next commit writes down, carried forward by [`Writer::open`] and set by
    /// [`Writer::with_log_anchor`].
    pub(crate) anchor: Option<LogAnchor>,
    /// Where the stages this writer runs are charged, which [`Writer::with_profile`] sets.
    ///
    /// The writer runs the page builder, the dictionary blocks, the writes and the publish, and it
    /// charges them once per stripe and once per worker, never per chunk. See
    /// `brew_common::metrics::LoadProfile` for why that is the grain.
    pub(crate) profile: Option<Arc<LoadProfile>>,
    /// The rows deleted since from tables this generation carries forward, which
    /// [`Writer::with_marks`] sets and [`Writer::finish`] writes down beside them.
    pub(crate) marks: Vec<(String, GoneRows)>,
    /// The tables this generation extends that had rows gone from them. Their old record names
    /// rows of stripes the new directory still holds, and only a mark says it again, so
    /// [`Writer::finish`] refuses a commit that has none for one of them.
    pub(crate) owed: Vec<String>,
}

/// The parts of an extended table's old directory that [`Writer::close`] would otherwise work out
/// again from the rows it was handed, which are only the new ones.
///
/// The old stripes' string pages are coded against the dictionaries the table already has, so
/// those pages stay where they are and the table names them again. The new stripes are written
/// plainly, and each column that had a dictionary is marked demoted, which is what a load does to
/// a column whose dictionary stopped taking values partway through. A reader already knows that
/// such a dictionary decodes the pages coded against it and promises nothing about the rest.
#[derive(Debug)]
pub(crate) struct Carried {
    pub(crate) dictionaries: Vec<Option<Page>>,
    pub(crate) payloads: Vec<u64>,
    pub(crate) demoted: Vec<bool>,
}

/// A chunk that has arrived and is waiting for the rest of its stripe.
///
/// The rows are kept rather than the pages they encode to, which is the whole of #808's first half.
/// Encoding on arrival put every column of every part on the thread that called `append_at`, and
/// that thread is the only one the load has. Encoding at the flush instead means a stripe's worth
/// of work is on the table at once, and a stripe splits by column into a hundred and five pieces
/// that share nothing.
#[derive(Debug)]
pub(crate) struct PendingChunk {
    pub(crate) order: (u64, u64),
    pub(crate) chunk: Chunk,
}

/// What the writer still needs of a part once its columns are encoded: where in the source it came
/// from, how many rows it has and how large those rows were.
///
/// A stripe waiting for the writer's lock carries these rather than its chunks, so its rows are
/// freed as soon as they are encoded and not after the stripe is written. See [`prepare`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct Part {
    pub(crate) order: (u64, u64),
    pub(crate) rows: usize,
    pub(crate) footprint: usize,
}

impl Part {
    pub(crate) fn of(pending: &PendingChunk) -> Self {
        Self {
            order: pending.order,
            rows: pending.chunk.len(),
            footprint: pending.chunk.footprint(),
        }
    }
}

/// One column's share of a stripe, which is what one encode worker produces.
///
/// Indexed by part, so a stripe is a column of these and the write loop reads down one of them.
/// That is also the order the loop wanted: `flush_pending` walks a column at a time and lays its
/// parts next to each other, and it used to reach across a row of parts to do it.
#[derive(Debug, Default)]
pub(crate) struct ColumnStripe {
    pub(crate) pages: Vec<Vec<u8>>,
    /// Each page's checksum, taken where the page is built so that the writer, which holds its
    /// lock while it writes, does not walk every byte of the stripe a second time.
    pub(crate) sums: Vec<u64>,
    pub(crate) codes: Vec<Option<Vec<u32>>>,
    pub(crate) sieves: Vec<Option<Sieve>>,
    pub(crate) ranges: Vec<Range>,
}

/// Whether a column of this type is coded against a global dictionary.
///
/// A dictionary, its codes and the membership index beside them are about bytes and not about
/// text, so a blob gets one the same as a varchar does. ClickBench's `hits.parquet` stores every
/// string column as a plain byte array, which reads back as a blob, and those columns were being
/// written as a length and the bytes for every row: 533 MB for the first million rows where DuckDB
/// writes 142.
pub(crate) fn coded_type(ty: &LogicalType) -> bool {
    matches!(ty, LogicalType::Varchar | LogicalType::Blob)
}

/// The tag a directory gives a column's global dictionary.
///
/// A varchar's is 1, as it always was. A blob's is 2, so that a reader from before blobs had
/// dictionaries meets a tag it does not know and refuses the file, rather than laying the rest of
/// the directory out as if the blob columns had no dictionary and reading everything after the
/// first one from the wrong place.
pub(crate) fn dictionary_tag(ty: &LogicalType) -> u8 {
    if ty == &LogicalType::Blob { 2 } else { 1 }
}

/// Roughly what encoding a column of this type costs, for ordering the encode queue.
///
/// Only the order matters and only roughly. A string column hashes and copies every value into a
/// dictionary and is in a different class from everything else, and among the fixed widths the wide
/// ones carry more bytes through the cascade than the narrow ones. Anything finer than that would
/// be a cost model, and the queue already absorbs a wrong guess: it only has to avoid finishing on
/// a column nobody else can help with.
pub(crate) fn weight(ty: &LogicalType) -> usize {
    match ty {
        LogicalType::Varchar
        | LogicalType::Blob
        | LogicalType::Bit
        | LogicalType::BigNum
        | LogicalType::Numeric
        | LogicalType::Variant
        | LogicalType::Json
        | LogicalType::Jsonb => 64,
        LogicalType::HugeInt
        | LogicalType::UHugeInt
        | LogicalType::Uuid
        | LogicalType::Interval => 16,
        LogicalType::BigInt
        | LogicalType::UBigInt
        | LogicalType::Timestamp
        | LogicalType::Time
        | LogicalType::TimeTz
        | LogicalType::TimestampTz
        | LogicalType::TimestampS
        | LogicalType::TimestampMs
        | LogicalType::TimestampNs
        | LogicalType::TimeNs
        | LogicalType::TimestampTzNs
        | LogicalType::Double
        | LogicalType::Decimal { .. } => 8,
        LogicalType::Integer | LogicalType::UInteger | LogicalType::Date | LogicalType::Float => 4,
        LogicalType::SmallInt | LogicalType::USmallInt => 2,
        _ => 1,
    }
}

/// Parts in one stripe.
///
/// Sixty four thousand rows is the smallest stripe that keeps the ClickBench directory in single
/// digit megabytes at a hundred million rows, and it puts a four byte column's page at a quarter of
/// a megabyte, which is the size a sequential read wants. Larger stripes buy a smaller directory
/// and cost a sparse fetch, which has to read a page index before it can reach one part.
pub const STRIPE_PARTS: usize = 64;

/// How many rows the writer wants to see before it decides whether a varchar column gets to keep
/// its global dictionary.
///
/// See [`prepare::drops_dictionary`]. A stripe is up to [`STRIPE_PARTS`] parts, so most tables give it
/// far more than this and it binds only on a table that is smaller than one stripe. A handful of
/// rows says nothing about whether a column repeats itself, and the answer that costs nothing when
/// the sample is that small is the one the writer has always given, which is to keep the dictionary.
pub(crate) const DICTIONARY_DECIDE_ROWS: usize = 4_096;

/// Out of ten. A varchar column loses its dictionary when more than this many rows in ten of the
/// first stripe held a value that stripe had not seen before.
///
/// See [`prepare::drops_dictionary`]. Nine and not five, because the properties a dictionary buys are
/// worth keeping everywhere they are real. On ClickBench the widest string column is `Referer` at
/// 0.131 of its first stripe and every other one is below that, so nothing there is near this and
/// every one of them keeps its dictionary, which is what a group by on codes wants. On TPC-H
/// `o_comment` and `c_comment` are at 0.97 and are what this catches.
///
/// `l_comment` sits at 0.883 and so keeps its dictionary. Eight was built and measured rather than
/// argued about, and it is not a clear win: it takes `select l_comment from lineitem` from 4.335 G
/// instructions to 3.473 G and the file from 280.2 MB to 260.4 MB, and it takes a `like` over the
/// same column from 3.29 G to 4.27 G, because a dictionary runs the predicate once a distinct value
/// and there are 3.6 M of those to 6.0 M rows. The 22 query suite came out 6.91 s against 7.07 s in
/// favour of nine. So nine stays until there is a reason to prefer one of those shapes. See #1137.
pub(crate) const DICTIONARY_DISTINCT_IN_TEN: usize = 9;

/// Bytes one part takes in a stripe's index page: four for the length, eight for the checksum.
pub(crate) const INDEX_ENTRY: usize = size_of::<u32>() + size_of::<u64>();

/// Bytes one column's section of a stripe's index page takes, including its own trailing checksum.
pub(crate) fn index_section(parts: usize) -> Result<usize> {
    parts
        .checked_mul(INDEX_ENTRY)
        .and_then(|bytes| bytes.checked_add(size_of::<u64>()))
        .ok_or_else(|| invalid("index page length overflow"))
}

/// What a writer starting a table does with a table of the same name the committed generation
/// holds with rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Same {
    /// Refuses it, for a writer that means to add a table the file does not have.
    Refuse,
    /// Keeps its stripes and writes after them. See [`Writer::extend`].
    Extend,
    /// Drops it from the catalog and writes the table from nothing. See [`Writer::replace`].
    Replace,
}

impl Writer {
    /// Opens a committed file and starts a table in the generation after the one it holds.
    ///
    /// The tables already in the file are carried forward by name and by directory pointer, and
    /// their pages are not read. Nothing a committed generation still reads is overwritten: the new
    /// table's pages go into runs the free list says no reader can reach, or on the end, the new
    /// catalog always goes on the end, and the one write into the committed file's own bytes is the
    /// slot in the header that [`Writer::finish`] does last.
    ///
    /// That slot is the other one. A file committed at generation 1 is named by the slot at 16 and
    /// generation 2 writes the one at 44, so until the last four bytes of the commit land the file
    /// still reads as the generation before it, and a slot torn across a write fails its checksum
    /// and the reader falls back to the one beside it. This is what the second slot has always been
    /// for.
    ///
    /// # Errors
    ///
    /// If the file has no valid committed directory, is not this build's format, repeats the name
    /// of a table already in it that holds rows, has a field with no scalar encoding, or cannot be
    /// written.
    pub fn open(
        path: impl AsRef<Path>,
        name: impl Into<String>,
        fields: Vec<Field>,
    ) -> Result<Self> {
        Self::open_in(&RealFilesystem::new(), path, name, fields)
    }

    /// [`Writer::open`] on a file in `fs`, which is how a crash test runs an append against the
    /// simulated filesystem.
    ///
    /// # Errors
    ///
    /// The same as [`Writer::open`].
    pub fn open_in(
        fs: &dyn Filesystem,
        path: impl AsRef<Path>,
        name: impl Into<String>,
        fields: Vec<Field>,
    ) -> Result<Self> {
        Self::begin(fs, path.as_ref(), name.into(), fields, Same::Refuse)
    }

    /// [`Writer::open`] for a table the file already holds with rows, whose stripes the new
    /// generation keeps where they are. What this writer is handed goes on after them as new
    /// stripes, and only those, the table's directory and the catalog are written.
    ///
    /// This is a checkpoint of a table that rows were appended to costing the rows that were
    /// appended, rather than the table. The price is the table's statistics: the frequencies, the
    /// distinct counts and the sketches were about the old rows alone, and working them out again
    /// would mean reading the whole table back, so the directory is written without them and a
    /// query works the way it does for a column that never had them. The graph sections go too,
    /// since the rows they describe are not all the rows any more. Call [`extendable`] first.
    ///
    /// A table some rows are gone from keeps its stripes the same way, and the commit has to say
    /// again which rows are gone, through [`Writer::with_marks`], or [`Writer::finish`] refuses it.
    ///
    /// # Errors
    ///
    /// The same as [`Writer::open`], except that a table of this name with rows is the point, and
    /// if that table's directory does not read back or its columns are not `fields`.
    pub fn extend(
        path: impl AsRef<Path>,
        name: impl Into<String>,
        fields: Vec<Field>,
    ) -> Result<Self> {
        Self::begin(&RealFilesystem::new(), path.as_ref(), name.into(), fields, Same::Extend)
    }

    /// [`Writer::open`] for a table the file already holds with rows, which this generation writes
    /// again from nothing. The old stripes stay in the file where they are, named by the
    /// generations before this one and by nothing after it.
    ///
    /// This is a checkpoint of a table that rows were deleted from or changed in costing that
    /// table, and not every other table in the file as well. The runs the old stripes held go on
    /// the free list, and a commit two generations on writes into them once no reader of the old
    /// table is left, see `free`. A table from a file older than that list gives back nothing,
    /// and only a rewrite of the whole file gets its space back.
    ///
    /// # Errors
    ///
    /// The same as [`Writer::open`], except that a table of this name with rows is the point.
    pub fn replace(
        path: impl AsRef<Path>,
        name: impl Into<String>,
        fields: Vec<Field>,
    ) -> Result<Self> {
        Self::begin(&RealFilesystem::new(), path.as_ref(), name.into(), fields, Same::Replace)
    }

    pub(crate) fn begin(
        fs: &dyn Filesystem,
        path: &Path,
        name: String,
        fields: Vec<Field>,
        taking: Same,
    ) -> Result<Self> {
        for field in &fields {
            type_tag(&field.ty)?;
        }
        let file = fs.open(path, OpenMode::ReadWrite)?;
        let size = file.len()?;
        let (slot, bytes, _) = committed_slot(&*file, size)?;
        let (mut closed, views, card, anchor, free) = decode_catalog(&bytes, size)?;
        let card = card_for(path, card);
        let mut version = [0; 4];
        read_at(&*file, 8, &mut version)?;
        let wide = u32::from_le_bytes(version) >= 31;
        // The generation of the slot whose bytes checksummed, and not the highest number in the
        // header. A slot torn across a write can hold any number at all, and taking that one would
        // be choosing which slot to overwrite from a value nothing has vouched for, which is how a
        // half written commit gets to destroy the one good copy beside it.
        let generation = slot
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("Cask file generation overflow"))?;
        let mut space = free::Space::new(path, size, free, generation);
        space.give(slot.offset, u64::from(slot.length), 0);
        // A table already in the file under this name is only in the way if it holds rows. One that
        // holds none has no pages for this generation to carry and no reader that could lose
        // anything, so the table being started here takes its place in the catalog rather than
        // colliding with it, and `finish` writes the new entry where the old one was.
        //
        // That is not a corner. It is the shape every loading script writes: the schema goes in one
        // statement and the rows go in the next, and a checkpoint between them commits the empty
        // table. Before this, the second statement had to build the whole table in memory because
        // the first had already put the name in the file, which is how a load of a table larger
        // than memory became a load that needed memory the size of the table.
        let mut held = None;
        if let Some(at) = closed.iter().position(|held| held.name == name) {
            if closed[at].rows > 0 && taking == Same::Refuse {
                return Err(invalid("two tables in one Cask file have the same name"));
            }
            let entry = closed.remove(at);
            give_entry(&*file, &mut space, &entry, taking == Same::Extend, size);
            held = (taking == Same::Extend).then_some(entry);
        }
        let owed = held.iter().filter(|entry| entry.gone.is_some()).map(|entry| entry.name.clone());
        let owed = owed.collect();
        // Where this commit starts writing on the end, which is under `size` when the runs on the
        // end of the file were left off.
        let written_back = space.end();
        let mut writer = Self {
            file,
            // What is not written into a run given back goes on the end of the file, so that the
            // committed generation's catalog stays where its slot says it is and keeps naming a
            // file a reader can still open.
            space,
            wrote: 0,
            owned: Vec::new(),
            written_back,
            wide,
            dictionaries: fields
                .iter()
                .map(|field| coded_type(&field.ty).then(GlobalDictionary::new))
                .collect(),
            coded: Arc::new(prepare::Coding::new(fields.iter().map(|field| coded_type(&field.ty)))),
            gathers: fields.iter().map(|field| stats::Gather::new(&field.ty, generation)).collect(),
            lent: None,
            table: Table {
                name,
                dictionaries: vec![None; fields.len()],
                dictionary_payloads: Vec::new(),
                demoted: Vec::new(),
                distincts: vec![None; fields.len()],
                fields,
                stripes: Vec::new(),
                rows: 0,
                frequencies: Vec::new(),
                ordinal_bounds: Vec::new(),
                quantiles: Vec::new(),
                pair_frequencies: Vec::new(),
                frequency_texts: Vec::new(),
                text_spans: Vec::new(),
                host_groups: None,
                clustering: None,
                constraints: Constraints::default(),
                generation,
                sections: Vec::new(),
                owned: Vec::new(),
            },
            generation,
            previous_slot: Some(slot),
            order: Vec::new(),
            next_order: 0,
            carried: None,
            pending: Vec::with_capacity(STRIPE_PARTS),
            closed,
            views,
            card,
            anchor,
            profile: None,
            marks: Vec::new(),
            owed,
        };
        if let Some(entry) = held.filter(|entry| entry.rows > 0) {
            writer.seed(&entry, size)?;
        }
        Ok(writer)
    }

    /// Creates a new v10 file and its first table.
    ///
    /// # Errors
    ///
    /// If the file exists, a field has no scalar encoding, or the path cannot be written.
    pub fn create(
        path: impl AsRef<Path>,
        name: impl Into<String>,
        fields: Vec<Field>,
    ) -> Result<Self> {
        Self::create_in(&RealFilesystem::new(), path, name, fields)
    }

    /// [`Writer::create`] with the file made in `fs` rather than on the real filesystem.
    ///
    /// Every call the writer makes on the file from here to [`Writer::finish`] goes to that
    /// filesystem, which is what lets a test built on `brew_io::SimFilesystem` stop a load at any
    /// one of them and look at what a crash there would leave on the disk.
    ///
    /// # Errors
    ///
    /// The same as [`Writer::create`].
    pub fn create_in(
        fs: &dyn Filesystem,
        path: impl AsRef<Path>,
        name: impl Into<String>,
        fields: Vec<Field>,
    ) -> Result<Self> {
        for field in &fields {
            type_tag(&field.ty)?;
        }
        let file = fs.open(path.as_ref(), OpenMode::CreateNew)?;
        let mut header = [0; HEADER as usize];
        header[..8].copy_from_slice(MAGIC);
        header[8..12].copy_from_slice(&FORMAT.to_le_bytes());
        file.write_at(0, &header)?;
        Ok(Self {
            file,
            space: free::Space::fresh(HEADER),
            wrote: 0,
            owned: Vec::new(),
            written_back: HEADER,
            wide: true,
            dictionaries: fields
                .iter()
                .map(|field| coded_type(&field.ty).then(GlobalDictionary::new))
                .collect(),
            coded: Arc::new(prepare::Coding::new(fields.iter().map(|field| coded_type(&field.ty)))),
            gathers: fields.iter().map(|field| stats::Gather::new(&field.ty, 1)).collect(),
            lent: None,
            table: Table {
                name: name.into(),
                dictionaries: vec![None; fields.len()],
                dictionary_payloads: Vec::new(),
                demoted: Vec::new(),
                distincts: vec![None; fields.len()],
                fields,
                stripes: Vec::new(),
                rows: 0,
                frequencies: Vec::new(),
                ordinal_bounds: Vec::new(),
                quantiles: Vec::new(),
                pair_frequencies: Vec::new(),
                frequency_texts: Vec::new(),
                text_spans: Vec::new(),
                host_groups: None,
                clustering: None,
                constraints: Constraints::default(),
                generation: 1,
                sections: Vec::new(),
                owned: Vec::new(),
            },
            generation: 1,
            previous_slot: None,
            order: Vec::new(),
            next_order: 0,
            carried: None,
            pending: Vec::with_capacity(STRIPE_PARTS),
            closed: Vec::new(),
            views: Vec::new(),
            card: card_for(path.as_ref(), None),
            anchor: None,
            profile: None,
            marks: Vec::new(),
            owed: Vec::new(),
        })
    }

    /// Creates a new file that holds no table at all, committed and ready to open.
    ///
    /// A database somebody dropped the last table out of is still a database, and until this there
    /// was no way to write one down. Every other way into this file goes through a table, because
    /// [`Writer::create`] takes the first one and [`Writer::finish`] commits the one it is on, so a
    /// catalog with nothing in it could be read and not written. The format already allowed it: the
    /// catalog is a count and that many entries, and a count of nought encodes and decodes the same
    /// way every other count does, which is why nothing here is a version change.
    ///
    /// It hands back nothing rather than a writer, because a writer with no table is a writer with
    /// nothing to append to. A file that is going to hold a table is [`Writer::create`], and one
    /// that is going to have a table added to it later is [`Writer::open`], which reads what this
    /// wrote the same way it reads any other generation.
    ///
    /// It takes the views anyway, because a database with no table can still have views in it. A
    /// view over `range` or over another view names no table, so dropping the last table out of a
    /// database does not have to leave the catalog with nothing worth writing down. The log anchor
    /// is the same: the log a database with no table wrote is still a log the file has to account
    /// for.
    ///
    /// # Errors
    ///
    /// If the file exists or the path cannot be written.
    pub fn empty(
        path: impl AsRef<Path>,
        views: &[ViewEntry],
        anchor: Option<&LogAnchor>,
    ) -> Result<()> {
        let file = RealFilesystem::new().open(path.as_ref(), OpenMode::CreateNew)?;
        let mut header = [0; HEADER as usize];
        header[..8].copy_from_slice(MAGIC);
        header[8..12].copy_from_slice(&FORMAT.to_le_bytes());
        file.write_at(0, &header)?;
        let catalog =
            encode_catalog(&[], views, card_for(path.as_ref(), None).as_ref(), anchor, &[])?;
        file.write_at(HEADER, &catalog)?;
        // The same two syncs in the same order as [`Writer::finish`], and for the same reason. The
        // catalog is on the disk before the slot names it, so a file this is interrupted in the
        // middle of is a header with no valid slot rather than a slot pointing at nothing.
        file.sync()?;
        let slot = Slot {
            offset: HEADER,
            length: u32::try_from(catalog.len()).map_err(|_| invalid("catalog length overflow"))?,
            generation: 1,
            hash: checksum(&catalog),
        };
        file.write_at(slot_offset(1), &slot.bytes())?;
        file.sync()?;
        Ok(())
    }

    /// Closes the table this writer is on and starts another one in the same file.
    ///
    /// Nothing is published here. The closed table's directory is written so that the bytes are on
    /// disk and its span is known, and the catalog that names it is only written by
    /// [`Writer::finish`], so a crash between two tables leaves the previous generation intact.
    ///
    /// # Errors
    ///
    /// If the name repeats a table already closed, a field has no scalar encoding, or the table
    /// being closed cannot be written.
    pub fn next(self, name: impl Into<String>, fields: Vec<Field>) -> Result<Self> {
        self.follow(name.into(), fields, Same::Refuse)
    }

    /// [`Writer::next`] for a table the file already holds with rows, the way [`Writer::extend`]
    /// is [`Writer::open`] for one.
    ///
    /// # Errors
    ///
    /// The same as [`Writer::next`] and [`Writer::extend`].
    pub fn next_extending(self, name: impl Into<String>, fields: Vec<Field>) -> Result<Self> {
        self.follow(name.into(), fields, Same::Extend)
    }

    /// [`Writer::next`] for a table the file already holds with rows, the way
    /// [`Writer::replace`] is [`Writer::open`] for one.
    ///
    /// # Errors
    ///
    /// The same as [`Writer::next`] and [`Writer::replace`].
    pub fn next_replacing(self, name: impl Into<String>, fields: Vec<Field>) -> Result<Self> {
        self.follow(name.into(), fields, Same::Replace)
    }

    pub(crate) fn follow(mut self, name: String, fields: Vec<Field>, taking: Same) -> Result<Self> {
        for field in &fields {
            type_tag(&field.ty)?;
        }
        let entry = self.close()?;
        if entry.name == name {
            return Err(invalid("two tables in one Cask file have the same name"));
        }
        // An empty table the committed generation holds under this name steps aside for this one,
        // the same as it does for the first table in [`Writer::open`], and for the same reason: it
        // has no pages to carry and the load writing it now is the one that fills it.
        let mut held = None;
        if let Some(at) = self.closed.iter().position(|held| held.name == name) {
            if self.closed[at].rows > 0 && taking == Same::Refuse {
                return Err(invalid("two tables in one Cask file have the same name"));
            }
            let entry = self.closed.remove(at);
            let size = self.space.end();
            give_entry(&*self.file, &mut self.space, &entry, taking == Same::Extend, size);
            held = (taking == Same::Extend).then_some(entry);
        }
        let Self {
            file,
            space,
            wrote,
            written_back,
            wide,
            generation,
            previous_slot,
            mut closed,
            views,
            card,
            anchor,
            mut owed,
            ..
        } = self;
        owed.extend(held.iter().filter(|entry| entry.gone.is_some()).map(|e| e.name.clone()));
        closed.push(entry);
        let mut writer = Self {
            file,
            written_back,
            wide,
            space,
            wrote,
            owned: Vec::new(),
            generation,
            previous_slot,
            closed,
            views,
            card,
            anchor,
            profile: None,
            marks: Vec::new(),
            owed,
            dictionaries: fields
                .iter()
                .map(|field| coded_type(&field.ty).then(GlobalDictionary::new))
                .collect(),
            coded: Arc::new(prepare::Coding::new(fields.iter().map(|field| coded_type(&field.ty)))),
            gathers: fields.iter().map(|field| stats::Gather::new(&field.ty, generation)).collect(),
            lent: None,
            table: Table {
                name,
                dictionaries: vec![None; fields.len()],
                dictionary_payloads: Vec::new(),
                demoted: Vec::new(),
                distincts: vec![None; fields.len()],
                fields,
                stripes: Vec::new(),
                rows: 0,
                frequencies: Vec::new(),
                ordinal_bounds: Vec::new(),
                quantiles: Vec::new(),
                pair_frequencies: Vec::new(),
                frequency_texts: Vec::new(),
                text_spans: Vec::new(),
                host_groups: None,
                clustering: None,
                constraints: Constraints::default(),
                generation,
                sections: Vec::new(),
                owned: Vec::new(),
            },
            order: Vec::new(),
            next_order: 0,
            carried: None,
            pending: Vec::with_capacity(STRIPE_PARTS),
        };
        if let Some(entry) = held.filter(|entry| entry.rows > 0) {
            let bound = writer.space.end();
            writer.seed(&entry, bound)?;
        }
        Ok(writer)
    }

    /// Starts this writer's table from the directory `entry` names, so that the old stripes are
    /// the first of the table and whatever is appended goes on after them.
    ///
    /// Each old stripe gets an order of its own ahead of every new one, which is what lets
    /// [`Writer::close`] sort the stripes and check them the way it does for a table it wrote
    /// from nothing.
    pub(crate) fn seed(&mut self, entry: &Entry, size: u64) -> Result<()> {
        let mut directory = vec![0; entry.directory.length as usize];
        read_at(&*self.file, entry.directory.offset, &mut directory)?;
        if checksum(&directory) != entry.directory.hash {
            return Err(invalid(&format!(
                "the directory of table {} does not checksum",
                entry.name
            )));
        }
        let held = decode_directory(&directory, size)?;
        if held.fields != self.table.fields {
            return Err(invalid(&format!("table {} was extended with other columns", entry.name)));
        }
        let width = held.fields.len();
        let stripes = held.stripes.len() as u64;
        self.order = (0..stripes).map(|at| ((at, 0), (at, 0))).collect();
        self.next_order = stripes;
        self.dictionaries = (0..width).map(|_| None).collect();
        self.coded = Arc::new(prepare::Coding::new((0..width).map(|_| false)));
        let mut payloads = held.dictionary_payloads;
        payloads.resize(width, 0);
        self.carried = Some(Carried {
            demoted: held.dictionaries.iter().map(Option::is_some).collect(),
            dictionaries: held.dictionaries,
            payloads,
        });
        // A text sketch and a column's value rows are a row at a time in row order, so the ones the
        // table had are still right about the rows they were built over, and a reader takes every
        // row after those as one it cannot rule out. They go on at this generation, and the next
        // checkpoint builds them again once they cover too little of the table. Every other
        // section is about all of the rows and is left behind.
        let generation = self.table.generation;
        self.table.sections = held
            .sections
            .into_iter()
            .filter(|kept| {
                kept.among(&[section::TEXT_GRAMS, section::VALUE_ROWS])
                    && kept.current(held.generation)
            })
            .map(|mut kept| {
                kept.generation = generation;
                kept
            })
            .collect();
        self.table.stripes = held.stripes;
        self.table.rows = held.rows;
        self.table.clustering = held.clustering;
        self.table.constraints = held.constraints;
        // What the old stripes own is the table's still, along with whatever goes on after them.
        self.owned = held.owned;
        Ok(())
    }

    /// Sets the views the next commit writes down, replacing whatever was carried forward.
    ///
    /// It replaces rather than adds because the caller has the whole catalog in front of it and the
    /// writer does not. A view that was dropped is a view that is not in the list any more, and
    /// there is no other way for the writer to hear about that, since nothing else it is told about
    /// mentions views at all.
    ///
    /// A writer that is never told anything writes back the views it read at [`Writer::open`], so a
    /// checkpoint that only had a table to append does not quietly drop them.
    #[must_use]
    pub fn with_views(mut self, views: Vec<ViewEntry>) -> Self {
        self.views = views;
        self
    }

    /// Sets the rows deleted since from tables the file already holds, by table, which the next
    /// commit writes down beside each table without writing a page of it again. Each one replaces
    /// what the file recorded for that table, so it is every row gone from it and not the new ones.
    /// A table named here has to be one this generation carries forward as it is.
    #[must_use]
    pub fn with_marks(mut self, marks: Vec<(String, GoneRows)>) -> Self {
        self.marks = marks;
        self
    }

    /// Leaves the tables of `names` out of the generation this writer commits, for tables the file
    /// holds that were dropped since it was committed.
    ///
    /// Their runs go on the free list the way the runs of a table written again do, and a commit two
    /// generations on writes into them. Before this, a file that held a dropped table could not be
    /// appended to and the checkpoint wrote the whole database again. A load that sorts each table
    /// through a staging table it drops after is a drop between every two tables, and on the JOB
    /// clustered load those rewrites were more than half of the time.
    #[must_use]
    pub fn dropping(mut self, names: &[String]) -> Self {
        let size = self.space.end();
        let (gone, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.closed)
            .into_iter()
            .partition(|held| names.contains(&held.name));
        self.closed = kept;
        for entry in &gone {
            give_entry(&*self.file, &mut self.space, entry, false, size);
        }
        self
    }

    /// Sets the log anchor the next commit writes down, which says how much of the log the file
    /// holds once it is published.
    #[must_use]
    pub fn with_log_anchor(mut self, anchor: LogAnchor) -> Self {
        self.anchor = Some(anchor);
        self
    }

    /// Charges the stages this writer runs to `profile`.
    ///
    /// For the table being written now. [`Writer::next`] starts the next table without one,
    /// because a second table's stripes charged to the first table's load would be a profile of
    /// neither.
    #[must_use]
    pub fn with_profile(mut self, profile: Arc<LoadProfile>) -> Self {
        self.profile = Some(profile);
        self
    }

    /// Sets what the table's global dictionaries may hold between them before the one growing
    /// fastest stops taking values, which is [`DICTIONARY_CAP_BYTES`] unless this says
    /// otherwise. It applies to every [`Preparer`] and [`Merger`] this writer has handed out too.
    #[must_use]
    pub fn with_dictionary_cap(self, bytes: u64) -> Self {
        self.coded.cap(bytes);
        self
    }

    /// Records the order this table's rows are meant to be stored in.
    ///
    /// The declaration goes in the table directory and comes back out of
    /// [`Table::clustering`]. Nothing here sorts anything, and nothing here checks that the rows
    /// handed to [`Writer::append`] arrive in the order this claims. That is deliberate for now:
    /// the thing that was missing was a place to write the order down, and a loader that honours
    /// the declaration is the next piece rather than this one.
    ///
    /// The declaration applies to the table the writer is currently on, so it is set after
    /// [`Writer::next`] rather than once for the file.
    ///
    /// # Errors
    ///
    /// If the declaration names a column this table does not have.
    pub fn declare(mut self, clustering: Clustering) -> Result<Self> {
        // Rebuilt against this table's own column count rather than trusted, because the caller
        // built it against a catalog entry and the two could have drifted.
        self.table.clustering = Some(clustering.checked(&self.table.fields)?);
        Ok(self)
    }

    /// Records the keys and foreign keys of the table the writer is on, which come back out of
    /// [`Table::constraints`]. Nothing here checks the rows against them, since the catalog already
    /// did before it let the rows in.
    ///
    /// # Errors
    ///
    /// If a key or a foreign key names a column this table does not have, or has no columns.
    pub fn constrain(mut self, constraints: Constraints) -> Result<Self> {
        let width = self.table.fields.len();
        let fits = |columns: &[u16]| {
            !columns.is_empty() && columns.iter().all(|&column| usize::from(column) < width)
        };
        if !constraints.keys.iter().all(|(columns, _)| fits(columns))
            || !constraints.foreign.iter().all(|foreign| {
                fits(&foreign.columns) && foreign.referenced.len() == foreign.columns.len()
            })
            || !constraints.indexes.iter().all(|index| fits(&index.columns))
            || !(constraints.defaults.is_empty() || constraints.defaults.len() == width)
        {
            return Err(invalid("a constraint names a column the table does not have"));
        }
        self.table.constraints = constraints;
        Ok(self)
    }

    /// Writes bytes where [`Writer::place`] puts them and answers where that is.
    ///
    /// Every write in here goes through this or through `place`, so that [`Writer::space`] is the
    /// only answer to where anything is and the file's cursor is never consulted for it.
    pub(crate) fn put(&mut self, bytes: &[u8]) -> Result<u64> {
        let offset = self.place(bytes.len() as u64)?;
        self.file.write_at(offset, bytes)?;
        self.written();
        Ok(offset)
    }

    /// Finds a place for `length` bytes the caller writes next, in one piece, and counts it as the
    /// table's, see [`Table::owned`].
    pub(crate) fn place(&mut self, length: u64) -> Result<u64> {
        let (offset, _) = self.space.take(length)?;
        self.wrote += length;
        if length > 0 {
            match self.owned.last_mut() {
                Some((at, held)) if *at + *held == offset => *held += length,
                _ => self.owned.push((offset, length)),
            }
        }
        Ok(offset)
    }

    /// Asks the kernel to start writing the end of the file once enough has gone onto it. A write
    /// into a run given back is left to the kernel, since it is not where a load's bytes pile up.
    pub(crate) fn written(&mut self) {
        let end = self.space.end();
        if end - self.written_back >= WRITEBACK_STRETCH {
            self.file.start_writeback(self.written_back, end - self.written_back);
            self.written_back = end;
        }
    }

    /// Writes one chunk as independently readable column pages.
    ///
    /// # Errors
    ///
    /// If its width or types differ from the declared table, or a page exceeds its bound.
    pub fn append(&mut self, chunk: &Chunk) -> Result<()> {
        let order = (self.next_order, 0);
        self.next_order = self.next_order.saturating_add(1);
        self.append_at(order, chunk)
    }

    /// Writes one chunk and records its source position for directory ordering.
    ///
    /// Pages may be encoded by parallel pipeline instances and reach the file in completion order.
    /// The stripe they land in is sorted by this key at commit, and [`Self::finish`] rejects a
    /// sequence whose parts do not come out in source order once the stripes are sorted, because a
    /// stripe groups whatever arrived together and cannot put a late part back where it belongs.
    ///
    /// # Errors
    ///
    /// The same as [`Self::append`].
    pub fn append_at(&mut self, order: (u64, u64), chunk: &Chunk) -> Result<()> {
        if chunk.is_empty() {
            return Ok(());
        }
        self.admit(chunk)?;
        if self.pending.last().is_some_and(|last| last.order > order) {
            self.flush_pending()?;
        }
        // Cloned rather than encoded, and a clone of a chunk that owns its buffers is a copy of
        // them. Sixty four parts of a hundred and five columns is tens of megabytes held for the
        // length of a stripe and a few seconds of memory traffic over a whole ClickBench load,
        // against the hundreds of seconds of encode this is what lets off one thread.
        self.pending.push(PendingChunk { order, chunk: chunk.clone() });
        if self.pending.len() == STRIPE_PARTS {
            self.flush_pending()?;
        }
        Ok(())
    }

    /// Writes a run of chunks as one stripe of its own.
    ///
    /// [`Self::append_at`] decides where a stripe ends by watching the orders go past, which works
    /// when one caller hands over every chunk in source order and does not when several do. A
    /// writer being fed by more than one pipeline instance sees the orders interleave, and a stripe
    /// that ends every time two of them cross is a stripe of one or two parts.
    ///
    /// So the grouping moves to the caller. Whoever is buffering hands over a run it already knows
    /// is contiguous and in order, and gets a stripe holding exactly that run. The orders still
    /// have to come out in source order once the stripes are sorted, which [`Self::finish`] checks,
    /// so the runs from different callers may interleave with each other but may not overlap.
    ///
    /// # Errors
    ///
    /// The same as [`Self::append`], and if the run is longer than [`STRIPE_PARTS`].
    pub fn append_stripe(&mut self, parts: Vec<((u64, u64), Chunk)>) -> Result<()> {
        if parts.len() > STRIPE_PARTS {
            return Err(invalid("a stripe was handed more parts than it holds"));
        }
        // Whatever an earlier caller left behind is its own stripe rather than the front of this
        // one, because the two runs are from different places in the source and a stripe is a run.
        self.flush_pending()?;
        for (order, chunk) in parts {
            if chunk.is_empty() {
                continue;
            }
            self.admit(&chunk)?;
            self.pending.push(PendingChunk { order, chunk });
        }
        self.flush_pending()
    }

    /// Checks a chunk against the declared table and counts its rows in.
    pub(crate) fn admit(&mut self, chunk: &Chunk) -> Result<()> {
        if chunk.width() != self.table.fields.len() {
            return Err(invalid("chunk width differs from table schema"));
        }
        for (index, field) in self.table.fields.iter().enumerate() {
            if chunk.column(index)?.logical_type() != &field.ty {
                return Err(invalid("chunk type differs from table schema"));
            }
        }
        self.table.rows = self
            .table
            .rows
            .checked_add(chunk.len())
            .ok_or_else(|| invalid("row count overflow"))?;
        Ok(())
    }

    /// One column's parts of a stripe as pages, for a column with no global dictionary.
    pub(crate) fn encode_pages(columns: &[&Vector]) -> Result<ColumnStripe> {
        let mut stripe = ColumnStripe {
            pages: Vec::with_capacity(columns.len()),
            sums: Vec::with_capacity(columns.len()),
            codes: Vec::with_capacity(columns.len()),
            sieves: Vec::with_capacity(columns.len()),
            ranges: Vec::with_capacity(columns.len()),
        };
        let mut settling = Settling::default();
        for &column in columns {
            Self::encode_page(&mut stripe, &mut settling, column)?;
        }
        Ok(stripe)
    }

    /// One more part of a column with no global dictionary as a page, after the ones already in
    /// `stripe`. The parts have to come in order, since `settling` carries from one to the next.
    pub(crate) fn encode_page(
        stripe: &mut ColumnStripe,
        settling: &mut Settling,
        column: &Vector,
    ) -> Result<()> {
        let bytes = encode(column, settling)?;
        if bytes.len() > MAX_PAGE {
            return Err(invalid("column page exceeds the configured bound"));
        }
        // The range is built first because the sieve reads it rather than walking the column a
        // second time to find out how wide it is.
        let range = Range::of(column);
        // A sieve at least as large as the part it indexes is not written. A reader reads the
        // sieve to decide whether to read the part, so when the sieve is the larger of the two
        // it has already spent more than the read it is trying to avoid, and that holds even if
        // it rejects every time. It is a necessary condition rather than the whole rule, which
        // is that a sieve pays when its bytes are under the rejection rate times the part's,
        // but the rejection rate depends on what a query probes for and the writer does not
        // know that. The necessary half needs two numbers that are both in hand here.
        //
        // A column with a global dictionary gets none, because it already has an exact
        // membership index per stripe. Those do not come through here. See [`prepare`].
        let sieve =
            Sieve::of(column, &range, SIEVE_BUDGET).filter(|sieve| sieve.len() < bytes.len());
        stripe.sums.push(part_checksum(&bytes));
        stripe.pages.push(bytes);
        stripe.codes.push(None);
        stripe.sieves.push(sieve);
        stripe.ranges.push(range);
        Ok(())
    }

    /// Writes every encoded dictionary block that is not in the file yet and forgets its bytes.
    ///
    /// This is what keeps a load from holding its dictionaries' payload. The blocks land between
    /// stripes wherever the writer is, which is fine because the index says where each one is.
    pub(crate) fn place_blocks(&mut self) -> Result<()> {
        if let Some(lent) = self.lent.clone() {
            return self.place_lent_blocks(&lent);
        }
        let mut dictionaries = std::mem::take(&mut self.dictionaries);
        let placed = dictionaries.iter_mut().flatten().try_for_each(|dictionary| {
            for block in std::mem::take(&mut dictionary.blocks) {
                let start = self.put(&block)?;
                dictionary.placed.push(Placed {
                    start,
                    length: block.len() as u64,
                    hash: checksum(&block),
                });
            }
            Ok(())
        });
        self.dictionaries = dictionaries;
        placed
    }

    /// [`Writer::place_blocks`] while a [`Merger`] has the dictionaries.
    ///
    /// A column whose merge is running is passed over rather than waited for, because the writer's
    /// lock is held here and a merge of `URL` can take tens of milliseconds. Its blocks go out with
    /// a later stripe, or at the close.
    pub(crate) fn place_lent_blocks(&mut self, lent: &Lent) -> Result<()> {
        for column in lent.columns() {
            let Ok(mut held) = column.try_lock() else { continue };
            let Some(dictionary) = held.dictionary.as_mut() else { continue };
            for block in std::mem::take(&mut dictionary.blocks) {
                let start = self.put(&block)?;
                dictionary.placed.push(Placed {
                    start,
                    length: block.len() as u64,
                    hash: checksum(&block),
                });
            }
        }
        Ok(())
    }

    /// Takes the dictionaries and the statistics back from the [`Merger`] that has them.
    ///
    /// A merge that starts after this is refused, since whatever it merged would be lost.
    pub(crate) fn reclaim(&mut self) -> Result<()> {
        let Some(lent) = self.lent.take() else { return Ok(()) };
        let (dictionaries, gathers) = lent.reclaim()?;
        self.dictionaries = dictionaries;
        self.gathers = gathers;
        Ok(())
    }

    /// Writes the buffered parts as one stripe, each column's parts contiguous on disk.
    ///
    /// The same four steps a caller holding this writer behind a lock takes, with nobody else
    /// waiting between them. See [`prepare`].
    pub(crate) fn flush_pending(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let held = std::mem::take(&mut self.pending);
        let prepared = self.preparer().prepare_held(held)?;
        let merged = self.merge_held(prepared)?;
        let paged = merged.pages()?;
        self.write_paged(paged)
    }

    /// Writes one stripe whose pages are built, each column's parts contiguous on disk.
    pub(crate) fn write_stripe(&mut self, held: &[Part], encoded: Vec<ColumnStripe>) -> Result<()> {
        let width = self.table.fields.len();
        let parts = held.len();
        if encoded.len() != width {
            return Err(Error::internal("a stripe came to the writer with the wrong columns"));
        }
        let profile = self.profile.clone();
        if let Some(profile) = &profile {
            let rows = held.iter().map(|part| part.rows as u64).sum();
            let raw = held.iter().map(|part| part.footprint as u64).sum();
            let pages =
                encoded.iter().flat_map(|stripe| &stripe.pages).map(|page| page.len() as u64).sum();
            profile.moved(Stage::Pages, raw, pages, rows);
        }
        // Before a byte of the stripe is written, so that the blocks the stripe's pages were built
        // with, and any that were waiting on them, are let go of now rather than a stripe later.
        let timing = profile.as_deref().map(|profile| profile.span(Stage::Dictionary));
        let before = self.wrote;
        self.place_blocks()?;
        drop(timing);
        if let Some(profile) = &profile {
            profile.moved(Stage::Dictionary, 0, self.wrote - before, 0);
        }
        let timing = profile.as_deref().map(|profile| profile.span(Stage::Write));
        let before = self.wrote;
        let mut pages = Vec::with_capacity(width);
        let mut memberships = vec![None; width];
        let mut ranges = Vec::with_capacity(width);
        let mut index = Vec::with_capacity(width.saturating_mul(index_section(parts)?));
        // Every page of the stripe goes to the file in one call after the loop, since they sit
        // back to back from where the stripe starts and a page is often a few kilobytes. So the
        // place is found for all of them at once, before the loop counts through it.
        let total = encoded
            .iter()
            .flat_map(|stripe| &stripe.pages)
            .try_fold(0_u64, |total, page| total.checked_add(page.len() as u64))
            .ok_or_else(|| invalid("Cask file length overflow"))?;
        let start = self.place(total)?;
        let mut at = start;
        let mut out = Vec::with_capacity(width.saturating_mul(parts));
        for stripe in &encoded {
            let offset = at;
            let section = index.len();
            let mut length = 0_usize;
            if stripe.sums.len() != stripe.pages.len() {
                return Err(Error::internal("a stripe's pages came without their checksums"));
            }
            for (bytes, &sum) in stripe.pages.iter().zip(&stripe.sums) {
                let part = u32::try_from(bytes.len())
                    .ok()
                    .filter(|&length| length < WIDE_PART)
                    .ok_or_else(|| invalid("part length overflow"))?;
                // The sums are made with [`part_checksum`] wherever the pages are encoded, and a
                // file an older build wrote gets xxHash64 again here, which is rare enough to pay.
                if self.wide {
                    put_u32(&mut index, part | WIDE_PART);
                    put_u64(&mut index, sum);
                } else {
                    put_u32(&mut index, part);
                    put_u64(&mut index, checksum(bytes));
                }
                out.push(bytes.as_slice());
                length = length
                    .checked_add(bytes.len())
                    .ok_or_else(|| invalid("column page length overflow"))?;
            }
            let hash = checksum(&index[section..]);
            put_u64(&mut index, hash);
            if length > MAX_PAGE {
                return Err(invalid("column page exceeds the configured bound"));
            }
            at += length as u64;
            pages.push(Span {
                offset,
                length: u32::try_from(length).map_err(|_| invalid("page length overflow"))?,
            });
            ranges.push(merged_range(stripe.ranges.iter().cloned()));
        }
        self.file.write_parts_at(start, &out)?;
        self.written();
        drop(out);
        for (membership, stripe) in memberships.iter_mut().zip(&encoded) {
            if stripe.codes.iter().all(Option::is_none) {
                continue;
            }
            let lists = stripe
                .codes
                .iter()
                .map(|codes| codes.clone().unwrap_or_default())
                .collect::<Vec<_>>();
            let bytes = encode_membership(&merged_codes(lists));
            let offset = self.put(&bytes)?;
            *membership = Some(Page {
                offset,
                length: u32::try_from(bytes.len())
                    .map_err(|_| invalid("membership page length overflow"))?,
                hash: checksum(&bytes),
            });
        }
        let mut sieves = vec![None; width];
        for (page, stripe) in sieves.iter_mut().zip(&encoded) {
            if stripe.sieves.iter().all(Option::is_none) {
                continue;
            }
            let bytes = encode_sieves(stripe.sieves.iter())?;
            let offset = self.put(&bytes)?;
            *page = Some(Page {
                offset,
                length: u32::try_from(bytes.len())
                    .map_err(|_| invalid("sieve page length overflow"))?,
                hash: checksum(&bytes),
            });
        }
        // A stripe of one part has the same rows in it as that part, so its own bounds are already
        // the part's and a page here would say what the directory says. Everywhere else the page is
        // written unless it comes to more than the column it indexes, which is the rule the sieves
        // go by and for the same reason: a reader reads this to decide whether to read the column,
        // so a page larger than the column has spent more than the read it is avoiding.
        let mut part_ranges = vec![None; width];
        if parts > 1 {
            for ((page, stripe), span) in part_ranges.iter_mut().zip(&encoded).zip(&pages) {
                let bytes = encode_part_ranges(&stripe.ranges)?;
                if bytes.len() >= span.length as usize {
                    continue;
                }
                let offset = self.put(&bytes)?;
                *page = Some(Page {
                    offset,
                    length: u32::try_from(bytes.len())
                        .map_err(|_| invalid("part range page length overflow"))?,
                    hash: checksum(&bytes),
                });
            }
        }
        let offset = self.put(&index)?;
        let index = Span {
            offset,
            length: u32::try_from(index.len())
                .map_err(|_| invalid("index page length overflow"))?,
        };
        let mut rows = 0_usize;
        let mut lengths = Vec::with_capacity(parts);
        let mut span = None;
        for part in held {
            rows = rows.checked_add(part.rows).ok_or_else(|| invalid("row count overflow"))?;
            lengths.push(u32::try_from(part.rows).map_err(|_| invalid("part row count overflow"))?);
            span = Some(span.map_or((part.order, part.order), |(first, _)| (first, part.order)));
        }
        self.order.push(span.ok_or_else(|| invalid("a stripe was flushed with no parts"))?);
        self.table.stripes.push(Stripe {
            rows,
            parts: lengths,
            index,
            pages,
            memberships: Pages::from_slots(memberships)?,
            sieves: Pages::from_slots(sieves)?,
            part_ranges: Pages::from_slots(part_ranges)?,
            zone: Ranges::pack(&ranges)?,
        });
        drop(timing);
        if let Some(profile) = &profile {
            profile.moved(Stage::Write, 0, self.wrote - before, rows as u64);
        }
        Ok(())
    }

    /// Finds exact heavy hitters without keeping a hash table for every numeric column while the
    /// load is live. The pages are already in the target file, so one column at a time uses a
    /// bounded Misra-Gries candidate table and then recounts only those candidates.
    ///
    /// The first of those passes also counts the column's distinct values exactly, up to the cap in
    /// [`distinct`], which is the number a string column gets from its dictionary. It comes back
    /// beside the summary because a column whose heavy hitters cannot be proved can still have been
    /// counted.
    ///
    /// The tables are keyed by a value's sixty four bits rather than by [`FrequencyValue`], and a
    /// null is counted beside them. Every integer type the format stores fits in those bits, so
    /// within one column two values share bits only if they are the same value, and a sixteen byte
    /// entry keeps the whole candidate table in the second level cache where the forty eight byte
    /// one did not. The null takes part in the candidate table exactly as a key would: it holds a
    /// place while its count is above zero, and it is decremented with the rest.
    ///
    /// `counted` is false for a column whose sketch says its distinct values are far past what the
    /// exact set holds. It still gets its frequencies, and a count only if it turns out to have
    /// fewer values than the candidate table, which is the count that costs nothing.
    pub(crate) fn numeric_frequency(
        &self,
        column: usize,
        counted: bool,
        dense: Option<(u64, usize)>,
    ) -> Result<(Option<FrequencySummary>, Option<u64>)> {
        let signed = match self.table.fields[column].ty {
            LogicalType::TinyInt
            | LogicalType::SmallInt
            | LogicalType::Integer
            | LogicalType::BigInt
            | LogicalType::Date
            | LogicalType::Timestamp => true,
            LogicalType::UTinyInt
            | LogicalType::USmallInt
            | LogicalType::UInteger
            | LogicalType::UBigInt => false,
            _ => return Ok((None, None)),
        };
        let value_of = |bits: Option<u64>| match bits {
            None => FrequencyValue::Null,
            Some(bits) => integer_value(bits, signed),
        };
        // A column the writer's tally held whole has its exact counts already, gathered as the rows
        // went past, so the pages are not read back to count them again. On `hits` that is most of
        // the flag and enum columns. The tally only speaks for the whole column when it saw every
        // row, which is the same check the statistics make before they are written.
        let tallied = self
            .gathers
            .get(column)
            .and_then(Option::as_ref)
            .filter(|gather| gather.rows() == self.table.rows as u64)
            .and_then(stats::Gather::frequencies)
            .and_then(|(values, nulls)| {
                let entries = values
                    .iter()
                    .map(|(value, count)| {
                        let value = value_of(Some(frequency_bits(value)?));
                        Some(FrequencyEntry { value, count: *count })
                    })
                    .chain((nulls != 0).then_some(Some(FrequencyEntry {
                        value: FrequencyValue::Null,
                        count: nulls,
                    })))
                    .collect::<Option<Vec<_>>>()?;
                Some((entries, values.len() as u64))
            });
        // A column the sketch expects to fit the exact set is counted there, every value with the
        // rows holding it, which is its distinct count and its frequencies from one read of its
        // pages. Only a column past the set's cap goes through the candidate table.
        let exact = match (&tallied, counted) {
            (None, true) => self.exact_frequency(column, signed, dense)?,
            _ => None,
        };
        let (mut entries, decrements, distinct_count) = match (tallied, exact) {
            (Some((entries, distinct)), _) => (entries, 0, Some(distinct)),
            (None, Some((Some(entries), distinct))) => (entries, 0, Some(distinct)),
            (None, Some((None, distinct))) => return Ok((None, Some(distinct))),
            (None, None) => {
                // Rows arrive a run of equal values at a time, because a sorted column is runs and
                // a flag column is mostly one value, so a run is counted and inserted once rather
                // than per row.
                let mut first = Candidates::default();
                let mut run = Run::default();
                self.visit_numeric(column, signed, |_, bits| {
                    if let Some((ended, times)) = run.push(bits) {
                        first.add(ended, times);
                    }
                })?;
                if let Some((bits, times)) = run.take() {
                    first.add(bits, times);
                }
                // Until a candidate is turned away the table holds every value the column has, so
                // its size is the count.
                let (nulls, decrements) = (first.nulls, first.decrements);
                let distinct_count = (decrements == 0).then_some(first.held as u64);
                let (exact, null_count) = if decrements == 0 {
                    let exact = first
                        .pairs()
                        .map(|(bits, count)| (bits, u64::from(count)))
                        .collect::<FrequencyMap<_>>();
                    (exact, (nulls != 0).then_some(u64::from(nulls)))
                } else {
                    let mut lower = first.pairs().map(|(_, count)| count).collect::<Vec<_>>();
                    if nulls != 0 {
                        lower.push(nulls);
                    }
                    lower.sort_unstable_by(|left, right| right.cmp(left));
                    if lower.len() < FREQUENCY_BUILD_RANK
                        || u64::from(lower[FREQUENCY_BUILD_RANK - 1]) <= decrements
                    {
                        return Ok((None, distinct_count));
                    }
                    // Counted beside the slot each candidate sits in, since the table is not
                    // changed again and a lookup in it is the one probe the first pass made.
                    let mut recounts = vec![0_u64; first.slots.len()];
                    let mut null_count = (nulls != 0).then_some(0_u64);
                    let mut recount = |bits: Option<u64>, times: u32| {
                        let held = match bits {
                            Some(bits) => first.position(bits).map(|at| &mut recounts[at]),
                            None => null_count.as_mut(),
                        };
                        if let Some(count) = held {
                            *count = count.saturating_add(u64::from(times));
                        }
                    };
                    let mut run = Run::default();
                    self.visit_numeric(column, signed, |_, bits| {
                        if let Some((bits, times)) = run.push(bits) {
                            recount(bits, times);
                        }
                    })?;
                    if let Some((bits, times)) = run.take() {
                        recount(bits, times);
                    }
                    let exact = first
                        .slots
                        .iter()
                        .zip(&recounts)
                        .filter(|(slot, _)| slot.count != 0)
                        .map(|(slot, &count)| (slot.bits, count))
                        .collect::<FrequencyMap<_>>();
                    (exact, null_count)
                };
                let entries = exact
                    .into_iter()
                    .map(|(bits, count)| FrequencyEntry { value: value_of(Some(bits)), count })
                    .chain(
                        null_count
                            .map(|count| FrequencyEntry { value: FrequencyValue::Null, count }),
                    )
                    .collect::<Vec<_>>();
                (entries, decrements, distinct_count)
            }
        };
        // Before the list is cut down, and only where it holds every value the column has.
        let listed = entries.iter().filter(|entry| entry.value != FrequencyValue::Null).count();
        let quantiles = if decrements == 0
            && distinct_count == Some(listed as u64)
            && self.table.fields[column].ty != LogicalType::Timestamp
        {
            quantiles(&entries)
        } else {
            Vec::new()
        };
        let mut omitted_max = keep_most_frequent(&mut entries).max(decrements);
        // A complete value-to-count table is also the result of grouping this column.
        // Keep up to two leading frequencies for selectivity and equality predicates,
        // but leave multi-value grouped counts to the encoded rows at query time.
        if omitted_max == 0 && entries.len() > 1 {
            let retained = entries.len().saturating_sub(1).min(2);
            omitted_max = entries[retained].count;
            entries.truncate(retained);
        }
        // The rows of every listed value when they fit, and otherwise the rows of the longest leading
        // run that fits, but only when the tenth listed value is held by more rows than the first
        // one left out, because a bound no smaller than the leading counts vouches for nothing.
        let mut covered = 0;
        let mut kept_rows = 0_u64;
        for entry in &entries {
            match kept_rows.checked_add(entry.count) {
                Some(total) if total <= FREQUENCY_ORDINALS as u64 => kept_rows = total,
                _ => break,
            }
            covered += 1;
        }
        let ordinal_bound = entries.get(covered).map_or(0, |entry| entry.count);
        let worth_keeping = covered == entries.len()
            || (covered >= FREQUENCY_BUILD_RANK
                && entries[FREQUENCY_BUILD_RANK - 1].count > ordinal_bound.max(omitted_max));
        let mut ordinals = Vec::new();
        let mut ordinal_entries = Vec::new();
        if worth_keeping {
            let mut kept = FrequencyMap::default();
            let mut null_kept = None;
            for (at, entry) in entries.iter().enumerate().take(covered) {
                let at = u16::try_from(at)
                    .map_err(|_| invalid("too many retained frequency entries"))?;
                match entry.value {
                    FrequencyValue::Integer(value) => {
                        kept.insert(value as u64, at);
                    }
                    FrequencyValue::Null => null_kept = Some(at),
                    FrequencyValue::Code(_) => {}
                }
            }
            ordinals.reserve(usize::try_from(kept_rows).unwrap_or(FREQUENCY_ORDINALS));
            ordinal_entries.reserve(usize::try_from(kept_rows).unwrap_or(FREQUENCY_ORDINALS));
            self.visit_numeric(column, signed, |ordinal, bits| {
                let held = match bits {
                    Some(bits) => kept.get(&bits).copied(),
                    None => null_kept,
                };
                if let Some(entry) = held {
                    ordinals.push(ordinal);
                    ordinal_entries.push(entry);
                }
            })?;
        }
        Ok((
            Some(FrequencySummary {
                entries,
                omitted_max,
                ordinals,
                ordinal_entries,
                ordinal_bound: if worth_keeping { ordinal_bound } else { 0 },
                quantiles,
            }),
            distinct_count,
        ))
    }

    /// The bits of a column's lowest value and how many values its range holds, when counting it in
    /// a [`distinct::DenseCounts`] would take no more memory than the set it would otherwise be
    /// charged, or a mebibyte, whichever is more.
    ///
    /// Only for a column the statistics saw every row of, since otherwise its ends may not be its
    /// ends, and a table of fewer than `u32::MAX` rows, so that a count fits in its slot.
    pub(crate) fn dense_range(&self, gather: &stats::Gather, set: usize) -> Option<(u64, usize)> {
        let rows = self.table.rows;
        if gather.rows() != rows as u64 || u32::try_from(rows).is_err() {
            return None;
        }
        let (low, high) = gather.span()?;
        let len = usize::try_from(high.checked_sub(low)?.checked_add(1)?).ok()?;
        #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
        let bits = low as u64;
        (len.checked_mul(size_of::<u32>())? <= set.max(1 << 20)).then_some((bits, len))
    }

    /// Counts every value of an integer column and the rows holding it, and hands back the
    /// frequency entries worth keeping beside the distinct count, or nothing for a column with more
    /// values than [`distinct::ExactCounts`] keeps.
    ///
    /// The entries are `None` for a column with no value common enough to be worth a synopsis. The
    /// rule is the one the candidate table applied. A column with more values than that table holds
    /// keeps its frequencies only if its tenth commonest value is held by more rows than a
    /// Misra-Gries table of [`FREQUENCY_CANDIDATES`] could have decremented it by, which is its rows
    /// over one more than the candidates. The counts kept are exact either way, so the largest one
    /// left out is exact too and not the table's bound on it.
    ///
    /// Only the commonest entries and the ones tied with the first left out are built, since on a
    /// column of a million values the rest are thrown away the moment they are ranked.
    pub(crate) fn exact_frequency(
        &self,
        column: usize,
        signed: bool,
        dense: Option<(u64, usize)>,
    ) -> Result<Option<(Option<Vec<FrequencyEntry>>, u64)>> {
        // A column whose ends are close together is counted in a flat array. A value outside the
        // ends it was given, which would be a bug in the statistics, sends it to the set instead.
        if let Some((low, len)) = dense {
            let mut counts = distinct::DenseCounts::new(low, len);
            let nulls =
                self.count_numeric(column, signed, |bits, times| counts.insert(bits, times))?;
            if let Some(distinct) = counts.count() {
                let Some(distinct) = distinct else { return Ok(None) };
                return Ok(Some(self.frequent_entries(signed, distinct, nulls, |visit| {
                    counts.visit(visit);
                })));
            }
        }
        let mut set = distinct::ExactCounts::new();
        let nulls = self.count_numeric(column, signed, |bits, times| set.insert(bits, times))?;
        let Some(distinct) = set.count() else {
            return Ok(None);
        };
        Ok(Some(self.frequent_entries(signed, distinct, nulls, |visit| {
            set.visit(visit);
        })))
    }

    /// Hands every run of equal non-null values in an integer column to `add` as its bits and its
    /// length, and answers how many rows were null.
    pub(crate) fn count_numeric(
        &self,
        column: usize,
        signed: bool,
        mut add: impl FnMut(u64, u32),
    ) -> Result<u64> {
        let mut nulls = 0_u64;
        let mut run = Run::default();
        let mut take = |bits: Option<u64>, times: u32| match bits {
            Some(bits) => add(bits, times),
            None => nulls += u64::from(times),
        };
        self.visit_numeric(column, signed, |_, bits| {
            if let Some((bits, times)) = run.push(bits) {
                take(bits, times);
            }
        })?;
        if let Some((bits, times)) = run.take() {
            take(bits, times);
        }
        Ok(nulls)
    }

    /// The frequency entries worth keeping out of a column's exact counts, which `visit` hands over
    /// as bits and rows once for each call it gets. See [`Self::exact_frequency`] for the rule.
    pub(crate) fn frequent_entries(
        &self,
        signed: bool,
        distinct: u64,
        nulls: u64,
        mut visit: impl FnMut(&mut dyn FnMut(u64, u64)),
    ) -> (Option<Vec<FrequencyEntry>>, u64) {
        // The commonest counts, one more than the entries kept so that the first left out is here.
        let mut top = std::collections::BinaryHeap::with_capacity(FREQUENCY_ENTRIES + 2);
        let mut rank = |count: u64| {
            if top.len() <= FREQUENCY_ENTRIES {
                top.push(Reverse(count));
            } else if top.peek().is_some_and(|&Reverse(least)| count > least) {
                top.pop();
                top.push(Reverse(count));
            }
        };
        visit(&mut |_, count| rank(count));
        if nulls != 0 {
            rank(nulls);
        }
        let top = top.into_sorted_vec();
        let values = distinct + u64::from(nulls != 0);
        if values > FREQUENCY_CANDIDATES as u64 {
            let bound = self.table.rows as u64 / (FREQUENCY_CANDIDATES as u64 + 1);
            if top.get(FREQUENCY_BUILD_RANK - 1).is_none_or(|&Reverse(count)| count <= bound) {
                return (None, distinct);
            }
        }
        let least = top.get(FREQUENCY_ENTRIES).map_or(0, |&Reverse(count)| count);
        let mut entries = Vec::with_capacity(FREQUENCY_ENTRIES + 1);
        visit(&mut |bits, count| {
            if count >= least {
                entries.push(FrequencyEntry { value: integer_value(bits, signed), count });
            }
        });
        if nulls != 0 && nulls >= least {
            entries.push(FrequencyEntry { value: FrequencyValue::Null, count: nulls });
        }
        (Some(entries), distinct)
    }

    /// Hands every row of an integer column to `visit` as its ordinal and its sixty four bits, or
    /// `None` for a null.
    ///
    /// `signed` says which of the two readings the column has. A packed unsigned column would come
    /// back from `signed_block` as a base plus a code in `i64`, which wraps for a value past the top
    /// of `BIGINT`, so only a signed column takes the block path.
    pub(crate) fn visit_numeric(
        &self,
        column: usize,
        signed: bool,
        mut visit: impl FnMut(u64, Option<u64>),
    ) -> Result<()> {
        let ty = &self.table.fields[column].ty;
        let mut start = 0_u64;
        let mut block = Vec::new();
        for stripe in &self.table.stripes {
            let spans = read_index(&self.file, stripe, column)?;
            let page = stripe.pages[column];
            let mut bytes = vec![0; page.length as usize];
            read_at(&self.file, page.offset, &mut bytes)?;
            for (span, &rows) in spans.iter().zip(&stripe.parts) {
                let part = part_bytes(&bytes, *span)?;
                if span.sum(part) != span.hash {
                    return Err(invalid("column page checksum differs while building frequencies"));
                }
                let rows = rows as usize;
                let vector = decode(ty, rows, part, None)?;
                // Every signed layout a numeric column decodes to, which is every column of `hits`,
                // comes out as one run of `i64` and is walked as a slice. The row path below is for
                // the unsigned types and anything else that cannot be handed over that way.
                if signed && vector.signed_block(&mut block) && block.len() == rows {
                    if vector.none_null() {
                        for (row, &value) in block.iter().enumerate() {
                            visit(start.saturating_add(row as u64), Some(value as u64));
                        }
                    } else {
                        let (own, len) = (vector.own_nulls(), vector.len());
                        for (row, &value) in block.iter().enumerate() {
                            let null = match own {
                                Some(live) => row >= len || !live.at(row),
                                None => vector.is_null_at(row),
                            };
                            let bits = (!null).then_some(value as u64);
                            visit(start.saturating_add(row as u64), bits);
                        }
                    }
                    start = start.saturating_add(rows as u64);
                    continue;
                }
                // row at a time: frequency construction visits decoded values to update bounded candidates.
                for row in 0..rows {
                    let bits = if vector.is_null_at(row) {
                        None
                    } else {
                        // An unsigned column has no signed reading, and the documented fallback is
                        // the value itself. Every width the format stores fits in sixty four bits,
                        // so nothing is lost on the way through.
                        let widened = match vector.signed_at(row) {
                            Some(value) => Some(value as u64),
                            None => match vector.value_at(row) {
                                Value::UTinyInt(value) => Some(u64::from(value)),
                                Value::USmallInt(value) => Some(u64::from(value)),
                                Value::UInteger(value) => Some(u64::from(value)),
                                Value::UBigInt(value) => Some(value),
                                _ => None,
                            },
                        };
                        Some(widened.ok_or_else(|| {
                            invalid("numeric frequency page did not contain an integer value")
                        })?)
                    };
                    visit(start.saturating_add(row as u64), bits);
                }
                start = start.saturating_add(rows as u64);
            }
        }
        Ok(())
    }

    /// The columns that get numeric frequencies, which are the integer, date and timestamp ones.
    pub(crate) fn numeric_columns(&self) -> Vec<usize> {
        // Counting an extended table's values means reading every stripe it had back, which is
        // the cost extending it is there to avoid.
        if self.carried.is_some() {
            return Vec::new();
        }
        self.table
            .fields
            .iter()
            .enumerate()
            .filter_map(|(column, field)| {
                matches!(
                    field.ty,
                    LogicalType::TinyInt
                        | LogicalType::SmallInt
                        | LogicalType::Integer
                        | LogicalType::BigInt
                        | LogicalType::UTinyInt
                        | LogicalType::USmallInt
                        | LogicalType::UInteger
                        | LogicalType::UBigInt
                        | LogicalType::Date
                        | LogicalType::Timestamp
                )
                .then_some(column)
            })
            .collect()
    }

    /// Reads one stable dictionary code column only at sorted table-wide row ordinals.
    #[allow(dead_code)]
    pub(crate) fn stable_codes_at(
        &self,
        column: usize,
        ordinals: &[u64],
    ) -> Result<Option<Vec<Option<u32>>>> {
        if self.dictionaries.get(column).and_then(Option::as_ref).is_none() {
            return Ok(None);
        }
        if ordinals.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(invalid("frequency ordinals are not sorted and unique"));
        }
        let mut out = Vec::with_capacity(ordinals.len());
        let mut wanted = 0;
        let mut stripe_start = 0_u64;
        for stripe in &self.table.stripes {
            let stripe_end = stripe_start.saturating_add(stripe.rows as u64);
            if wanted == ordinals.len() || ordinals[wanted] >= stripe_end {
                stripe_start = stripe_end;
                continue;
            }
            let spans = read_index(&self.file, stripe, column)?;
            let page = stripe.pages[column];
            let mut bytes = vec![0; page.length as usize];
            read_at(&self.file, page.offset, &mut bytes)?;
            let mut part_start = stripe_start;
            for (span, &rows) in spans.iter().zip(&stripe.parts) {
                let part_end = part_start.saturating_add(u64::from(rows));
                if wanted < ordinals.len() && ordinals[wanted] < part_end {
                    let part = part_bytes(&bytes, *span)?;
                    if span.sum(part) != span.hash {
                        return Err(invalid(
                            "column page checksum differs while building pair frequencies",
                        ));
                    }
                    let upto = ordinals.partition_point(|&ordinal| ordinal < part_end);
                    let positions = ordinals[wanted..upto]
                        .iter()
                        .map(|&ordinal| {
                            usize::try_from(ordinal.saturating_sub(part_start))
                                .map_err(|_| invalid("frequency row offset does not fit in memory"))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    if !decode_selected_stable_codes(rows as usize, part, &positions, &mut out)? {
                        return Ok(None);
                    }
                    wanted = upto;
                }
                part_start = part_end;
            }
            stripe_start = stripe_end;
        }
        if wanted != ordinals.len() {
            return Err(invalid("frequency ordinal is outside the table"));
        }
        Ok(Some(out))
    }

    /// Derives bounded two-key leaders from numeric anchor ordinals and stable string codes.
    #[allow(dead_code)]
    pub(crate) fn pair_frequencies(
        &self,
        frequencies: &[Option<Frequencies>],
    ) -> Result<Vec<PairFrequencySummary>> {
        let anchors = frequencies
            .iter()
            .enumerate()
            .filter_map(|(column, summary)| {
                // A writer holds every synopsis it counted, so there is nothing stored to skip.
                match summary {
                    Some(Frequencies::Held(summary)) => Some(summary),
                    _ => None,
                }
                .filter(|summary| {
                    !summary.ordinals.is_empty()
                        && summary.ordinal_entries.len() == summary.ordinals.len()
                        && summary.ordinal_bound == 0
                })
                .cloned()
                .map(|summary| (column, summary))
            })
            .collect::<Vec<_>>();
        let strings = self
            .dictionaries
            .iter()
            .enumerate()
            .filter_map(|(column, dictionary)| dictionary.as_ref().map(|_| column))
            .collect::<Vec<_>>();
        let mut summaries = Vec::new();
        for (first, anchors) in anchors {
            for &second in &strings {
                if summaries.len() == MAX_PAIR_FREQUENCIES {
                    return Ok(summaries);
                }
                let Some(codes) = self.stable_codes_at(second, &anchors.ordinals)? else {
                    continue;
                };
                if codes.len() != anchors.ordinal_entries.len() {
                    return Err(invalid("pair frequency columns have different lengths"));
                }
                let mut counts = HashMap::<(u16, Option<u32>), u64>::new();
                for (&anchor, code) in anchors.ordinal_entries.iter().zip(codes) {
                    *counts.entry((anchor, code)).or_default() += 1;
                }
                let mut entries = counts
                    .into_iter()
                    .map(|((first_entry, second), count)| PairFrequencyEntry {
                        first_entry,
                        second,
                        count,
                    })
                    .collect::<Vec<_>>();
                entries.sort_unstable_by(|left, right| {
                    right
                        .count
                        .cmp(&left.count)
                        .then_with(|| left.first_entry.cmp(&right.first_entry))
                        .then_with(|| left.second.cmp(&right.second))
                });
                let pair_omitted = entries.get(FREQUENCY_ENTRIES).map_or(0, |entry| entry.count);
                entries.truncate(FREQUENCY_ENTRIES);
                summaries.push(PairFrequencySummary {
                    first: u16::try_from(first)
                        .map_err(|_| invalid("pair frequency column index overflows"))?,
                    second: u16::try_from(second)
                        .map_err(|_| invalid("pair frequency column index overflows"))?,
                    entries,
                    omitted_max: anchors.omitted_max.max(pair_omitted),
                });
            }
        }
        Ok(summaries)
    }

    /// Writes the directory of the table this writer is on and says where it went.
    ///
    /// Everything [`Writer::finish`] used to do except the two writes that publish. Pulling it out
    /// is what lets a second table follow a first: the bytes of a closed table are complete and
    /// addressable while nothing yet points at them, and the pointer is the last write of the
    /// commit.
    ///
    /// # Errors
    ///
    /// If directory encoding or writing fails.
    pub(crate) fn close(&mut self) -> Result<Entry> {
        self.reclaim()?;
        self.flush_pending()?;
        // The rest of a table is its statistics, its dictionaries and its directory. The dictionary
        // work is charged as its own stage, because ranking a global dictionary can be most of what
        // this costs, and the rest as publish.
        let profile = self.profile.clone();
        let timing = profile.as_deref().map(|profile| profile.span(Stage::Publish));
        let before = self.wrote;
        let mut stripes = std::mem::take(&mut self.order)
            .into_iter()
            .zip(std::mem::take(&mut self.table.stripes))
            .collect::<Vec<_>>();
        stripes.sort_by_key(|(order, _)| order.0);
        let mut previous: Option<(u64, u64)> = None;
        for ((first, last), _) in &stripes {
            if previous.is_some_and(|previous| previous >= *first) {
                return Err(invalid("chunks did not arrive in source order"));
            }
            previous = Some(*last);
        }
        self.table.stripes = stripes.into_iter().map(|(_, stripe)| stripe).collect();
        drop(timing);
        let timing = profile.as_deref().map(|profile| profile.span(Stage::Dictionary));
        let placing = self.wrote;
        finish_dictionaries(&mut self.dictionaries)?;
        self.place_blocks()?;
        for dictionary in self.dictionaries.iter_mut().flatten() {
            dictionary.release_lookup();
            dictionary.recharge(profile.as_deref());
        }
        let (numeric, closed) = self.close_columns()?;
        let (mut frequencies, distincts): (Vec<Option<FrequencySummary>>, Vec<_>) =
            numeric.into_iter().unzip();
        self.table.quantiles = frequencies
            .iter_mut()
            .map(|held| {
                held.as_mut().map_or_else(Vec::new, |held| std::mem::take(&mut held.quantiles))
            })
            .collect();
        if self.table.quantiles.iter().all(Vec::is_empty) {
            self.table.quantiles = Vec::new();
        }
        let frequencies =
            frequencies.into_iter().map(|held| held.map(Frequencies::Held)).collect::<Vec<_>>();
        // Pair leaders are query results, not reusable column statistics.
        let pairs = Vec::new();
        self.table.frequencies = frequencies;
        self.table.distincts = distincts;
        self.table.pair_frequencies = pairs;
        if let Some(profile) = &profile {
            profile.release(self.dictionaries.iter().flatten().map(|held| held.charged).sum());
        }
        self.table.demoted = self
            .dictionaries
            .iter()
            .map(|dictionary| dictionary.as_ref().is_some_and(|held| held.demoted))
            .collect();
        if !self.table.demoted.contains(&true) {
            self.table.demoted = Vec::new();
        }
        self.dictionaries = Vec::new();
        self.table.dictionary_payloads = vec![0; self.table.fields.len()];
        self.table.frequency_texts = vec![Vec::new(); self.table.fields.len()];
        self.table.host_groups = None;
        for (index, closed) in closed.into_iter().enumerate() {
            let Some(closed) = closed else { continue };
            let ClosedDictionary { distinct, frequencies, texts, hosts, encoded, payload } = closed;
            self.table.distincts[index] = distinct;
            self.table.frequencies[index] = frequencies.map(Frequencies::Held);
            self.table.frequency_texts[index] = texts;
            if hosts.is_some() {
                self.table.host_groups = hosts;
            }
            self.table.dictionary_payloads[index] = payload;
            let length = encoded
                .index
                .len()
                .checked_add(encoded.ranks.len())
                .and_then(|len| len.checked_add(encoded.grams.len()))
                .ok_or_else(|| invalid("dictionary page length overflow"))?;
            // One page in three writes, so its three parts go in one place.
            let offset = self.place(length as u64)?;
            let parts = [&encoded.index[..], &encoded.ranks[..], &encoded.grams[..]];
            self.file.write_parts_at(offset, &parts)?;
            self.written();
            self.table.dictionaries[index] = Some(Page {
                offset,
                length: u32::try_from(length)
                    .map_err(|_| invalid("dictionary page length overflow"))?,
                hash: checksum(&encoded.index),
            });
        }
        if let Some(carried) = self.carried.take() {
            self.table.dictionaries = carried.dictionaries;
            self.table.dictionary_payloads = carried.payloads;
            self.table.demoted =
                if carried.demoted.contains(&true) { carried.demoted } else { Vec::new() };
        }
        drop(timing);
        let timing = profile.as_deref().map(|profile| profile.span(Stage::Publish));
        let placed = self.wrote - placing;
        self.write_stats()?;
        // Everything the table owns is placed by now, and the directory is not one of them: it
        // is given back on its own, by whatever commit stops naming it.
        let mut owned = std::mem::take(&mut self.owned);
        free::coalesce(&mut owned);
        self.table.owned = owned;
        let directory = encode_directory(&self.table)?;
        if directory.len() > MAX_DIRECTORY {
            return Err(invalid("directory exceeds the configured bound"));
        }
        let offset = self.put(&directory)?;
        drop(timing);
        if let Some(profile) = &profile {
            profile.moved(Stage::Dictionary, 0, placed, 0);
            profile.moved(Stage::Publish, 0, self.wrote - before - placed, 0);
        }
        Ok(Entry {
            name: self.table.name.clone(),
            fields: self.table.fields.clone(),
            rows: self.table.rows,
            nonzero: vec![None; self.table.fields.len()],
            aggregates: table_aggregate_sums(&self.table),
            distincts: self.table.distincts.clone(),
            extremes: table_integer_extremes(&self.table),
            frequencies: table_complete_numeric_frequencies(&self.table),
            gone: None,
            patched: false,
            directory: Page {
                offset,
                length: u32::try_from(directory.len())
                    .map_err(|_| invalid("directory length overflow"))?,
                hash: checksum(&directory),
            },
        })
    }

    /// Every numeric column's frequencies and every global dictionary's page and statistics, by
    /// column, as many columns at a time as [`CLOSE_BYTES`] allows.
    ///
    /// The two kinds read what is already written and write nothing, so they share one set of
    /// threads. Each was most of a second on `hits` with the other waiting for it, and neither keeps
    /// every core busy on its own. The most expensive column that fits is the one taken next, so
    /// the long ones start first and the short ones fill in behind them. A column that does not fit
    /// waits for one that is closing to finish, unless nothing is closing, in which case it goes
    /// alone.
    ///
    /// A numeric column is charged the exact distinct set its sketch says it will need, and one the
    /// sketch puts far past what that set can hold does not build it, because the set would fill,
    /// give up and have held 512 MiB for nothing. A column with no sketch is charged the whole set.
    /// Each job charges itself as its own span, publish for the numeric ones and dictionary for the
    /// rest, because it runs on a thread of its own and a span on this one would see the wall time
    /// and none of the CPU.
    #[allow(clippy::type_complexity)]
    pub(crate) fn close_columns(
        &self,
    ) -> Result<(Vec<(Option<FrequencySummary>, Option<u64>)>, Vec<Option<ClosedDictionary>>)> {
        let numeric = self.numeric_columns().into_iter().map(|column| {
            let gather = self.gathers.get(column).and_then(Option::as_ref);
            let estimate = gather.and_then(stats::Gather::distinct);
            let counted = !estimate.is_some_and(distinct::beyond);
            let set =
                if counted { distinct::bytes_for(estimate.unwrap_or(f64::INFINITY)) } else { 0 };
            let dense = gather.filter(|_| counted).and_then(|gather| self.dense_range(gather, set));
            let set = dense.map_or(set, |(_, len)| len * size_of::<u32>());
            let cost = self.table.rows.saturating_mul(weight(&self.table.fields[column].ty));
            (Closing::Numeric { column, counted, dense }, NUMERIC_CLOSE_BYTES + set, cost)
        });
        let dictionaries =
            self.dictionaries.iter().enumerate().filter_map(|(index, dictionary)| {
                let dictionary = dictionary.as_ref()?;
                let bytes = dictionary.closing_bytes();
                Some((Closing::Dictionary { index, dictionary }, bytes, bytes))
            });
        let mut jobs = numeric.chain(dictionaries).collect::<Vec<_>>();
        jobs.sort_by_key(|&(_, _, cost)| cost);
        let columns = self.table.fields.len();
        let mut frequencies = vec![(None, None); columns];
        let mut closed = (0..columns).map(|_| None).collect::<Vec<_>>();
        let profile = self.profile.as_deref();
        let run = |job: Closing<'_>, bytes: usize| -> Result<Closed> {
            let _holding = profile.map(|profile| profile.holding(bytes as u64));
            let closed = match job {
                Closing::Numeric { column, counted, dense } => {
                    let _timing = profile.map(|profile| profile.span(Stage::Publish));
                    Closed::Numeric(column, self.numeric_frequency(column, counted, dense)?)
                }
                Closing::Dictionary { index, dictionary } => {
                    let _timing = profile.map(|profile| profile.span(Stage::Dictionary));
                    Closed::Dictionary(index, self.close_dictionary(index, dictionary)?)
                }
            };
            // A dictionary's decoded values or a column's distinct set were just dropped, and the
            // next job is about to take as much again.
            brew_common::heap::release();
            Ok(closed)
        };
        let workers = close_workers().min(jobs.len());
        let pieces = if workers <= 1 {
            jobs.into_iter().map(|(job, bytes, _)| run(job, bytes)).collect::<Result<Vec<_>>>()?
        } else {
            // The columns not taken yet, cheapest first, and the bytes the ones closing now hold.
            let state = Mutex::new((jobs, 0_usize));
            let finished = Condvar::new();
            std::thread::scope(|scope| {
                (0..workers)
                    .map(|_| {
                        scope.spawn(|| {
                            let mut mine = Vec::new();
                            loop {
                                let mut held = state
                                    .lock()
                                    .map_err(|_| Error::internal("a Cask close worker panicked"))?;
                                let (job, bytes) = loop {
                                    let (jobs, busy) = &mut *held;
                                    if jobs.is_empty() {
                                        return Ok(mine);
                                    }
                                    let fits = jobs.iter().rposition(|&(_, bytes, _)| {
                                        *busy == 0 || busy.saturating_add(bytes) <= CLOSE_BYTES
                                    });
                                    if let Some(at) = fits {
                                        let (job, bytes, _) = jobs.remove(at);
                                        *busy += bytes;
                                        break (job, bytes);
                                    }
                                    held = finished.wait(held).map_err(|_| {
                                        Error::internal("a Cask close worker panicked")
                                    })?;
                                };
                                drop(held);
                                // Given back on the way out whether the close worked, failed or
                                // panicked, so that a worker waiting for room is never left waiting.
                                let _room = Room { state: &state, finished: &finished, bytes };
                                mine.push(run(job, bytes)?);
                            }
                        })
                    })
                    .collect::<Vec<_>>()
                    .into_iter()
                    .map(|handle| {
                        handle
                            .join()
                            .map_err(|_| Error::internal("a Cask close worker panicked"))?
                    })
                    .collect::<Result<Vec<_>>>()
            })?
            .into_iter()
            .flatten()
            .collect()
        };
        for piece in pieces {
            match piece {
                Closed::Numeric(column, summary) => frequencies[column] = summary,
                Closed::Dictionary(index, one) => closed[index] = Some(one),
            }
        }
        Ok((frequencies, closed))
    }

    /// One global dictionary's page and statistics, built from what is already in the file.
    ///
    /// Nothing is written here, so that [`Self::close`] can run this beside the numeric frequencies
    /// and put the pages down afterwards in column order, which is where they always went. The
    /// column's values are decoded in here and dropped before it returns, and
    /// [`Self::close_columns`] decides how many columns are in here at once.
    pub(crate) fn close_dictionary(
        &self,
        _index: usize,
        dictionary: &GlobalDictionary,
    ) -> Result<ClosedDictionary> {
        let (order, flat, bases) = dictionary.ranked_with_values(Some(&*self.file))?;
        // A code nothing counted is a code no non-null row of this column holds, which is the
        // empty string a null was written as and nothing else, because a code is only ever made by
        // a row asking for one. A demoted dictionary counted the stripes before its demotion and
        // none after, so it has no count or frequency of the column to give.
        let (distinct, frequencies, texts) = if dictionary.demoted {
            (None, None, Vec::new())
        } else {
            let distinct = dictionary.counts.iter().filter(|count| **count != 0).count() as u64;
            let (frequencies, texts) = code_frequency(dictionary, &flat, &bases)?;
            (Some(distinct), Some(frequencies), texts)
        };
        // Deriving a fixed SQL host expression at load time materializes its answer.
        let hosts = None;
        drop(flat);
        drop(bases);
        let encoded = encode_global_dictionary(dictionary, &order, &dictionary.placed, true)?;
        let payload = dictionary
            .placed
            .iter()
            .try_fold(0_u64, |sum, place| sum.checked_add(place.length))
            .ok_or_else(|| invalid("global dictionary payload overflow"))?;
        Ok(ClosedDictionary { distinct, frequencies, texts, hosts, encoded, payload })
    }

    /// Writes the statistics sections for the table being closed, as far as the budget reaches.
    ///
    /// Called from [`Self::close`] after the last stripe and after the dictionaries, which is the
    /// first moment the table's column bytes are final and the last moment before the directory is
    /// encoded. Both halves matter: the budget is a share of the column bytes, and a section that
    /// went in after the directory would be a section the directory does not name.
    ///
    /// Nothing here can fail the write. A column whose gather came back blind gets no sections, a
    /// column the budget could not reach gets none, and section 3.1 says both of those plan the way
    /// they planned before statistics existed. The two errors that are returned are an encode
    /// failure and a section count past the bound, and neither is a thing a column can cause.
    pub(crate) fn write_stats(&mut self) -> Result<()> {
        let gathers = std::mem::take(&mut self.gathers);
        let rows = self.table.rows as u64;
        let mut payloads = Vec::new();
        for (column, gather) in gathers.into_iter().enumerate() {
            let Some(gather) = gather else { continue };
            // A gather that saw a different number of rows than the table committed is a gather
            // that missed some, and a distinct count over some of a column is the one error an
            // estimator cannot see coming. This has no way of happening today, since a table is
            // written once and every chunk goes through `flush_pending`, and that is exactly why it
            // is worth a line: it stays true only while that stays true.
            if gather.rows() != rows {
                continue;
            }
            let Some(stats) = gather.finish() else { continue };
            let mut summary = Vec::new();
            stats.summary.encode(&mut summary)?;
            let mut sketches = Vec::new();
            stats.sketches.encode(&mut sketches)?;
            payloads.push((column, summary, sketches));
        }
        if payloads.is_empty() {
            return Ok(());
        }
        let summaries = payloads.iter().map(|(_, summary, _)| summary.len()).collect::<Vec<_>>();
        let sketches = payloads.iter().map(|(_, _, sketches)| sketches.len()).collect::<Vec<_>>();
        let allowance = stats::allowance(stats::column_bytes(&self.table), stats::BUDGET_SHARE);
        // Nothing is spent yet. A table this writer is closing is one it wrote from nothing, so the
        // only statistics sections it can have are the ones about to go in.
        let keep = stats::kept(&summaries, &sketches, allowance, 0);
        for ((column, summary, sketches), &(built, sketched)) in payloads.iter().zip(&keep) {
            if !built {
                continue;
            }
            let id = u64::try_from(*column).map_err(|_| invalid("column index overflow"))?;
            let sections = [
                // A summary is a header the whole way down: there is nothing behind it a reader
                // could decide not to read.
                (*section::SUMMARY, summary, summary.len() as u32),
                (*section::SKETCHES, sketches, brew_storage::stats::sketches::HEADER_BYTES),
            ];
            let wanted = 1 + usize::from(sketched);
            for (kind, bytes, header_bytes) in sections.into_iter().take(wanted) {
                let (generation, wide) = (self.generation, self.wide);
                let written = write_section(
                    self,
                    &section::Attachment { kind, id, flags: 0, header_bytes, bytes },
                    generation,
                    wide,
                )?;
                self.table.sections.push(written);
            }
        }
        if self.table.sections.len() > MAX_SECTIONS {
            return Err(invalid("the table would name more sections than the bound allows"));
        }
        Ok(())
    }

    /// Commits every table this writer has written and syncs the file before publishing its header
    /// slot.
    ///
    /// The table handed back is the one the writer was on, which is the last of them. Callers that
    /// wrote several already know the others, since they named them.
    ///
    /// # Errors
    ///
    /// If directory encoding, writing, or syncing fails.
    pub fn finish(self) -> Result<Table> {
        let (table, publication) = self.finish_with(|_, _| Ok(()))?;
        match publication {
            LoadPublication::Unknown(error) | LoadPublication::SyncFailed(error) => Err(error),
            _ => Ok(table),
        }
    }

    /// Before switching the header, give the load coordinator the exact
    /// directory and slot it will publish. A failed final sync cannot undo
    /// a visible slot.
    pub(super) fn finish_with(
        mut self,
        stage: impl FnOnce(Slot, &[u8]) -> Result<()>,
    ) -> Result<(Table, LoadPublication)> {
        let entry = self.close()?;
        let profile = self.profile.take();
        let _timing = profile.as_deref().map(|profile| profile.span(Stage::Publish));
        let mut tables = std::mem::take(&mut self.closed);
        tables.push(entry);
        // A table this generation extended is marked too, because its old stripes are still its
        // first and the rows gone from them are still gone.
        for (name, gone) in std::mem::take(&mut self.marks) {
            let held = tables.iter_mut().find(|held| held.name == name).ok_or_else(|| {
                invalid(&format!("rows gone from {name}, which this generation does not carry"))
            })?;
            mark_gone(&mut self, held, &gone)?;
            self.owed.retain(|owed| *owed != name);
        }
        if let Some(name) = self.owed.first() {
            return Err(invalid(&format!(
                "table {name} had rows gone from it and is extended without saying which"
            )));
        }
        let (offset, catalog) = placed_catalog(&mut self.space, |free| {
            encode_catalog(&tables, &self.views, self.card.as_ref(), self.anchor.as_ref(), free)
        })?;
        self.file.write_at(offset, &catalog)?;
        if let Some(profile) = &profile {
            profile.moved(Stage::Publish, 0, catalog.len() as u64, 0);
        }
        // Every page and every table directory is on the disk before anything points at them. The
        // slot write below is what makes this generation the one a reader picks, so the order of
        // these two syncs is the whole of the commit.
        synced(&*self.file, profile.as_deref())?;
        let slot = Slot {
            offset,
            length: u32::try_from(catalog.len()).map_err(|_| invalid("catalog length overflow"))?,
            generation: self.generation,
            hash: checksum(&catalog),
        };
        // The last write. It goes back over the slot in the header, so it names its offset rather
        // than going through `put`, and the space does not move.
        // Which of the two slots it is alternates with the generation, so the one naming the
        // generation before this is still intact and still valid until this write lands.
        stage(slot, &catalog)?;
        if let Err(error) = self.file.write_at(slot_offset(self.generation), &slot.bytes()) {
            // A failed positional write can still have transferred the slot.
            let visible = self.file.len().and_then(|size| committed_slot(&*self.file, size));
            return match visible {
                Ok((held, _, _)) if held == slot => {
                    Ok((self.table, LoadPublication::SyncFailed(error)))
                }
                Ok((held, _, _)) if self.previous_slot == Some(held) => Err(error),
                Ok((held, _, _)) => Ok((
                    self.table,
                    LoadPublication::Unknown(Error::io(format!(
                        "Cask slot write failed ({error}), unexpected visible slot {held:?}"
                    ))),
                )),
                Err(check) => Ok((
                    self.table,
                    LoadPublication::Unknown(Error::io(format!(
                        "Cask slot write failed ({error}), checking the slot failed ({check})"
                    ))),
                )),
            };
        }
        if let Err(error) = synced(&*self.file, profile.as_deref()) {
            return Ok((self.table, LoadPublication::SyncFailed(error)));
        }
        cut(&*self.file, self.space.end());
        Ok((self.table, LoadPublication::Published))
    }

    /// Commits a generation that changes the views and leaves every table exactly where it is.
    ///
    /// There was no way to do this before views existed, because everything that could change the
    /// catalog also wrote a table, so the only way to say something new about a file was to go
    /// through a table. A view is the first thing that can change on its own. Without this, adding
    /// a view to a database with eight tables in it would rewrite all eight, since the append path
    /// needs a table to append and the fallback is the whole file.
    ///
    /// It is the same commit as [`Writer::finish`] with nothing appended before it. The table
    /// entries are carried forward by directory pointer the way an append carries them, the new
    /// catalog goes into a run nothing reads or on the end, and the slot write at the end is what
    /// publishes it.
    ///
    /// The log anchor is `anchor` when there is one and the one the file holds when not.
    ///
    /// # Errors
    ///
    /// If the file has no valid committed directory, is not this build's format, or cannot be
    /// written.
    pub fn restate(
        path: impl AsRef<Path>,
        views: &[ViewEntry],
        anchor: Option<&LogAnchor>,
    ) -> Result<()> {
        Self::restate_marking(path, views, anchor, &[])
    }

    /// [`Writer::restate`] that also writes down the rows deleted since from tables the file holds,
    /// the way [`Writer::with_marks`] has [`Writer::finish`] do it. A checkpoint after deletes and
    /// nothing else costs the bits of the rows that went and a catalog.
    ///
    /// # Errors
    ///
    /// The same as [`Writer::restate`], and if a mark names a table the file does not hold.
    pub fn restate_marking(
        path: impl AsRef<Path>,
        views: &[ViewEntry],
        anchor: Option<&LogAnchor>,
        marks: &[(String, GoneRows)],
    ) -> Result<()> {
        Self::restate_dropping(path, views, anchor, marks, &[])
    }

    /// [`Writer::restate_marking`] that also leaves the tables of `dropped` out, the way
    /// [`Writer::dropping`] has [`Writer::finish`] do it. A checkpoint after a `DROP TABLE` and
    /// nothing else costs a catalog.
    ///
    /// # Errors
    ///
    /// The same as [`Writer::restate_marking`].
    pub fn restate_dropping(
        path: impl AsRef<Path>,
        views: &[ViewEntry],
        anchor: Option<&LogAnchor>,
        marks: &[(String, GoneRows)],
        dropped: &[String],
    ) -> Result<()> {
        let path = path.as_ref();
        let file = RealFilesystem::new().open(path, OpenMode::ReadWrite)?;
        let size = file.len()?;
        let (slot, bytes, _) = committed_slot(&*file, size)?;
        let (closed, _, card, held, free) = decode_catalog(&bytes, size)?;
        let mut out = Out::new(path, &*file, size, slot, free)?;
        let (gone, mut closed): (Vec<_>, Vec<_>) =
            closed.into_iter().partition(|held| dropped.contains(&held.name));
        for entry in &gone {
            give_entry(&*file, &mut out.space, entry, false, size);
        }
        for (name, gone) in marks {
            let held = closed.iter_mut().find(|held| held.name == *name).ok_or_else(|| {
                invalid(&format!("rows gone from {name}, which the file does not hold"))
            })?;
            mark_gone(&mut out, held, gone)?;
        }
        let anchor = anchor.cloned().or(held);
        let card = card_for(path, card);
        out.publish(slot, |free| {
            encode_catalog(&closed, views, card.as_ref(), anchor.as_ref(), free)
        })
    }

    /// Commits a generation that writes down the device card this process has for the device the
    /// file is on, and changes nothing else. It writes nothing when the file already holds that
    /// card or the process has none.
    ///
    /// This is what `PRAGMA device_card_refresh` calls after it measures. Any other commit writes
    /// the card too, but a refresh that changes nothing else has no commit to ride on.
    ///
    /// # Errors
    ///
    /// The same as [`Writer::restate`].
    pub fn keep_device_card(path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        let (_, size, _, bytes, _) = slot_bytes(path)?;
        let (_, views, held, ..) = decode_catalog(&bytes, size)?;
        if card_for(path, held.clone()) == held {
            return Ok(());
        }
        Self::restate(path, &views, None)
    }

    /// Adds exact count, sum, distinct, bound, and bounded frequency certificates to an older file without
    /// rewriting table pages. The old slot remains readable until the new catalog is synced.
    pub fn certify_summaries(path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        let (_, size, slot, bytes, _) = slot_bytes(path)?;
        let (mut entries, views, card, anchor, free) = decode_catalog(&bytes, size)?;
        let cask = Catalog::open(path)?;
        // A table with rows gone from it is left without them, because its stripes still hold
        // those rows and a count taken off the stripes would count them.
        for entry in entries.iter_mut().filter(|entry| entry.gone.is_none()) {
            let reader = cask.table(&entry.name)?;
            entry.nonzero.fill(None);
            entry.aggregates = reader_aggregate_sums(&reader)?;
            entry.distincts = (0..entry.fields.len())
                .map(|column| reader.distinct_values(column))
                .collect::<Result<Vec<_>>>()?;
            entry.extremes = reader_integer_extremes(&reader)?;
            entry.frequencies = reader_complete_numeric_frequencies(&reader)?;
        }
        let file = RealFilesystem::new().open(path, OpenMode::ReadWrite)?;
        let out = Out::new(path, &*file, size, slot, free)?;
        let card = card_for(path, card);
        out.publish(slot, |free| {
            encode_catalog(&entries, &views, card.as_ref(), anchor.as_ref(), free)
        })
    }

    /// The earlier name for [`Self::certify_summaries`].
    pub fn certify_counts(path: impl AsRef<Path>) -> Result<()> {
        Self::certify_summaries(path)
    }
}

/// Where a commit writes what it writes: a [`Writer`], or an [`Out`] for the commits that write no
/// table.
pub(crate) trait Sink {
    /// Writes `bytes` where the commit's space puts them and answers where that is.
    fn put(&mut self, bytes: &[u8]) -> Result<u64>;

    /// Gives back the record of rows gone from the table of `entry`, see [`give_gone`].
    fn give_gone(&mut self, entry: &Entry);
}

impl Sink for Writer {
    fn put(&mut self, bytes: &[u8]) -> Result<u64> {
        Writer::put(self, bytes)
    }

    fn give_gone(&mut self, entry: &Entry) {
        give_gone(&*self.file, &mut self.space, entry);
    }
}

/// A commit that writes no table: [`attach`], [`restate`] and the restatements on [`Writer`].
///
/// Every byte such a commit writes before its catalog goes through here, so the offsets in an
/// extent table come from one place, and the runs it placed are known for the table they are for.
pub(crate) struct Out<'a> {
    pub(crate) file: &'a dyn brew_io::File,
    pub(crate) space: free::Space,
    /// Every run [`Out::put`] placed, in order.
    pub(crate) placed: Vec<(u64, u64)>,
}

impl<'a> Out<'a> {
    /// The commit after the one `slot` names, of the file at `path` that is `size` bytes long and
    /// lists `free`. The catalog the slot names is the first thing it gives back.
    pub(crate) fn new(
        path: &Path,
        file: &'a dyn brew_io::File,
        size: u64,
        slot: Slot,
        free: Vec<free::Freed>,
    ) -> Result<Self> {
        let generation = slot
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("Cask file generation overflow"))?;
        let mut space = free::Space::new(path, size, free, generation);
        space.give(slot.offset, u64::from(slot.length), 0);
        Ok(Self { file, space, placed: Vec::new() })
    }

    /// Writes the catalog `encode` makes of the free list and publishes it as the generation after
    /// `slot`, with the same two syncs in the same order as [`Writer::finish`].
    pub(crate) fn publish(
        mut self,
        slot: Slot,
        encode: impl Fn(&[free::Freed]) -> Result<Vec<u8>>,
    ) -> Result<()> {
        let (offset, catalog) = placed_catalog(&mut self.space, encode)?;
        self.file.write_at(offset, &catalog)?;
        self.file.sync()?;
        let generation = slot
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("Cask file generation overflow"))?;
        let committed = Slot {
            offset,
            length: u32::try_from(catalog.len()).map_err(|_| invalid("catalog length overflow"))?,
            generation,
            hash: checksum(&catalog),
        };
        self.file.write_at(slot_offset(generation), &committed.bytes())?;
        self.file.sync()?;
        cut(self.file, self.space.end());
        Ok(())
    }
}

/// Encodes the catalog `encode` makes of the free list and finds it a place, see
/// [`free::Space::catalog`]. A catalog that took its place out of a run is encoded again, since the
/// list it holds changed.
pub(crate) fn placed_catalog(
    space: &mut free::Space,
    encode: impl Fn(&[free::Freed]) -> Result<Vec<u8>>,
) -> Result<(u64, Vec<u8>)> {
    let catalog = encode(&space.list())?;
    if catalog.len() > MAX_DIRECTORY {
        return Err(invalid("catalog exceeds the configured bound"));
    }
    let (offset, moved) = space.catalog(catalog.len() as u64)?;
    if !moved {
        return Ok((offset, catalog));
    }
    let again = encode(&space.list())?;
    if again.len() != catalog.len() {
        return Err(invalid("catalog changed length when it took its place"));
    }
    Ok((offset, again))
}

/// Cuts the file at `end` once a commit that left off the runs past it is published. The cut is
/// not part of the commit, so one that fails is not an error: the file is longer than it has to be,
/// and the bytes past `end` are on no list until a `VACUUM` writes the file again.
pub(crate) fn cut(file: &dyn brew_io::File, end: u64) {
    if file.len().is_ok_and(|len| len > end) {
        let _ = file.truncate(end);
    }
}

impl Sink for Out<'_> {
    fn put(&mut self, bytes: &[u8]) -> Result<u64> {
        let (offset, _) = self.space.take(bytes.len() as u64)?;
        self.file.write_at(offset, bytes)?;
        if !bytes.is_empty() {
            self.placed.push((offset, bytes.len() as u64));
        }
        Ok(offset)
    }

    fn give_gone(&mut self, entry: &Entry) {
        give_gone(self.file, &mut self.space, entry);
    }
}

/// Gives back the record of rows gone from the table of `entry` and the pages of updated rows it
/// names, which a commit that writes the record again or drops the table stops naming.
///
/// A record that does not read back gives back only itself, which leaks its pages and nothing
/// worse.
pub(crate) fn give_gone(file: &dyn brew_io::File, space: &mut free::Space, entry: &Entry) {
    let Some(page) = entry.gone else { return };
    if !space.committed(page.offset) {
        return;
    }
    let tag = free::tag(&entry.name);
    if entry.patched {
        let mut bytes = vec![0; page.length as usize];
        if read_at(file, page.offset, &mut bytes).is_ok()
            && checksum(&bytes) == page.hash
            && let Ok(pages) = free::patch_pages(&bytes)
        {
            for (offset, length) in pages {
                space.give(offset, length, tag);
            }
        }
    }
    space.give(page.offset, u64::from(page.length), tag);
}

/// Gives back what the committed entry of a table names when the next generation drops the entry:
/// its directory, its record of gone rows, and, unless the table is `kept` because its stripes go
/// on into the next generation, every run its directory says it owns.
///
/// A directory that does not read back gives back nothing it owns, which leaks those runs. So does
/// an entry this commit wrote itself, which no generation has named yet.
pub(crate) fn give_entry(
    file: &dyn brew_io::File,
    space: &mut free::Space,
    entry: &Entry,
    kept: bool,
    size: u64,
) {
    if !space.committed(entry.directory.offset) {
        return;
    }
    let tag = free::tag(&entry.name);
    give_gone(file, space, entry);
    if !kept && let Ok(owned) = owned_by(file, entry, size) {
        for (offset, length) in owned {
            space.give(offset, length, tag);
        }
    }
    space.give(entry.directory.offset, u64::from(entry.directory.length), tag);
}

/// The runs the directory of `entry` says its table owns.
pub(crate) fn owned_by<F: Positional + ?Sized>(
    file: &F,
    entry: &Entry,
    size: u64,
) -> Result<Vec<(u64, u64)>> {
    let mut directory = vec![0; entry.directory.length as usize];
    read_at(file, entry.directory.offset, &mut directory)?;
    if checksum(&directory) != entry.directory.hash {
        return Err(invalid(&format!("the directory of table {} does not checksum", entry.name)));
    }
    Ok(decode_directory(&directory, size)?.owned)
}

/// Writes one attachment's payload as extents and returns the entry that names it.
///
/// The split is by bytes, and the `first` of each extent is therefore a byte count. A section kind
/// whose extents should break on a row boundary instead will want to hand its extents over already
/// split; nothing needs that yet, and guessing at the shape of it now would be guessing.
pub(crate) fn write_section(
    sink: &mut dyn Sink,
    one: &section::Attachment<'_>,
    generation: u64,
    wide: bool,
) -> Result<Section> {
    // A payload of nothing is the exception, and it is not a special case so much as a different
    // reading of the same field: an entry with no bytes has no header to be longer than them, and
    // `header_bytes` is what the structure would have cost. See `Section::refused`.
    if !one.bytes.is_empty() && one.header_bytes as usize > one.bytes.len() {
        return Err(invalid("a section's header is longer than its payload"));
    }
    let mut extents = Vec::new();
    let mut first = 0_u64;
    let extent_size =
        if one.kind == *section::RUN_PROJECTION && one.flags == run_projection::RLE_PAGES {
            run_projection::RLE_PAGE_BYTES
        } else if one.kind == *section::SORTED_PROJECTION || one.kind == *section::RUN_PROJECTION {
            1 << 19
        } else if one.kind == *section::VALUE_ROWS {
            postings::EXTENT_BYTES.max(one.bytes.len().div_ceil(section::MAX_EXTENTS as usize))
        } else {
            section::MAX_EXTENT as usize
        };
    for chunk in one.bytes.chunks(extent_size) {
        let offset = sink.put(chunk)?;
        extents.push(section::Extent {
            offset,
            length: u32::try_from(chunk.len()).map_err(|_| invalid("extent length overflow"))?,
            hash: if wide { part_checksum(chunk) } else { checksum(chunk) },
            wide,
            first,
        });
        first += chunk.len() as u64;
    }
    let mut table = Vec::with_capacity(extents.len() * section::EXTENT_BYTES);
    section::encode_extents(&extents, &mut table)?;
    // A payload of nothing is a section of no extents and no extent table, and its `extent_page`
    // is zero rather than the end of the file. Section 3.7 wants that entry to exist: it is how a
    // relationship that did not fit the budget is recorded as not built rather than forgotten.
    let extent_page = if table.is_empty() { 0 } else { sink.put(&table)? };
    Ok(Section {
        kind: one.kind,
        id: one.id,
        generation,
        extents: u32::try_from(extents.len()).map_err(|_| invalid("too many extents"))?,
        extent_page,
        extent_bytes: u32::try_from(table.len()).map_err(|_| invalid("extent table overflow"))?,
        hash: checksum(&table),
        flags: one.flags,
        header_bytes: one.header_bytes,
    })
}
