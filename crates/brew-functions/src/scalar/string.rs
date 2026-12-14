//! String and pattern evaluation over the original native and dictionary layouts.
use crate::common::batch::{finish, over_valid};
use crate::common::shape::{first, identity, nulls_of, single};
use crate::common::{
    by_form,
    fallback::{self, Kernel},
};
use crate::scalar::prepare::{Hoisted, Recipe};
use crate::scalar::{normalize, regexp, similarity, split, text};
use brew_common::{Error, LogicalType, Result, Value};
use brew_vector::{Data, Form, StringColumn, Validity, Vector};
use memchr::memmem;
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
#[derive(Debug)]
pub enum Text<'a, A> {
    /// The bytes are in a column, and `at` says which of its values a row wants.
    Held { column: &'a StringColumn, at: A },
    /// The bytes are behind a reader, and the vector follows a row to them itself.
    Read(&'a Vector),
}

impl<'a> Text<'a, fn(usize) -> usize> {
    /// Reading through the vector, for the forms that keep no bytes of their own.
    ///
    /// `None` for anything that is not text, because a vector holding no `Data` need not be holding
    /// bytes either, and `Vector::try_bytes_at` answers `None` for every row of one of those rather
    /// than failing, which would turn a length into a plausible looking zero.
    ///
    /// The mapping is a function pointer that nothing ever calls, since the `Read` arm has no
    /// mapping. It is here so the enum has a type to be, and naming it once here beats a turbofish
    /// at the call.
    fn read(vector: &'a Vector) -> Option<Self> {
        matches!(vector.logical_type(), LogicalType::Varchar).then_some(Text::Read(vector))
    }
}

impl<A: Fn(usize) -> usize> Text<'_, A> {
    /// The bytes of the value at `index`, and nothing where there is no value.
    ///
    /// # Errors
    ///
    /// Whatever reading the value out of storage raises.
    fn bytes(&self, index: usize) -> Result<&[u8]> {
        match self {
            Text::Held { column, at } => Ok(column.bytes(at(index)).unwrap_or_default()),
            Text::Read(vector) => Ok(vector.try_bytes_at(index)?.unwrap_or_default()),
        }
    }

    /// The value at `index` as text, and nothing where it is not valid UTF-8.
    ///
    /// `StringColumn::get` answers nothing for that too, so a kernel reading through here writes
    /// what one reading through a held column writes.
    ///
    /// # Errors
    ///
    /// Whatever reading the value out of storage raises.
    fn get(&self, index: usize) -> Result<&str> {
        Ok(std::str::from_utf8(self.bytes(index)?).unwrap_or_default())
    }

    /// How many bytes the value at `index` has, without reading them where that can be avoided.
    ///
    /// A source that keeps its values end to end knows the length from the two offsets that say
    /// where the value starts and stops, and those are what it would read the value through anyway.
    /// On `Referer` that is the difference between `COUNT(STRLEN(Referer))` costing 0.28 seconds and
    /// 147 MB and `COUNT(LENGTH(Referer))` costing 1.11 and 3,213 MB, because the second one has to
    /// look at the bytes to count characters and the first one does not.
    ///
    /// # Errors
    ///
    /// Whatever reading the length out of storage raises.
    fn len(&self, index: usize) -> Result<usize> {
        match self {
            Text::Held { column, at } => Ok(column.bytes(at(index)).unwrap_or_default().len()),
            Text::Read(vector) => Ok(vector.try_bytes_len_at(index)?.unwrap_or_default()),
        }
    }
}

#[derive(Debug)]
pub struct Like {
    /// The pattern, already folded to lower case where `fold_case` is set.
    compiled: Pattern,
    /// Whether the match ignores case, which is the `*` in the spelling.
    fold_case: bool,
    /// Whether the answer is inverted, which is the `!` in the spelling.
    negated: bool,
    stable: OnceLock<StableLike>,
    /// The ranks a prefix covers in the last sorted dictionary asked about, with that dictionary.
    /// See [`Like::ranked`].
    ranked: Mutex<Option<(Arc<Vector>, usize, usize)>>,
}

// How many dictionary values one decision of the stable memo covers.
//
// It is what the Cask format puts in a payload block, so deciding a group reads one block of the
// dictionary and reads all of it, in the order it decodes to. A dictionary that groups its values
// some other way still gets the locality, since what this is really buying is a run of consecutive
// values rather than a scatter, and it is a whole number of words either way.
const LIKE_GROUP: usize = 1024;

// A `LIKE` answered once per distinct value, for a dictionary that outlives the chunk.
//
// The memo used to be a byte a value holding unknown, no or yes, and the row loop probed it at a
// random position once a row. On ClickBench `URL` that is a byte array of 18.3 million probed a
// hundred million times, and eighteen megabytes across a dozen threads does not stay in the last
// level cache, so the loop was paying a miss a row to answer a question it had already answered.
// The substring search was not the cost: the same query with a pattern that matches nothing, and
// the same query written as a prefix, both cost what `%google%` costs to the hundredth of a
// second.
//
// So the memo is two bits a value, one saying the value has been decided and one holding what was
// decided, which is 4.6 MB for `URL` against the eighteen a byte a value took. Both bits live in
// the same word of thirty two values, so the row loop reads one word and reads it once, and a
// reader that sees the decided bit is looking at the answer that was written with it.
//
// The memo also decides a whole group at a time rather than a value at a time. Deciding a group is
// a walk over 1,024 consecutive dictionary values, which is one payload block read in the order it
// decodes to rather than a scatter across a gigabyte of them.
//
// A group is only worth deciding whole where the chunk asking is a scan rather than what a
// selective filter left behind. A chunk of ten rows that happen to point at ten distant values has
// no use for the ten thousand values either side of them, so it decides the ten. The rule is the
// chunk holding fewer rows than a group and its undecided values being spread thin over the
// groups they fall in, which is a guess about intent and not a fact about the query. Both ways
// read a block once for the call, so a wrong guess costs searches and never kept memory.
//
// Two threads can decide the same value at the same time, or one a value and the other its group.
// They walk the same values with the same pattern and reach the same answer, so the race is
// benign: the group write and the single value write agree wherever they overlap, and neither can
// clear a bit the other set. Two threads never decide the same group at once, since the second
// waits for the first and then finds the group decided. A decision is one `fetch_or` carrying
// both bits, released by the thread that made it and acquired by the thread that skips the walk
// because of it.
#[derive(Debug)]
struct StableLike {
    dictionary: Arc<Vector>,
    /// Two bits a value, the low one of the pair saying the value was decided and the high one
    /// saying it matched, packed thirty two values to the word.
    state: Vec<AtomicU64>,
    /// Held by the thread deciding a group, one lock a group.
    deciding: Vec<Mutex<()>>,
}

// How much more than the values asked about a group walk may search before a sparse chunk decides
// only those values. A walk reads its values in order out of a block it decodes once and a visit
// sorts and looks each one up, so the walk gets some room.
const SPARSE_LIKE: usize = 8;

// How few of a group's values a sparse chunk can ask about before a pattern that is one run of
// bytes decides the whole group in place. On JOB 14b the titles `kind_id` and the year leave are
// about a hundred to a group, and copying each out to search them cost more than searching the
// group's block where it lies.
const CROWDED: usize = 16;

// The values the last sparse chunk on this thread copied out of a dictionary, laid end to end.
//
// `title LIKE '%murder%' OR title LIKE '%Murder%' OR title LIKE '%Mord%'` on JOB 14b asks each
// arm about the same few titles of a chunk, and every arm copied them out again, which was a third
// of the query. An arm asked about values the last one copied searches that copy instead, and
// decides all of them, which is more than it was asked but never wrong.
struct Gathered {
    dictionary: Weak<Vector>,
    once: bool,
    /// The values the copy was made for, in ascending order, where `visited` is in the order the
    /// source handed them over.
    asked: Vec<usize>,
    visited: Vec<usize>,
    joined: Vec<u8>,
    ends: Vec<usize>,
}

thread_local! {
    static GATHERED: RefCell<Option<Gathered>> = const { RefCell::new(None) };
}

// Whether every value of `wanted` is in `asked`, both in ascending order.
pub fn covers(asked: &[usize], wanted: &[usize]) -> bool {
    if wanted.len() > asked.len() {
        return false;
    }
    let mut at = 0;
    wanted.iter().all(|&code| {
        at += asked[at..].partition_point(|&seen| seen < code);
        asked.get(at) == Some(&code)
    })
}

// How many dictionary values one word of the memo holds, at two bits each.
const MEMO_VALUES: usize = 32;

// The low bit of every pair in a word, which is set for each value decided.
const DECIDED: u64 = 0x5555_5555_5555_5555;

impl StableLike {
    /// The word `code` lives in and how far into it the pair of bits sits.
    fn slot(code: usize) -> (usize, usize) {
        (code / MEMO_VALUES, code % MEMO_VALUES * 2)
    }

    /// Whether `code` matches, or `None` where nothing has decided it yet.
    ///
    /// One load for both bits, which is the whole point of packing them together: this runs once a
    /// row over a memo too big to stay in the last level cache, so a second array would be a second
    /// miss for a question the first one already answered.
    fn peek(&self, code: usize) -> Option<bool> {
        let (index, shift) = Self::slot(code);
        let word = self.state.get(index)?.load(Ordering::Acquire);
        ((word >> shift) & 1 == 1).then(|| (word >> (shift + 1)) & 1 == 1)
    }

    /// Decides every value of the group holding `code`, which reads one payload block in order.
    ///
    /// The walk goes through [`Vector::sweep_text`] rather than reading a value at a time, and that
    /// is the whole reason the group exists. A dictionary that reads out of a file decodes a block
    /// to answer for any value in it, and the reader that answers one value at a time has to keep
    /// every block it decoded, so a walk of the whole dictionary ends up holding the whole
    /// dictionary decoded: 4.2 GB for ClickBench `URL`, none of it read twice. A sweep hands the
    /// block over for the length of the call and drops it, so what is left behind is the two bits a
    /// value written here.
    ///
    /// The answers go into a buffer and are written a word at a time at the end rather than as they
    /// are decided, because a sweep may hand over less than a group at a time and the buffer is 256
    /// bytes. Nothing reads a bit before it is written, since a thread that finds the value
    /// undecided walks it itself.
    ///
    /// A thread landing on a group another is deciding waits for it rather than decoding the same
    /// block again. The lock is the group's own and covers no block, so nothing is kept past the
    /// call. Without it ClickBench q21 to q23 decoded six to twelve in a hundred blocks twice on
    /// eight threads, since the threads scan neighbouring parts that ask about the same groups.
    ///
    /// A small chunk whose values crowd into few groups walks the group too. Small chunks used to
    /// read the one value they asked about a value at a time, and on a filter that leaves a few
    /// rows a chunk that is every chunk of the query, so the blocks they kept added up to 237 MB of
    /// ClickBench q22. A small chunk spread thin goes to [`Self::decide_codes`] instead, which
    /// reads a block once for the call the way this does.
    fn decide_group(&self, code: usize, like: &Like, characters: &mut Vec<char>) -> Result<()> {
        let first = code / LIKE_GROUP * LIKE_GROUP;
        let last = (first + LIKE_GROUP).min(self.dictionary.len());
        // A thread that failed or panicked deciding the group left it undecided, so this one
        // decides it.
        let _deciding = self
            .deciding
            .get(first / LIKE_GROUP)
            .ok_or_else(|| Error::internal("a stable dictionary code is out of range"))?
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.decided(first, last) || self.ruled_out(first, last, like)? {
            return Ok(());
        }
        let mut bits = [0_u64; LIKE_GROUP / MEMO_VALUES];
        let mut at = first;
        // One search over the group's values laid end to end, for the reason on `like_joined`: a
        // name is fifteen bytes and starting a search costs more than running it over them.
        if let Some(joined_like) = Joined::of(like) {
            let mut held = vec![false; last - first];
            // A source that keeps its values laid end to end is searched where they lie, and only
            // one that does not has them copied into one buffer first.
            while at < last {
                let found = self.dictionary.sweep_text_runs(at, last, &mut |from, run, ends| {
                    joined_like.search(run, ends, &mut held[from - first..]);
                    Ok(())
                })?;
                let Some(stopped) = found else { break };
                if stopped <= at {
                    return Err(Error::internal("a dictionary sweep did not move"));
                }
                at = stopped;
            }
            let copied = at;
            let mut joined = Vec::new();
            let mut ends = Vec::with_capacity(last - at);
            while at < last {
                let stopped = self.dictionary.sweep_text(at, last, &mut |index, text: &[u8]| {
                    // A value the sweep passes over is an empty string, which matches nothing.
                    while ends.len() < index - copied {
                        ends.push(joined.len());
                    }
                    joined.extend_from_slice(text);
                    ends.push(joined.len());
                    Ok(())
                })?;
                if stopped <= at {
                    return Err(Error::internal("a dictionary sweep did not move"));
                }
                at = stopped;
            }
            joined_like.search(&joined, &ends, &mut held[copied - first..]);
            for (index, held) in held.into_iter().enumerate() {
                let (word, shift) = Self::slot(index);
                bits[word] |= (1 | u64::from(held != like.negated) << 1) << shift;
            }
            at = last;
        }
        while at < last {
            let stopped =
                self.dictionary.sweep_text(at, last, &mut |index: usize, text: &[u8]| {
                    let held = like.holds_loan(text, characters)?;
                    let (word, shift) = Self::slot(index - first);
                    bits[word] |= (1 | u64::from(held) << 1) << shift;
                    Ok(())
                })?;
            if stopped <= at {
                return Err(Error::internal("a dictionary sweep did not move"));
            }
            at = stopped;
        }
        for (step, word) in bits.iter().take((last - first).div_ceil(MEMO_VALUES)).enumerate() {
            self.word(first / MEMO_VALUES + step)?.fetch_or(*word, Ordering::Release);
        }
        Ok(())
    }

    /// Decides the values at `codes`, which rise and repeat nothing, and none of the values around
    /// them.
    ///
    /// This is for a chunk that a selective read left behind, such as the rows of `name` a join has
    /// already narrowed to 42 thousand of its 4 million. Their codes land about ten to a group, so
    /// deciding each group whole searches a hundred values for every one asked about, which on JOB
    /// 20b was 117 ms of a query whose other scans took 40. The values are read through
    /// [`Vector::visit_text`], which decodes each block once for the call and leaves keeping it to
    /// the source, so this does not bring back the per value reads that kept 237 MB of ClickBench
    /// q22 alive. A group the stored signature rules out is still decided whole, since that costs
    /// no decoding at all.
    fn decide_codes(&self, codes: &[u32], like: &Like, characters: &mut Vec<char>) -> Result<()> {
        // A pattern that is one run of bytes is searched for about what decoding the values costs,
        // so deciding a whole group it comes back to is at most one more read of its block, and no
        // block has to be kept for it. Any other pattern costs many decodes a value, which is what
        // JOB 20b above paid, so it decides only what it is asked and leaves keeping to the source.
        let once = !like.fold_case
            && matches!(
                like.compiled,
                Pattern::Exact(_) | Pattern::Prefix(_) | Pattern::Suffix(_) | Pattern::Contains(_)
            );
        let mut wanted = Vec::with_capacity(codes.len());
        let mut at = 0;
        while at < codes.len() {
            let first = codes[at] as usize / LIKE_GROUP * LIKE_GROUP;
            let upto =
                at + codes[at..].partition_point(|&code| (code as usize) < first + LIKE_GROUP);
            let last = (first + LIKE_GROUP).min(self.dictionary.len());
            if once && ((upto - at) * CROWDED >= LIKE_GROUP || self.touched(first, last)) {
                // A group a chunk asks about this many values of, or one an earlier chunk read
                // already, is searched where it lies, the way a scan's group is, rather than
                // copied out a value at a time.
                self.decide_group(first, like, characters)?;
            } else if !self.ruled_out(first, last, like)? {
                wanted.extend(codes[at..upto].iter().map(|&code| code as usize));
            }
            at = upto;
        }
        // The values are copied end to end and searched once, for the reason on `like_joined`.
        // Asking a value at a time started a search per title on JOB 14b, and starting them was a
        // third of the query.
        if let Some(joined_like) = Joined::of(like) {
            if wanted.is_empty() {
                return Ok(());
            }
            return GATHERED.with(|gathered| {
                let mut gathered = gathered.borrow_mut();
                let reused = gathered.as_ref().is_some_and(|gathered| {
                    Weak::ptr_eq(&gathered.dictionary, &Arc::downgrade(&self.dictionary))
                        && gathered.once == once
                        && covers(&gathered.asked, &wanted)
                });
                if !reused {
                    let (mut joined, mut ends) = (Vec::new(), Vec::with_capacity(wanted.len()));
                    let mut visited = Vec::with_capacity(wanted.len());
                    let mut gather = |at: usize, text: &[u8]| {
                        joined.extend_from_slice(text);
                        ends.push(joined.len());
                        visited.push(wanted[at]);
                        Ok(())
                    };
                    if once {
                        self.dictionary.visit_text_once(&wanted, &mut gather)?;
                    } else {
                        let codes = wanted.iter().map(|&code| code as u32).collect::<Vec<_>>();
                        self.dictionary.visit_text(&codes, &mut gather)?;
                    }
                    *gathered = Some(Gathered {
                        dictionary: Arc::downgrade(&self.dictionary),
                        once,
                        asked: wanted.clone(),
                        visited,
                        joined,
                        ends,
                    });
                }
                let Some(gathered) = gathered.as_ref() else {
                    return Err(Error::internal("the gathered values are missing"));
                };
                let mut held = vec![false; gathered.ends.len()];
                joined_like.search(&gathered.joined, &gathered.ends, &mut held);
                for (&code, held) in gathered.visited.iter().zip(held) {
                    let (index, shift) = Self::slot(code);
                    let pair = (1 | u64::from(held != like.negated) << 1) << shift;
                    self.word(index)?.fetch_or(pair, Ordering::Release);
                }
                Ok(())
            });
        }
        let mut decide = |at: usize, text: &[u8]| {
            let held = like.holds_loan(text, characters)?;
            let (index, shift) = Self::slot(wanted[at]);
            self.word(index)?.fetch_or((1 | u64::from(held) << 1) << shift, Ordering::Release);
            Ok(())
        };
        if once {
            self.dictionary.visit_text_once(&wanted, &mut decide)
        } else {
            let codes = wanted.iter().map(|&code| code as u32).collect::<Vec<_>>();
            self.dictionary.visit_text(&codes, &mut decide)
        }
    }

    /// Whether every value from `first` to `last` is decided already.
    fn decided(&self, first: usize, last: usize) -> bool {
        (first..last).step_by(MEMO_VALUES).all(|at| {
            let mask = DECIDED >> (64 - 2 * (last - at).min(MEMO_VALUES));
            self.state[at / MEMO_VALUES].load(Ordering::Acquire) & mask == mask
        })
    }

    /// Whether some value from `first` to `last` is decided already, which means an earlier chunk
    /// read this group's block for a few of its values.
    ///
    /// A group a cheap pattern is asked about a second time is decided whole, so that its block is
    /// read at most twice and no chunk after that reads it at all. Deciding only the values asked about each time read
    /// the same block again for every chunk that landed in it, and the source kept the block to
    /// make that cheap: on ClickBench q23 that was 86 MB of `Title` and `URL` held for a filter
    /// whose answers are two bits a value.
    ///
    /// The whole group is searched in its block rather than copied out first. Copying it cost JOB
    /// 14b 934 thousand titles a run to decide the 99 thousand its year and kind leave, since its
    /// chunks come back to the same groups, and the copy was most of the query.
    fn touched(&self, first: usize, last: usize) -> bool {
        self.state[first / MEMO_VALUES..last.div_ceil(MEMO_VALUES)]
            .iter()
            .any(|word| word.load(Ordering::Acquire) != 0)
    }

    /// Whether the stored signature proves no value from `first` to `last` holds the pattern, in
    /// which case the whole group is marked decided with the answer that proof gives, which is the
    /// negated one for `NOT LIKE`, without decoding its payload.
    ///
    /// Every piece of literal text in the pattern has to be somewhere in a value that matches, so
    /// one piece the signature rules out is enough. Asking only about `%abc%` left the pattern
    /// `'%Downey%Robert%'` of JOB 6d decoding all four million names to find the two it keeps.
    fn ruled_out(&self, first: usize, last: usize, like: &Like) -> Result<bool> {
        if like.fold_case {
            return Ok(false);
        }
        let pieces: Vec<&[u8]> = match &like.compiled {
            Pattern::Contains(finder) => vec![finder.needle()],
            Pattern::Segments(split) => {
                let ends = [split.prefix.as_bytes(), split.suffix.as_bytes()];
                split.middles.iter().map(memmem::Finder::needle).chain(ends).collect()
            }
            Pattern::Exact(text) | Pattern::Prefix(text) | Pattern::Suffix(text) => {
                vec![text.as_bytes()]
            }
            Pattern::General(_) => return Ok(false),
        };
        let mut absent = false;
        for piece in pieces.into_iter().filter(|piece| piece.len() >= 4) {
            if !self.dictionary.text_block_might_contain(first, piece)? {
                absent = true;
                break;
            }
        }
        if !absent {
            return Ok(false);
        }
        let word = if like.negated { u64::MAX } else { 0x5555_5555_5555_5555 };
        for step in 0..(last - first).div_ceil(MEMO_VALUES) {
            let remaining = (last - first - step * MEMO_VALUES).min(MEMO_VALUES);
            let mask =
                if remaining == MEMO_VALUES { u64::MAX } else { (1_u64 << (remaining * 2)) - 1 };
            self.word(first / MEMO_VALUES + step)?.fetch_or(word & mask, Ordering::Release);
        }
        Ok(true)
    }

    /// The word of the memo at `index`.
    fn word(&self, index: usize) -> Result<&AtomicU64> {
        self.state
            .get(index)
            .ok_or_else(|| Error::internal("a stable dictionary code is out of range"))
    }
}

impl Like {
    /// The call `name` spells against `spelling`, or `None` when the name is not a `LIKE`.
    pub(crate) fn of(name: &str, spelling: &str) -> Option<Self> {
        let (fold_case, negated) = match name {
            "~~" => (false, false),
            "!~~" => (false, true),
            "~~*" => (true, false),
            "!~~*" => (true, true),
            _ => return None,
        };
        // Folding the pattern here rather than per chunk is the same answer, because the loop folds
        // the text on both paths and a fold of a fold is a fold.
        let folded;
        let spelling = if fold_case {
            folded = spelling.to_lowercase();
            &folded
        } else {
            spelling
        };
        Some(Self {
            compiled: Pattern::compile(spelling),
            fold_case,
            negated,
            stable: OnceLock::new(),
            ranked: Mutex::new(None),
        })
    }

    /// The ranks of the values a prefix pattern holds in `dictionary`, from the first to one past
    /// the last, or `None` for any other pattern or a dictionary that does not know its order.
    ///
    /// The values that start with `abc` are the values from `abc` up to but not including `abd`,
    /// because the order is the byte order, so `LIKE 'abc%'` is two searches of the order and then
    /// a rank against two bounds a row. Asking the dictionary for the text of each row cost JOB 17a
    /// a lookup in a global dictionary of four million names per row of `name`. The two bounds are
    /// kept for the dictionary they were found in, which on a stored column is the same one for
    /// every part of the scan.
    fn ranked(&self, dictionary: &Arc<Vector>) -> Result<Option<(usize, usize)>> {
        let Pattern::Prefix(prefix) = &self.compiled else { return Ok(None) };
        if self.fold_case {
            return Ok(None);
        }
        let Some(ranks) = dictionary.ranks() else { return Ok(None) };
        if dictionary.code_ranks().is_none() {
            return Ok(None);
        }
        let mut held =
            self.ranked.lock().map_err(|_| Error::internal("a LIKE memo was poisoned"))?;
        if let Some((known, first, past)) = &*held
            && Arc::ptr_eq(known, dictionary)
        {
            return Ok(Some((*first, *past)));
        }
        let (first, _) = crate::common::peel::below(dictionary, ranks, prefix.as_bytes())?;
        let past = match successor(prefix.as_bytes()) {
            Some(next) => crate::common::peel::below(dictionary, ranks, &next)?.0,
            None => ranks,
        };
        *held = Some((Arc::clone(dictionary), first, past));
        Ok(Some((first, past)))
    }

    /// Whether the string at `position` matches, negation included.
    ///
    /// One place rather than one per loop, because the two loops below differ in what they walk and
    /// not in what they decide, and `characters` is the buffer the general walk reuses so that a
    /// chunk costs one allocation and not one per value.
    fn holds_at(&self, column: &StringColumn, position: usize, characters: &mut Vec<char>) -> bool {
        if !self.fold_case && !matches!(self.compiled, Pattern::General(_)) {
            let text = column.bytes(position).unwrap_or_default();
            return self.compiled.holds_bytes(text) != self.negated;
        }
        let text = column.get(position).unwrap_or_default();
        // `str::to_lowercase` and not a character by character fold, for the same reason the
        // `lower` kernel uses it: the two functions disagree about a final sigma, and the oracle
        // this is checked against calls the string one.
        let folded = if self.fold_case { Some(text.to_lowercase()) } else { None };
        let text = folded.as_deref().unwrap_or(text);
        self.compiled.holds(text, characters) != self.negated
    }

    fn holds_vector(
        &self,
        vector: &Vector,
        position: usize,
        characters: &mut Vec<char>,
    ) -> Result<bool> {
        if !self.fold_case && !matches!(self.compiled, Pattern::General(_)) {
            let text = vector.try_bytes_at(position)?.unwrap_or_default();
            return Ok(self.compiled.holds_bytes(text) != self.negated);
        }
        let text = vector.try_text_at(position)?.unwrap_or_default();
        let folded = if self.fold_case { Some(text.to_lowercase()) } else { None };
        let text = folded.as_deref().unwrap_or(text);
        Ok(self.compiled.holds(text, characters) != self.negated)
    }

    /// The same answer for a value already in hand rather than one to be read out of a vector.
    ///
    /// What a sweep hands over is bytes on loan, so this is [`Self::holds_vector`] with the read
    /// taken out of it, including the reason the two halves are there: a pattern that neither folds
    /// case nor needs characters never looks at whether the bytes are UTF-8, and the two that do
    /// raise the same conversion error reading a value out of a vector raises.
    fn holds_loan(&self, text: &[u8], characters: &mut Vec<char>) -> Result<bool> {
        if !self.fold_case && !matches!(self.compiled, Pattern::General(_)) {
            return Ok(self.compiled.holds_bytes(text) != self.negated);
        }
        let text = std::str::from_utf8(text)
            .map_err(|error| Error::conversion(format!("invalid UTF-8 in VARCHAR: {error}")))?;
        let folded = if self.fold_case { Some(text.to_lowercase()) } else { None };
        let text = folded.as_deref().unwrap_or(text);
        Ok(self.compiled.holds(text, characters) != self.negated)
    }
}

// The `LIKE` loop itself, once per form the text can arrive in.
//
// The mapping is a generic parameter for the reason spelled out on [`by_form`], which is that a
// function pointer here is an indirect call per row and this loop is one of the two or three that
// ClickBench spends real time in.
pub fn like_run<A: Fn(usize) -> usize>(
    column: &StringColumn,
    at: A,
    like: &Like,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let mut out = vec![false; rows];
    // A prefix is decided on the length and the first four bytes, which every view holds whether
    // the string is in it or in the arena, and only a row they agree with is read from the arena.
    // TPC-H q20 asks `p_name LIKE 'forest%'` of the two hundred thousand parts twice, and a call to
    // compare bytes for each of them was a fifth of the query. The four bytes are compared as one
    // number under a mask, because a slice of a length known only at run time is compared by a call
    // to `memcmp`, and that call was still made on every row.
    if let (false, Pattern::Prefix(prefix)) = (like.fold_case, &like.compiled) {
        let prefix = prefix.as_bytes();
        let views = column.views();
        let head = prefix.len().min(4);
        let (mut wanted, mut keep) = ([0u8; 4], [0u8; 4]);
        wanted[..head].copy_from_slice(&prefix[..head]);
        keep[..head].fill(u8::MAX);
        let (wanted, keep) = (u32::from_ne_bytes(wanted), u32::from_ne_bytes(keep));
        // With no null to skip the length and the first four bytes are one pass with no branch in
        // it, and the arena is read in a second pass only at the rows they agree with. The loop
        // below asked both of every row with the arena read between them, so a row was a call and
        // a few branches, and q20, which asks this of all 200,000 parts twice at SF1, spent about
        // forty instructions a row more than it does here.
        if matches!(base, Validity::AllValid) && !prefix.is_empty() {
            for (index, slot) in out.iter_mut().enumerate() {
                *slot = views.get(at(index)).is_some_and(|view| {
                    (view.len() >= prefix.len())
                        & (u32::from_ne_bytes(view.prefix()) & keep == wanted)
                });
            }
            if prefix.len() > 4 {
                for (index, slot) in out.iter_mut().enumerate() {
                    if *slot {
                        *slot =
                            column.bytes(at(index)).is_some_and(|text| text.starts_with(prefix));
                    }
                }
            }
            if like.negated {
                for slot in &mut out {
                    *slot = !*slot;
                }
            }
            return finish(returns, Data::Bool(out.into()), base);
        }
        let validity = over_valid(rows, base, |index| {
            let at = at(index);
            let held = views.get(at).is_some_and(|view| {
                view.len() >= prefix.len()
                    && u32::from_ne_bytes(view.prefix()) & keep == wanted
                    && (prefix.len() <= 4
                        || column.bytes(at).is_some_and(|text| text.starts_with(prefix)))
            }) || (prefix.is_empty() && views.get(at).is_none());
            out[index] = held != like.negated;
            Ok(())
        })?;
        return finish(returns, Data::Bool(out.into()), validity);
    }
    let mut characters: Vec<char> = Vec::new();
    let validity = over_valid(rows, base, |index| {
        out[index] = like.holds_at(column, at(index), &mut characters);
        Ok(())
    })?;
    finish(returns, Data::Bool(out.into()), validity)
}

// A substring `LIKE` over a chunk, found by one search over the chunk's strings laid end to end
// rather than by one search a string.
//
// A name in IMDb is fifteen bytes, and a search over fifteen bytes is nearly all the cost of
// starting one: `memmem` looks at the length, picks a strategy and sets up its vector registers
// before it reads a byte. JOB 6a asks `name LIKE '%Downey%Robert%'` of 4.2 million names and was
// paying that setup 4.2 million times, 700 ms of CPU, for two rows. Copying the chunk into one
// buffer costs a `memcpy` a string, and then the search runs at the speed it runs over a page of
// text, stopping only where the needle is.
//
// A match found this way can run across the end of one string into the next. That string has no
// match starting at or after the one found, since any such match would end later still, so the
// search goes on from the start of the next string either way, and a string with a match is not
// searched again. A pattern of several pieces searches for its longest middle piece and asks the
// whole pattern only of the strings that hold it.
//
// `None` is every pattern this does not speed up, which is anything with no middle piece to look
// for or that folds case, and those take the loop a string at a time.
pub fn like_joined<'a>(
    text: impl Fn(usize) -> Result<&'a [u8]>,
    like: &Like,
    base: &Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let Some(joined_like) = Joined::of(like) else { return Ok(None) };
    if matches!(base, Validity::AllInvalid) {
        return Ok(None);
    }
    // Sized once, because growing it as it went copied what was already joined every time it
    // doubled, and for the people a JOB 6d chunk names that was as much again as the join itself.
    let total = (0..rows).map(|index| text(index).map(<[u8]>::len)).sum::<Result<usize>>()?;
    let mut joined = Vec::with_capacity(total);
    let mut ends = Vec::with_capacity(rows);
    for index in 0..rows {
        joined.extend_from_slice(text(index)?);
        ends.push(joined.len());
    }
    let mut out = vec![false; rows];
    joined_like.search(&joined, &ends, &mut out);
    // A null row answers false underneath its null, which is what the loop a string at a time
    // leaves there, so the two give the same bytes and not only the same values.
    for (index, slot) in out.iter_mut().enumerate() {
        *slot =
            (*slot != like.negated) && !matches!(base, Validity::Mask(mask) if !mask.get(index));
    }
    finish(returns, Data::Bool(out.into()), base.clone().normalize(rows))
}

// [`like_joined`] for every value of a column whose strings already sit end to end in its arena,
// which is a page as a scan lays it out, so the search runs over the page and nothing is copied.
//
// The copy was most of what JOB 27a spent on `company_name.name LIKE '%Film%'`, a `memcpy` a name
// for 235 thousand names a pattern, where the search itself stops only at the names that match.
// The answer is a value of the column a row, for the caller to read at its rows, and it is only
// worth it where the rows read most of the column, as a filter that kept most of a chunk does.
// `None` for a pattern [`like_joined`] does not speed up, for a column laid out any other way and
// for one whose rows are a few of its values.
pub fn like_laid(
    column: &StringColumn,
    like: &Like,
    base: &Validity,
    rows: usize,
) -> Option<Vec<bool>> {
    if matches!(base, Validity::AllInvalid) || rows * 2 < column.len() {
        return None;
    }
    let joined = Joined::of(like)?;
    let mut ends = Vec::new();
    let run = column.laid_end_to_end(&mut ends)?;
    let mut hits = vec![false; ends.len()];
    joined.search(run, &ends, &mut hits);
    Some(hits)
}

// The answer of [`like_laid`] at each of `rows` rows, row `index` reading value `at(index)`.
//
// A null row answers false underneath its null, as [`like_joined`] leaves it.
pub fn like_answered(
    hits: &[bool],
    at: impl Fn(usize) -> usize,
    like: &Like,
    base: &Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let out: Vec<bool> = (0..rows)
        .map(|index| {
            (hits[at(index)] != like.negated)
                && !matches!(base, Validity::Mask(mask) if !mask.get(index))
        })
        .collect();
    finish(returns, Data::Bool(out.into()), base.clone().normalize(rows))
}

// The search [`like_joined`] runs, for a pattern it speeds up.
struct Joined<'a> {
    finder: &'a memmem::Finder<'static>,
    split: Option<&'a Split>,
}

impl<'a> Joined<'a> {
    fn of(like: &'a Like) -> Option<Self> {
        if like.fold_case {
            return None;
        }
        let (finder, split) = match &like.compiled {
            Pattern::Contains(finder) => (&**finder, None),
            Pattern::Segments(split) => {
                let longest = split.middles.iter().max_by_key(|finder| finder.needle().len())?;
                (longest, Some(&**split))
            }
            _ => return None,
        };
        (!finder.needle().is_empty()).then_some(Self { finder, split })
    }

    /// Sets `out[row]` for each string of `joined` that matches, where string `row` ends at
    /// `ends[row]` and starts where the one before it ends, leaving the rest alone.
    fn search(&self, joined: &[u8], ends: &[usize], out: &mut [bool]) {
        let needle = self.finder.needle().len();
        let (mut from, mut row) = (0, 0);
        while row < ends.len()
            && let Some(found) = joined.get(from..).and_then(|rest| self.finder.find(rest))
        {
            let at = from + found;
            while ends[row] <= at {
                row += 1;
            }
            if at + needle <= ends[row] {
                let start = if row == 0 { 0 } else { ends[row - 1] };
                out[row] = self.split.is_none_or(|split| split.holds(&joined[start..ends[row]]));
            }
            from = ends[row];
            row += 1;
        }
    }
}

pub fn like_vector_run(
    values: &Vector,
    codes: &[u32],
    like: &Like,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    // A chunk of a column like `movie_companies.note` points at a few hundred values over thousands
    // of rows, and copying each row's string to search it was a third of JOB 19a. When the codes
    // repeat, the search runs once per distinct code and the rows take the answer of theirs.
    let mut distinct = codes.get(..rows).map(<[u32]>::to_vec).unwrap_or_default();
    distinct.sort_unstable();
    distinct.dedup();
    if !distinct.is_empty() && distinct.len() * 2 <= rows {
        let answered = like_codes(
            values,
            &distinct,
            like,
            Validity::AllValid,
            distinct.len(),
            &LogicalType::Boolean,
        )?;
        let Some(answered) = answered else { return Ok(None) };
        let held: Vec<bool> =
            (0..distinct.len()).map(|at| answered.value_at(at) == Value::Boolean(true)).collect();
        let mut out = vec![false; rows];
        let validity = over_valid(rows, base, |index| {
            let at = distinct
                .binary_search(&codes[index])
                .map_err(|_| Error::internal("a code is missing from its own distinct list"))?;
            out[index] = held[at];
            Ok(())
        })?;
        return finish(returns, Data::Bool(out.into()), validity);
    }
    like_codes(values, codes, like, base, rows, returns)
}

// [`like_vector_run`] a row at a time, with no look at whether the codes repeat.
pub fn like_codes(
    values: &Vector,
    codes: &[u32],
    like: &Like,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let text = |index: usize| Ok(values.try_bytes_at(codes[index] as usize)?.unwrap_or_default());
    if let Some(done) = like_joined(text, like, &base, rows, returns)? {
        return Ok(Some(done));
    }
    let mut out = vec![false; rows];
    let mut characters = Vec::new();
    let validity = over_valid(rows, base, |index| {
        out[index] = like.holds_vector(values, codes[index] as usize, &mut characters)?;
        Ok(())
    })?;
    finish(returns, Data::Bool(out.into()), validity)
}

// The smallest byte string past every string that starts with `prefix`, or `None` when there is
// none, which is a prefix of nothing but `0xFF` bytes.
pub fn successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut next = prefix.to_vec();
    while let Some(last) = next.pop() {
        if last < u8::MAX {
            next.push(last + 1);
            return Some(next);
        }
    }
    None
}

// A prefix `LIKE` over a sorted dictionary, a rank against two bounds a row. See [`Like::ranked`].
pub fn like_ranked(
    dictionary: &Vector,
    codes: &[u32],
    (first, past): (usize, usize),
    negated: bool,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let Some(order) = dictionary.code_ranks() else { return Ok(None) };
    if codes.len() < rows {
        return Ok(None);
    }
    let mut out = vec![false; rows];
    // row at a time: two loads and a compare, with the null rows' answers thrown away by `base`.
    for (slot, &code) in out.iter_mut().zip(&codes[..rows]) {
        let rank = *order
            .get(code as usize)
            .ok_or_else(|| Error::internal("a ranked code is past the end of its dictionary"))?;
        *slot = (first <= rank as usize && (rank as usize) < past) != negated;
    }
    finish(returns, Data::Bool(out.into()), base)
}

pub fn like_stable(
    dictionary: &Arc<Vector>,
    codes: &[u32],
    like: &Like,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let cache = like.stable.get_or_init(|| {
        let words = dictionary.len().div_ceil(MEMO_VALUES);
        StableLike {
            dictionary: Arc::clone(dictionary),
            state: (0..words).map(|_| AtomicU64::new(0)).collect(),
            deciding: (0..dictionary.len().div_ceil(LIKE_GROUP)).map(|_| Mutex::new(())).collect(),
        }
    });
    if !Arc::ptr_eq(&cache.dictionary, dictionary) {
        return like_vector_run(dictionary, codes, like, base, rows, returns);
    }
    // One pass answers every row the memo has decided and notes the ones it has not, and only
    // those are decided and filled in after. The answer is one load and a test a row, and the load
    // is a miss into a memo of a few hundred kilobytes, so it is done once a row. The pass used to
    // be tried as a loop with nothing in it that could stop it, and any row it found undecided sent
    // the whole chunk round again through a loop that looked every row up a second time. On
    // ClickBench `URL` that was nearly every chunk: the dictionary is in the order values were first
    // seen, so a scan keeps meeting values of groups nobody has decided yet, and q21 spent a quarter
    // of its time looking rows up.
    let Some(codes) = codes.get(..rows) else {
        return Err(Error::internal("a stable dictionary chunk has fewer codes than rows"));
    };
    if matches!(base, Validity::AllInvalid) && rows > 0 {
        return finish(returns, Data::Bool(vec![false; rows].into()), base.normalize(rows));
    }
    let pair = |code: u32| {
        let (index, shift) = StableLike::slot(code as usize);
        cache.state.get(index).map_or(0, |word| word.load(Ordering::Acquire)) >> shift
    };
    let mut out = vec![false; rows];
    let mut pending = Vec::new();
    for (index, (slot, &code)) in out.iter_mut().zip(codes).enumerate() {
        let pair = pair(code);
        *slot = pair & 3 == 3;
        if pair & 1 == 0 {
            pending.push(index);
        }
    }
    // A null row's code is whatever the column left there, so it is not asked about.
    if let Validity::Mask(mask) = &base {
        pending.retain(|&index| mask.get(index));
    }
    let mut characters = Vec::new();
    // A chunk of fewer rows than a group is what a selective read left behind, so its values are
    // decided on their own when they are spread too thin over their groups for a group walk to pay.
    if rows < LIKE_GROUP && !pending.is_empty() {
        let mut wanted: Vec<u32> = pending.iter().map(|&index| codes[index]).collect();
        wanted.sort_unstable();
        wanted.dedup();
        let groups = 1 + wanted
            .windows(2)
            .filter(|pair| pair[0] as usize / LIKE_GROUP != pair[1] as usize / LIKE_GROUP)
            .count();
        if wanted.len() * SPARSE_LIKE < groups * LIKE_GROUP {
            cache.decide_codes(&wanted, like, &mut characters)?;
        }
    }
    for index in pending {
        let code = codes[index] as usize;
        out[index] = match cache.peek(code) {
            Some(held) => held,
            None => {
                cache.decide_group(code, like, &mut characters)?;
                cache
                    .peek(code)
                    .ok_or_else(|| Error::internal("a stable dictionary code is out of range"))?
            }
        };
    }
    let validity = if rows == 0 { Validity::AllValid } else { base.normalize(rows) };
    finish(returns, Data::Bool(out.into()), validity)
}

// The same loop over a dictionary, answering once per distinct value instead of once per row.
//
// A substring search is the most expensive thing any of these kernels does per value, and a
// dictionary is a promise that the same value turns up again. ClickBench reads `URL` and `Title`
// against a dictionary of a few tens of thousands over chunks of a million, so this is the same
// answer for a fraction of the searches, and it is the difference between a filter that is linear
// in rows and one that is linear in distinct values.
//
// The caller only sends a chunk here when the dictionary is smaller than the chunk, because a
// dictionary with more entries than the rows that point at it would have this searching values
// nobody asked about.
pub fn like_over(
    column: &StringColumn,
    codes: &[u32],
    like: &Like,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let mut characters: Vec<char> = Vec::new();
    let answer: Vec<bool> =
        (0..column.len()).map(|value| like.holds_at(column, value, &mut characters)).collect();
    let mut out = vec![false; rows];
    let validity = over_valid(rows, base, |index| {
        // Every code is inside the dictionary for the reason the caller gives, so this indexes a
        // vector built to the dictionary's length without a bound of its own.
        out[index] = answer[codes[index] as usize];
        Ok(())
    })?;
    finish(returns, Data::Bool(out.into()), validity)
}

// A `LIKE` pattern, after the shape of it has been looked at once.
//
// The four literal shapes are the ones that appear in queries people actually write, and each of
// them answers on bytes without decoding a character, which is correct because UTF-8 is self
// synchronizing and a byte substring of a valid string is therefore a character substring of it.
// Everything else keeps the backtracking walk.
#[derive(Debug)]
enum Pattern {
    /// No wildcard at all, so `LIKE` is `=`.
    Exact(String),
    /// `abc%`.
    Prefix(String),
    /// `%abc`.
    Suffix(String),
    /// `%abc%`, which is the one ClickBench spends its time in.
    ///
    /// The searcher is built here and not at the row, because `memmem::find` builds one out of the
    /// needle before it looks at the haystack: it picks the two rarest bytes and works out the
    /// stride from them. That is a few hundred instructions, which is more than searching a URL
    /// with a searcher that already exists, and a scan was paying it once a row.
    ///
    /// Boxed because a `Finder` is 288 bytes on x86_64, where it carries the packed pair prefilter,
    /// and every other arm of this is a `String`. Without the box the enum is 288 bytes wherever it
    /// is held, including inside the prepared expression tree, and one allocation per `LIKE` in a
    /// query is the cheaper of the two. It is 24 bytes on aarch64, which is why this only shows up
    /// when the build is on a Linux machine.
    Contains(Box<memmem::Finder<'static>>),
    /// Literal text with `%` between the pieces and no `_` anywhere, such as `%a%b%` or `a%b%c`.
    ///
    /// This is the shape the four above are the short cases of, and it covers the rest of them:
    /// `o_comment NOT LIKE '%special%requests%'` in TPC-H q13, and every `LIKE 'a%b%'` somebody
    /// writes to mean two things in order.
    ///
    /// Boxed for the reason [`Self::Contains`] is boxed, since it holds finders of its own.
    Segments(Box<Split>),
    /// Anything else, walked with one backtracking point.
    General(Vec<char>),
}

// A `LIKE` pattern cut at its `%` signs.
//
// The first piece is anchored at the start of the text and the last at the end, and the pieces
// between them are looked for in order in what is left over. The two ends may be empty, which is
// what a pattern starting or ending with `%` gives, and then that end is not anchored at all.
#[derive(Debug)]
struct Split {
    prefix: String,
    suffix: String,
    middles: Vec<memmem::Finder<'static>>,
}

impl Split {
    /// Whether the text matches, on bytes and without backtracking.
    ///
    /// Taking the leftmost occurrence of each middle piece is the right answer and not a guess.
    /// The pieces are separated by `%`, which stands for any run at all, so a match that puts a
    /// piece later can always be rewritten to put it earlier without disturbing the pieces before
    /// it, and leaving the most text over for the pieces after it can only help them. That is the
    /// whole of why this does not need the backtracking point [`like`] keeps: a `_` would break the
    /// argument, because then the run between two pieces has a length to satisfy, which is why
    /// [`Pattern::compile`] only builds this for a spelling with no `_` in it.
    ///
    /// Bytes rather than characters for the reason given on [`Pattern`]: a byte substring of valid
    /// UTF-8 found in valid UTF-8 starts and ends on a character boundary, because the leading byte
    /// of a sequence cannot appear inside another one.
    fn holds(&self, text: &[u8]) -> bool {
        if !text.starts_with(self.prefix.as_bytes()) || !text.ends_with(self.suffix.as_bytes()) {
            return false;
        }
        // The two ends are matched against the same text and may have found the same bytes, which
        // the pattern does not allow: there is a `%` between them and so they sit side by side at
        // the closest. A text shorter than the two of them together is the case where they did.
        let Some(end) = text.len().checked_sub(self.suffix.len()) else {
            return false;
        };
        if self.prefix.len() > end {
            return false;
        }
        let mut rest = &text[self.prefix.len()..end];
        for finder in &self.middles {
            let Some(at) = finder.find(rest) else {
                return false;
            };
            rest = &rest[at + finder.needle().len()..];
        }
        true
    }
}

impl Pattern {
    fn compile(spelling: &str) -> Self {
        let plain = |text: &str| !text.contains('%') && !text.contains('_');
        if plain(spelling) {
            return Self::Exact(spelling.to_owned());
        }
        if let Some(inner) = spelling.strip_prefix('%').and_then(|rest| rest.strip_suffix('%'))
            && plain(inner)
        {
            return Self::Contains(Box::new(memmem::Finder::new(inner).into_owned()));
        }
        if let Some(rest) = spelling.strip_prefix('%')
            && plain(rest)
        {
            return Self::Suffix(rest.to_owned());
        }
        if let Some(head) = spelling.strip_suffix('%')
            && plain(head)
        {
            return Self::Prefix(head.to_owned());
        }
        // Everything left that has no `_` in it is literal text with `%` between the pieces, since
        // the four shapes above are the cases of that with one piece or two. A spelling with no `%`
        // either went to `Exact` already.
        if !spelling.contains('_') {
            let mut pieces: Vec<&str> = spelling.split('%').collect();
            if pieces.len() >= 2 {
                let suffix = pieces.pop().unwrap_or_default().to_owned();
                let prefix = pieces.remove(0).to_owned();
                // An empty piece is what two `%` in a row give, and two in a row mean what one
                // means, so dropping it is the same pattern with one fewer search per row.
                let middles = pieces
                    .into_iter()
                    .filter(|piece| !piece.is_empty())
                    .map(|piece| memmem::Finder::new(piece).into_owned())
                    .collect();
                return Self::Segments(Box::new(Split { prefix, suffix, middles }));
            }
        }
        Self::General(spelling.chars().collect())
    }

    /// Whether the pattern matches, reusing `characters` as the buffer the general walk needs so
    /// that a vector costs one allocation rather than one per row.
    fn holds(&self, text: &str, characters: &mut Vec<char>) -> bool {
        match self {
            Self::Exact(against) => text == against,
            Self::Prefix(against) => text.starts_with(against.as_str()),
            Self::Suffix(against) => text.ends_with(against.as_str()),
            Self::Contains(finder) => finder.find(text.as_bytes()).is_some(),
            Self::Segments(split) => split.holds(text.as_bytes()),
            Self::General(against) => {
                characters.clear();
                characters.extend(text.chars());
                like(characters, against)
            }
        }
    }

    fn holds_bytes(&self, text: &[u8]) -> bool {
        match self {
            Self::Exact(against) => text == against.as_bytes(),
            Self::Prefix(against) => text.starts_with(against.as_bytes()),
            Self::Suffix(against) => text.ends_with(against.as_bytes()),
            Self::Contains(finder) => finder.find(text).is_some(),
            Self::Segments(split) => split.holds(text),
            Self::General(_) => false,
        }
    }
}

pub fn hoist(name: &str, literals: &[Option<Value>]) -> Option<Hoisted> {
    if regexp::is_regexp(name) {
        return regexp::hoist(name, literals).map(|call| Hoisted::Regexp(Box::new(call)));
    }
    if crate::scalar::pg_regexp::is_pg_regexp(name) {
        return crate::scalar::pg_regexp::hoist(name, literals)
            .map(|call| Hoisted::PgRegexp(Box::new(call)));
    }
    let [_, Some(Value::Varchar(spelling))] = literals else {
        return None;
    };
    Like::of(name, spelling).map(Hoisted::Like)
}

pub fn read_text(
    name: &str,
    arg: &Vector,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    match Text::read(arg) {
        Some(text) => text_of(name, &text, base, rows, returns),
        None => Ok(None),
    }
}

pub fn text_of<A: Fn(usize) -> usize>(
    name: &str,
    text: &Text<'_, A>,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    match name {
        "length" => length_of(text, base, rows, returns),
        "strlen" => bytes_of(text, base, rows, returns),
        "lower" | "upper" => fold_of(name, text, base, rows, returns),
        "nfc_normalize" | "strip_accents" => normalized_of(name, text, base, rows, returns),
        _ => Ok(None),
    }
}

pub fn substring_of<V: AsRef<Vector>>(
    args: &[V],
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    cut_of(args, returns, rows, false)
}

pub fn cut_of<V: AsRef<Vector>>(
    args: &[V],
    returns: &LogicalType,
    rows: usize,
    postgres: bool,
) -> Result<Option<Vector>> {
    let (held, start, length) = match args {
        [held, start] => (held.as_ref(), start.as_ref(), None),
        [held, start, length] => (held.as_ref(), start.as_ref(), Some(length.as_ref())),
        _ => return Ok(None),
    };
    if returns != &LogicalType::Varchar {
        return Ok(None);
    }
    let fixed = |arg: &Vector| -> Result<Option<i128>> {
        if arg.form() != Form::Constant || arg.is_null_at(0) {
            return Ok(None);
        }
        text::whole(&arg.try_value_at(0)?).map(Some)
    };
    let Some(start) = fixed(start)? else {
        return Ok(None);
    };
    let length = match length {
        Some(length) => match fixed(length)? {
            Some(length) => Some(length),
            None => return Ok(None),
        },
        None => None,
    };
    // A negative length is an error on the first row that is not null, which the row at a time
    // path finds.
    let (start, length) = match postgres {
        true => match text::pg_span(start, length) {
            Ok(span) => span,
            Err(_) => return Ok(None),
        },
        false => (start, length),
    };
    let base = nulls_of(held);
    let text = match held.form() {
        Form::Flat => match held.data() {
            Some(Data::Varlen(column)) => {
                return cut_each(&Text::Held { column, at: identity }, start, length, base, rows);
            }
            _ => return Ok(None),
        },
        Form::Dictionary | Form::Rle => match held.positions() {
            Some((codes, values)) if codes.len() >= rows => match values.data() {
                Some(Data::Varlen(column)) => {
                    let at = move |index: usize| codes[index] as usize;
                    return cut_each(&Text::Held { column, at }, start, length, base, rows);
                }
                _ => Text::read(held),
            },
            _ => None,
        },
        Form::StringView => Text::read(held),
        _ => None,
    };
    match text {
        Some(text) => cut_each(&text, start, length, base, rows),
        None => Ok(None),
    }
}

pub fn end_of<V: AsRef<Vector>>(
    name: &str,
    args: &[V],
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    let [held, count] = args else {
        return Ok(None);
    };
    let count = count.as_ref();
    if count.form() != Form::Constant || count.is_null_at(0) {
        return Ok(None);
    }
    let count = text::whole(&count.try_value_at(0)?)?;
    let whole = |at: i128| -> Option<Vector> {
        let at = i64::try_from(at).ok()?;
        Some(Vector::constant(LogicalType::BigInt, Value::BigInt(at), rows))
    };
    let held = held.as_ref();
    match (name, count) {
        ("left", 0..) => match (whole(1), whole(count)) {
            (Some(start), Some(length)) => substring_of(&[held, &start, &length], returns, rows),
            _ => Ok(None),
        },
        ("right", 1..) => match whole(-count) {
            Some(start) => substring_of(&[held, &start], returns, rows),
            None => Ok(None),
        },
        _ => Ok(None),
    }
}

pub fn cut_each<A: Fn(usize) -> usize>(
    text: &Text<'_, A>,
    start: i128,
    length: Option<i128>,
    base: Validity,
    rows: usize,
) -> Result<Option<Vector>> {
    // Nested rather than a let chain, because the minimum supported Rust version is 1.85.
    if let Some(length) = length
        && start >= 1
        && length >= 0
    {
        let skip = usize::try_from(start - 1).unwrap_or(usize::MAX);
        let take = usize::try_from(length).unwrap_or(usize::MAX);
        if let Text::Read(vector) = text {
            let visited = visited_bytes(vector, &base, rows, |value, into| {
                into.extend_from_slice(text::cut_forward(value, skip, take));
            })?;
            if let Some(out) = visited {
                return finish(&LogicalType::Varchar, Data::Varlen(out), base.normalize(rows));
            }
        }
        let out = try_each_string(rows, &base, |index, into| {
            into.push_bytes(text::cut_forward(text.bytes(index)?, skip, take));
            Ok(())
        })?;
        return finish(&LogicalType::Varchar, Data::Varlen(out), base.normalize(rows));
    }
    if let Text::Read(vector) = text {
        let visited = visited_strings(vector, &base, rows, |value, into| {
            into.push_str(text::cut(value, start, length));
        })?;
        if let Some(out) = visited {
            return finish(&LogicalType::Varchar, Data::Varlen(out), base.normalize(rows));
        }
    }
    let out = try_each_string(rows, &base, |index, into| {
        into.push(text::cut(text.get(index)?, start, length));
        Ok(())
    })?;
    finish(&LogicalType::Varchar, Data::Varlen(out), base.normalize(rows))
}

pub fn length_of<A: Fn(usize) -> usize>(
    text: &Text<'_, A>,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    if returns != &LogicalType::BigInt {
        return Ok(None);
    }
    // A stored column answers the whole vector in one call where it can, the way `strlen` does in
    // `bytes_of`. That matters more here than there: reading the bytes a row at a time makes a
    // stored dictionary decode each block a row lands in and keep it for as long as the table is
    // open, so a scan of `length` over a whole column held every distinct value of it decoded, 13.9
    // GB for seven string columns of ClickBench. The source keeps the counts instead. Unlike
    // `strlen` this takes a vector with nulls too, since a column with one null in every vector
    // would otherwise be read the way that kept the blocks.
    let mut out = Vec::new();
    let whole = match text {
        Text::Read(vector) if !matches!(base, Validity::AllInvalid) => {
            vector.try_chars_lens(&mut out)?
        }
        _ => false,
    };
    if whole && out.len() == rows {
        // A null row was counted along with the others, out of whatever its slot points at. The
        // row at a time loop below leaves zero under a null, so this does too.
        if let Validity::Mask(mask) = &base {
            for (index, len) in out.iter_mut().enumerate() {
                if !mask.get(index) {
                    *len = 0;
                }
            }
        }
        let validity = if rows == 0 { Validity::AllValid } else { base.normalize(rows) };
        return finish(returns, Data::Int64(out.into()), validity);
    }
    out.clear();
    out.resize(rows, 0);
    let validity = over_valid(rows, base, |index| {
        let bytes = text.bytes(index)?;
        // A character in UTF-8 is one lead byte and some continuation bytes, and a continuation
        // byte is the ones matching `0b10xx_xxxx`. Counting the bytes that are not continuations is
        // the same number `chars().count()` reaches and it never decodes anything.
        let characters = bytes.iter().filter(|byte| (**byte as i8) >= -0x40).count();
        out[index] = i64::try_from(characters).unwrap_or(i64::MAX);
        Ok(())
    })?;
    finish(returns, Data::Int64(out.into()), validity)
}

pub fn bytes_of<A: Fn(usize) -> usize>(
    text: &Text<'_, A>,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    if returns != &LogicalType::BigInt {
        return Ok(None);
    }
    let mut out = Vec::new();
    // A stored column answers the whole vector in one call where it can, which on ClickBench 28 is
    // the difference between a length costing a load and costing four calls. A vector with no nulls
    // has the argument's mask as its answer's, so there is nothing left to do after it. The lengths
    // are appended, so the buffer is not zeroed first for every slot of it to be written over.
    let whole = match text {
        Text::Read(vector) if matches!(base, Validity::AllValid) => {
            vector.try_bytes_lens(&mut out)?
        }
        _ => false,
    };
    if whole {
        return finish(returns, Data::Int64(out.into()), Validity::AllValid);
    }
    out.clear();
    out.resize(rows, 0);
    let validity = over_valid(rows, base, |index| {
        out[index] = i64::try_from(text.len(index)?).unwrap_or(i64::MAX);
        Ok(())
    })?;
    finish(returns, Data::Int64(out.into()), validity)
}

pub fn fold_of<A: Fn(usize) -> usize>(
    name: &str,
    text: &Text<'_, A>,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    if returns != &LogicalType::Varchar {
        return Ok(None);
    }
    let lowering = name == "lower";
    if let Text::Read(vector) = text {
        let visited = visited_strings(vector, &base, rows, |value, into| {
            // The same string functions as the loop below, for the reason given there.
            into.push_str(&if lowering { value.to_lowercase() } else { value.to_uppercase() });
        })?;
        if let Some(out) = visited {
            return finish(returns, Data::Varlen(out), base.normalize(rows));
        }
    }
    let out = try_each_string(rows, &base, |index, into| {
        let value = text.get(index)?;
        // `str::to_lowercase` rather than folding the characters into a buffer that is reused
        // across the vector, which would save the allocation. It is not the same function: the
        // string form knows that a final sigma lowercases to a different letter than a medial one
        // does, and the character form cannot know that. A saved allocation is not worth being
        // wrong about Greek. What the vectorized path removes here is the `Value` clone, the second
        // `to_string` and the packing pass, which was three allocations of the four.
        let folded = if lowering { value.to_lowercase() } else { value.to_uppercase() };
        into.push(&folded);
        Ok(())
    })?;
    finish(returns, Data::Varlen(out), base.normalize(rows))
}

pub fn normalized_of<A: Fn(usize) -> usize>(
    name: &str,
    text: &Text<'_, A>,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    if returns != &LogicalType::Varchar {
        return Ok(None);
    }
    let map = if name == "nfc_normalize" { normalize::nfc } else { normalize::strip_accents };
    if let Text::Read(vector) = text {
        let visited =
            visited_strings(vector, &base, rows, |value, into| into.push_str(&map(value)))?;
        if let Some(out) = visited {
            return finish(returns, Data::Varlen(out), base.normalize(rows));
        }
    }
    let out = try_each_string(rows, &base, |index, into| {
        into.push(&map(text.get(index)?));
        Ok(())
    })?;
    finish(returns, Data::Varlen(out), base.normalize(rows))
}

pub fn each_string(
    rows: usize,
    base: &Validity,
    mut body: impl FnMut(usize, &mut StringColumn),
) -> StringColumn {
    let mut out = StringColumn::with_capacity(rows);
    for index in 0..rows {
        if base.is_valid(index) {
            body(index, &mut out);
        } else {
            out.push("");
        }
    }
    out
}

pub fn try_each_string(
    rows: usize,
    base: &Validity,
    mut body: impl FnMut(usize, &mut StringColumn) -> Result<()>,
) -> Result<StringColumn> {
    let mut out = StringColumn::with_capacity(rows);
    for index in 0..rows {
        if base.is_valid(index) {
            body(index, &mut out)?;
        } else {
            out.push("");
        }
    }
    Ok(out)
}

pub fn visited_strings(
    vector: &Vector,
    base: &Validity,
    rows: usize,
    mut each: impl FnMut(&str, &mut String),
) -> Result<Option<StringColumn>> {
    if vector.len() != rows {
        return Ok(None);
    }
    let mut answers = String::new();
    let mut spans = vec![(0, 0); rows];
    let visited = vector.try_visit_text(&mut |row, bytes| {
        let from = answers.len();
        each(std::str::from_utf8(bytes).unwrap_or_default(), &mut answers);
        if let Some(span) = spans.get_mut(row) {
            *span = (from, answers.len());
        }
        Ok(())
    })?;
    if !visited {
        return Ok(None);
    }
    Ok(Some(each_string(rows, base, |row, into| {
        let (from, to) = spans[row];
        into.push(&answers[from..to]);
    })))
}

pub fn visited_bytes(
    vector: &Vector,
    base: &Validity,
    rows: usize,
    mut each: impl FnMut(&[u8], &mut Vec<u8>),
) -> Result<Option<StringColumn>> {
    if vector.len() != rows {
        return Ok(None);
    }
    let mut answers = Vec::new();
    let mut spans = vec![(0, 0); rows];
    let visited = vector.try_visit_text(&mut |row, bytes| {
        let from = answers.len();
        each(bytes, &mut answers);
        if let Some(span) = spans.get_mut(row) {
            *span = (from, answers.len());
        }
        Ok(())
    })?;
    if !visited {
        return Ok(None);
    }
    Ok(Some(each_string(rows, base, |row, into| {
        let (from, to) = spans[row];
        into.push_bytes(&answers[from..to]);
    })))
}

pub fn concat_of(left: &Vector, right: &Vector, returns: &LogicalType) -> Result<Option<Vector>> {
    if !matches!(returns, LogicalType::Varchar)
        || !matches!(left.logical_type(), LogicalType::Varchar)
        || !matches!(right.logical_type(), LogicalType::Varchar)
    {
        return Ok(None);
    }
    by_form!(left, right, concat_runs, left, right, returns)
}

pub fn concat_runs<L, R>(
    one: &Data,
    at_left: L,
    other: &Data,
    at_right: R,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
) -> Result<Option<Vector>>
where
    L: Fn(usize) -> usize,
    R: Fn(usize) -> usize,
{
    let (Data::Varlen(a), Data::Varlen(b)) = (one, other) else {
        return Ok(None);
    };
    let rows = left.len();
    let base = nulls_of(left).and(&nulls_of(right), rows);
    let mut joined = String::new();
    let out = each_string(rows, &base, |index, into| {
        joined.clear();
        joined.push_str(a.get(at_left(index)).unwrap_or_default());
        joined.push_str(b.get(at_right(index)).unwrap_or_default());
        into.push(&joined);
    });
    finish(returns, Data::Varlen(out), base.normalize(rows))
}

pub fn like_of(
    name: &str,
    prepared: Option<&Like>,
    text: &Vector,
    pattern: &Vector,
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    if !matches!(returns, LogicalType::Boolean) {
        return Ok(None);
    }
    // A pipeline that was built from a plan has already compiled this, and one that was not
    // compiles it here for the whole vector, which is still the difference between ClickBench
    // query 21 doing a substring search per row and doing four allocations and a backtracking walk.
    let held;
    let like = match prepared {
        Some(like) => like,
        None => {
            let Some(Value::Varchar(spelling)) = pattern.constant_value() else {
                return Ok(None);
            };
            let Some(built) = Like::of(name, spelling) else {
                return Ok(None);
            };
            held = built;
            &held
        }
    };
    let base = nulls_of(text).and(&nulls_of(pattern), rows);
    if let Some((codes, dictionary)) = text.shared_dictionary_parts()
        && let Some(span) = like.ranked(dictionary)?
    {
        return like_ranked(dictionary, codes, span, like.negated, base, rows, returns);
    }
    if let Some((codes, dictionary)) = text.stable_dictionary_parts() {
        return like_stable(dictionary, codes, like, base, rows, returns);
    }
    // Codes that are not stable still name the right values of the dictionary they come with, and
    // the memo is kept against that one dictionary, so a demoted column whose parts all point into
    // the file's dictionary is answered once per value for the query like a stable one. Without
    // this `movie_info.info` copied every row's string to search it, a third of JOB 19a and 24a.
    if let Some((codes, dictionary)) = text.shared_dictionary_parts()
        && dictionary.form() == Form::StringView
        && codes.len() >= rows
    {
        return like_stable(dictionary, codes, like, base, rows, returns);
    }
    match text.form() {
        Form::Flat => {
            let Some(Data::Varlen(column)) = text.data() else {
                return Ok(None);
            };
            if column.len() >= rows {
                if let Some(hits) = like_laid(column, like, &base, rows) {
                    return like_answered(&hits, |index| index, like, &base, rows, returns);
                }
                let text = |index: usize| Ok(column.bytes(index).unwrap_or_default());
                if let Some(done) = like_joined(text, like, &base, rows, returns)? {
                    return Ok(Some(done));
                }
            }
            like_run(column, identity, like, base, rows, returns)
        }
        Form::Dictionary | Form::Rle => {
            let Some((codes, values)) = text.positions() else {
                return Ok(None);
            };
            if codes.len() < rows {
                return Ok(None);
            }
            let Some(Data::Varlen(column)) = values.data() else {
                return like_vector_run(values, &codes, like, base, rows, returns);
            };
            // Every code is inside the dictionary because `Vector::dictionary` checks that on the
            // way in, so the gather indexes without a bound of its own.
            if column.len() < rows {
                return like_over(column, &codes, like, base, rows, returns);
            }
            if let Some(hits) = like_laid(column, like, &base, rows) {
                let at = |index: usize| codes[index] as usize;
                return like_answered(&hits, at, like, &base, rows, returns);
            }
            let text = |index: usize| Ok(column.bytes(codes[index] as usize).unwrap_or_default());
            if let Some(done) = like_joined(text, like, &base, rows, returns)? {
                return Ok(Some(done));
            }
            let at = move |index: usize| codes[index] as usize;
            like_run(column, at, like, base, rows, returns)
        }
        // There is no constant arm and there cannot be a useful one. This function needs the pattern
        // to be constant to get this far, so a constant text here would be a call whose every
        // argument is constant, and `call` answers one of those in a single row before it reaches
        // any of this.
        _ => Ok(None),
    }
}

pub fn count_characters(value: &Value) -> i64 {
    let text = match value.as_str() {
        Some(text) => text.chars().count(),
        None => value.to_string().chars().count(),
    };
    i64::try_from(text).unwrap_or(i64::MAX)
}

pub fn count_bytes(value: &Value) -> i64 {
    let bytes = match value.as_str() {
        Some(text) => text.len(),
        None => value.to_string().len(),
    };
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

pub fn matches(text: &Value, pattern: &Value, fold_case: bool) -> bool {
    let (text, pattern) = if fold_case {
        (text.to_string().to_lowercase(), pattern.to_string().to_lowercase())
    } else {
        (text.to_string(), pattern.to_string())
    };
    let text: Vec<char> = text.chars().collect();
    let pattern: Vec<char> = pattern.chars().collect();
    like(&text, &pattern)
}

pub fn escaped_like(name: &str, text: &Value, pattern: &Value, escape: &Value) -> Result<Value> {
    let fold_case = name.contains("ilike");
    let Some(escape) = crate::scalar::glob::escape_char(escape)? else {
        let held = matches(text, pattern, fold_case);
        return Ok(Value::Boolean(held != name.starts_with("not_")));
    };
    let (text, pattern) = if fold_case {
        (text.to_string().to_lowercase(), pattern.to_string().to_lowercase())
    } else {
        (text.to_string(), pattern.to_string())
    };
    let text: Vec<char> = text.chars().collect();
    let pattern: Vec<char> = pattern.chars().collect();
    let held = crate::scalar::glob::like_escaped(&text, &pattern, escape)?;
    Ok(Value::Boolean(held != name.starts_with("not_")))
}

pub fn like(text: &[char], pattern: &[char]) -> bool {
    let (mut at, mut against) = (0usize, 0usize);
    let (mut star, mut resume) = (None, 0usize);
    while at < text.len() {
        // The wildcard is tested before the literal, and the order is the whole of the correctness
        // here. A `%` in a pattern is always a wildcard, so a pattern `%` sitting over a string that
        // happens to hold a `%` must not take the equal branch and eat one character of each. It did
        // for a while, and the effect was that `'a%b' LIKE '%a%'` came back false, which is issue
        // #279. Encoded URLs are full of percent signs, so the queries it was wrong for were the
        // ordinary ones.
        if against < pattern.len() && pattern[against] == '%' {
            star = Some(against);
            resume = at;
            against += 1;
        } else if against < pattern.len()
            && (pattern[against] == '_' || pattern[against] == text[at])
        {
            at += 1;
            against += 1;
        } else if let Some(back) = star {
            against = back + 1;
            resume += 1;
            at = resume;
        } else {
            return false;
        }
    }
    while against < pattern.len() && pattern[against] == '%' {
        against += 1;
    }
    against == pattern.len()
}
pub fn value(name: &str, args: &[Value], _returns: &LogicalType) -> Result<Value> {
    if let Some(value) = text::postgres(name, args)? {
        return Ok(value);
    }
    if let Some(value) = crate::scalar::pg_input::call(name, args)? {
        return Ok(value);
    }
    if let Some(value) = crate::scalar::pg_regexp::call(name, args)? {
        return Ok(value);
    }
    if let Some(value) = split::before_nulls(name, args) {
        return value;
    }
    if let Some(value) = crate::scalar::path::before_nulls(name, args) {
        return value;
    }
    if name == "concat" {
        let mut out = String::new();
        for value in args.iter().filter(|value| !value.is_null()) {
            out.push_str(&value.to_string());
        }
        return Ok(Value::Varchar(out));
    }
    if name == "concat_ws" {
        return crate::scalar::strings::concat_ws(args);
    }
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    if regexp::is_regexp(name) {
        return regexp::value(name, args);
    }
    match (name, args) {
        ("||", [Value::Blob(left), Value::Blob(right)]) => {
            Ok(Value::Blob([&left[..], right].concat()))
        }
        ("||", [left, right]) => Ok(Value::Varchar(format!("{left}{right}"))),
        ("lower", [only]) => Ok(Value::Varchar(only.to_string().to_lowercase())),
        ("error", [message]) => Err(Error::invalid_input(message.to_string())),
        ("upper", [only]) => Ok(Value::Varchar(only.to_string().to_uppercase())),
        ("length", [only]) => Ok(Value::BigInt(count_characters(only))),
        ("strlen", [only]) => Ok(Value::BigInt(count_bytes(only))),
        ("substring" | "substr", [held, start]) => text::substring(held, start, None),
        ("substring" | "substr", [held, start, length]) => {
            text::substring(held, start, Some(length))
        }
        ("position" | "strpos" | "instr", [haystack, needle]) => text::position(haystack, needle),
        ("contains", [haystack, needle]) => text::contains(haystack, needle),
        // The signature cast the count to a BIGINT.
        ("format_bytes" | "formatReadableSize", [Value::BigInt(bytes)]) => {
            Ok(Value::Varchar(crate::scalar::bytes::format_bytes(*bytes, false)))
        }
        ("formatReadableDecimalSize", [Value::BigInt(bytes)]) => {
            Ok(Value::Varchar(crate::scalar::bytes::format_bytes(*bytes, true)))
        }
        // The signature cast every argument after the format to a kind the formatter reads.
        ("format", [Value::Varchar(pattern), rest @ ..]) => {
            crate::scalar::printf::format(pattern, rest)
        }
        ("printf", [Value::Varchar(pattern), rest @ ..]) => {
            crate::scalar::printf::printf(pattern, rest)
        }
        // The signature cast every argument of these to the type the pin declares for it.
        ("repeat", [held, count]) => crate::scalar::strings::repeat(held, count),
        ("lpad" | "rpad", [Value::Varchar(text), Value::Integer(length), Value::Varchar(pad)]) => {
            crate::scalar::strings::pad(name, text, *length, pad)
        }
        ("ascii" | "unicode" | "ord", [Value::Varchar(text)]) => {
            Ok(crate::scalar::strings::code_point(name, text))
        }
        ("translate", [Value::Varchar(text), Value::Varchar(from), Value::Varchar(to)]) => {
            Ok(crate::scalar::strings::translate(text, from, to))
        }
        ("url_encode", [Value::Varchar(text)]) => Ok(crate::scalar::strings::url_encode(text)),
        ("url_decode", [Value::Varchar(text)]) => crate::scalar::strings::url_decode(text),
        ("bar", [Value::Double(x), Value::Double(min), Value::Double(max), most @ ..]) => {
            let most = match most {
                [Value::Double(most)] => *most,
                _ => 80.0,
            };
            crate::scalar::strings::bar(*x, *min, *max, most)
        }

        ("length_grapheme", [Value::Varchar(text)]) => {
            Ok(Value::BigInt(crate::scalar::graphemes::count(text)))
        }
        ("reverse", [Value::Varchar(text)]) => {
            Ok(Value::Varchar(crate::scalar::graphemes::reverse(text)))
        }
        ("left_grapheme", [Value::Varchar(text), Value::BigInt(count)]) => {
            Ok(Value::Varchar(crate::scalar::graphemes::left(text, *count)?.to_string()))
        }
        ("right_grapheme", [Value::Varchar(text), Value::BigInt(count)]) => {
            Ok(Value::Varchar(crate::scalar::graphemes::right(text, *count)?.to_string()))
        }
        ("substring_grapheme", [Value::Varchar(text), Value::BigInt(offset)]) => {
            Ok(Value::Varchar(crate::scalar::graphemes::substring_rest(text, *offset)?.to_string()))
        }
        (
            "substring_grapheme",
            [Value::Varchar(text), Value::BigInt(offset), Value::BigInt(length)],
        ) => Ok(Value::Varchar(
            crate::scalar::graphemes::substring(text, *offset, *length)?.to_string(),
        )),
        ("regexp_escape", [Value::Varchar(text)]) => {
            Ok(crate::scalar::strings::regexp_escape(text))
        }
        // The process's environment, read when the row is, the way the pin reads it. A variable
        // that is not set, or is not text, is the empty string there rather than a null.
        // The standard library may panic on a name no environment can hold, so one of those is
        // answered as not set without asking.
        ("getenv", [Value::Varchar(name)]) => {
            let holdable = !name.is_empty() && !name.contains(['=', '\0']);
            let found = holdable.then(|| std::env::var(name).ok()).flatten();
            Ok(Value::Varchar(found.unwrap_or_default()))
        }
        ("nfc_normalize", [Value::Varchar(text)]) => {
            Ok(Value::Varchar(normalize::nfc(text).into_owned()))
        }
        ("strip_accents", [Value::Varchar(text)]) => {
            Ok(Value::Varchar(normalize::strip_accents(text).into_owned()))
        }
        ("parse_formatted_bytes", [Value::Varchar(text)]) => {
            Ok(Value::UBigInt(crate::scalar::bytes::parse_formatted_bytes(text)?))
        }
        ("levenshtein" | "editdist3", [a, b]) => similarity::levenshtein(a, b),
        ("damerau_levenshtein", [a, b]) => similarity::damerau_levenshtein(a, b),
        ("mismatches" | "hamming", [a, b]) => similarity::mismatches(a, b),
        ("jaccard", [a, b]) => similarity::jaccard(a, b),
        ("jaro_similarity", [a, b, cutoff @ ..]) => {
            similarity::jaro_similarity(a, b, cutoff.first())
        }
        ("jaro_winkler_similarity", [a, b, cutoff @ ..]) => {
            similarity::jaro_winkler_similarity(a, b, cutoff.first())
        }
        ("starts_with" | "prefix" | "^@", [text, affix]) => similarity::affix(text, affix, false),
        ("ends_with" | "suffix", [text, affix]) => similarity::affix(text, affix, true),
        ("left" | "right", [held, count]) => text::end(name, held, count),
        ("replace", [held, needle, replacement]) => text::replace(held, needle, replacement),
        ("chr", [code]) => text::chr(code),
        ("trim" | "ltrim" | "rtrim", [only]) => text::trim(name, only, None),
        ("trim" | "ltrim" | "rtrim", [only, characters]) => {
            text::trim(name, only, Some(characters))
        }
        ("overlay", [held, replacement, start]) => text::overlay(held, replacement, start, None),
        ("overlay", [held, replacement, start, length]) => {
            text::overlay(held, replacement, start, Some(length))
        }
        ("~~", [text, pattern]) => Ok(Value::Boolean(matches(text, pattern, false))),
        ("!~~", [text, pattern]) => Ok(Value::Boolean(!matches(text, pattern, false))),
        ("~~*", [text, pattern]) => Ok(Value::Boolean(matches(text, pattern, true))),
        ("!~~*", [text, pattern]) => Ok(Value::Boolean(!matches(text, pattern, true))),
        ("~~~", [text, pattern]) => {
            let (text, pattern) = (text.to_string(), pattern.to_string());
            Ok(Value::Boolean(crate::scalar::glob::glob(text.as_bytes(), pattern.as_bytes())))
        }
        (
            "like_escape" | "not_like_escape" | "ilike_escape" | "not_ilike_escape",
            [text, pattern, escape],
        ) => escaped_like(name, text, pattern, escape),
        _ => Err(Error::not_implemented(format!(
            "the {name} function with {} arguments",
            args.len()
        ))),
    }
}

pub fn call<V: AsRef<Vector>>(
    recipe: &Recipe,
    args: &[V],
    returns: &LogicalType,
    rows: usize,
) -> Result<Vector> {
    let name = recipe.name();
    if rows == 0 {
        return Vector::from_values(returns.clone(), &[]);
    }
    if let Some(v) = crate::scalar::path::vectorized(name, args, rows)? {
        return Ok(v);
    }
    if !args.is_empty() && args.iter().all(|a| a.as_ref().form() == Form::Constant) {
        let values = args.iter().map(|a| a.as_ref().try_value_at(0)).collect::<Result<Vec<_>>>()?;
        return Ok(Vector::constant(returns.clone(), value(name, &values, returns)?, rows));
    }
    if let Some(v) = specialized(name, recipe.hoisted(), args, returns, rows)? {
        return Ok(v);
    }
    let left = args.first().map_or(Form::Flat, |a| a.as_ref().form());
    fallback::record(Kernel::Scalar, left, args.get(1).map_or(left, |a| a.as_ref().form()));
    let mut values = Vec::with_capacity(rows);
    let mut operands = Vec::with_capacity(args.len());
    // row at a time: unspecialized layouts use the original counted value fallback.
    for row in 0..rows {
        operands.clear();
        for a in args {
            operands.push(a.as_ref().try_value_at(row)?);
        }
        values.push(value(name, &operands, returns)?);
    }
    Vector::from_values(returns.clone(), &values)
}
fn specialized<V: AsRef<Vector>>(
    name: &str,
    hoisted: &Hoisted,
    args: &[V],
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    if regexp::is_regexp(name) {
        return regexp::vectorized(name, hoisted.regexp(), args, returns, rows);
    }
    if crate::scalar::pg_regexp::is_pg_regexp(name) {
        return crate::scalar::pg_regexp::vectorized(
            name,
            hoisted.pg_regexp(),
            args,
            returns,
            rows,
        );
    }
    if matches!(name, "substring" | "substr") {
        return substring_of(args, returns, rows);
    }
    if name == text::PG_SUBSTR {
        return cut_of(args, returns, rows, true);
    }
    if matches!(name, "left" | "right") {
        return end_of(name, args, returns, rows);
    }
    match args {
        [a] => match a.as_ref().form() {
            Form::Flat => match a.as_ref().data() {
                Some(Data::Varlen(column)) => text_of(
                    name,
                    &Text::Held { column, at: identity },
                    nulls_of(a.as_ref()),
                    rows,
                    returns,
                ),
                _ => Ok(None),
            },
            Form::StringView => read_text(name, a.as_ref(), nulls_of(a.as_ref()), rows, returns),
            Form::Dictionary | Form::Rle => {
                let Some((codes, values)) = a.as_ref().positions() else {
                    return Ok(None);
                };
                if codes.len() < rows {
                    return Ok(None);
                }
                match values.data() {
                    Some(Data::Varlen(column)) => text_of(
                        name,
                        &Text::Held { column, at: move |index| codes[index] as usize },
                        nulls_of(a.as_ref()),
                        rows,
                        returns,
                    ),
                    None => read_text(name, a.as_ref(), nulls_of(a.as_ref()), rows, returns),
                    _ => Ok(None),
                }
            }
            _ => Ok(None),
        },
        [a, b] if name == "||" => concat_of(a.as_ref(), b.as_ref(), returns),
        [a, b] if matches!(name, "~~" | "!~~" | "~~*" | "!~~*") => {
            like_of(name, hoisted.like(), a.as_ref(), b.as_ref(), returns, rows)
        }
        _ => Ok(None),
    }
}

pub fn owns(name: &str, args: &[Value]) -> bool {
    if matches!(name, "length" | "contains" | "repeat" | "||")
        && args.iter().any(|v| matches!(v, Value::List { .. }))
    {
        return false;
    }
    matches!(
        name,
        "!~~"
            | "!~~*"
            | "^@"
            | "ascii"
            | "bar"
            | "chr"
            | "concat"
            | "concat_ws"
            | "contains"
            | "damerau_levenshtein"
            | "editdist3"
            | "ends_with"
            | "error"
            | "format"
            | "formatReadableDecimalSize"
            | "formatReadableSize"
            | "format_bytes"
            | "getenv"
            | "hamming"
            | "ilike_escape"
            | "instr"
            | "jaccard"
            | "jaro_similarity"
            | "jaro_winkler_similarity"
            | "left"
            | "left_grapheme"
            | "length"
            | "length_grapheme"
            | "levenshtein"
            | "like_escape"
            | "lower"
            | "lpad"
            | "ltrim"
            | "mismatches"
            | "nfc_normalize"
            | "not_ilike_escape"
            | "not_like_escape"
            | "ord"
            | "overlay"
            | "parse_dirname"
            | "parse_dirpath"
            | "parse_filename"
            | "parse_formatted_bytes"
            | "parse_path"
            | "path_join"
            | "position"
            | "prefix"
            | "printf"
            | "regexp_escape"
            | "regexp_extract"
            | "regexp_extract_all"
            | "regexp_full_match"
            | "regexp_matches"
            | "regexp_replace"
            | "regexp_split_to_array"
            | "repeat"
            | "replace"
            | "reverse"
            | "right"
            | "right_grapheme"
            | "rpad"
            | "rtrim"
            | "split"
            | "starts_with"
            | "str_split"
            | "str_split_regex"
            | "string_split"
            | "string_split_regex"
            | "string_to_array"
            | "strip_accents"
            | "strlen"
            | "strpos"
            | "substr"
            | "substring"
            | "substring_grapheme"
            | "suffix"
            | "translate"
            | "trim"
            | "unicode"
            | "upper"
            | "url_decode"
            | "url_encode"
            | "||"
            | "~~"
            | "~~*"
            | "~~~"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_compiled_shapes_and_the_walk_answer_the_same_question() {
        let mut characters = Vec::new();
        for text in ["a%b", "ax%b", "%ab", "ab%", "a%", "%", "ab", ""] {
            for (fast, slow) in [("%a%", "%a%%"), ("a%", "a%%"), ("%b", "%%b"), ("ab", "ab")] {
                assert_eq!(
                    Pattern::compile(fast).holds(text, &mut characters),
                    Pattern::compile(slow).holds(text, &mut characters),
                    "{text:?} against {fast} and {slow}"
                );
            }
        }
    }

    #[test]
    fn the_segment_search_answers_what_the_backtracking_walk_answers() {
        let mut alphabet = vec![String::new()];
        let mut words = vec![String::new()];
        for _ in 0..4 {
            alphabet = alphabet
                .iter()
                .flat_map(|word| ['a', 'b', '%'].map(|letter| format!("{word}{letter}")))
                .collect();
            words.extend(alphabet.iter().cloned());
        }
        let mut characters = Vec::new();
        let mut seen = 0_usize;
        for pattern in &words {
            let compiled = Pattern::compile(pattern);
            if !matches!(compiled, Pattern::Segments(_)) {
                continue;
            }
            seen += 1;
            let spelling: Vec<char> = pattern.chars().collect();
            for text in &words {
                let walked = like(&text.chars().collect::<Vec<char>>(), &spelling);
                assert_eq!(
                    compiled.holds(text, &mut characters),
                    walked,
                    "{text:?} LIKE {pattern:?}"
                );
                assert_eq!(
                    compiled.holds_bytes(text.as_bytes()),
                    walked,
                    "{text:?} LIKE {pattern:?} on bytes"
                );
            }
        }
        assert!(seen > 20, "the segment shape was reached {seen} times");
    }

    #[test]
    fn a_stable_dictionary_like_agrees_whichever_way_the_memo_filled() {
        let values: Vec<Value> = (0..2_500)
            .map(|index| match index % 7 {
                0 => Value::Null,
                1 => Value::Varchar(format!("http://google.com/{index}")),
                2 => Value::Varchar(format!("http://goggle.com/{index}")),
                _ => Value::Varchar(format!("row {index}")),
            })
            .collect();
        let dictionary =
            Arc::new(Vector::from_values(LogicalType::Varchar, &values).expect("builds"));
        let like = Like::of("~~", "%google%").expect("a literal pattern compiles");
        for rows in [64_usize, 2_000, 64] {
            let codes: Vec<u32> =
                (0..rows).map(|row| ((row * 991) % values.len()) as u32).collect();
            let picked: Vec<Value> =
                codes.iter().map(|&code| values[code as usize].clone()).collect();
            let flat = Vector::from_values(LogicalType::Varchar, &picked).expect("builds");
            let pattern =
                Vector::constant(LogicalType::Varchar, Value::Varchar("%google%".into()), rows);
            let answer = |text: &Vector| {
                like_of("~~", Some(&like), text, &pattern, &LogicalType::Boolean, rows)
                    .expect("the call is written")
                    .expect("text in this form has a loop of its own")
            };
            let column = Vector::stable_dictionary(codes, Arc::clone(&dictionary))
                .expect("codes are in range");
            let want = answer(&flat);
            let got = answer(&column);
            for row in 0..rows {
                assert_eq!(got.value_at(row), want.value_at(row), "{rows} rows, row {row}");
            }
        }
    }

    #[derive(Debug)]
    struct Signed {
        values: Vec<Vec<u8>>,
        wasted: std::sync::atomic::AtomicUsize,
    }

    impl Signed {
        fn block(&self, first: usize) -> &[Vec<u8>] {
            let start = first / LIKE_GROUP * LIKE_GROUP;
            &self.values[start..(start + LIKE_GROUP).min(self.values.len())]
        }

        fn has(&self, first: usize, literal: &[u8]) -> bool {
            self.block(first).iter().any(|value| memmem::find(value, literal).is_some())
        }
    }

    impl brew_vector::TextSource for Signed {
        fn len(&self) -> usize {
            self.values.len()
        }

        fn bytes_at(&self, index: usize) -> Result<Option<&[u8]>> {
            if !self.has(index, b"Downey") {
                self.wasted.fetch_add(1, Ordering::Relaxed);
            }
            Ok(self.values.get(index).map(Vec::as_slice))
        }

        fn might_contain(&self, first: usize, literal: &[u8]) -> Result<bool> {
            Ok(self.has(first, literal))
        }

        fn footprint(&self) -> usize {
            self.values.iter().map(Vec::len).sum()
        }
    }

    // A pattern of several pieces skips a block the signature rules out any one piece of.
    //
    // Only the second of three blocks holds `Downey`, so `'%Downey%Robert%'` and the other shapes
    // with a piece of four bytes or more read nothing from the other two, and still answer what
    // comparing the strings answers, for `NOT LIKE` as well.
    #[test]
    fn a_pattern_of_several_pieces_skips_the_blocks_its_signature_rules_out() {
        let values: Vec<Vec<u8>> = (0..3 * LIKE_GROUP)
            .map(|index| match (index / LIKE_GROUP, index % 5) {
                (1, 0) => format!("Downey Jr., Robert {index}"),
                (1, 1) => format!("Downey, Kim {index}"),
                (_, 2) => format!("Robert {index}"),
                _ => format!("Somebody {index}"),
            })
            .map(String::into_bytes)
            .collect();
        let rows = values.len();
        let codes: Vec<u32> = (0..rows).map(|row| row as u32).collect();
        let strings: Vec<Value> = values
            .iter()
            .map(|value| Value::Varchar(String::from_utf8(value.clone()).expect("text")))
            .collect();
        let flat = Vector::from_values(LogicalType::Varchar, &strings).expect("builds");
        for (name, spelling) in [
            ("~~", "%Downey%Robert%"),
            ("!~~", "%Downey%Robert%"),
            ("~~", "Downey%"),
            ("~~", "%Downey, Kim 1026"),
        ] {
            let source = Arc::new(Signed { values: values.clone(), wasted: Default::default() });
            let shared: Arc<dyn brew_vector::TextSource> = Arc::clone(&source) as _;
            let read =
                Vector::external_text(LogicalType::Varchar, shared).expect("the source is text");
            let column = Vector::stable_dictionary(codes.clone(), Arc::new(read))
                .expect("codes are in range");
            let like = Like::of(name, spelling).expect("the pattern compiles");
            let pattern =
                Vector::constant(LogicalType::Varchar, Value::Varchar(spelling.into()), rows);
            let answer = |text: &Vector| {
                like_of(name, Some(&like), text, &pattern, &LogicalType::Boolean, rows)
                    .expect("the call is written")
                    .expect("text in this form has a loop of its own")
            };
            let want = answer(&flat);
            let got = answer(&column);
            for row in 0..rows {
                assert_eq!(got.value_at(row), want.value_at(row), "{name} {spelling} row {row}");
            }
            assert_eq!(source.wasted.load(Ordering::Relaxed), 0, "{name} {spelling}");
        }
    }

    // The one argument kernels and the date ones enter their loop on a dictionary.
    //
    // The same argument as the `LIKE` test above. `agrees` is satisfied when the row at a time path
    // answers for both sides, which is the bug rather than the test of it, so this asserts the loop
    // is entered at all. Per #288 `strlen` is the one ClickBench cares about most here, since q28
    // and q29 are `AVG(STRLEN(URL))` and `AVG(STRLEN(Referer))` and both of those columns are
    // dictionary encoded in the published file.
}
