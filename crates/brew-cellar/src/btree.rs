//! Persistent B+ tree. Only leaves own values. Each branch entry stores
//! the minimum key of its child, including the leftmost child.
use std::{
    cmp::Ordering,
    ops::{Bound, RangeBounds},
    sync::Arc,
};

const CAPACITY: usize = 32;
const MIN: usize = CAPACITY / 2;

type Children<K, V> = Vec<(K, Arc<Node<K, V>>)>;

#[derive(Clone)]
enum Node<K, V> {
    Leaf(Vec<(K, V)>),
    Branch(Children<K, V>),
}

pub(crate) struct PersistentBTree<K, V> {
    root: Arc<Node<K, V>>,
    len: usize,
}

impl<K, V> Clone for PersistentBTree<K, V> {
    fn clone(&self) -> Self {
        Self {
            root: self.root.clone(),
            len: self.len,
        }
    }
}

// Keys before the first separator will become the new leftmost key.
fn child<K: Ord, V>(children: &[(K, V)], key: &K) -> usize {
    children
        .partition_point(|(low, _)| low <= key)
        .saturating_sub(1)
}

impl<K, V> Node<K, V> {
    fn len(&self) -> usize {
        match self {
            Self::Leaf(rows) => rows.len(),
            Self::Branch(nodes) => nodes.len(),
        }
    }
    fn min_key(&self) -> &K {
        match self {
            Self::Leaf(rows) => &rows[0].0,
            Self::Branch(nodes) => &nodes[0].0,
        }
    }
}

impl<K: Ord + Clone, V: Clone> Node<K, V> {
    fn insert(&mut self, key: K, value: V) -> Option<V> {
        match self {
            Self::Leaf(rows) => match rows.binary_search_by(|(k, _)| k.cmp(&key)) {
                Ok(i) => Some(std::mem::replace(&mut rows[i].1, value)),
                Err(i) => {
                    rows.insert(i, (key, value));
                    None
                }
            },
            Self::Branch(nodes) => {
                let i = child(nodes, &key);
                let (low, node) = &mut nodes[i];
                if key < *low {
                    *low = key.clone();
                }
                let node = Arc::make_mut(node);
                let old = node.insert(key, value);
                if node.len() > CAPACITY {
                    let right = node.split();
                    nodes.insert(i + 1, right);
                }
                old
            }
        }
    }

    fn split(&mut self) -> (K, Arc<Self>) {
        let right = match self {
            Self::Leaf(rows) => Self::Leaf(rows.split_off(MIN)),
            Self::Branch(nodes) => Self::Branch(nodes.split_off(MIN)),
        };
        (right.min_key().clone(), Arc::new(right))
    }

    // Replay a successful search. No further key search or mutation on misses.
    fn remove(&mut self, key: &K, path: &[u8]) -> V {
        let i = usize::from(path[0]);
        match self {
            Self::Leaf(rows) => rows.remove(i).1,
            Self::Branch(nodes) => {
                let (low, node) = &mut nodes[i];
                let node = Arc::make_mut(node);
                let old = node.remove(key, &path[1..]);
                if low == key {
                    *low = node.min_key().clone();
                }
                if node.len() < MIN {
                    Self::rebalance(nodes, i.saturating_sub(1));
                }
                old
            }
        }
    }

    fn rebalance(nodes: &mut Children<K, V>, i: usize) {
        fn repair<T>(left: &mut Vec<T>, right: &mut Vec<T>) {
            if left.len() + right.len() <= CAPACITY {
                left.append(right);
            } else if left.len() < MIN {
                left.push(right.remove(0));
            } else {
                right.insert(0, left.pop().unwrap());
            }
        }
        let (a, b) = nodes.split_at_mut(i + 1);
        let left = Arc::make_mut(&mut a[i].1);
        let (low, right) = &mut b[0];
        let right = Arc::make_mut(right);
        match (&mut *left, &mut *right) {
            (Self::Leaf(l), Self::Leaf(r)) => repair(l, r),
            (Self::Branch(l), Self::Branch(r)) => repair(l, r),
            _ => unreachable!("siblings have the same height"),
        }
        if right.len() == 0 {
            nodes.remove(i + 1);
        } else {
            *low = right.min_key().clone();
        }
    }
}

impl<K: Ord + Clone, V: Clone> PersistentBTree<K, V> {
    pub(crate) fn insert(&mut self, key: K, value: V) -> Option<V> {
        let node = Arc::make_mut(&mut self.root);
        let old = node.insert(key, value);
        if old.is_none() {
            self.len += 1;
        }
        if node.len() > CAPACITY {
            let right = node.split();
            let left = (node.min_key().clone(), self.root.clone());
            self.root = Arc::new(Node::Branch(vec![left, right]));
        }
        old
    }

    pub(crate) fn remove(&mut self, key: &K) -> Option<V> {
        // At least two children per branch bound the path by usize::BITS.
        const { assert!(CAPACITY <= 256) }
        let mut path = [0u8; usize::BITS as usize];
        let mut depth = 0;
        let mut node = self.root.as_ref();
        while let Node::Branch(nodes) = node {
            let i = child(nodes, key);
            path[depth] = i as u8;
            depth += 1;
            node = &nodes[i].1;
        }
        let Node::Leaf(rows) = node else {
            unreachable!()
        };
        path[depth] = rows.binary_search_by(|(k, _)| k.cmp(key)).ok()? as u8;
        let root = Arc::make_mut(&mut self.root);
        let old = root.remove(key, &path[..=depth]);
        if let Node::Branch(nodes) = root
            && nodes.len() == 1
        {
            self.root = nodes.pop().unwrap().1;
        }
        self.len -= 1;
        Some(old)
    }
}

// Pending subtrees in reverse order. Only the front leaf can be partially
// consumed. Keeping branches unexpanded lets diff skip an entire shared node.
struct Cursor<'a, K, V> {
    stack: Vec<&'a Node<K, V>>,
    offset: usize,
}

impl<'a, K: Ord, V> Cursor<'a, K, V> {
    fn new(node: &'a Node<K, V>) -> Self {
        Self {
            stack: if node.len() == 0 { vec![] } else { vec![node] },
            offset: 0,
        }
    }
    fn expand(&mut self, from: usize) {
        let Some(Node::Branch(nodes)) = self.stack.pop() else {
            unreachable!()
        };
        self.stack
            .extend(nodes[from..].iter().rev().map(|(_, n)| n.as_ref()));
    }
    fn seek(&mut self, bound: Bound<&K>) {
        let (Bound::Included(key) | Bound::Excluded(key)) = bound else {
            return;
        };
        while let Some(Node::Branch(nodes)) = self.stack.last() {
            self.expand(child(nodes, key));
        }
        if let Some(Node::Leaf(rows)) = self.stack.last() {
            let i = match bound {
                Bound::Included(_) => rows.partition_point(|(k, _)| k < key),
                _ => rows.partition_point(|(k, _)| k <= key),
            };
            if i == rows.len() {
                self.stack.pop();
            } else {
                self.offset = i;
            }
        }
    }

    fn take_row(&mut self) -> (&'a K, &'a V) {
        let Some(Node::Leaf(rows)) = self.stack.last().copied() else {
            unreachable!()
        };
        let (k, v) = &rows[self.offset];
        self.offset += 1;
        if self.offset == rows.len() {
            self.stack.pop();
            self.offset = 0;
        }
        (k, v)
    }
}

impl<'a, K: Ord, V> Iterator for Cursor<'a, K, V> {
    type Item = (&'a K, &'a V);
    fn next(&mut self) -> Option<Self::Item> {
        while let Node::Branch(_) = self.stack.last()? {
            self.expand(0);
        }
        Some(self.take_row())
    }
}

impl<K: Ord, V> PersistentBTree<K, V> {
    pub(crate) fn new() -> Self {
        Self {
            root: Arc::new(Node::Leaf(Vec::new())),
            len: 0,
        }
    }
    pub(crate) fn len(&self) -> usize {
        self.len
    }
    pub(crate) fn get(&self, key: &K) -> Option<&V> {
        let mut node = self.root.as_ref();
        loop {
            match node {
                Node::Branch(nodes) => node = &nodes[child(nodes, key)].1,
                Node::Leaf(rows) => {
                    return rows
                        .binary_search_by(|(k, _)| k.cmp(key))
                        .ok()
                        .map(|i| &rows[i].1);
                }
            }
        }
    }
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        Cursor::new(&self.root)
    }
    pub(crate) fn range(&self, bounds: impl RangeBounds<K>) -> impl Iterator<Item = (&K, &V)> {
        use Bound::*;
        match (bounds.start_bound(), bounds.end_bound()) {
            (Excluded(a), Excluded(b)) => assert!(a < b),
            (Included(a) | Excluded(a), Included(b) | Excluded(b)) => assert!(a <= b),
            _ => (),
        }
        let mut cursor = Cursor::new(&self.root);
        cursor.seek(bounds.start_bound());
        cursor.take_while(move |(key, _)| match bounds.end_bound() {
            Unbounded => true,
            Included(end) => *key <= end,
            Excluded(end) => *key < end,
        })
    }

    pub(crate) fn diff<'a>(
        &'a self,
        newer: &'a Self,
        mut visit: impl FnMut(&'a K, Option<&'a V>, Option<&'a V>),
    ) where
        V: PartialEq,
    {
        let mut a = Cursor::new(&self.root);
        let mut b = Cursor::new(&newer.root);
        while let (Some(&left), Some(&right)) = (a.stack.last(), b.stack.last()) {
            if a.offset == 0 && b.offset == 0 && std::ptr::eq(left, right) {
                a.stack.pop();
                b.stack.pop();
                continue;
            }
            if let (Node::Leaf(x), Node::Leaf(y)) = (left, right) {
                while a.offset < x.len() && b.offset < y.len() {
                    let (k, v) = &x[a.offset];
                    let (other, w) = &y[b.offset];
                    match k.cmp(other) {
                        Ordering::Less => {
                            visit(k, Some(v), None);
                            a.offset += 1;
                        }
                        Ordering::Greater => {
                            visit(other, None, Some(w));
                            b.offset += 1;
                        }
                        Ordering::Equal => {
                            if v != w {
                                visit(k, Some(v), Some(w));
                            }
                            a.offset += 1;
                            b.offset += 1;
                        }
                    }
                }
                if a.offset == x.len() {
                    a.stack.pop();
                    a.offset = 0;
                }
                if b.offset == y.len() {
                    b.stack.pop();
                    b.offset = 0;
                }
                continue;
            }
            // Expand the side that starts earlier. Never assume corresponding
            // child slots cover the same keys after splits or merges.
            let l = match left {
                Node::Leaf(rows) => &rows[a.offset].0,
                _ => left.min_key(),
            };
            let r = match right {
                Node::Leaf(rows) => &rows[b.offset].0,
                _ => right.min_key(),
            };
            let order = l.cmp(r);
            // Equal starts can hide one shared node below a taller root.
            // An ancestor's second child starts strictly after every key
            // in its first child. Expand the wider first interval first.
            if order == Ordering::Equal
                && let (Node::Branch(x), Node::Branch(y)) = (left, right)
            {
                let span = x[1].0.cmp(&y[1].0);
                if span != Ordering::Less {
                    a.expand(0);
                }
                if span != Ordering::Greater {
                    b.expand(0);
                }
                continue;
            }
            if order != Ordering::Greater && matches!(left, Node::Branch(_)) {
                a.expand(0);
                continue;
            }
            if order != Ordering::Less && matches!(right, Node::Branch(_)) {
                b.expand(0);
                continue;
            }
            if order == Ordering::Less {
                let (k, v) = a.take_row();
                visit(k, Some(v), None);
            } else {
                let (k, v) = b.take_row();
                visit(k, None, Some(v));
            }
        }
        for (k, v) in a {
            visit(k, Some(v), None);
        }
        for (k, v) in b {
            visit(k, None, Some(v));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    // Verify occupancy, separator keys, equal leaf depth and global ordering.
    fn check(tree: &PersistentBTree<usize, usize>) -> usize {
        fn walk(node: &Node<usize, usize>, root: bool) -> usize {
            assert!(node.len() <= CAPACITY);
            assert!(root || node.len() >= MIN);
            match node {
                Node::Leaf(_) => 0,
                Node::Branch(nodes) => {
                    assert!(nodes.len() >= 2);
                    let mut heights = nodes.iter().map(|(key, n)| {
                        assert_eq!(n.min_key(), key);
                        walk(n, false)
                    });
                    let height = heights.next().unwrap();
                    assert!(heights.all(|h| h == height));
                    height + 1
                }
            }
        }
        assert!(tree.iter().map(|(k, _)| k).is_sorted_by(|a, b| a < b));
        assert_eq!(tree.iter().count(), tree.len());
        walk(&tree.root, true)
    }

    #[test]
    fn split_and_contract_preserve_older_roots() {
        let mut tree = PersistentBTree::new();
        let n = CAPACITY.pow(3);
        for i in 0..n {
            let key = (i * 7919) % n;
            tree.insert(key, key);
        }
        assert!(check(&tree) >= 3);
        let snapshot = tree.clone();
        assert!(Arc::ptr_eq(&snapshot.root, &tree.root));
        assert_eq!(tree.remove(&n), None);
        assert!(Arc::ptr_eq(&snapshot.root, &tree.root));
        for i in 0..n {
            let key = if i % 2 == 0 { i / 2 } else { n - 1 - i / 2 };
            assert_eq!(tree.remove(&key), Some(key));
            if i % 512 == 0 {
                check(&tree);
            }
        }
        assert_eq!(check(&tree), 0);
        assert_eq!(tree.len(), 0);
        assert_eq!(snapshot.range(n - 4..).count(), 4);
        check(&snapshot);
    }

    #[derive(Clone, PartialEq, Eq)]
    struct Counted(usize);
    thread_local! {
        static COMPARISONS: Cell<usize> = const { Cell::new(0) };
    }
    impl Ord for Counted {
        fn cmp(&self, other: &Self) -> Ordering {
            COMPARISONS.set(COMPARISONS.get() + 1);
            self.0.cmp(&other.0)
        }
    }
    impl PartialOrd for Counted {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    #[test]
    fn diff_skips_shared_branches_before_comparing_keys() {
        let mut before = PersistentBTree::new();
        let count = CAPACITY.pow(3);
        for i in 0..count {
            before.insert(Counted(i), i);
        }
        let mut after = before.clone();
        COMPARISONS.set(0);
        before.diff(&after, |_, _, _| panic!("identical roots"));
        assert_eq!(COMPARISONS.get(), 0);

        // The last leaf changes. Expanding even the shared leftmost branch
        // would visit hundreds of separators before reaching that leaf.
        after.insert(Counted(count - 1), 0);
        COMPARISONS.set(0);
        let mut changed = Vec::new();
        before.diff(&after, |k, a, b| {
            changed.push((k.0, a.copied(), b.copied()))
        });
        assert_eq!(changed, [(count - 1, Some(count - 1), Some(0))]);
        assert!(COMPARISONS.get() <= CAPACITY + 10);
    }
}

#[cfg(test)]
mod differential_tests {
    use super::PersistentBTree;
    use std::collections::{BTreeMap, BTreeSet};
    use std::ops::Bound::{Excluded, Included, Unbounded};

    type Tree = PersistentBTree<u32, u32>;
    type Map = BTreeMap<u32, u32>;

    fn check(tree: &Tree, map: &Map) {
        assert_eq!(tree.len(), map.len());
        assert!(tree.iter().eq(map));
        for (key, value) in map {
            assert_eq!(tree.get(key), Some(value));
        }
    }

    fn check_diff(old: &Tree, new: &Tree, before: &Map, after: &Map) {
        let mut actual = Vec::new();
        old.diff(new, |k, a, b| actual.push((*k, a.copied(), b.copied())));
        let keys: BTreeSet<_> = before.keys().chain(after.keys()).copied().collect();
        let expected: Vec<_> = keys
            .into_iter()
            .filter_map(|k| {
                let a = before.get(&k).copied();
                let b = after.get(&k).copied();
                (a != b).then_some((k, a, b))
            })
            .collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn mixed_updates_preserve_historical_versions() {
        let (mut tree, mut map) = (Tree::new(), Map::new());
        let mut history = Vec::new();
        let mut x = 0x5eed_u32;
        for step in 0..24_000 {
            if step % 2_000 == 0 {
                history.push((tree.clone(), map.clone()));
            }
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            let k = x % 4096;
            if x >> 30 == 0 {
                assert_eq!(tree.remove(&k), map.remove(&k));
            } else {
                assert_eq!(tree.insert(k, step), map.insert(k, step));
            }
            assert_eq!(tree.len(), map.len());
            assert_eq!(tree.get(&k), map.get(&k));
        }
        check(&tree, &map);
        for (old, before) in history {
            check(&old, &before);
            check_diff(&old, &tree, &before, &map);
            check_diff(&tree, &old, &map, &before);
        }
    }

    #[test]
    fn diff_ignores_shape_across_splits_and_merges() {
        let (mut asc, mut desc) = (Tree::new(), Tree::new());
        let mut map = Map::new();
        for i in 0..8192 {
            asc.insert(i, i);
            desc.insert(8191 - i, 8191 - i);
            map.insert(i, i);
        }
        check(&asc, &map);
        check(&desc, &map);
        asc.diff(&desc, |_, _, _| panic!("identical contents"));
        // A change at each extreme must not mask a changed interior key.
        let mut changed = asc.clone();
        let mut after = map.clone();
        assert_eq!(changed.remove(&0), after.remove(&0));
        for k in [4096, 8192] {
            assert_eq!(changed.insert(k, 7), after.insert(k, 7));
        }
        check_diff(&asc, &changed, &map, &after);

        let before = map.clone();
        let original = asc.clone();
        for k in (0..8192).rev().filter(|k| k % 2048 != 0) {
            assert_eq!(asc.remove(&k), map.remove(&k));
        }
        check(&asc, &map);
        check_diff(&original, &asc, &before, &map);
        check_diff(&asc, &desc, &map, &before);
        for k in map.keys() {
            assert_eq!(asc.remove(k), Some(*k));
        }
        check(&asc, &Map::new());
        assert_eq!(asc.insert(1, 2), None);
        assert_eq!(asc.get(&1), Some(&2));
    }

    #[test]
    fn ranges_match_map_at_present_missing_and_extreme_keys() {
        let (mut tree, mut map) = (Tree::new(), Map::new());
        assert_eq!(tree.range(..).next(), None);
        for i in (2..514).step_by(2).chain([u32::MAX]) {
            tree.insert(i, i);
            map.insert(i, i);
        }
        for a in [0, 2, 63, 64, 257, 512, 513, u32::MAX] {
            for b in [a, a.saturating_add(1), u32::MAX] {
                for lo in [Unbounded, Included(a), Excluded(a)] {
                    for hi in [Unbounded, Included(b), Excluded(b)] {
                        if a == b && lo == Excluded(a) && hi == Excluded(b) {
                            continue;
                        }
                        assert!(
                            tree.range((lo, hi)).eq(map.range((lo, hi))),
                            "{lo:?} {hi:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn owned_keys_and_values_survive_other_version_dropping() {
        let mut tree = PersistentBTree::new();
        for i in 0..512 {
            tree.insert(format!("{i:03}"), vec![i]);
        }
        let old = tree.clone();
        let reader = std::thread::spawn(move || {
            old.iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<Vec<_>>()
        });
        for i in 0..512 {
            assert_eq!(tree.remove(&format!("{i:03}")), Some(vec![i]));
        }
        drop(tree);
        let expected: Vec<_> = (0..512).map(|i| (format!("{i:03}"), vec![i])).collect();
        assert_eq!(reader.join().unwrap(), expected);
    }
}
