# 7. Cellar persistent B+ tree vs imbl OrdMap

We kept 32 slots per node for M2.1b-1. Successful point lookups and iteration cost less than imbl in this trace. Deletions and sparse diffs still cost more. Capacity 64 helped writes but hurt sparse changes, and 16 reversed the trade-off. Revisit the choice with real Cellar manifests, especially if deletion or snapshot comparison dominates.

## Measurement

The merge base `2b9615c296fa502ca39d45a6265fffdf87900ff9` has no persistent tree to time. The baseline is `imbl::OrdMap` 7.1.0 with default features. One isolated Cargo project compiles [the candidate](../../crates/brew-cellar/src/btree.rs) by path and runs both implementations serially in one optimized executable. No workspace dependency on imbl was added.

- Linux 6.8.0-147-generic x86-64, KVM, Xeon Platinum 8168, CPU 12, Rust 1.98.1 (48a229cea), LLVM 22.1.8, Cargo release defaults and system allocator. Three warm-up rounds, 15 measured rounds, alternating which tree runs first. Wall time from Instant. No frequency or host scheduling isolation.
- Start each round with 65,536 ascending even u64 keys and independent Arc<u64> values. Replay a fixed shuffled order. Measure 65,536 clone/drop pairs, 65,536 successful point reads, 1,024 ranges of 64 entries, then one full scan. Each mutation batch keeps the original version alive and applies 4,096 operations to a fresh clone. Inserts target adjacent odd keys. Inserts and updates clone a common replacement Arc. Building the base and dropping the final tree are outside timing.
- Each sparse comparison emits ordered keys and before/after values for 64 edits to a clone into a reused vector. Repeat 32 times. The mixed case cycles update, delete and insert. Point and range reads, ordered contents after each mutation batch and retained roots are checked against std::collections::BTreeMap. Both diff traces must match independently constructed expected edits. All timed comparisons passed these checks.
- Units are ns per operation, **per item** for iter, per 64-item range for range64, and per complete comparison for diff. Entries show median [Q1, Q3] with inclusive quartiles. Delta is the percentage change in median time relative to imbl. Overlapping intervals do not establish a reliable advantage.

| Trace | imbl | Cellar | Delta |
| --- | ---: | ---: | ---: |
| clone | 14.60 [14.58, 14.75] | 14.60 [14.19, 15.08] | +0.0% |
| get | 128.21 [125.78, 129.73] | 85.08 [84.56, 88.82] | -33.6% |
| range64 | 624.58 [616.85, 645.67] | 596.43 [579.32, 649.09] | -4.5% |
| iter | 5.07 [4.82, 5.24] | 3.84 [3.76, 3.97] | -24.3% |
| insert | 373.18 [364.17, 406.40] | 371.30 [352.36, 387.76] | -0.5% |
| update | 348.08 [334.82, 368.33] | 320.39 [318.81, 327.54] | -8.0% |
| remove | 356.06 [347.22, 367.99] | 432.13 [431.35, 470.87] | +21.4% |
| diff_update | 6,153.50 [5,894.59, 6,623.23] | 6,988.53 [6,794.36, 7,253.27] | +13.6% |
| diff_mixed | 6,111.75 [5,818.09, 6,549.66] | 8,793.25 [8,547.16, 9,114.92] | +43.9% |

## Capacity sensitivity

This separate pass changes only the capacity constant in local source copies and redirects the harness path to each copy. The 32-slot run repeats the production shape. The following times refer to Cellar alone.

| Slots | Update | Remove | Update diff | Mixed diff |
| ---: | ---: | ---: | ---: | ---: |
| 16 | 360.07 [355.27, 370.98] | 533.23 [516.59, 548.58] | 6,475.91 [6,277.22, 6,634.81] | 7,999.81 [7,546.30, 8,276.19] |
| 32 | 322.13 [320.32, 325.48] | 435.07 [432.38, 457.78] | 6,890.84 [6,728.52, 6,967.78] | 8,599.78 [8,467.06, 8,816.73] |
| 64 | 301.29 [294.30, 313.91] | 367.53 [366.14, 374.16] | 8,905.81 [8,602.81, 9,289.17] | 10,698.97 [10,584.31, 11,263.77] |

## Regressions and diagnostic runs

The first two development runs used a row-at-a-time diff. The third merged pairs of leaf slices and the fourth reused the successful search path for removal. These exploratory runs use the same driver. They include scheduling and compiler variation and do not isolate a single instruction. Prefixes below are SHA-256 of production source and executable. Only the final production revision ships.

| Run | Source | Executable | Remove vs imbl | Update diff vs imbl | Mixed diff vs imbl |
| --- | --- | --- | ---: | ---: | ---: |
| first | ae9b0d576e9e | 3814dbe78efa | +36.1% | +83.2% | +123.9% |
| second | 69ba591ff7cc | a6a4a3020401 | +35.7% | +128.0% | +194.7% |
| third | 427b23a5e397 | 8c710abbebda | +34.7% | +16.9% | +50.9% |
| fourth | f7278448f03a | 76cd45951f1e | +21.4% | +13.6% | +43.9% |

A separate untimed build counted value clones and equality calls. Cellar cloned 53,520 values during the deletion batch versus 26,386 for imbl. Copying shared nodes and balancing minimally filled leaves after ascending construction can amplify deletions. The update and mixed diffs compared 1,008 and 1,323 values respectively versus 504 and 483 for imbl. Shared subtree skipping still leaves changed leaves to scan. These counts identify extra work but do not attribute elapsed time. Hardware performance counters were unavailable (`perf stat` permission denied).

This is a warm, single-threaded synthetic test with inexpensive keys, a fixed insertion order and one retained root per mutation batch. It covers neither allocation bytes nor peak residency, concurrent access, random build order, on-disk metadata, SQL latency or end-to-end checkpoint cost.

## Reproduction

Local artifacts are under `target/querybrew/btree/`. The final direct run is archived in `fourth/` with the three capacity subdirectories. The source digest ends before the first standalone test configuration line. Appending tests can change a full-file digest. Cargo.lock pins the dependency graph locally. Fresh resolution may differ, so check its digest. Binary paths and toolchain also affect executable hashes.

```text
016a5ca8154fed63ccfd6ff572fb9f7ec2ce3af6804cc9ba45db2ef1a9e07756  main.rs
8d1e57cc82ee7d7f4e2d5385645bddbc415899a7a50286a8bb7177644a30ed78  Cargo.toml
2cee7ce585beb5f7398da876edf752ce885288d7e0be59c7894c8cbaef0564d9  Cargo.lock
76cd45951f1e064743c82422fca39a2747e61da71db70da21217c38ada7c5b54  target/release/map-bench
f7278448f03ac4b13c199c4256f3d116750f09d637d5261a2857c3b5e1d48727  btree.rs production prefix
efab92cbb2ae67d8cf974fd3482189e672082245cf7a5c7601a95408b0e5bccf  capacity 16 executable
85089b01ae36484409f162c739e9ac224823c6f4ef668ef30f362e5a2f2e2da3  capacity 32 executable
75517008b9b6ac2e41a9057f0d8ab25b0cd67a258cbfa08a685d169720e68849  capacity 64 executable
```

Run from a clean checkout root with CPU 12 available. The capacity sweep recompiles into the same harness target directory, so the direct run is copied first.

```bash
mkdir -p target/querybrew/btree
cd target/querybrew/btree
cat >Cargo.toml <<'END'
[workspace]
[package]
name = "map-bench"
version = "0.1.0"
edition = "2024"
[[bin]]
name = "map-bench"
path = "main.rs"
[dependencies]
imbl = "=7.1.0"
END
cat >main.rs <<'END'
#[allow(dead_code)]
#[path = "../../../crates/brew-cellar/src/btree.rs"]
mod btree;
use std::{sync::Arc as A, collections::BTreeMap, hint::black_box as bb, time::Instant};
type V = A<u64>;
type Im = imbl::OrdMap<u64,V>;
type Pt = btree::PersistentBTree<u64,V>;
type Changes = Vec<(u64,Option<u64>,Option<u64>)>;
const N:u64 = 65536;
fn im_diff(a:&Im,b:&Im,out:&mut Changes) {
    use imbl::ordmap::DiffItem::*;
    out.extend(a.diff(b).map(|d|match d{
        Add(k,v)=>(*k,None,Some(**v)),
        Remove(k,v)=>(*k,Some(**v),None),
        Update{old:(k,v),new:(_,w)}=>(*k,Some(**v),Some(**w)),
    }));
}
fn pt_diff(a:&Pt,b:&Pt,out:&mut Changes){
    a.diff(b,|k,v,w|out.push((*k,v.map(|x|**x),w.map(|x|**x))));
}
fn order()->Vec<u64>{
    let mut keys:Vec<_>=(0..N).map(|i|2*i).collect();
    let mut x=524289u64;
    for i in (1..keys.len()).rev(){
        x^=x<<13;x^=x>>7;x^=x<<17;
        keys.swap(i,x as usize%(i+1));
    }
    keys
}
macro_rules! time {
    ($r:expr,$tag:expr,$op:expr,$n:expr,$body:expr)=>{{
        let start=Instant::now();
        bb($body);
        let ns=start.elapsed().as_nanos();
        if $r>=3{println!("{},{},{},{}",$r-3,$tag,$op,ns as f64/$n as f64);}
    }};
}
macro_rules! exercise {
    ($r:expr,$tag:expr,$ty:ty,$diff:ident,$keys:expr)=>{{
        let keys=&$keys;
        let mut base=<$ty>::new();
        for k in 0..2*N {if k%2==0 {base.insert(k,A::new(k));}}
        let oracle:BTreeMap<_,_>=(0..N).map(|i|(i*2,A::new(i*2))).collect();
        assert!(base.iter().eq(oracle.iter()));
        time!($r,$tag,"clone",N,for _ in 0..N{drop(bb(bb(&base).clone()));});
        time!($r,$tag,"get",N,for k in keys{bb(base.get(bb(k)));});
        time!($r,$tag,"range64",1024,for &k in &keys[..1024]{
            let s=k%(2*(N-64)); for pair in base.range(s..s+128){bb(pair);}
        });
        time!($r,$tag,"iter",N,for pair in base.iter(){bb(pair);});
        for k in keys{assert_eq!(base.get(k),oracle.get(k));}
        for &k in &keys[..1024]{
            let s=k%(2*(N-64));assert!(base.range(s..s+128).eq(oracle.range(s..s+128)));
        }
        for op in ["insert","update","remove"]{
            let mut m=base.clone();
            let mut expected=oracle.clone();
            let val=A::new(N*4);
            macro_rules! change {($m:ident,$k:ident)=>{match op {
                "insert"=>$m.insert($k+1,val.clone()),
                "update"=>$m.insert($k,val.clone()),
                _=>$m.remove(&$k),
            }}}
            time!($r,$tag,op,4096,for &k in &keys[..4096]{bb(change!(m,k));});
            for &k in &keys[..4096]{change!(expected,k);}
            assert_eq!(m.len(),expected.len());assert!(m.iter().eq(expected.iter()));
            assert!(base.iter().eq(oracle.iter()));
        }
        for op in ["diff_update","diff_mixed"]{
            let mut m=base.clone();
            let mut want=Changes::new();
            for (i,&k) in keys[..64].iter().enumerate(){
                let mode=if op=="diff_update"{0}else{i%3};
                let v=k+N*4;
                match mode{
                    0=>{m.insert(k,A::new(v));want.push((k,Some(k),Some(v)));}
                    1=>{m.remove(&k);want.push((k,Some(k),None));}
                    _=>{m.insert(k+1,A::new(v));want.push((k+1,None,Some(v)));}
                }
            }
            want.sort_unstable();
            let mut out=Changes::with_capacity(64);
            time!($r,$tag,op,32,for _ in 0..32{out.clear();$diff(bb(&base),bb(&m),&mut out);bb(&out);});
            assert_eq!(out,want);assert!(base.iter().eq(oracle.iter()));
        }
    }}
}
fn main(){
    let keys=order();
    println!("round,tree,work,ns");
    for r in 0..18{
        for i in 0..2{
            if (r+i)%2==0{exercise!(r,"imbl",Im,im_diff,keys);}
            else{exercise!(r,"cellar",Pt,pt_diff,keys);}
        }
    }
}
END
cat >stats.py <<'END'
import csv, statistics as st
rows=list(csv.DictReader(open('samples.csv')))
assert len(rows)==270
for op in dict.fromkeys(x['work'] for x in rows):
    line=[op]
    m=[]
    for tree in ['imbl','cellar']:
        r=[float(x['ns']) for x in rows if x['tree']==tree and x['work']==op]
        assert len(r)==15
        q1,med,q3=st.quantiles(r,n=4,method='inclusive')
        m.append(med)
        line.append(f'{med:,.2f} [{q1:,.2f}, {q3:,.2f}]')
    print('| '+' | '.join(line)+f' | {(m[1]/m[0]-1)*100:+.1f}% |')
END
cat >cost.rs <<'END'
#[allow(dead_code)]
#[path = "../../../crates/brew-cellar/src/btree.rs"] mod btree;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64,Ordering::Relaxed};
static EQ:AtomicU64=AtomicU64::new(0);
static CL:AtomicU64=AtomicU64::new(0);
struct Value(Arc<u64>);
impl Clone for Value{fn clone(&self)->Self{CL.fetch_add(1,Relaxed);Self(self.0.clone())}}
impl PartialEq for Value{fn eq(&self,other:&Self)->bool{EQ.fetch_add(1,Relaxed);self.0==other.0}}
fn value(k:u64)->Value{Value(Arc::new(k))}
fn reset(){EQ.store(0,Relaxed);CL.store(0,Relaxed);}
macro_rules! measure {
    ($keys:expr, $m:expr, $diff:expr)=>{{
        let mut base=$m;
        for k in 0..65536{base.insert(2*k,value(2*k));}
        for op in ["insert","update","remove","diff_update","diff_mixed"]{
            let mut m=base.clone();
            reset();
            let diff=op.starts_with("diff");
            for (i,&k) in $keys[..if diff{64}else{4096}].iter().enumerate(){
                let mode=match op {"insert"=>2,"remove"=>1,"diff_mixed"=>i%3,_=>0};
                match mode{0=>{m.insert(k,value(k+262144));},1=>{m.remove(&k);},_=>{m.insert(k+1,value(k+262144));}}
            }
            if diff{reset();$diff(&base,&m);}
            println!("{} {} {}",op,CL.load(Relaxed),EQ.load(Relaxed));
        }
    }}
}
fn main(){
    let keys=order();
    measure!(keys,imbl::OrdMap::new(),|a:&imbl::OrdMap<u64,Value>,b|assert_eq!(a.diff(b).count(),64));
    measure!(keys,btree::PersistentBTree::new(),|a:&btree::PersistentBTree<u64,Value>,b|{let mut n=0;a.diff(b,|_,_,_|n+=1);assert_eq!(n,64)});
}
fn order()->Vec<u64>{
    let mut keys:Vec<_>=(0..N).map(|i|2*i).collect();
    let mut x=524289u64;
    for i in (1..keys.len()).rev(){
        x^=x<<13;x^=x>>7;x^=x<<17;
        keys.swap(i,x as usize%(i+1));
    }
    keys
}
const N:u64=65536;
END
cat >run.sh <<'END'
#!/bin/bash
set -eu
f=../../../crates/brew-cellar/src/btree.rs
src_hash() { sed '/^#\[cfg(test)\]/,$d' "$f" | sha256sum; }
src_hash >src.sha
touch main.rs
cargo build --locked --release
sha256sum main.rs Cargo.toml Cargo.lock target/release/map-bench >sha
taskset -c 12 target/release/map-bench >samples.csv
src_hash | diff - src.sha
END
cat >profile.sh <<'END'
set -eu
rustc --edition 2024 -O cost.rs --extern imbl=$(ls target/release/deps/libimbl-*.rlib|head -1) -L dependency=target/release/deps -o cost
./cost
END
cat >sweep.sh <<'END'
set -eu
base=$1
for c in 16 32 64; do
 dir="$base/c$c"
 mkdir -p "$dir"
 cp Cargo.toml Cargo.lock stats.py "$dir"
 sed 's|../../../crates/brew-cellar/src/btree.rs|btree.rs|' main.rs >"$dir/main.rs"
 sed "s/const CAPACITY: usize = 32;/const CAPACITY: usize = $c;/" "$base/btree.rs" >"$dir/btree.rs"
 (cd "$dir";  CARGO_TARGET_DIR=../../target cargo build --offline --locked --release; sha256sum ../../target/release/map-bench btree.rs; taskset -c 12 ../../target/release/map-bench >samples.csv; python3 stats.py) > "$dir/result" 2>&1
done
END
cargo generate-lockfile
bash run.sh
python3 stats.py
bash profile.sh
mkdir -p fourth
cp ../../../crates/brew-cellar/src/btree.rs sha src.sha samples.csv target/release/map-bench fourth/
bash sweep.sh fourth
cat fourth/c*/result
```
