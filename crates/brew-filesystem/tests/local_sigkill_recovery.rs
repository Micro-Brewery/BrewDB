//! C9 tests process death only. A successful write can also land without an ACK.
#![cfg(unix)]

use brew_filesystem::{FileId, FileSystem, FsCapabilities, LocalFileSystem};
use std::{
    env, fs,
    io::{BufRead, BufReader, ErrorKind, Write},
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Command, Stdio},
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const CHILD_ROOT: &str = "BREW_TEST_C9_CHILD_ROOT";

fn write_loop(root: &Path) {
    futures_executor::block_on(async {
        let store = LocalFileSystem::at(root).await.unwrap();
        let _prefix = store.try_lock("objects").unwrap();
        let mut version = store
            .put_immutable("head", &0u64.to_le_bytes())
            .await
            .unwrap();
        let mut pipe = std::io::stdout().lock();
        // Bound child lifetime even if the parent unexpectedly exits.
        for i in 1..=1024u64 {
            let bytes = i.to_le_bytes();
            store
                .put_immutable(&format!("objects/{i}"), &bytes)
                .await
                .unwrap();
            // Odd acknowledgements are immutable creates, even ones are Head updates.
            writeln!(pipe, "ACK {}", 2 * i - 1).unwrap();
            pipe.flush().unwrap();
            version = store
                .compare_and_swap("head", &version, &bytes)
                .await
                .unwrap();
            writeln!(pipe, "ACK {}", 2 * i).unwrap();
            pipe.flush().unwrap();
        }
    });
}
#[test]
fn local_sigkill_recovery() {
    if let Some(root) = env::var_os(CHILD_ROOT) {
        write_loop(Path::new(&root));
        return;
    }
    futures_executor::block_on(async {
        let tmp = env::temp_dir().join(FileId::new_v7().to_string());
        fs::create_dir(&tmp).unwrap();
        for round in 0..100 {
            let root = tmp.join(round.to_string());
            let mut child = Command::new(env::current_exe().unwrap())
                .args(["--exact", "local_sigkill_recovery", "--nocapture"])
                .env(CHILD_ROOT, &root)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut acks = BufReader::new(child.stdout.take().unwrap())
                .lines()
                .map(|line| line.unwrap())
                .filter_map(|line| line.strip_prefix("ACK ").map(|s| s.parse::<u64>().unwrap()));
            assert_eq!(acks.next(), Some(1));
            assert_eq!(acks.next(), Some(2));
            let jitter = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .subsec_nanos()
                % 2_000_000;
            thread::sleep(Duration::from_nanos(jitter.into()));
            child.kill().unwrap();
            assert_eq!(child.wait().unwrap().signal(), Some(libc::SIGKILL));
            // Include acknowledgements already in the kernel pipe when the signal landed.
            let acknowledged = acks.fold(2, |prev, n| {
                assert_eq!(n, prev + 1);
                n
            });
            let last = acknowledged / 2;
            let created = acknowledged.div_ceil(2);
            let store = LocalFileSystem::at(&root).await.unwrap();
            let head = store.get("head").await.unwrap();
            let latest = u64::from_le_bytes(head.bytes.try_into().unwrap());
            assert!(
                (last..=created).contains(&latest),
                "round {round}: acknowledged {last}, recovered {latest}"
            );
            for n in 1..=created {
                assert_eq!(
                    store.get(&format!("objects/{n}")).await.unwrap().bytes,
                    n.to_le_bytes()
                );
            }
            // SIGKILL releases both descriptor and publication locks.
            drop(store.try_lock("objects").unwrap());
            store
                .compare_and_swap("head", &head.meta.version, b"reopened")
                .await
                .unwrap();
            fs::remove_dir_all(root).unwrap();
        }
        fs::remove_dir(tmp).unwrap();
    });
}

#[test]
fn exact_prefix_excludes_other_processes() {
    const PEER: &str = "BREW_PREFIX_LOCK_PEER";
    futures_executor::block_on(async {
        if let Some(root) = env::var_os(PEER) {
            let peer = LocalFileSystem::at(root).await.unwrap();
            assert_eq!(
                peer.try_lock("db/a").unwrap_err().kind(),
                ErrorKind::WouldBlock
            );
            drop(peer.try_lock("db/b").unwrap());
            return;
        }

        let root = env::temp_dir().join(FileId::new_v7().to_string());
        let fs = LocalFileSystem::at(&root).await.unwrap();
        assert!(fs.capabilities().contains(FsCapabilities::PREFIX_LOCK));
        assert_eq!(
            fs.try_lock("../other").unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        let held = fs.try_lock("db/a").unwrap();
        assert_eq!(
            fs.try_lock("db/a").unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        let status = Command::new(env::current_exe().unwrap())
            .args(["--exact", "exact_prefix_excludes_other_processes"])
            .env(PEER, &root)
            .stdout(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
        assert!(fs.list("").await.unwrap().is_empty());
        let tag = fs.put_immutable("db/a/head", b"one").await.unwrap();
        fs.compare_and_swap("db/a/head", &tag, b"two")
            .await
            .unwrap();
        assert_eq!(fs.list("db/a").await.unwrap(), ["db/a/head"]);
        drop(held);
        drop(fs.try_lock("db/a").unwrap());
        fs::remove_dir_all(root).unwrap();
    });
}
