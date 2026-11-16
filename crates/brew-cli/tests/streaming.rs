//! A batch client must receive each complete request while stdin remains open.

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start() -> (Running, Receiver<String>) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_brew"))
        .args(["-batch", "-csv", "-noheader"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("start brew");
    let stdout = child.stdout.take().expect("stdout");
    let (sender, output) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if sender.send(line.expect("read stdout")).is_err() {
                break;
            }
        }
    });
    (Running(child), output)
}

fn through(output: &Receiver<String>, marker: &str) -> Vec<String> {
    let mut rows = Vec::new();
    loop {
        let line = output
            .recv_timeout(Duration::from_secs(10))
            .expect("a complete request must finish before stdin is closed");
        if line == marker {
            return rows;
        }
        rows.push(line);
    }
}

#[test]
fn batch_requests_share_database_state_without_closing_stdin() {
    let (mut running, output) = start();
    let input = running.0.stdin.as_mut().unwrap();
    writeln!(input, "CREATE TEMP TABLE kept(v INTEGER);\nINSERT INTO kept VALUES (7);\nSELECT\n v FROM kept;\n.print first_done").unwrap();
    input.flush().unwrap();
    assert_eq!(through(&output, "first_done"), ["7"]);
    writeln!(input, "INSERT INTO kept VALUES (11);\nSELECT SUM(v) FROM kept;\n.print second_done")
        .unwrap();
    input.flush().unwrap();
    assert_eq!(through(&output, "second_done"), ["18"]);
    running.0.stdin.take();
    assert!(running.0.wait().unwrap().success());
}

#[test]
fn batch_still_executes_an_unterminated_statement_at_eof() {
    let (mut running, output) = start();
    let mut input = running.0.stdin.take().unwrap();
    write!(input, "SELECT 42").unwrap();
    drop(input);
    assert_eq!(output.recv_timeout(Duration::from_secs(10)).unwrap(), "42");
    assert!(running.0.wait().unwrap().success());
}
