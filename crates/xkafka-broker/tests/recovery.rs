//! Process-level recovery: Child::kill uses SIGKILL on Unix, bypassing Rust Drop.
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;
use xkafka_client::{record_values, Client, READ_UNCOMMITTED};

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start(dir: &Path) -> (Process, String) {
    let mut child = Process(
        Command::new(env!("CARGO_BIN_EXE_xkafka-broker"))
            .arg("--dir")
            .arg(dir)
            .arg("--port")
            .arg("0")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stderr = child.0.stderr.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut diagnostics = String::new();
    loop {
        let line = rx
            .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
            .unwrap_or_else(|e| panic!("broker failed to start: {e}\n{diagnostics}"));
        // The startup handshake: the binary logs a structured
        // `listening` event; extract the port from its JSON line.
        if let Some(rest) = line.split("\"event\":\"listening\",\"port\":\"").nth(1) {
            if let Some(port) = rest.split('"').next() {
                return (child, format!("127.0.0.1:{port}"));
            }
        }
        diagnostics.push_str(&line);
        diagnostics.push('\n');
    }
}

#[tokio::test]
async fn killed_broker_releases_directory_and_preserves_acknowledged_records() {
    let dir = std::env::temp_dir().join(format!("xkafka-kill-{}", uuid::Uuid::new_v4()));
    let (mut first, addr) = start(&dir);
    let mut client = Client::connect(&addr).await.unwrap();
    client.create_topic("durable", 1, 1).await.unwrap();
    assert_eq!(
        client
            .produce("durable", 0, &[b"before-kill"], 1)
            .await
            .unwrap(),
        0
    );

    let rejected = Command::new(env!("CARGO_BIN_EXE_xkafka-broker"))
        .arg("--dir")
        .arg(&dir)
        .output()
        .unwrap();
    assert!(!rejected.status.success(), "second writer must be rejected");
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("in use"));
    first.0.kill().unwrap();
    first.0.wait().unwrap();
    drop(client);

    let (second, addr) = start(&dir);
    let mut client = Client::connect(&addr).await.unwrap();
    let fetched = client
        .fetch("durable", 0, 0, READ_UNCOMMITTED)
        .await
        .unwrap();
    assert_eq!(record_values(&fetched), vec![b"before-kill".to_vec()]);
    assert_eq!(
        client
            .produce("durable", 0, &[b"after-kill"], 1)
            .await
            .unwrap(),
        1
    );
    drop(client);
    drop(second);
    std::fs::remove_dir_all(dir).unwrap();
}
