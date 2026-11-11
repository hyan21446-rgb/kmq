//! Smoke against kafka-clients 3.9.1. Run python3 scripts/prepare-interop.py first.
//! Client version: kafka-clients 3.9.1 (slf4j-api 1.7.36).

use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use xkafka_broker::{Broker, BrokerConfig};

fn jars() -> (PathBuf, PathBuf) {
    let root = std::env::var_os("XKAFKA_INTEROP_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/interop"));
    (root.join("kafka-clients-3.9.1.jar"), root.join("slf4j-api-1.7.36.jar"))
}

async fn run_java(classpath: &str, mode: &str, addr: &str) {
    let classpath = classpath.to_string();
    let mode_arg = mode.to_string();
    let addr = addr.to_string();
    let output = tokio::task::spawn_blocking(move || {
        Command::new("java")
            .arg("-cp")
            .arg(classpath)
            .arg("InteropSmoke")
            .arg(mode_arg)
            .arg(addr)
            .output()
            .expect("java")
    })
    .await
    .expect("java task");
    assert!(
        output.status.success(),
        "java {mode} status {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn kafka_clients_391_create_produce_commit_and_reread() {
    let (clients, slf4j) = jars();
    assert!(clients.is_file(), "missing kafka-clients jar at {}; run python3 scripts/prepare-interop.py", clients.display());
    assert!(slf4j.is_file(), "missing slf4j jar at {}; run python3 scripts/prepare-interop.py", slf4j.display());
    let class_dir = std::env::temp_dir().join(format!("xkafka-interop-classes-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&class_dir);
    std::fs::create_dir_all(&class_dir).unwrap();
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/java/InteropSmoke.java");
    let compile_cp = format!("{}:{}", clients.display(), slf4j.display());
    let compiled = Command::new("javac")
        .arg("--release")
        .arg("11")
        .arg("-cp")
        .arg(&compile_cp)
        .arg("-d")
        .arg(&class_dir)
        .arg(&source)
        .output()
        .expect("javac");
    assert!(
        compiled.status.success(),
        "javac\n{}",
        String::from_utf8_lossy(&compiled.stderr)
    );
    let classpath = format!("{}:{}", compile_cp, class_dir.display());

    let dir = std::env::temp_dir().join(format!("xkafka-interop-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let broker = Broker::start(BrokerConfig::new(1, &dir)).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());
    run_java(&classpath, "write", &addr).await;
    run_java(&classpath, "idempotent", &addr).await;
    // Exercises ListGroups/DescribeGroups/DescribeConfigs/DeleteTopics through
    // the official AdminClient; the "interop" group must still exist here.
    run_java(&classpath, "admin", &addr).await;
    broker.shutdown().await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let broker = Broker::start(BrokerConfig::new(1, &dir)).await.expect("restart");
    let addr = format!("127.0.0.1:{}", broker.port());
    run_java(&classpath, "read", &addr).await;
    run_java(&classpath, "read-idempotent", &addr).await;
    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&class_dir);
}
