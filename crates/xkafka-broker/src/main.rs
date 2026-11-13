//! Broker binary entry: hand-rolled flag parsing (no clap — the surface
//! is small and offline), env-var arg injection for containers, and a
//! version banner stamped by build.rs.

use std::env;
use xkafka_broker::{Broker, BrokerConfig, Voter};

#[tokio::main]
async fn main() {
    // `XKAFKA_ARGS` lets a container change flags without rewriting the
    // ENTRYPOINT: the value is word-split and prepended to argv.
    let mut args = split_env_args(env::var("XKAFKA_ARGS").unwrap_or_default())
        .into_iter()
        .chain(env::args().skip(1));
    let mut config = BrokerConfig::new(1, std::path::PathBuf::from("data"));
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--id" => config.node_id = need(&mut args, "--id").parse().expect("node id"),
            "--port" => config.listen_port = need(&mut args, "--port").parse().expect("port"),
            "--dir" => config.dir = std::path::PathBuf::from(need(&mut args, "--dir")),
            "--cluster-id" => config.cluster_id = Some(need(&mut args, "--cluster-id")),
            "--voter" => config.voters.push(parse_voter(&need(&mut args, "--voter"))),
            "--election-ticks" => {
                config.election_ticks =
                    need(&mut args, "--election-ticks").parse().expect("ticks")
            }
            "--isr-timeout-ticks" => {
                config.isr_timeout_ticks =
                    need(&mut args, "--isr-timeout-ticks").parse().expect("ticks")
            }
            "--tick-ms" => {
                config.tick_ms = need(&mut args, "--tick-ms").parse().expect("milliseconds")
            }
            "--persistence" => {
                config.persistence_mode = match need(&mut args, "--persistence").as_str() {
                    "durable" => xkafka_storage::PersistenceMode::Durable,
                    "mapped" => xkafka_storage::PersistenceMode::Mapped,
                    other => panic!("unknown persistence mode {other} (durable|mapped)"),
                };
            }
            "--msync-interval-ms" => {
                config.msync_interval_ms =
                    need(&mut args, "--msync-interval-ms").parse().expect("ms")
            }
            "--low-latency" => {
                config.low_latency = true;
            }
            "--metrics-port" => {
                config.metrics_port =
                    Some(need(&mut args, "--metrics-port").parse().expect("port"))
            }
            "--disk-reserve-bytes" => {
                config.disk_reserve_bytes =
                    need(&mut args, "--disk-reserve-bytes").parse().expect("bytes")
            }
            "--allow-auto-topic-creation" => config.allow_auto_topic_creation = true,
            "--tls-cert" => {
                config.tls_cert = Some(std::path::PathBuf::from(need(&mut args, "--tls-cert")))
            }
            "--tls-key" => {
                config.tls_key = Some(std::path::PathBuf::from(need(&mut args, "--tls-key")))
            }
            "--quota-principal-bytes" => {
                config.quota_principal_bytes_per_sec =
                    need(&mut args, "--quota-principal-bytes").parse().expect("bytes per second");
            }
            "--quota-client-bytes" => {
                config.quota_client_bytes_per_sec =
                    need(&mut args, "--quota-client-bytes").parse().expect("quota bytes")
            }
            "--sasl-plain-users" => {
                config.sasl_plain_users = parse_users(&need(&mut args, "--sasl-plain-users"))
            }
            "--sasl-scram-file" => {
                config.sasl_scram_file =
                    Some(std::path::PathBuf::from(need(&mut args, "--sasl-scram-file")))
            }
            "--acl-file" => {
                config.acl_file = Some(std::path::PathBuf::from(need(&mut args, "--acl-file")))
            }
            "--allow-unclean-election" => config.allow_unclean_election = true,
            "--make-scram" => {
                // Credential generator: prints one file line for the user,
                // password read from stdin (never an argv — it would land in
                // shell history and process listings).
                let user = need(&mut args, "--make-scram");
                let mut password = String::new();
                std::io::Read::read_to_string(&mut std::io::stdin(), &mut password)
                    .expect("read password from stdin");
                let password = password.trim_end_matches(['\r', '\n']);
                let salt = xkafka_broker::scram_salt();
                let credential = xkafka_broker::scram_credential(password.as_bytes(), &salt, 4096);
                println!(
                    "{user}:{}:{}:{}:{}",
                    credential.iterations,
                    xkafka_broker::scram_base64(&credential.salt),
                    xkafka_broker::scram_base64(&credential.stored_key),
                    xkafka_broker::scram_base64(&credential.server_key)
                );
                return;
            }
            "--version" | "-V" => {
                println!("xkafka-broker {} (git {})", env!("CARGO_PKG_VERSION"), build_version());
                return;
            }
            "--help" | "-h" => {
                eprintln!(
                    "xkafka-broker --id N --port N --dir PATH --cluster-id ID --voter ID@HOST:PORT --election-ticks N --isr-timeout-ticks N --tick-ms N --persistence durable|mapped --msync-interval-ms N --low-latency --metrics-port N --sasl-plain-users user:pass,user2:pass2 --quota-client-bytes N --quota-principal-bytes N --tls-cert PATH --tls-key PATH --disk-reserve-bytes N --sasl-scram-file PATH --acl-file PATH --allow-unclean-election --allow-auto-topic-creation --make-scram USER < password\n\nEvery flag can also arrive via XKAFKA_ARGS (word-split, prepended to argv)."
                );
                return;
            }
            other => panic!("unknown argument {other}"),
        }
    }
    let broker = Broker::start(config).await.expect("broker failed to start");
    xkafka_broker::xlog_info!("listening", "port", broker.port());
    let _ = tokio::signal::ctrl_c().await;
    broker.shutdown().await;
}

/// The stamped build version (git describe, or "dev" outside a checkout).
pub fn build_version() -> &'static str {
    env!("XKAFKA_BUILD_VERSION")
}

/// Split an `XKAFKA_ARGS` value into words. Quoted segments keep their
/// spaces (user:pass pairs never contain spaces today, but data paths
/// might); empty input yields no words.
pub fn split_env_args(text: String) -> Vec<String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    for ch in text.chars() {
        match quote {
            Some(q) if ch == q => quote = None,
            Some(_) => current.push(ch),
            None => match ch {
                '"' | '\'' => quote = Some(ch),
                c if c.is_whitespace() => {
                    if !current.is_empty() {
                        words.push(std::mem::take(&mut current));
                    }
                }
                c => current.push(c),
            },
        }
    }
    if !current.is_empty() {
        words.push(current);
    }
    words
}

fn need(args: &mut impl Iterator<Item = String>, flag: &str) -> String {
    args.next().unwrap_or_else(|| panic!("{flag} needs a value"))
}

fn parse_voter(text: &str) -> Voter {
    let (id, rest) = text.split_once('@').expect("voter form is id@host:port");
    let (host, port) = rest.rsplit_once(':').expect("voter form is id@host:port");
    Voter {
        id: id.parse().expect("voter id"),
        host: host.to_string(),
        port: port.parse().expect("voter port"),
    }
}

fn parse_users(text: &str) -> Vec<(String, String)> {
    text.split(',')
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            let (user, pass) = entry
                .split_once(':')
                .unwrap_or_else(|| panic!("sasl user form is user:pass, got {entry}"));
            (user.to_string(), pass.to_string())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::split_env_args;

    #[test]
    fn env_args_split_on_whitespace_and_drop_empties() {
        assert!(split_env_args(String::new()).is_empty());
        assert_eq!(
            split_env_args("  --id   1  --port 9092 ".into()),
            ["--id", "1", "--port", "9092"]
        );
    }

    #[test]
    fn env_args_quoted_segments_keep_their_spaces() {
        assert_eq!(
            split_env_args("--dir \"/opt/x kafka data\"".into()),
            ["--dir", "/opt/x kafka data"]
        );
    }

    #[test]
    fn version_banner_names_the_source_stamp() {
        assert!(super::build_version().len() >= 3);
    }
}
