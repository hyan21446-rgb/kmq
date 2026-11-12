use std::env;
use std::path::PathBuf;

use xkafka_broker::{Broker, BrokerConfig, Voter};

#[tokio::main]
async fn main() {
    let mut config = BrokerConfig::new(1, PathBuf::from("data"));
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--id" => config.node_id = need(&mut args, "--id").parse().expect("node id"),
            "--port" => config.listen_port = need(&mut args, "--port").parse().expect("port"),
            "--dir" => config.dir = PathBuf::from(need(&mut args, "--dir")),
            "--cluster-id" => config.cluster_id = Some(need(&mut args, "--cluster-id")),
            "--election-ticks" => {
                config.election_ticks = need(&mut args, "--election-ticks").parse().expect("election ticks")
            }
            "--voter" => config.voters.push(parse_voter(&need(&mut args, "--voter"))),
            "--disk-reserve-bytes" => {
                config.disk_reserve_bytes = need(&mut args, "--disk-reserve-bytes")
                    .parse()
                    .expect("--disk-reserve-bytes takes a byte count");
            }
            "--tls-cert" => {
                config.tls_cert = Some(std::path::PathBuf::from(need(&mut args, "--tls-cert")))
            }
            "--tls-key" => {
                config.tls_key = Some(std::path::PathBuf::from(need(&mut args, "--tls-key")))
            }
            "--quota-client-bytes" => {
                config.quota_client_bytes_per_sec =
                    need(&mut args, "--quota-client-bytes").parse().expect("quota bytes")
            }
            "--sasl-plain-users" => {
                config.sasl_plain_users = parse_users(&need(&mut args, "--sasl-plain-users"))
            }
            "--help" | "-h" => {
                eprintln!(
                    "xkafka-broker --id N --port N --dir PATH --cluster-id ID --voter ID@HOST:PORT --election-ticks N --sasl-plain-users user:pass,user2:pass2 --quota-client-bytes N --tls-cert PATH --tls-key PATH --disk-reserve-bytes N"
                );
                return;
            }
            other => panic!("unknown argument {other}"),
        }
    }
    let broker = Broker::start(config).await.expect("broker failed to start");
    eprintln!("xkafka-broker listening on {}", broker.port());
    let _ = tokio::signal::ctrl_c().await;
    broker.shutdown().await;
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
