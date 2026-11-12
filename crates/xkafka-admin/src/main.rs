//! Thin shell: argv handling only; every behavior lives in the lib so
//! tests can drive it against a real broker.
#[tokio::main]
async fn main() {
    // XKAFKA_ARGS-style env passthrough is the broker's knob; the admin
    // tool takes a plain argv.
    let mut args = std::env::args().skip(1);
    let addr = match args.next().as_deref() {
        Some(flag) if flag == "--addr" => args.next().expect("--addr needs host:port"),
        other => {
            eprintln!(
                "xkafka-admin --addr HOST:PORT <command>\n\
                 commands:\n\
                 \x20 cluster                     brokers, controller, cluster id\n\
                 \x20 topics                      topics with partition counts and ISR health\n\
                 \x20 topic-create NAME P RF      create a topic (P partitions, RF replicas)\n\
                 \x20 offsets NAME                earliest/latest offsets per partition\n\
                 \x20 groups                      consumer groups and their members\n\
                 \x20 produce NAME P VALUE...     append records (smoke test)\n\
                 \x20 tail NAME P [MAX]           read the last MAX records (smoke test)\n\
                 \n\
                 got: {other:?}"
            );
            return;
        }
    };
    let command = args.next().expect("command required");
    let rest: Vec<String> = args.collect();
    let addr = if addr.contains(':') { addr } else { format!("{addr}:9092") };
    match xkafka_admin::run(&addr, &command, &rest).await {
        Ok(text) => print!("{text}"),
        Err(error) => {
            eprintln!("error: {error}");
            std::process::exit(1);
        }
    }
}
