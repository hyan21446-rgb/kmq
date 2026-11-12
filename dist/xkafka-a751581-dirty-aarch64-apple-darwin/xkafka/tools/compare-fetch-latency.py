#!/usr/bin/env python3
"""Compare event Fetch against the previous 20ms wait loop in an isolated copy.
No changes to the working source tree; offline release builds, alternating runs.
"""
import argparse
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
POLLING = '''async fn write_fetch(
    stream: &mut TcpStream,
    io: &Arc<DataPlane>,
    header: &RequestHeader,
    req: &FetchRequest,
    stop: &AtomicBool,
) -> bool {
    let start = std::time::Instant::now();
    let limit = Duration::from_millis(req.max_wait_ms.max(0) as u64);
    loop {
        if io.halted() { return false; }
        let (body, ready) = io.fetch(req).await;
        if io.halted() { return false; }
        if ready || start.elapsed() >= limit || stop.load(Ordering::SeqCst) {
            return write_response(stream, header.api_key, header.api_version, header.correlation_id, &body)
                .await.is_ok();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
'''


def build(root, target):
    env = dict(os.environ, CARGO_TARGET_DIR=str(target))
    subprocess.run(['cargo', 'build', '--offline', '--release', '-p', 'xkafka-broker',
                    '--example', 'fetch_latency'], cwd=root, env=env, check=True)
    return target / 'release' / 'examples' / 'fetch_latency'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--samples', type=int, default=300)
    parser.add_argument('--rounds', type=int, default=3)
    args = parser.parse_args()
    if args.samples < 1 or args.rounds < 1:
        parser.error('samples and rounds must be positive')
    with tempfile.TemporaryDirectory(prefix='xkafka-polling-') as temporary:
        baseline = Path(temporary)
        shutil.copytree(ROOT / 'crates', baseline / 'crates')
        for name in ['Cargo.toml', 'Cargo.lock']:
            shutil.copy2(ROOT / name, baseline / name)
        source = baseline / 'crates/xkafka-broker/src/lib.rs'
        code = source.read_text()
        start = code.index('async fn write_fetch(')
        end = code.index('\nfn dispatch(', start)
        source.write_text(code[:start] + POLLING + '\n' + code[end:])
        binaries = {'polling': build(baseline, ROOT / 'target/fetch-polling-build'),
                    'event': build(ROOT, ROOT / 'target')}
        report = {'platform': platform.platform(), 'machine': platform.machine(),
                  'samples_per_run': args.samples, 'rounds': args.rounds,
                  'metric': 'fetch_from_produce_start_ms', 'results': []}
        for number in range(args.rounds):
            order = ['polling', 'event'] if number % 2 == 0 else ['event', 'polling']
            for mode in order:
                result = subprocess.run([str(binaries[mode]), str(args.samples)],
                                        capture_output=True, text=True, check=True, timeout=180)
                values = re.search(r'p50=([\d.]+) p95=([\d.]+) p99=([\d.]+) max=([\d.]+)', result.stdout)
                if values is None:
                    raise RuntimeError('missing benchmark output: ' + result.stdout)
                report['results'].append(dict(round=number + 1, mode=mode,
                    **dict(zip(['p50', 'p95', 'p99', 'max'], map(float, values.groups())))))
        print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
