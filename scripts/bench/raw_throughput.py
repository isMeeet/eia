#!/usr/bin/env python3
"""Interleaved native redis-benchmark RESP2 throughput runs."""
import argparse
import csv
import io
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from tcp_compare import rss, server

SERVERS = {'eia-lru': ('eia', 'lru'), 'eia-gdsf': ('eia', 'gdsf'),
           'eia-adaptive': ('eia', 'adaptive'), 'redis': ('redis-server', 'allkeys-lru'),
           'valkey': ('valkey-server', 'allkeys-lru'), 'memcached': ('memcached', 'default')}
FIELDS = ('round', 'server', 'tool', 'operation', 'clients', 'pipeline', 'requests', 'ops_s', 'p50_us',
          'p95_us', 'p99_us', 'rss_bytes', 'peak_rss_bytes', 'client_cpu_pct', 'server_cpu_pct')


def benchmark_supports_seed(help_text):
    return '--seed <num>' in help_text


def redis_benchmark_command(port, operation, clients, pipeline, requests, keyspace,
                            value_bytes, supports_seed):
    cmd = ['redis-benchmark', '-h', '127.0.0.1', '-p', str(port), '-c', str(clients),
           '-n', str(requests), '-P', str(pipeline), '-r', str(keyspace), '-d',
           str(value_bytes)]
    if supports_seed:
        cmd.extend(['--seed', '17'])
    return cmd + ['--csv', '-t', operation]


def process_cpu(pid):
    try:
        fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf('SC_CLK_TCK')
    except (OSError, IndexError, ValueError):
        return 0.0


def run_benchmark(port, pid, operation, clients, pipeline, requests, keyspace, value_bytes,
                  kind, memcached_tool, supports_seed):
    if kind == 'memcached':
        cmd = [memcached_tool, str(port), str(clients), str(pipeline), str(requests),
               str(keyspace), str(value_bytes), operation.upper()]
    else:
        cmd = redis_benchmark_command(port, operation, clients, pipeline, requests,
                                      keyspace, value_bytes, supports_seed)
    start_cpu = process_cpu(pid)
    start = time.monotonic()
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
    elapsed = time.monotonic() - start
    server_cpu = process_cpu(pid) - start_cpu
    if result.returncode:
        raise RuntimeError(f'{cmd}: {result.stderr[-1000:]} {result.stdout[-1000:]}')
    if kind == 'memcached':
        parts = result.stdout.strip().split(',')
        if len(parts) != 4:
            raise RuntimeError(f'unexpected native Memcached CSV: {result.stdout[:500]}')
        row = dict(rps=parts[0], p50_us=parts[1], p95_us=parts[2], p99_us=parts[3])
    else:
        parsed = list(csv.DictReader(io.StringIO(result.stdout)))
        if len(parsed) != 1:
            raise RuntimeError(f'unexpected redis-benchmark CSV: {result.stdout[:500]}')
        row = parsed[0]
        row.update({f'p{p}_us': float(row[f'p{p}_latency_ms']) * 1000 for p in (50, 95, 99)})
    # /usr/bin/time is not required: subprocess child CPU includes redis-benchmark itself.
    # Python's RUSAGE_CHILDREN is cumulative, so capture it around each invocation.
    return row, elapsed, server_cpu


def write_summary(rows, path):
    with open(path, 'w') as out:
        out.write('# Track 1 — Raw throughput\n\n')
        out.write('RESP2 uses redis-benchmark; Memcached ASCII uses a native buffered Rust fallback. '
                  'Memcached pipeline latency is batch completion latency assigned to each request, '
                  'so compare its P=16 latency cautiously. CSV rows are separate SET and GET. '
                  'CPU% is process CPU time / elapsed wall time × 100.\n\n')
        out.write('| Server | Tool | Operation | Clients | P | Timed requests | Runs | ops/s min / median / max | median p50/p95/p99 µs | median client/server CPU% | median RSS MiB |\n')
        out.write('|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|\n')
        for key in sorted({(r['server'], r['operation'], r['clients'], r['pipeline']) for r in rows}):
            subset = [r for r in rows if (r['server'], r['operation'], r['clients'], r['pipeline']) == key]
            med = lambda field: statistics.median(float(r[field]) for r in subset)
            values = [float(r['ops_s']) for r in subset]
            out.write(f'| {key[0]} | {subset[0]["tool"]} | {key[1]} | {key[2]} | {key[3]} | {subset[0]["requests"]} | {len(subset)} | '
                      f'{min(values):.0f} / {statistics.median(values):.0f} / {max(values):.0f} | '
                      f'{med("p50_us"):.1f}/{med("p95_us"):.1f}/{med("p99_us"):.1f} | '
                      f'{med("client_cpu_pct"):.1f}/{med("server_cpu_pct"):.1f} | '
                      f'{med("rss_bytes")/1048576:.2f} |\n')


def parse_positive_int_list(raw):
    parts = [part.strip() for part in raw.split(',')]
    if not parts or any(not part for part in parts):
        raise argparse.ArgumentTypeError('expected a comma-separated list of positive integers')
    values = []
    for part in parts:
        try:
            value = int(part)
        except ValueError as error:
            raise argparse.ArgumentTypeError(f'invalid positive integer {part!r}') from error
        if value < 1:
            raise argparse.ArgumentTypeError(f'clients and pipelines must be positive, got {value}')
        values.append(value)
    return values


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--rounds', type=int, default=5)
    ap.add_argument('--clients', type=parse_positive_int_list, default='1,16,64')
    ap.add_argument('--pipelines', type=parse_positive_int_list, default='1,16')
    ap.add_argument('--requests', type=int, default=5000)
    ap.add_argument('--requests-p16', type=int, default=200000,
                    help='timed requests for P=16; separate from --requests for P=1')
    ap.add_argument('--warmup-requests', type=int, default=1000)
    ap.add_argument('--cooldown-s', type=float, default=2)
    ap.add_argument('--servers', default=','.join(SERVERS))
    ap.add_argument('--max-bytes', type=int, default=4 * 1024 * 1024)
    ap.add_argument('--keyspace', type=int, default=128)
    ap.add_argument('--value-bytes', type=int, default=64)
    ap.add_argument('--raw-csv', required=True)
    ap.add_argument('--summary-md', required=True)
    args = ap.parse_args()
    if min(args.rounds, args.requests, args.requests_p16, args.keyspace, args.value_bytes, args.max_bytes) < 1 or args.warmup_requests < 0 or args.cooldown_s < 0:
        ap.error('invalid run settings')
    if not shutil.which('redis-benchmark'):
        raise SystemExit('redis-benchmark is required for RESP2 raw throughput')
    print('RESP2 load tool:', subprocess.run(['redis-benchmark', '--version'], capture_output=True,
                                       text=True, check=True).stdout.strip(), file=sys.stderr)
    help_result = subprocess.run(['redis-benchmark', '--help'], capture_output=True,
                                 text=True, check=True)
    help_text = help_result.stdout + help_result.stderr
    if '--csv' not in help_text:
        raise SystemExit('redis-benchmark does not support the required --csv output')
    supports_seed = benchmark_supports_seed(help_text)
    print('RESP2 key RNG:', 'fixed --seed 17' if supports_seed else
          'tool default (installed version has no --seed option)', file=sys.stderr)
    tempdir = tempfile.TemporaryDirectory(prefix='eia-bench-')
    memcached_tool = str(Path(tempdir.name) / 'memcached_load')
    selected = []
    for name in args.servers.split(','):
        if name not in SERVERS:
            ap.error(f'unsupported server {name}')
        binary, policy = SERVERS[name]
        if binary != 'eia' and not shutil.which(binary):
            print(f'SKIP {name}: {binary} unavailable', file=sys.stderr)
        else:
            selected.append((name, binary, policy))
    if not selected:
        ap.error('no requested server binary is available')
    if any(kind == 'memcached' for _, kind, _ in selected):
        subprocess.run(['rustc', '-O', 'scripts/bench/memcached_load.rs', '-o', memcached_tool], check=True)
        print('Memcached ASCII load tool: native buffered Rust fallback', file=sys.stderr)
    rows = []
    Path(args.raw_csv).parent.mkdir(parents=True, exist_ok=True)
    try:
        for round_number in range(1, args.rounds + 1):
            order = selected[(round_number - 1) % len(selected):] + selected[:(round_number - 1) % len(selected):]
            for operation in ('set', 'get'):
                for clients in args.clients:
                    for pipeline in args.pipelines:
                        timed_requests = args.requests_p16 if pipeline == 16 else args.requests
                        for name, binary, policy in order:
                            with server(binary, policy, args.max_bytes) as (port, pid):
                                # Prepare identical keyspace before GET; warmup is excluded.
                                if operation == 'get':
                                    run_benchmark(port, pid, 'set', 1, 1,
                                                  args.keyspace * 4, args.keyspace, args.value_bytes,
                                                  binary, memcached_tool, supports_seed)
                                run_benchmark(port, pid, operation, clients, pipeline,
                                              args.warmup_requests, args.keyspace, args.value_bytes,
                                              binary, memcached_tool, supports_seed)
                                import resource
                                before = resource.getrusage(resource.RUSAGE_CHILDREN)
                                sample, elapsed, server_cpu = run_benchmark(
                                    port, pid, operation, clients, pipeline, timed_requests,
                                    args.keyspace, args.value_bytes, binary, memcached_tool,
                                    supports_seed)
                                after = resource.getrusage(resource.RUSAGE_CHILDREN)
                                client_cpu = ((after.ru_utime + after.ru_stime) -
                                              (before.ru_utime + before.ru_stime))
                                rows.append(dict(round=round_number, server=name,
                                                 tool='native-rust-ascii' if binary == 'memcached' else 'redis-benchmark',
                                                 operation=operation.upper(),
                                                 clients=clients, pipeline=pipeline,
                                                 requests=timed_requests, ops_s=sample['rps'],
                                                 p50_us=float(sample['p50_us']),
                                                 p95_us=float(sample['p95_us']),
                                                 p99_us=float(sample['p99_us']),
                                                 rss_bytes=rss(pid), peak_rss_bytes=rss(pid, 'VmHWM:'),
                                                 client_cpu_pct=round(client_cpu / elapsed * 100, 2),
                                                 server_cpu_pct=round(server_cpu / elapsed * 100, 2)))
                            print(f'round={round_number} {name} {operation} c={clients} P={pipeline} '
                                  f'rps={sample["rps"]}', file=sys.stderr)
                            time.sleep(args.cooldown_s)
    finally:
        tempdir.cleanup()
        with open(args.raw_csv, 'w', newline='') as out:
            writer = csv.DictWriter(out, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(rows)
        write_summary(rows, args.summary_md)


if __name__ == '__main__':
    main()
