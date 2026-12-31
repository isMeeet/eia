#!/usr/bin/env python3
"""Stream bounded Twitter or Wikimedia read-only projections into EIA CSV."""
import argparse
import csv
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import gzip
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from urllib.request import urlopen
from urllib.parse import quote

HEADER = ['timestamp_ms', 'key', 'value_bytes', 'cost_micro_usd_optional', 'ttl_s_optional']


def convert(source, destination, max_ops=500_000, trace_format='twitter-csv',
            ttfb_proxy=False):
    if max_ops < 1:
        raise ValueError('max_ops must be positive')
    if trace_format not in ('twitter-csv', 'wikimedia-2019-text', 'eia-csv'):
        raise ValueError(f'unsupported trace format: {trace_format}')
    if ttfb_proxy and trace_format != 'wikimedia-2019-text':
        raise ValueError('TTFB proxy requires wikimedia-2019-text')
    # A decoder can report corruption after yielding rows. Only publish the
    # CSV once the stream has closed and any decompressor has exited cleanly.
    destination = Path(destination)
    with tempfile.TemporaryDirectory(dir=destination.parent) as directory:
        pending = Path(directory) / 'trace.csv'
        result = _write_trace(source, pending, max_ops, trace_format, ttfb_proxy)
        pending.replace(destination)
        return result


def _write_trace(source, destination, max_ops, trace_format, ttfb_proxy):
    compressed = str(source).endswith('.zst')
    proc = None
    if compressed:
        if not shutil.which('zstd'):
            raise RuntimeError('zstd is required for .zst traces')
        # zstd can write diagnostics while we are still reading stdout.
        # A second pipe could fill up before wait() and stall conversion.
        errors = destination.with_suffix('.stderr')
        with errors.open('wb') as stderr:
            proc = subprocess.Popen(['zstd', '-dc', str(source)], stdout=subprocess.PIPE,
                                    stderr=stderr, text=True)
        stream = proc.stdout
    elif str(source).endswith('.gz'):
        stream = gzip.open(source, 'rt', newline='')
    else:
        stream = open(source, newline='')
    kept = skipped = scanned = malformed = 0
    truncated = False
    sizes = {}
    first_ms = None
    try:
        with stream, open(destination, 'w', newline='') as out:
            writer = csv.writer(out)
            writer.writerow(HEADER)
            delimiter = '\t' if trace_format == 'wikimedia-2019-text' else ','
            for row in csv.reader(stream, delimiter=delimiter):
                scanned += 1
                if scanned > max_ops * 10 or kept >= max_ops:
                    truncated = True
                    break
                if trace_format == 'wikimedia-2019-text':
                    if scanned == 1 and row and row[0].strip().lower() == 'relative_unix':
                        continue
                    if len(row) != 4:
                        malformed += 1
                        continue
                    timestamp, key, value_size, first_byte = row
                elif trace_format == 'twitter-csv':
                    if len(row) != 7:
                        raise ValueError(f'input row {scanned}: expected seven fields')
                    timestamp, key, _key_size, value_size, _client, operation, _ttl = row
                    if operation.lower() not in ('get', 'gets'):
                        skipped += 1
                        continue
                else:
                    if scanned == 1 and row == HEADER:
                        continue
                    if len(row) != 5:
                        malformed += 1
                        continue
                    timestamp, key, value_size, source_cost, _ttl = row
                try:
                    absolute_ms = int(Decimal(timestamp) * 1000) if trace_format != 'eia-csv' else int(timestamp)
                    size = int(value_size)
                    ttfb = Decimal(first_byte) if trace_format == 'wikimedia-2019-text' else Decimal(0)
                    proxy = (min(2**64 - 1, max(0, int((ttfb * 1_000_000).to_integral_value(
                        rounding=ROUND_HALF_UP)))) if ttfb_proxy and ttfb.is_finite() else 0)
                except (InvalidOperation, ValueError, OverflowError):
                    if trace_format == 'twitter-csv':
                        raise ValueError(f'input row {scanned}: invalid timestamp or value size')
                    malformed += 1
                    continue
                if (absolute_ms < 0 or absolute_ms > 2**64 - 1 or size < 0 or size > 2**64 - 1
                        or (size == 0 and trace_format != 'twitter-csv')
                        or not key or not ttfb.is_finite() or ttfb < 0):
                    if trace_format == 'twitter-csv':
                        raise ValueError(f'input row {scanned}: negative size/time or empty key')
                    malformed += 1
                    continue
                if first_ms is None:
                    first_ms = absolute_ms
                if absolute_ms < first_ms:
                    if trace_format == 'twitter-csv':
                        raise ValueError('timestamps must be nondecreasing')
                    malformed += 1
                    continue
                encoded_key = quote(key, safe=':._-')
                replay_ms = absolute_ms - first_ms if trace_format == 'twitter-csv' else absolute_ms
                writer.writerow((replay_ms, encoded_key, size,
                                 proxy if ttfb_proxy else '', ''))
                sizes[encoded_key] = size
                kept += 1
    finally:
        if proc:
            if truncated and proc.poll() is None:
                proc.terminate()
            if proc.wait() and not truncated:
                with errors.open('rb') as stderr:
                    stderr.seek(max(0, errors.stat().st_size - 500))
                    detail = stderr.read().decode(errors='replace').strip()
                raise RuntimeError(f'zstd failed: {detail or proc.returncode}')
    return {'source': str(source), 'kind': trace_format,
            'kept_gets': kept, 'skipped_other_ops': skipped, 'scanned': scanned,
            'skipped_malformed_or_nonpositive': malformed,
            'unique_keys': len(sizes),
            'observed_working_set_bytes': sum(len(k.encode()) + v + 64 for k, v in sizes.items()),
            'ttfb_proxy': ttfb_proxy}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('source', help='Local trace path or URL')
    parser.add_argument('output')
    parser.add_argument('--max-ops', type=int, default=500_000)
    parser.add_argument('--format', choices=('twitter-csv', 'wikimedia-2019-text', 'eia-csv'),
                        default='twitter-csv')
    parser.add_argument('--ttfb-proxy', action='store_true')
    parser.add_argument('--stats-json')
    args = parser.parse_args()
    if args.source.startswith(('https://', 'http://')):
        with tempfile.TemporaryDirectory() as directory:
            suffix = '.zst' if args.source.endswith('.zst') else '.gz' if args.source.endswith('.gz') else '.csv'
            path = Path(directory) / ('trace' + suffix)
            with urlopen(args.source, timeout=30) as response, path.open('wb') as out:
                while block := response.read(1024 * 1024):
                    out.write(block)
                    if out.tell() > 256 * 1024 * 1024:
                        raise ValueError('download exceeds 256 MiB cap; use a bounded segment')
            result = convert(path, args.output, args.max_ops, args.format, args.ttfb_proxy)
            result['source'] = args.source
    else:
        result = convert(args.source, args.output, args.max_ops, args.format, args.ttfb_proxy)
    text = json.dumps(result, indent=2)
    if args.stats_json:
        Path(args.stats_json).write_text(text + '\n')
    print(text)


if __name__ == '__main__':
    main()
