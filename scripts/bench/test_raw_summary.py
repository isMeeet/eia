import csv
import tempfile
import unittest
from pathlib import Path

from raw_throughput import FIELDS, write_summary


class RawThroughputSummaryTest(unittest.TestCase):
    def test_summary_groups_only_observed_csv_rows(self):
        # Interleave policies and rounds. The median latency in each column
        # need not come from the run with the median throughput.
        raw = """\
round,server,tool,operation,clients,pipeline,requests,ops_s,p50_us,p95_us,p99_us,rss_bytes,peak_rss_bytes,client_cpu_pct,server_cpu_pct
1,eia-lru,redis-benchmark,GET,1,1,5000,1100,5,20,40,3145728,9437184,30,21
1,eia-gdsf,redis-benchmark,GET,1,1,5000,700,7,12,19,1048576,9437184,12,24
1,eia-lru,redis-benchmark,SET,1,1,5000,650,8,11,22,1048576,9437184,13,22
1,eia-lru,redis-benchmark,GET,16,1,5000,1200,2,5,12,5242880,9437184,20,25
1,eia-lru,redis-benchmark,GET,1,16,200000,4500,3,7,15,1572864,9437184,60,28
2,eia-lru,redis-benchmark,GET,1,1,5000,100,9,10,50,4194304,9437184,40,11
2,eia-gdsf,redis-benchmark,GET,1,1,5000,800,8,15,30,2097152,9437184,15,28
3,eia-lru,redis-benchmark,GET,1,1,5000,300,4,15,60,2097152,9437184,10,41
"""
        reader = csv.DictReader(raw.splitlines())
        self.assertEqual(tuple(reader.fieldnames), FIELDS)
        rows = list(reader)
        with tempfile.TemporaryDirectory() as folder:
            summary = Path(folder) / 'summary.md'
            write_summary(rows, summary)
            lines = summary.read_text().splitlines()

        # Check every data row, including the absence of unmeasured servers.
        table = [line for line in lines if line.startswith('|')]
        self.assertEqual(table[2:], [
            '| eia-gdsf | redis-benchmark | GET | 1 | 1 | 5000 | 2 | 700 / 750 / 800 | 7.5/13.5/24.5 | 13.5/26.0 | 1.50 |',
            '| eia-lru | redis-benchmark | GET | 1 | 1 | 5000 | 3 | 100 / 300 / 1100 | 5.0/15.0/50.0 | 30.0/21.0 | 3.00 |',
            '| eia-lru | redis-benchmark | GET | 1 | 16 | 200000 | 1 | 4500 / 4500 / 4500 | 3.0/7.0/15.0 | 60.0/28.0 | 1.50 |',
            '| eia-lru | redis-benchmark | GET | 16 | 1 | 5000 | 1 | 1200 / 1200 / 1200 | 2.0/5.0/12.0 | 20.0/25.0 | 5.00 |',
            '| eia-lru | redis-benchmark | SET | 1 | 1 | 5000 | 1 | 650 / 650 / 650 | 8.0/11.0/22.0 | 13.0/22.0 | 1.00 |',
        ])


if __name__ == '__main__':
    unittest.main()
