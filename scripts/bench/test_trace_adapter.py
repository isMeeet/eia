from contextlib import redirect_stdout
import gzip
import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from trace_adapter import convert, main


class TraceAdapterTest(unittest.TestCase):
    def test_read_only_projection_and_skip_counts(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'converted.csv'
            result = convert('benches/twitter_sample_synthetic.csv', output, 10)
            self.assertEqual(result['kept_gets'], 3)
            self.assertEqual(result['skipped_other_ops'], 2)
            self.assertEqual(result['unique_keys'], 2)
            self.assertEqual(result['observed_working_set_bytes'], 128 + 64 + 5 * 2 + 64 * 2)
            self.assertIn('0,key-a,128,,', output.read_text())

    def test_max_ops_limits_output_and_working_set(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'source.csv'
            output = Path(directory) / 'converted.csv'
            source.write_text(
                '0,key-a,5,128,1,get,0\n'
                '1,key-b,5,64,1,get,0\n'
                '2,key-c,5,256,1,get,0\n'
            )
            result = convert(source, output, max_ops=2)
            self.assertEqual(output.read_text().splitlines(), [
                'timestamp_ms,key,value_bytes,cost_micro_usd_optional,ttl_s_optional',
                '0,key-a,128,,',
                '1000,key-b,64,,',
            ])
            self.assertEqual(result['kept_gets'], 2)
            self.assertEqual(result['scanned'], 3)  # Includes the lookahead row.
            self.assertEqual(result['skipped_other_ops'], 0)
            self.assertEqual(result['skipped_malformed_or_nonpositive'], 0)
            self.assertEqual(result['unique_keys'], 2)
            self.assertEqual(result['observed_working_set_bytes'], 128 + 64 + 5 * 2 + 64 * 2)

    def test_quoted_comma_key_is_encoded_for_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'source.csv'
            output = Path(directory) / 'converted.csv'
            source.write_text('0,"name,part",9,64,1,get,0\n')
            result = convert(source, output, 10)
            self.assertEqual(result['kept_gets'], 1)
            self.assertIn('name%2Cpart', output.read_text())

    def assert_conversion_fails(self, source, output, error, message):
        stats = output.with_suffix('.json')
        stdout = io.StringIO()
        args = ['trace_adapter.py', str(source), str(output), '--stats-json', str(stats)]
        with patch('sys.argv', args), redirect_stdout(stdout):
            with self.assertRaisesRegex(error, message):
                main()
        self.assertEqual(stdout.getvalue(), '')
        self.assertFalse(stats.exists())

    def test_truncated_gzip_preserves_previous_conversion(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'trace.csv.gz'
            source.write_bytes(gzip.compress(b'0,key,3,64,1,get,0\n' * 1000)[:-4])
            output = Path(directory) / 'converted.csv'
            output.write_text('previous conversion\n')
            self.assert_conversion_fails(source, output, EOFError, 'end-of-stream')
            self.assertEqual(output.read_text(), 'previous conversion\n')
            self.assertEqual(set(Path(directory).iterdir()), {source, output})

    def test_zstd_failure_after_a_valid_row_publishes_nothing(self):
        # Exercise the subprocess output and exit status even without zstd installed.
        popen = subprocess.Popen

        def failed_zstd(command, **kwargs):
            self.assertEqual(command, ['zstd', '-dc', str(source)])
            script = ("import sys; print('0,key,3,64,1,get,0'); "
                      "sys.exit('incomplete frame')")
            return popen([sys.executable, '-c', script], **kwargs)

        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'trace.csv.zst'
            output = Path(directory) / 'converted.csv'
            with patch('trace_adapter.shutil.which', return_value='zstd'), \
                    patch('trace_adapter.subprocess.Popen', side_effect=failed_zstd):
                self.assert_conversion_fails(source, output, RuntimeError,
                                             'zstd failed: .*incomplete frame')
            self.assertFalse(output.exists())
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_wikimedia_header_bad_rows_and_ttfb_integer_proxy(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'converted.csv'
            source = Path('benches/wikimedia_sample_synthetic.tsv')
            result = convert(source, output, 10, 'wikimedia-2019-text', True)
            self.assertEqual(result['kept_gets'], 7)
            self.assertEqual(result['skipped_malformed_or_nonpositive'], 3)
            self.assertEqual(result['unique_keys'], 4)
            self.assertEqual(result['observed_working_set_bytes'],
                             sum((len(key) + size + 64) for key, size in
                                 [('wiki-a', 128), ('wiki-b', 64),
                                  ('wiki-f', 256), ('wiki-g', 16)]))
            self.assertIn('0,wiki-a,128,1235,', output.read_text())
            no_header = Path(directory) / 'no-header.tsv'
            no_header.write_text('12.5\tkey\t8\t0.0000015\n')
            result = convert(no_header, output, 10, 'wikimedia-2019-text', True)
            self.assertEqual(result['kept_gets'], 1)
            self.assertIn('12500,key,8,2,', output.read_text())
            compressed = Path(directory) / 'sample.tsv.gz'
            with gzip.open(compressed, 'wt') as stream:
                stream.write(source.read_text())
            result = convert(compressed, output, 10, 'wikimedia-2019-text')
            self.assertEqual(result['kept_gets'], 7)

    def test_wikimedia_rejects_nonfinite_and_negative_ttfb_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'nonfinite.tsv'
            output = Path(directory) / 'converted.csv'
            source.write_text(
                '0.0\tbad-nan\t32\tNaN\n'
                '1.0\tbad-inf\t32\tInfinity\n'
                '2.0\tbad-neg\t32\t-0.1\n'
                '3.0\tvalid\t64\t0.0000025\n',
                encoding='utf-8',
            )
            result = convert(source, output, 10, 'wikimedia-2019-text', True)
            self.assertEqual(result['kept_gets'], 1)
            self.assertEqual(result['skipped_malformed_or_nonpositive'], 3)
            self.assertEqual(result['unique_keys'], 1)
            self.assertEqual(output.read_text(encoding='utf-8').splitlines(), [
                'timestamp_ms,key,value_bytes,cost_micro_usd_optional,ttl_s_optional',
                '3000,valid,64,3,',
            ])


if __name__ == '__main__':
    unittest.main()
