from contextlib import redirect_stderr
import io
import unittest
from unittest.mock import patch

import raw_throughput
from raw_throughput import benchmark_supports_seed, parse_positive_int_list, redis_benchmark_command


class RedisBenchmarkCompatibilityTest(unittest.TestCase):
    def test_older_help_omits_seed_but_keeps_csv(self):
        self.assertFalse(benchmark_supports_seed(' --csv Output in CSV format\n'))
        cmd = redis_benchmark_command(1234, 'set', 1, 1, 100, 128, 64, False)
        self.assertNotIn('--seed', cmd)
        self.assertEqual(cmd[-3:], ['--csv', '-t', 'set'])

    def test_newer_help_uses_fixed_seed(self):
        self.assertTrue(benchmark_supports_seed(' --seed <num> Set random seed\n'))
        cmd = redis_benchmark_command(1234, 'get', 4, 16, 100, 128, 64, True)
        self.assertEqual(cmd[cmd.index('--seed'):cmd.index('--seed') + 2], ['--seed', '17'])

    def test_client_and_pipeline_lists_preserve_order_and_reject_bad_syntax(self):
        self.assertEqual(parse_positive_int_list('64,1,16'), [64, 1, 16])
        for bad_flag, bad_value in [('--clients', '1,foo'), ('--pipelines', '1,,2'), ('--clients', '0,4')]:
            stderr = io.StringIO()
            args = ['raw_throughput.py', '--raw-csv', 'out.csv', '--summary-md', 'out.md', bad_flag, bad_value]
            with patch('sys.argv', args), patch('raw_throughput.shutil.which') as which, \
                    redirect_stderr(stderr):
                with self.assertRaises(SystemExit) as exc:
                    raw_throughput.main()
            self.assertEqual(exc.exception.code, 2)
            self.assertIn(bad_flag, stderr.getvalue())
            which.assert_not_called()


if __name__ == '__main__':
    unittest.main()
