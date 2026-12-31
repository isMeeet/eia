from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

import download_trace


class _PayloadHandler(BaseHTTPRequestHandler):
    payload = b"0123456789abcdef" * 4

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", str(len(self.payload)))
        self.end_headers()
        self.wfile.write(self.payload)

    def log_message(self, format, *args):
        pass


class DownloadTraceTest(unittest.TestCase):
    def test_oversized_response_raises_and_deletes_partial_file(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), _PayloadHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_address[1]}/trace.zst"
            with tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "trace.zst"
                output.write_bytes(b"stale")
                with patch.object(download_trace, "MAX_ARCHIVE_BYTES", 16), \
                        patch.object(download_trace.time, "sleep"):
                    with self.assertRaisesRegex(RuntimeError, "exceeds 16 byte cap"):
                        download_trace.download(url, output)
                self.assertFalse(output.exists())

                with patch.object(download_trace, "MAX_ARCHIVE_BYTES", 1024):
                    metadata = download_trace.download(url, output)
                self.assertEqual(metadata["bytes"], len(_PayloadHandler.payload))
                self.assertEqual(output.read_bytes(), _PayloadHandler.payload)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
