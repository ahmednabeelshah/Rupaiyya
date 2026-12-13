import io
import json
import ssl
import unittest
from urllib.error import HTTPError, URLError
from unittest.mock import patch
import sbdocs
import composite_paper_scanner as composite

def response(rows):
    return io.BytesIO(json.dumps(rows).encode())

class SupabaseReadRetries(unittest.TestCase):
    def setUp(self):
        self.env=patch.dict("os.environ",{"SUPABASE_SECRET_KEY":"sb_secret_fixture"})
        self.env.start()
        self.addCleanup(self.env.stop)

    def test_observed_tls_eof_recovers(self):
        error=URLError(ssl.SSLEOFError(8,"unexpected EOF"))
        with patch.object(sbdocs,"urlopen",side_effect=[error,response([{"payload":{"fresh":True}}])]) as get, patch.object(sbdocs.time,"sleep") as sleep:
            self.assertEqual(sbdocs.read("app_state","catalogue",retry_transient=True),{"fresh":True})
            self.assertEqual(get.call_count,2)
            sleep.assert_called_once_with(1)
            self.assertTrue(all(c.args[0].get_method()=="GET" for c in get.call_args_list))

    def test_bounded_exhaustion(self):
        with patch.object(sbdocs,"urlopen",side_effect=URLError(TimeoutError())) as get, patch.object(sbdocs.time,"sleep") as sleep:
            with self.assertRaises(URLError):
                sbdocs.read("app_state","catalogue",retry_transient=True)
            self.assertEqual(get.call_count,3)
            self.assertEqual([c.args[0] for c in sleep.call_args_list],[1,2])

    def test_auth_rate_limit_cert_and_retry_after_not_retried(self):
        for error in [HTTPError("https://example.invalid",403,"Forbidden",{},None),
                      HTTPError("https://example.invalid",429,"Rate limit",{},None),
                      HTTPError("https://example.invalid",503,"Unavailable",{"Retry-After":"60"},None),
                      URLError(ssl.SSLCertVerificationError(1,"invalid certificate"))]:
            with self.subTest(error=type(error).__name__), patch.object(sbdocs,"urlopen",side_effect=error) as get, patch.object(sbdocs.time,"sleep") as sleep:
                with self.assertRaises(OSError):
                    sbdocs.read("app_state","catalogue",retry_transient=True)
                self.assertEqual(get.call_count,1)
                sleep.assert_not_called()

    def test_batch_reads_recover_without_losing_previous_chunks(self):
        first=[{"document_id":str(i),"payload":{"n":i}} for i in range(80)]
        last=[{"document_id":"80","payload":{"n":80}}]
        with patch.object(sbdocs,"urlopen",side_effect=[response(first),URLError(ConnectionResetError()),response(last)]) as get, patch.object(sbdocs.time,"sleep"):
            rows=sbdocs.read_many("paper_composite_decisions",map(str,range(81)),retry_transient=True)
            self.assertEqual(len(rows),81)
            self.assertEqual(rows["80"],{"n":80})
            self.assertEqual(get.call_count,3)

    def test_default_reads_and_writes_are_not_replayed(self):
        with patch.object(sbdocs,"urlopen",side_effect=URLError(TimeoutError())) as get, patch.object(sbdocs.time,"sleep") as sleep:
            with self.assertRaises(URLError):
                sbdocs.read("app_state","catalogue")
            with self.assertRaises(URLError):
                sbdocs.write("app_state","test",{})
            self.assertEqual([c.args[0].get_method() for c in get.call_args_list],["GET","POST"])
            sleep.assert_not_called()

    def test_composite_catalogue_read_failure_stops_before_publishing(self):
        with patch.object(sbdocs,"read",side_effect=[{},URLError(ssl.SSLEOFError(8,"EOF"))]) as read, patch.object(sbdocs,"write") as write, patch.object(sbdocs,"write_many") as writes, patch.object(composite,"fetch_venue") as fetch:
            with self.assertRaises(URLError):
                composite.main()
            self.assertEqual(read.call_count,2)
            self.assertTrue(all(c.kwargs.get("retry_transient") for c in read.call_args_list))
            write.assert_not_called()
            writes.assert_not_called()
            fetch.assert_not_called()

if __name__=="__main__":
    unittest.main()
