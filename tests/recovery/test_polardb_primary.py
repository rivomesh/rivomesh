"""Check the dedicated writer guard without contacting a database."""
from unittest import TestCase
from unittest.mock import patch
import polardb_primary as probe


class PrimaryGuard(TestCase):
    def test_only_polar_writer_with_full_rows(self):
        marker = [('polardb_version', '8.0.2.2.0')]
        good = ('8.0.27', 0, 1, 'ROW', 'FULL', 'ON', 'server-a')
        with patch.object(probe, 'query', side_effect=[marker, [good]]):
            self.assertEqual(probe.identity(None), ('8.0.2.2.0', 'server-a'))
        for invalid in [[], [('version_comment', 'MySQL')], [('polardb_version', '')],
                        marker + [('other_polardb_version', '8.0.1')]]:
            with self.subTest(invalid=invalid), patch.object(probe, 'query', return_value=invalid), \
                    self.assertRaises(ValueError):
                probe.identity(None)
        for index, value in enumerate(['5.7.44', 1, 0, 'STATEMENT', 'MINIMAL', 'OFF', '']):
            row = list(good)
            row[index] = value
            with self.subTest(index=index), patch.object(probe, 'query', side_effect=[marker, [row]]), \
                    self.assertRaises(ValueError):
                probe.identity(None)

    def test_cleanup_only_after_successful_creation(self):
        with patch.object(probe, 'query', side_effect=RuntimeError) as sql, self.assertRaises(RuntimeError):
            with probe.schema(None):
                self.fail()
        self.assertEqual(sql.call_count, 1)
        with patch.object(probe, 'query') as sql, self.assertRaises(RuntimeError):
            with probe.schema(None) as name:
                raise RuntimeError
        self.assertRegex(name, '^rm_probe_[0-9a-f]{20}$')
        self.assertEqual([call.args[1] for call in sql.call_args_list],
                         ['CREATE DATABASE ' + name, 'DROP DATABASE ' + name])
