import unittest

from radar.processor import validator


class SchemaFormats(unittest.TestCase):
    def test_published_datetime_and_uri_constraints(self):
        checker = validator("result-v1.2.schema.json").format_checker
        for name, valid, invalid in (
            ("date-time", "2025-10-08T01:20:35Z", "2025-02-30T01:20:35Z"),
            ("uri", "https://example.org/source", "relative file"),
        ):
            with self.subTest(name=name):
                self.assertTrue(checker.conforms(valid, name))
                self.assertFalse(checker.conforms(invalid, name))
