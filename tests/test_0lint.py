import unittest

import WDL
import WDL.Lint


class TestLint(unittest.TestCase):
    def test_invalid_string_escapes_depend_on_version(self):
        for version, expected in [("1.0", [4]), ("1.1", [4, 7, 8])]:
            with self.subTest(version=version):
                doc = WDL.parse_document(
                    f"version {version}\n"
                    r"""workflow fixture {
  output {
    String unknown = "foo\|bar"
    String newline = "just\nfine"
    String backslash = "literal\\path"
    String bell = "\a"
    String short_octal = "\1"
    String full_octal = "\101"
    String hexadecimal = "\x41"
    String unicode = "\u0041"
  }
}"""
                )
                doc.typecheck()
                warnings = WDL.Lint.collect(WDL.Lint.lint(doc, descend_imports=False))
                locations = [
                    pos.line for pos, kind, _, suppressed in warnings
                    if kind == "InvalidStringEscape" and not suppressed
                ]
                self.assertEqual(locations, expected)
