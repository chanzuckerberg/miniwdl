import textwrap
import unittest

import WDL.Lint


class TestParameterMetaLint(unittest.TestCase):
    def test_unknown_task_parameter_meta(self):
        for version in ("1.0", "1.1", "1.2"):
            with self.subTest(version=version):
                doc = WDL.parse_document(
                    textwrap.dedent(f"""\
                    version {version}
                    task explicit_inputs {{
                        input {{ String name }}
                        String internal = "private"
                        command <<< echo '~{{name}} ~{{internal}}' >>>
                        output {{ File result = stdout() }}
                        parameter_meta {{
                            name: "Valid input"
                            result: {{help: "Valid output"}}
                            obsolete: "Unknown key"
                        }}
                    }}
                    task no_inputs {{
                        String private_value = "private"
                        command <<< echo '~{{private_value}}' >>>
                        parameter_meta {{ private_value: "Not a task input" }}
                    }}
                """)
                )
                doc.typecheck()
                WDL.Lint.lint(doc)
                warnings = [
                    (pos.line, message)
                    for pos, kind, message, suppressed in WDL.Lint.collect(doc)
                    if kind == "UnknownParameterMeta" and not suppressed
                ]
                self.assertEqual(
                    warnings,
                    [
                        (2, "parameter_meta key 'obsolete' does not match a task input or output"),
                        (
                            13,
                            "parameter_meta key 'private_value' does not match a task input or output",
                        ),
                    ],
                )
