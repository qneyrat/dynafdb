"""No-op stand-in for the allure reporting package, imported by the
Alternator test harness (test/pylib/report_plugin.py)."""


class _Dynamic:
    def __getattr__(self, name):
        return lambda *a, **k: None


dynamic = _Dynamic()
