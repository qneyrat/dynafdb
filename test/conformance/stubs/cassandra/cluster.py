class _Row:
    salted_hash = "x"


class _Session:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, *a, **k):
        return [_Row()]


class Cluster:
    def __init__(self, *a, **k):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def connect(self, *a, **k):
        return _Session()
