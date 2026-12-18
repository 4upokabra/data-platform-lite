from datetime import UTC, datetime, timedelta

from platform_lite.incremental import EPOCH, sync_zones


class FakeResult:
    def __init__(self, rows):
        self.result_rows = rows


class FakeCH:
    def __init__(self, watermark=None):
        self.watermark = watermark
        self.rows = []

    def query(self, sql, parameters=None):
        return FakeResult([[self.watermark]] if self.watermark else [])

    def insert(self, table, rows, column_names):
        if table == "meta.watermarks":
            self.watermark = rows[0][1]
        else:
            self.rows += rows


class FakeCursor:
    def __init__(self, table):
        self.table = table
        self.pending = []
        self.since = None

    def execute(self, sql, params):
        self.since = params[0]
        self.pending = sorted((r for r in self.table if r[4] > self.since), key=lambda r: (r[4], r[0]))

    def fetchmany(self, size):
        batch, self.pending = self.pending[:size], self.pending[size:]
        return batch


T0 = datetime(2026, 1, 1, tzinfo=UTC)


def zone(i, minutes):
    return (i, "Queens", f"Zone {i}", "Boro Zone", T0 + timedelta(minutes=minutes))


def test_first_run_loads_everything_and_sets_the_watermark():
    ch, cursor = FakeCH(), FakeCursor([zone(i, i) for i in range(10)])
    rows, watermark = sync_zones(cursor, ch, batch_size=3)
    assert rows == 10
    assert cursor.since == EPOCH - timedelta(minutes=5)
    assert watermark == T0 + timedelta(minutes=9)
    assert ch.watermark == watermark


def test_next_run_reads_only_changes_plus_the_overlap():
    table = [zone(i, i) for i in range(10)]
    ch = FakeCH(watermark=T0 + timedelta(minutes=9))
    table.append(zone(3, 20))  # zone 3 edited later
    rows, watermark = sync_zones(FakeCursor(table), ch, overlap=timedelta(minutes=5))
    # minutes 5..9 are re-read (overlap) plus the new change
    assert rows == 6
    assert watermark == T0 + timedelta(minutes=20)


def test_no_changes_keep_the_watermark():
    ch = FakeCH(watermark=T0 + timedelta(minutes=30))
    rows, watermark = sync_zones(FakeCursor([zone(1, 1)]), ch)
    assert rows == 0
    assert watermark == T0 + timedelta(minutes=30)
