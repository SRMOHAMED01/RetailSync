"""Extended unit tests for Silver MERGE edge cases.

Uses the conftest fixtures (entities, envelope, silver_state, merge_row)
to exercise the same idempotent MERGE contract as databricks/common/cdc_silver.py
without requiring Spark/Databricks.

Run: python -m pytest tests/unit -q
"""


class TestMergeEdgeCases:
    """Edge cases the Silver MERGE must handle correctly."""

    def test_tombstone_delete(self, entities, envelope, silver_state, merge_row):
        """A tombstone (null value) in Kafka represents a DELETE."""
        for entity, cfg in entities.items():
            key = cfg["key"]
            state = dict(silver_state)

            after_insert = {key: 1, "status": "CREATED"}
            state = merge_row(state, key, envelope(after_insert, op="c"))
            assert state[1]["status"] == "CREATED", entity

            # Tombstone: after=null, op='d'
            state = merge_row(state, key, envelope(None, before={key: 1}, op="d"))
            assert 1 not in state, entity

    def test_multiple_updates_idempotent(self, entities, envelope, silver_state, merge_row):
        """Re-processing the same update multiple times is a no-op."""
        for entity, cfg in entities.items():
            key = cfg["key"]
            state = dict(silver_state)

            after = {key: 5, "status": "CREATED"}
            state = merge_row(state, key, envelope(after, op="c"))
            state = merge_row(state, key, envelope(after, op="u"))
            state = merge_row(state, key, envelope(after, op="u"))
            state = merge_row(state, key, envelope(after, op="u"))

            assert len(state) == 1, entity
            assert state[5]["status"] == "CREATED", entity

    def test_delete_then_reinsert(self, entities, envelope, silver_state, merge_row):
        """A deleted row can be re-inserted with a new INSERT."""
        for entity, cfg in entities.items():
            key = cfg["key"]
            state = dict(silver_state)

            state = merge_row(state, key, envelope({key: 1, "status": "ACTIVE"}, op="c"))
            assert 1 in state, entity

            state = merge_row(state, key, envelope(None, before={key: 1}, op="d"))
            assert 1 not in state, entity

            state = merge_row(state, key, envelope({key: 1, "status": "REACTIVATED"}, op="c"))
            assert state[1]["status"] == "REACTIVATED", entity

    def test_update_with_null_after_is_noop(self, entities, envelope, silver_state, merge_row):
        """An UPDATE with null after should not modify state."""
        for entity, cfg in entities.items():
            key = cfg["key"]
            state = dict(silver_state)

            state = merge_row(state, key, envelope({key: 1, "status": "ACTIVE"}, op="c"))
            state = merge_row(state, key, envelope(None, before={key: 1}, op="u"))

            # State should be unchanged (UPDATE with null after is a no-op)
            assert state[1]["status"] == "ACTIVE", entity

    def test_natural_key_from_before_when_after_null(self, entities, envelope, silver_state, merge_row):
        """When after is null (delete), the key can come from before."""
        for entity, cfg in entities.items():
            key = cfg["key"]
            state = dict(silver_state)

            state = merge_row(state, key, envelope({key: 9, "status": "ACTIVE"}, op="c"))
            state = merge_row(state, key, envelope(None, before={key: 9}, op="d"))

            assert 9 not in state, entity

    def test_all_entities_have_unique_natural_keys(self, entities):
        """Each entity's natural key appears exactly once in its after schema."""
        for entity, cfg in entities.items():
            names = [f["name"] for f in cfg["after"]]
            key_count = names.count(cfg["key"])
            assert key_count == 1, f"{entity}: key {cfg['key']} appears {key_count} times"

    def test_envelope_op_values(self, envelope):
        """Debezium op values are c / u / d only."""
        assert envelope(after={"id": 1}, op="c")["op"] == "c"
        assert envelope(after={"id": 1}, op="u")["op"] == "u"
        assert envelope(after=None, before={"id": 1}, op="d")["op"] == "d"

    def test_ts_ms_is_present(self, envelope):
        """Every envelope carries a ts_ms timestamp."""
        env = envelope(after={"id": 1}, op="c", ts_ms=1792171877522)
        assert env["ts_ms"] == 1792171877522
