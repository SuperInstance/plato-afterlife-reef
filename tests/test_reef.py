"""Tests for the afterlife reef — ghost tile storage, search, resurrection and coral growth."""
import os
import time

import pytest

from plato_afterlife_reef import AfterlifeReef, CoralNode, GhostRecord


def test_intern_stores_and_retrieves_a_ghost():
    reef = AfterlifeReef()
    ghost = reef.intern("t1", "the quick brown fox", domain="notes", confidence=0.9)

    assert isinstance(ghost, GhostRecord)
    assert ghost.tile_id == "t1"
    assert ghost.content == "the quick brown fox"
    assert ghost.domain == "notes"
    assert ghost.confidence == 0.9

    stored = reef.retrieve("t1")
    assert stored is not None
    assert stored.content == "the quick brown fox"
    assert reef.retrieve("does-not-exist") is None


def test_ghost_record_defaults_to_the_general_domain():
    assert GhostRecord(tile_id="t", content="body text").domain == "general"


def test_intern_evicts_lowest_confidence_when_full():
    reef = AfterlifeReef(capacity=2)
    reef.intern("low", "alpha", domain="d", confidence=0.1)
    reef.intern("high", "beta", domain="d", confidence=0.9)
    reef.intern("mid", "gamma", domain="d", confidence=0.5)

    assert reef.retrieve("low") is None
    assert reef.retrieve("high") is not None
    assert reef.retrieve("mid") is not None


def test_resurrect_removes_the_ghost_and_returns_a_tile():
    reef = AfterlifeReef()
    reef.intern("t1", "hello world", domain="d", confidence=0.8)

    tile = reef.resurrect("t1")
    assert tile["id"] == "t1"
    assert tile["content"] == "hello world"
    assert tile["domain"] == "d"
    assert tile["resurrection_count"] == 1
    assert reef.retrieve("t1") is None
    assert reef.resurrect("t1") is None


def test_resurrection_log_records_each_resurrection():
    reef = AfterlifeReef()
    reef.intern("t1", "x", domain="d")
    reef.resurrect("t1")
    reef.intern("t1", "x", domain="d")
    reef.resurrect("t1")

    log = reef.resurrection_history()
    assert len(log) == 2
    assert all(entry["tile_id"] == "t1" for entry in log)
    assert all(entry["domain"] == "d" for entry in log)
    assert all("resurrected_at" in entry for entry in log)


def test_search_ranks_by_keyword_overlap():
    reef = AfterlifeReef()
    reef.intern("t1", "python programming language", domain="notes", confidence=0.5)
    reef.intern("t2", "python snakes are reptiles", domain="notes", confidence=0.5)
    reef.intern("t3", "completely unrelated text", domain="notes", confidence=0.5)

    results = reef.search("python programming")
    assert results
    assert results[0].tile_id == "t1"


def test_search_filters_by_domain_and_tags():
    reef = AfterlifeReef()
    reef.intern("t1", "alpha beta", domain="a", tags=["x"])
    reef.intern("t2", "alpha gamma", domain="b", tags=["y"])

    assert [g.tile_id for g in reef.search("alpha", domain="a")] == ["t1"]
    assert [g.tile_id for g in reef.search("alpha", tags=["y"])] == ["t2"]
    assert reef.search("alpha", domain="a", tags=["y"]) == []


def test_browse_domain_sorts_by_confidence_descending():
    reef = AfterlifeReef()
    reef.intern("t1", "low", domain="d", confidence=0.2)
    reef.intern("t2", "high", domain="d", confidence=0.9)

    assert [g.tile_id for g in reef.browse_domain("d")] == ["t2", "t1"]
    assert reef.browse_domain("missing") == []


def test_browse_tags():
    reef = AfterlifeReef()
    reef.intern("t1", "a", domain="d", tags=["x", "y"])
    reef.intern("t2", "b", domain="d", tags=["x"])

    assert sorted(g.tile_id for g in reef.browse_tags("x")) == ["t1", "t2"]
    assert [g.tile_id for g in reef.browse_tags("y")] == ["t1"]
    assert reef.browse_tags("zzz") == []


def test_domain_stats_average_confidence():
    reef = AfterlifeReef()
    reef.intern("t1", "a", domain="d", confidence=0.8)
    reef.intern("t2", "b", domain="d", confidence=0.4)

    stats = reef.domain_stats()
    assert stats["d"]["count"] == 2
    assert stats["d"]["avg_confidence"] == pytest.approx(0.6, abs=0.01)
    assert stats["d"]["avg_resurrections"] == pytest.approx(0.0, abs=0.01)


def test_resurrection_rate_counts_resurrections_per_hour():
    reef = AfterlifeReef()
    assert reef.resurrection_rate(window_hours=24) == 0.0

    reef.intern("t1", "a", domain="d")
    reef.resurrect("t1")

    assert reef.resurrection_rate(window_hours=24) == pytest.approx(1 / 24)


def test_purge_old_removes_stale_ghosts_that_were_never_resurrected():
    reef = AfterlifeReef()
    reef.intern("old", "a", domain="d")
    reef.intern("new", "b", domain="d")
    reef._ghosts["old"].ghosted_at = time.time() - 10 * 86400

    assert reef.purge_old(max_age=7 * 86400) == 1
    assert reef.retrieve("old") is None
    assert reef.retrieve("new") is not None


def test_compact_reports_index_and_coral_state():
    reef = AfterlifeReef()
    reef.intern("t1", "a", domain="d", tags=["x"])

    result = reef.compact()
    assert result["stale_index_entries"] == 0
    assert result["coral_nodes"] == 1
    assert result["coral_removed"] == 0


def test_coral_nodes_grow_for_each_domain():
    reef = AfterlifeReef()
    reef.intern("t1", "a", domain="d", embedding=[1.0, 0.0])
    reef.intern("t2", "b", domain="d", embedding=[0.0, 1.0])

    nodes = reef.coral_nodes
    assert len(nodes) == 1
    assert nodes[0]["domain"] == "d"
    assert nodes[0]["tiles"] == 2
    assert nodes[0]["strength"] == pytest.approx(1.0)


def test_coral_node_center_moves_toward_new_embedding():
    node = CoralNode(domain="d")
    node.grow([1.0, 0.0])
    assert node.center == [1.0, 0.0]

    node.grow([0.0, 1.0])
    assert node.center != [1.0, 0.0]


def test_save_and_load_round_trip(tmp_path):
    path = str(tmp_path / "reef.json")
    reef = AfterlifeReef(persist_path=path)
    reef.intern("t1", "hello", domain="d", confidence=0.7, tags=["x"], metadata={"k": "v"})
    reef.save()

    assert os.path.exists(path)

    loaded = AfterlifeReef(persist_path=path)
    loaded.load()
    ghost = loaded.retrieve("t1")
    assert ghost is not None
    assert ghost.content == "hello"
    assert ghost.domain == "d"
    assert ghost.confidence == 0.7
    assert ghost.tags == ["x"]
    assert ghost.metadata == {"k": "v"}


def test_load_without_a_file_is_a_noop(tmp_path):
    reef = AfterlifeReef(persist_path=str(tmp_path / "missing.json"))
    reef.load()
    assert reef.stats["stored"] == 0


def test_stats_report_capacity_and_counters():
    reef = AfterlifeReef(capacity=7)
    reef.intern("t1", "a", domain="d", tags=["x"])

    stats = reef.stats
    assert stats["capacity"] == 7
    assert stats["stored"] == 1
    assert stats["domains"] == 1
    assert stats["tags"] == 1
    assert stats["total_resurrections"] == 0
    assert stats["coral_nodes"] == 1


def test_ghost_confidence_halves_after_one_half_life():
    record = GhostRecord(tile_id="t", content="c", confidence=1.0)
    record.ghosted_at = time.time() - 168 * 3600

    assert record.decayed_confidence(half_life_hours=168) == pytest.approx(0.5, abs=0.01)
    assert record.age_hours == pytest.approx(168, abs=0.01)
