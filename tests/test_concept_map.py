"""The SEC concept map feeds both Spark notebooks: keep it well formed."""

from sec_edgar.concept_map import CONCEPTS


def test_tuples_are_well_formed():
    for metric, taxonomy, concept, priority, kind, unit in CONCEPTS:
        assert taxonomy in {"us-gaap", "dei"}
        assert kind in {"flow", "instant"}
        assert unit in {"USD", "shares"}
        assert isinstance(priority, int) and priority >= 1
        assert metric and concept


def test_priorities_unique_per_metric():
    seen = set()
    for metric, _tax, _concept, priority, _kind, _unit in CONCEPTS:
        assert (metric, priority) not in seen, f"{metric} has two concepts at priority {priority}"
        seen.add((metric, priority))


def test_each_metric_has_one_kind():
    kinds = {}
    for metric, _tax, _concept, _prio, kind, _unit in CONCEPTS:
        assert kinds.setdefault(metric, kind) == kind
