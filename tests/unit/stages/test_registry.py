"""Finding stage classes: built-ins, aliases, plugins and the errors for unknown types."""

import logging

import pytest

from yamlflow import Stage, register_stage
from yamlflow.errors import ConfigError
from yamlflow.stages import registry
from yamlflow.stages.registry import available_stages, get_stage_class


@pytest.fixture
def clean_registry(monkeypatch):
    """A copy of the registry, so stages registered by a test vanish afterwards."""
    monkeypatch.setattr(registry, "_REGISTRY", dict(registry._REGISTRY))
    return registry._REGISTRY


def test_an_alias_finds_the_same_class():
    assert get_stage_class("transform", "dedupe") is get_stage_class("transform", "deduplicate")


def test_an_unknown_type_lists_the_known_ones():
    with pytest.raises(
        ConfigError, match=r"unknown transform type 'nope'.*Known transform types:.*filter"
    ):
        get_stage_class("transform", "nope")


def test_a_type_from_another_category_says_where_it_is():
    with pytest.raises(ConfigError, match=r"\('api' exists under extract\)"):
        get_stage_class("load", "api")


def test_available_stages_groups_types_by_category():
    stages = available_stages()
    assert set(stages) == {"extract", "transform", "load"} and "api" in stages["extract"]


def test_register_stage_adds_a_type_and_its_aliases(clean_registry):
    @register_stage("transform", "shout", "yell")
    class Shout(Stage):
        pass

    assert get_stage_class("transform", "yell") is Shout
    assert (Shout.category, Shout.type_name) == ("transform", "shout")


def test_register_stage_refuses_a_taken_name(clean_registry):
    with pytest.raises(ValueError, match="transform type 'filter' already registered"):

        @register_stage("transform", "filter")
        class Other(Stage):
            pass


def test_register_stage_refuses_an_unknown_category():
    with pytest.raises(ValueError, match="category must be one of"):
        register_stage("sink", "x")


class _EntryPoint:
    def __init__(self, name, load):
        self.name, self.load = name, load


@pytest.fixture
def plugins(monkeypatch, clean_registry):
    """Load the given entry points as the installed stage plugins."""

    def install(*eps):
        monkeypatch.setattr(registry, "_plugins_loaded", False)
        monkeypatch.setattr(registry, "entry_points", lambda group: list(eps))
        registry._load_plugins()

    return install


def test_a_plugin_stage_is_found_by_its_entry_point_name(plugins):
    class Pivot(Stage):
        pass

    plugins(_EntryPoint("transform.pivot_plugin", lambda: Pivot))
    assert get_stage_class("transform", "pivot_plugin") is Pivot
    assert (Pivot.category, Pivot.type_name) == ("transform", "pivot_plugin")


def test_a_plugin_cannot_replace_a_built_in(plugins):
    built_in = get_stage_class("transform", "filter")
    plugins(_EntryPoint("transform.filter", lambda: type("Fake", (Stage,), {})))
    assert get_stage_class("transform", "filter") is built_in


def test_a_badly_named_plugin_is_logged_and_skipped(plugins, caplog):
    with caplog.at_level(logging.ERROR, logger="yamlflow"):
        plugins(_EntryPoint("pivot", lambda: pytest.fail("should not load")))
    assert "must be named '<extract|transform|load>.<type>'" in caplog.text


def test_a_plugin_that_fails_to_import_does_not_break_the_rest(plugins, caplog):
    def broken():
        raise ImportError("missing dependency")

    class Good(Stage):
        pass

    with caplog.at_level(logging.ERROR, logger="yamlflow"):
        plugins(_EntryPoint("load.broken", broken), _EntryPoint("load.good_plugin", lambda: Good))
    assert "failed to load stage plugin load.broken" in caplog.text
    assert get_stage_class("load", "good_plugin") is Good
