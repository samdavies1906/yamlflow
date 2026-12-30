"""yamlflow.logs.configure: console level, and a log file with the full story."""

import logging

import pytest

from yamlflow import logs


@pytest.fixture
def configure():
    """configure() on a bare root logger; the root's handlers and level come back after.

    pytest adds its own capture handlers once the test starts, and basicConfig does
    nothing when the root already has handlers, so they are cleared just before.
    """
    root = logging.getLogger()
    saved = root.handlers[:], root.level

    def run(*args):
        root.handlers.clear()
        logs.configure(*args)
        return root

    yield run
    for h in root.handlers:
        h.close()
    root.handlers[:], root.level = saved


def test_console_only_at_the_given_level(configure):
    root = configure(logging.WARNING)
    (console,) = root.handlers
    assert console.level == logging.WARNING and root.level == logging.INFO


def test_the_log_file_keeps_info_when_the_console_is_quiet(configure, tmp_path):
    log_file = tmp_path / "run.log"
    root = configure(logging.WARNING, log_file)
    logging.getLogger("yamlflow.test").info("only in the file")
    for h in root.handlers:
        h.flush()
    assert "INFO    MainThread   yamlflow.test: only in the file" in log_file.read_text()


def test_debug_reaches_the_file_too(configure, tmp_path):
    root = configure(logging.DEBUG, tmp_path / "run.log")
    assert [h.level for h in root.handlers] == [logging.DEBUG, logging.DEBUG]


def test_py4j_is_kept_quiet(configure):
    configure(logging.DEBUG)
    assert logging.getLogger("py4j").level == logging.WARNING
