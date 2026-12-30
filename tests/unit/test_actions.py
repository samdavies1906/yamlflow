"""Post actions and failure alerts, with SNS and SMTP faked (no AWS, no Spark)."""

from datetime import UTC, datetime

import pytest

from yamlflow import validate_workflow
from yamlflow.actions import (
    SNS_SUBJECT_MAX,
    PostActionError,
    _fit,
    _subject,
    failure_message,
    notify_failure,
    run_post_actions,
)
from yamlflow.engine.results import JobRun, StageRun, WorkflowResult
from yamlflow.errors import ConfigError, StageError

TOPIC = "arn:aws:sns:eu-west-1:123456789012:etl"
JOB = """
jobs:
  - name: one
    extract: [{name: a, type: sql, query: "select 1"}]
    load: [{type: temp, table: t}]
"""


class _Sent(list):
    smtp: type


@pytest.fixture
def aws(monkeypatch):
    """Fake boto3 SNS client and SMTP relay; records every message sent."""
    sent = _Sent()

    class Client:
        def __init__(self, service, region_name=None):
            self.service, self.region = service, region_name

        def publish(self, **kw):
            sent.append(("sns", {**kw, "region": self.region}))

    class SMTP:
        tls_offered = True

        def __init__(self, host, port, timeout=None, context=None):
            self.call = {"host": host, "port": port, "ssl": context is not None, "steps": []}

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            sent.append(("smtp", self.call))

        def ehlo(self):
            pass

        def has_extn(self, name):
            return self.tls_offered

        def starttls(self, context=None):
            self.call["steps"].append("starttls")

        def login(self, user, password):
            self.call["steps"].append(f"login {user}:{password}")

        def send_message(self, mail, to_addrs):
            self.call.update(mail=mail, to_addrs=to_addrs)

    import smtplib

    import boto3

    monkeypatch.setattr(boto3, "client", Client)
    monkeypatch.setattr(smtplib, "SMTP", SMTP)
    monkeypatch.setattr(smtplib, "SMTP_SSL", SMTP)
    sent.smtp = SMTP
    return sent


def _workflow(write_yaml, actions: str):
    return validate_workflow(write_yaml(f"name: orders\n{JOB}post_actions:\n{actions}"))


def _result(wf):
    r = WorkflowResult(workflow=wf)
    r.jobs["one"] = JobRun("one", "succeeded", 1.5)
    r.runs.append(StageRun("one", "a", "extract", "sql", 0.5, rows=1))
    return r


STARTED = datetime(2024, 7, 3, 14, 5, 9, tzinfo=UTC)


def test_sns_and_email_actions_send_in_order(write_yaml, aws):
    wf = _workflow(
        write_yaml,
        f"""
  - {{name: notify_sns, type: sns, topic_arn: "{TOPIC}"}}
  - name: notify_mail
    type: email
    to: [ops@example.com]
    cc: [boss@example.com]
    sender: etl@example.com
    host: smtp.internal
    subject: "{{workflow}} done {{date}}"
    message: "took {{seconds:.1f}}s"
""",
    )
    run_post_actions(_result(wf), STARTED, 12.34)
    (k1, sns), (k2, smtp) = aws
    assert (k1, k2) == ("sns", "smtp")
    assert sns["TopicArn"] == TOPIC and sns["region"] == "eu-west-1"  # from the ARN
    assert sns["Subject"] == "yamlflow: orders succeeded"
    assert "Started 2024-07-03 14:05:09 UTC and took 12s" in sns["Message"]
    assert "one  [succeeded]" in sns["Message"]  # the run summary
    assert (smtp["host"], smtp["port"], smtp["steps"]) == ("smtp.internal", 25, ["starttls"])
    mail = smtp["mail"]
    assert (mail["From"], mail["To"], mail["Cc"]) == (
        "etl@example.com",
        "ops@example.com",
        "boss@example.com",
    )
    assert mail["Subject"] == "orders done 2024-07-03"
    assert mail.get_content().strip() == "took 12.3s"
    assert smtp["to_addrs"] == ["ops@example.com", "boss@example.com"]


@pytest.mark.parametrize(
    ("options", "offered", "ssl", "steps"),
    [
        ("", False, False, []),  # auto: no STARTTLS when the relay doesn't offer it
        ("tls: none", True, False, []),
        ("tls: ssl, port: 465", True, True, []),
        ("tls: starttls, user: etl, password: pw", True, False, ["starttls", "login etl:pw"]),
    ],
    ids=["auto-not-offered", "none", "ssl", "starttls-and-login"],
)
def test_email_tls_and_login(write_yaml, aws, options, offered, ssl, steps):
    aws.smtp.tls_offered = offered
    extra = f", {options}" if options else ""
    wf = _workflow(
        write_yaml,
        f"  - {{name: notify_mail, type: email, to: [a@example.com], sender: e@example.com, host: relay{extra}}}\n",
    )
    run_post_actions(_result(wf), STARTED, 1.0)
    ((_, smtp),) = aws
    assert (smtp["ssl"], smtp["steps"]) == (ssl, steps)


def test_email_login_from_secrets_manager(write_yaml, aws, monkeypatch):
    from yamlflow import aws_secret

    monkeypatch.setattr(
        aws_secret, "fetch_secret", lambda sid, region=None: {"username": "u", "password": "p"}
    )
    wf = _workflow(
        write_yaml,
        "  - {name: notify_mail, type: email, to: [a@example.com], sender: e@example.com, host: relay,"
        " secret: {secret_id: prod/smtp}}\n",
    )
    run_post_actions(_result(wf), STARTED, 1.0)
    ((_, smtp),) = aws
    assert smtp["steps"] == ["starttls", "login u:p"]


def test_a_failing_action_does_not_stop_the_others(write_yaml, aws, monkeypatch):
    wf = _workflow(
        write_yaml,
        f"""
  - {{name: notify_mail, type: email, to: [a@example.com], sender: etl@example.com, host: relay}}
  - {{name: notify_sns, type: sns, topic_arn: "{TOPIC}"}}
""",
    )
    from yamlflow.actions import EmailAction

    def boom(self, subject, message):
        raise RuntimeError("relay says no")

    monkeypatch.setattr(EmailAction, "send", boom)
    with pytest.raises(
        PostActionError,
        match=r"post action failed: notify_mail \(email\): RuntimeError: relay says no",
    ):
        run_post_actions(_result(wf), STARTED, 1.0)
    assert [k for k, _ in aws] == ["sns"]


@pytest.mark.parametrize(
    ("action", "match"),
    [
        ('{name: notify_sns, type: sns, topic_arn: "my-topic"}', "not an SNS topic ARN"),
        (
            "{name: notify_mail, type: email, to: [nobody], sender: e@example.com, host: h}",
            "'nobody' is not an email",
        ),
        (
            "{name: notify_mail, type: email, to: [], sender: e@example.com, host: h}",
            "at least 1 item",
        ),
        ("{name: notify_mail, type: email, to: [a@example.com], sender: e@example.com}", "host"),
        (
            "{name: notify_mail, type: email, to: [a@example.com], sender: e@example.com, host: h, user: u}",
            "password.* is required when .user. is set",
        ),
        (
            f'{{name: notify_sns, type: sns, topic_arn: "{TOPIC}", subject: "{{nope}}"}}',
            "unknown placeholder",
        ),
        ("{name: x, type: slack, channel: x}", "slack"),
    ],
    ids=[
        "bad-arn",
        "bad-address",
        "no-recipients",
        "needs-host",
        "user-needs-password",
        "bad-placeholder",
        "unknown-type",
    ],
)
def test_actions_are_checked_when_the_file_loads(write_yaml, action, match):
    with pytest.raises(ConfigError, match=match):
        _workflow(write_yaml, f"  - {action}\n")


def test_subject_fits_sns_rules():
    s = _subject("line one\nline two – with “quotes” " + "x" * 200)
    assert "\n" not in s and s.isascii() and len(s) == SNS_SUBJECT_MAX and s.endswith("...")


def test_long_messages_keep_start_and_end():
    msg = "START " + "x" * 400_000 + " END"
    out = _fit(msg, limit=10_000)
    assert len(out.encode()) <= 10_000
    assert out.startswith("START") and out.endswith("END") and "trimmed" in out


def _raise_nested():
    def inner():
        raise StageError("load_orders", "connection refused")

    try:
        inner()
    except StageError as exc:
        return exc


def test_failure_message_has_the_error_jobs_and_stack(write_yaml):
    exc = _raise_nested()
    wf = validate_workflow(write_yaml(f"name: orders\n{JOB}"))
    exc.result = WorkflowResult(workflow=wf, jobs={"one": JobRun("one", "failed")})
    subject, message = failure_message(exc)
    assert subject.startswith("yamlflow: orders failed: StageError: ")
    assert "one: failed" in message
    assert "Traceback (most recent call last)" in message
    assert "in inner" in message and "connection refused" in message


def test_notify_failure_publishes_the_stack(aws):
    notify_failure(TOPIC, _raise_nested(), workflow="orders")
    ((kind, call),) = aws
    assert kind == "sns" and call["TopicArn"] == TOPIC
    assert "orders failed" in call["Subject"]
    assert "Traceback" in call["Message"]


def test_notify_failure_never_hides_the_original_error(monkeypatch, caplog):
    import boto3

    def broken(*a, **k):
        raise RuntimeError("no credentials")

    monkeypatch.setattr(boto3, "client", broken)
    notify_failure(TOPIC, _raise_nested())  # must not raise
    assert "could not send the failure alert" in caplog.text


# ------------------------------------------------------------------ names and python
SEEN: list = []


def record(ctx, **kwargs):
    """A callable post action for the tests."""
    SEEN.append((ctx.name, ctx.workflow, kwargs))


@pytest.fixture
def seen():
    SEEN.clear()
    yield SEEN
    SEEN.clear()


def test_inline_script_sees_ctx_and_kwargs(write_yaml, seen):
    wf = _workflow(
        write_yaml,
        """
  - name: count_rows
    type: python
    kwargs: {label: rows}
    script: |
      from test_actions import SEEN
      total = sum(r.rows or 0 for r in ctx.result.runs)
      SEEN.append((ctx.name, ctx.workflow, kwargs["label"], total, "one  [succeeded]" in ctx.summary))
""",
    )
    result = _result(wf)
    run_post_actions(result, STARTED, 1.0)
    assert seen == [("count_rows", "orders", "rows", 1, True)]
    assert [(a.name, a.type, a.status) for a in result.post_actions] == [
        ("count_rows", "python", "succeeded")
    ]
    assert "post actions" in result.summary() and "count_rows" in result.summary()


def test_script_then_function(write_yaml, seen):
    wf = _workflow(
        write_yaml,
        """
  - name: tidy
    type: python
    function: main
    kwargs: {days: 7}
    script: |
      from test_actions import SEEN
      def main(ctx, days):
          SEEN.append((ctx.name, days))
""",
    )
    run_post_actions(_result(wf), STARTED, 1.0)
    assert seen == [("tidy", 7)]


def test_script_path_local_and_s3(write_yaml, seen, tmp_path, monkeypatch):
    code = "from test_actions import SEEN\nSEEN.append((ctx.name, kwargs))\n"
    (tmp_path / "action.py").write_text(code)
    from yamlflow.model import loader

    real = loader.read_text
    monkeypatch.setattr(
        loader, "read_text", lambda where: code if str(where).startswith("s3://") else real(where)
    )
    wf = _workflow(
        write_yaml,
        f"""
  - {{name: from_disk, type: python, script_path: "{tmp_path}/action.py", kwargs: {{a: 1}}}}
  - {{name: from_s3, type: python, script_path: s3://bucket/actions/action.py}}
""",
    )
    run_post_actions(_result(wf), STARTED, 1.0)
    assert seen == [("from_disk", {"a": 1}), ("from_s3", {})]


def test_callable_post_action(write_yaml, seen):
    wf = _workflow(
        write_yaml,
        "  - {name: hook, type: python, callable: 'test_actions:record', kwargs: {x: 1}}\n",
    )
    run_post_actions(_result(wf), STARTED, 1.0)
    assert seen == [("hook", "orders", {"x": 1})]


def test_failing_script_names_the_action_and_line(write_yaml):
    wf = _workflow(
        write_yaml,
        "  - name: oops\n    type: python\n    script: |\n      x = 1\n      raise ValueError('bad data')\n",
    )
    with pytest.raises(PostActionError, match=r"oops \(python\): ValueError: bad data"):
        run_post_actions(_result(wf), STARTED, 1.0)


@pytest.mark.parametrize(
    ("actions", "match"),
    [
        ("  - {type: sns, topic_arn: 'arn:aws:sns:eu-west-1:1:t'}\n", "name"),
        ("  - {name: 'two words', type: python, script: 'pass'}\n", "must start with a letter"),
        (
            "  - {name: a, type: python, script: 'pass'}\n  - {name: a, type: python, script: 'pass'}\n",
            "'a' is used twice",
        ),
        ("  - {name: a, type: python}\n", "give .script. or .script_path. or .callable."),
        (
            "  - {name: a, type: python, script: 'pass', callable: 'test_actions:record'}\n",
            "not more than one",
        ),
        ("  - {name: a, type: python, script: 'def f(:'}\n", "script line 1"),
        (
            "  - {name: a, type: python, callable: 'test_actions:record', function: main}\n",
            "function.* only applies when .callable. is not set",
        ),
        ("  - {name: a, type: python, callable: 'no_such_pkg:f'}\n", "cannot import"),
    ],
    ids=[
        "name-required",
        "name-is-identifier",
        "names-unique",
        "python-needs-code",
        "one-source-only",
        "syntax-checked",
        "function-only-with-script",
        "callable-importable",
    ],
)
def test_post_action_names_and_python_are_checked(write_yaml, actions, match):
    with pytest.raises(ConfigError, match=match):
        _workflow(write_yaml, actions)
