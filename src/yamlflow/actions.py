"""Post actions, run once every job of a workflow has succeeded, and failure alerts.

A workflow's ``post_actions:`` run in order when the run succeeds. Each has a name and
a type: sns publishes to an SNS topic (which can feed OpsGenie, email subscribers,
Slack via Chatbot, ...), email sends through an SMTP relay, and python calls your own
function. Failures are reported by the caller, around ``start_workflow``::

    from yamlflow import start_workflow
    from yamlflow.actions import notify_failure

    try:
        start_workflow("s3://bucket/workflows/orders.yaml")
    except Exception as exc:
        notify_failure("arn:aws:sns:eu-west-1:123456789012:ops-alerts", exc, workflow="orders")
        raise

``yamlflow run --alert-topic ARN`` does the same. AWS credentials and region come from
the usual places (environment, profile, instance role); ``AWS_ENDPOINT_URL`` sends the
calls to moto locally.
"""

from __future__ import annotations

import logging
import re
import time
import traceback
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Annotated, Any, Literal

from pydantic import ConfigDict, Field, SecretStr, field_validator

from yamlflow.aws_secret import AwsSecret
from yamlflow.errors import YamlflowError
from yamlflow.rules import GIVEN, NOT_GIVEN, OneOf, OnlyWhen, RequiredWhen, RuledModel

if TYPE_CHECKING:
    from yamlflow.engine.results import WorkflowResult

log = logging.getLogger("yamlflow")

SNS_SUBJECT_MAX = 100  # SNS rejects longer subjects
SNS_MESSAGE_MAX = 256 * 1024  # bytes

PLACEHOLDERS = "{workflow}, {date}, {ts:<strftime>}, {seconds} and {summary}"
DEFAULT_SUBJECT = "yamlflow: {workflow} succeeded"
DEFAULT_MESSAGE = (
    "Workflow {workflow} succeeded.\n"
    "Started {ts:%Y-%m-%d %H:%M:%S} UTC and took {seconds:.0f}s.\n\n"
    "{summary}\n"
)


class PostActionError(YamlflowError):
    """A post action failed. The jobs had all succeeded."""


def fill(template: str, values: dict[str, Any]) -> str:
    """Fill a message template; see PLACEHOLDERS. {{ and }} are literal braces."""
    try:
        return template.format(**values)
    except KeyError as exc:
        raise ValueError(
            f"unknown placeholder {{{exc.args[0]}}} in {template!r}; use {PLACEHOLDERS}"
        ) from None
    except (IndexError, ValueError) as exc:
        raise ValueError(f"bad placeholder in {template!r}: {exc}") from exc


def _sample() -> dict[str, Any]:
    ts = datetime.now(UTC)
    return {"workflow": "w", "ts": ts, "date": ts.date().isoformat(), "seconds": 1.0, "summary": ""}


_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass
class ActionContext:
    """What a post action gets: the finished run, and its own name.

    A python action's function is called as fn(ctx, **kwargs) with one of these.
    """

    name: str
    """The post action's name."""
    result: WorkflowResult
    """The run: job statuses (result.jobs), stage timings and rows (result.runs), every
    stage's output (result["job.stage"]) and the Spark session (result.spark)."""
    started: datetime
    """When the run started, UTC."""
    seconds: float
    """How long the jobs took."""

    @property
    def workflow(self) -> str:
        return self.result.workflow.name

    @property
    def summary(self) -> str:
        """Each job's status and time, with a line per stage."""
        return self.result.summary(post_actions=False)

    def values(self) -> dict[str, Any]:
        """Message placeholders: workflow, ts, date, seconds and summary."""
        return {
            "workflow": self.workflow,
            "ts": self.started,
            "date": self.started.date().isoformat(),
            "seconds": self.seconds,
            "summary": self.summary,
        }


class _Action(RuledModel):
    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    name: str
    """
    Name of the post action, unique in the workflow, e.g. notify_ops. It names the action
    in logs, in errors and in the run's results.
    """

    @field_validator("name")
    @classmethod
    def _valid_name(cls, v: str) -> str:
        if not _NAME.match(v):
            raise ValueError(
                f"post action name {v!r} must start with a letter or _ and hold only "
                "letters, digits and _"
            )
        return v

    def describe(self) -> str:
        raise NotImplementedError

    def run(self, ctx: ActionContext) -> None:
        raise NotImplementedError


class _MessageAction(_Action):
    subject: str = DEFAULT_SUBJECT
    """
    Subject line. It may contain {workflow}, {date}, {ts:<strftime>} (run start, UTC),
    {seconds} (run time) and {summary}.
    """
    message: str = DEFAULT_MESSAGE
    """
    Message text, with the same placeholders as subject. The default names the
    workflow, when it started and how long it took, and has a line per job and stage
    with its rows and time ({summary}).
    """

    @field_validator("subject", "message")
    @classmethod
    def _template(cls, v: str) -> str:
        fill(v, _sample())
        return v

    def run(self, ctx: ActionContext) -> None:
        values = ctx.values()
        self.send(fill(self.subject, values), fill(self.message, values))

    def send(self, subject: str, message: str) -> None:
        raise NotImplementedError


class SnsAction(_MessageAction):
    """Publish a message to an SNS topic.

    Everything subscribed to the topic gets it: OpsGenie, email addresses, queues or
    Lambda functions. OpsGenie's SNS integration shows the subject as the alert
    message and the message as its description.
    """

    type: Literal["sns"]
    topic_arn: str
    """ARN of the topic, e.g. arn:aws:sns:eu-west-1:123456789012:etl-notifications."""
    region: str | None = None
    """AWS region. Leave empty to use the topic's own region, from its ARN."""

    @field_validator("topic_arn")
    @classmethod
    def _arn(cls, v: str) -> str:
        if not v.startswith("arn:") or ":sns:" not in v:
            raise ValueError(f"{v!r} is not an SNS topic ARN (arn:aws:sns:<region>:...)")
        return v

    def describe(self) -> str:
        return f"sns {self.topic_arn}"

    def send(self, subject: str, message: str) -> None:
        publish_sns(self.topic_arn, subject, message, region=self.region)


class EmailAction(_MessageAction):
    """Send an email through an SMTP relay.

    A plain-text email to the addresses in to and cc, sent through your mail relay. The
    login is optional: many internal relays accept mail from inside the network
    without one.
    """

    type: Literal["email"]
    to: list[str] = Field(min_length=1)
    """Addresses to send to."""
    cc: list[str] = Field(default_factory=list)
    """Addresses to copy in."""
    sender: str
    """The From address, e.g. etl@example.com."""
    host: str
    """The SMTP relay's host name or address, e.g. smtp.internal."""
    port: int = 25
    """The relay's port: usually 25 or 587, or 465 with tls ssl."""
    tls: Literal["auto", "starttls", "ssl", "none"] = "auto"
    """
    auto upgrades the connection with STARTTLS when the relay offers it. starttls
    requires it. ssl connects over TLS from the start (usually port 465). none never
    encrypts.
    """
    user: str | None = None
    """User to log in to the relay as. Leave empty if the relay needs no login."""
    password: SecretStr | None = None
    """Password for the user. Write ${ENV_VAR} to keep it out of the file. Never logged."""
    secret: AwsSecret | None = None
    """Read the relay's user and password from AWS Secrets Manager instead."""
    timeout: float = 30
    """Seconds to wait for the relay before giving up."""

    rules = (
        OneOf(("user", "password"), ("secret",)),
        RequiredWhen("password", when={"user": GIVEN}),
        RequiredWhen("user", when={"password": GIVEN}),
    )

    @field_validator("to", "cc")
    @classmethod
    def _addresses(cls, v: list[str]) -> list[str]:
        for a in v:
            _check_address(a)
        return v

    @field_validator("sender")
    @classmethod
    def _sender(cls, v: str) -> str:
        return _check_address(v)

    def describe(self) -> str:
        return f"email to {', '.join(self.to)} via {self.host}:{self.port}"

    def send(self, subject: str, message: str) -> None:
        import smtplib
        import ssl
        from email.message import EmailMessage
        from email.utils import formatdate, make_msgid

        mail = EmailMessage()
        mail["From"] = self.sender
        mail["To"] = ", ".join(self.to)
        if self.cc:
            mail["Cc"] = ", ".join(self.cc)
        mail["Subject"] = " ".join(subject.split())
        mail["Date"] = formatdate(localtime=False)
        mail["Message-ID"] = make_msgid(domain=self.sender.rpartition("@")[2])
        mail.set_content(message)

        context = ssl.create_default_context()
        if self.tls == "ssl":
            smtp = smtplib.SMTP_SSL(self.host, self.port, timeout=self.timeout, context=context)
        else:
            smtp = smtplib.SMTP(self.host, self.port, timeout=self.timeout)
        with smtp:
            smtp.ehlo()
            if self.tls == "starttls" or (self.tls == "auto" and smtp.has_extn("starttls")):
                smtp.starttls(context=context)
                smtp.ehlo()
            if self.secret is not None:
                smtp.login(self.secret.user(), self.secret.password().get_secret_value())
            elif self.user is not None:
                smtp.login(self.user, self.password.get_secret_value() if self.password else "")
            smtp.send_message(mail, to_addrs=[*self.to, *self.cc])


def _check_address(v: str) -> str:
    name, at, domain = v.rpartition("@")
    if not at or not name or "." not in domain or " " in v:
        raise ValueError(f"{v!r} is not an email address")
    return v


class PythonAction(_Action):
    """Your own Python code as a post action.

    Write the code inline (script), keep it in a file on S3 or on this machine
    (script_path), or name a function in an installed package (callable). A script runs
    top to bottom with two names already set: ctx, the finished run, and kwargs. Name a
    function to have it called as fn(ctx, **kwargs) afterwards. ctx has name (this
    action's name), workflow, started, seconds, summary and result, which holds each
    job's status, each stage's rows and time, every stage's output and the Spark
    session.
    """

    type: Literal["python"]
    script: str | None = Field(default=None, json_schema_extra={"x-ui": "code"})
    """
    Python code to run, e.g. print(ctx.summary). Use this, script_path or callable.
    Write $${ for a literal ${, which would otherwise read a variable.
    """
    script_path: str | None = None
    """
    A Python file to run, as an s3:// URI or a path on this machine, e.g.
    s3://my-bucket/actions/notify.py. It is read when the action runs, so it can change
    without editing the workflow. Use this, script or callable.
    """
    function: str | None = None
    """
    A function the script defines, to call as fn(ctx, **kwargs) once the script has
    run, e.g. main. Leave empty to only run the script.
    """
    callable: str | None = None
    """
    A function in an installed package, as package.module:function, called as
    fn(ctx, **kwargs). Use this, script or script_path.
    """
    kwargs: dict[str, Any] = Field(default_factory=dict)
    """Keyword arguments: passed to the function, and set as kwargs for a script."""

    rules = (
        OneOf("script", "script_path", "callable", required=True),
        OnlyWhen("function", when={"callable": NOT_GIVEN}),
    )

    @field_validator("script")
    @classmethod
    def _compiles(cls, v: str | None) -> str | None:
        if v is not None:
            try:
                compile(v, "<script>", "exec")
            except SyntaxError as exc:
                raise ValueError(f"script line {exc.lineno}: {exc.msg}") from None
        return v

    @field_validator("function")
    @classmethod
    def _function_name(cls, v: str | None) -> str | None:
        if v is not None and not v.isidentifier():
            raise ValueError(f"function {v!r} must be a Python name, e.g. main")
        return v

    @field_validator("callable")
    @classmethod
    def _importable(cls, v: str | None) -> str | None:
        if v is None:
            return v
        # Imported here: yamlflow.stages imports the workflow model, which imports this.
        from yamlflow.stages.python import CHECK_IMPORTS, import_callable

        if CHECK_IMPORTS.get():
            import_callable(v)
        elif ":" not in v and "." not in v:
            raise ValueError(f"callable must look like 'package.module:function', got {v!r}")
        return v

    def describe(self) -> str:
        if self.callable:
            return f"{self.callable}()"
        where = self.script_path or "inline script"
        return f"{where}, then {self.function}()" if self.function else where

    def run(self, ctx: ActionContext) -> None:
        if self.callable:
            from yamlflow.stages.python import import_callable

            import_callable(self.callable)(ctx, **self.kwargs)
            return
        if self.script_path:
            from yamlflow.model.loader import read_text

            code, filename = read_text(self.script_path), self.script_path
        else:
            code, filename = self.script or "", f"<post action {self.name}>"
        scope: dict[str, Any] = {
            "__name__": f"yamlflow_post_action_{self.name}",
            "ctx": ctx,
            "kwargs": dict(self.kwargs),
            "log": logging.getLogger(f"yamlflow.post_action.{self.name}"),
        }
        exec(compile(code, filename, "exec"), scope)  # noqa: S102 (the user's own code)
        if self.function:
            fn = scope.get(self.function)
            if not callable(fn):
                raise PostActionError(f"{filename} defines no function {self.function!r}")
            fn(ctx, **self.kwargs)


PostAction = Annotated[SnsAction | EmailAction | PythonAction, Field(discriminator="type")]


# ----------------------------------------------------------------------------- running
def run_post_actions(result: WorkflowResult, started: datetime, seconds: float) -> None:
    """Run the workflow's post actions in order, recording each in result.post_actions.
    Every action is tried; if any fail, one PostActionError names them all."""
    from yamlflow.engine.results import PostActionRun

    actions = result.workflow.post_actions
    failed = []
    for i, action in enumerate(actions, 1):
        log.info(
            "post action %d/%d: %s (%s) %s",
            i,
            len(actions),
            action.name,
            action.type,
            action.describe(),
        )
        t0 = time.perf_counter()
        try:
            action.run(ActionContext(action.name, result, started, seconds))
        except Exception as exc:
            took = time.perf_counter() - t0
            result.post_actions.append(
                PostActionRun(action.name, action.type, "failed", took, error=exc)
            )
            log.error("post action %s failed: %s", action.name, exc)
            failed.append(f"{action.name} ({action.type}): {type(exc).__name__}: {exc}")
        else:
            took = time.perf_counter() - t0
            result.post_actions.append(PostActionRun(action.name, action.type, "succeeded", took))
    if failed:
        what = "post action" if len(failed) == 1 else "post actions"
        err = PostActionError(f"every job succeeded, but {what} failed: " + "; ".join(failed))
        err.result = result  # type: ignore[attr-defined]
        raise err


# ----------------------------------------------------------------------------- SNS
def _subject(text: str) -> str:
    """SNS subjects: one line of printable ASCII, at most 100 characters."""
    clean = "".join(c if 32 <= ord(c) < 127 else " " for c in " ".join(text.split()))
    if len(clean) > SNS_SUBJECT_MAX:
        clean = clean[: SNS_SUBJECT_MAX - 3].rstrip() + "..."
    return clean or "yamlflow"


def _fit(message: str, limit: int = SNS_MESSAGE_MAX - 1024) -> str:
    """Trim a message to SNS's size limit, keeping its start and its end (where a stack
    trace names the error)."""
    data = message.encode()
    if len(data) <= limit:
        return message
    note = b"\n\n... (trimmed to fit SNS's 256 KB limit) ...\n\n"
    half = (limit - len(note)) // 2
    head = data[:half].decode(errors="ignore")
    tail = data[-half:].decode(errors="ignore")
    return head + note.decode() + tail


def publish_sns(topic_arn: str, subject: str, message: str, region: str | None = None) -> None:
    """Publish one message to an SNS topic, fitted to SNS's subject and size limits."""
    import boto3

    if region is None and topic_arn.count(":") >= 5:
        region = topic_arn.split(":")[3] or None  # the topic's own region
    boto3.client("sns", region_name=region).publish(
        TopicArn=topic_arn, Subject=_subject(subject), Message=_fit(message)
    )


def failure_message(exc: BaseException, workflow: str | None = None) -> tuple[str, str]:
    """Subject and message for a failed run: the error, then the full stack trace."""
    result = getattr(exc, "result", None)  # attached by start_workflow when jobs ran
    name = workflow or (result.workflow.name if result is not None else "workflow")
    first = (str(exc).strip().splitlines() or [""])[0]
    subject = f"yamlflow: {name} failed: {type(exc).__name__}: {first}"
    stack = "".join(traceback.format_exception(exc))
    lines = [f"Workflow {name} failed at {datetime.now(UTC):%Y-%m-%d %H:%M:%S} UTC."]
    if result is not None:
        lines += ["", "Jobs:"]
        lines += [f"  {j.name}: {j.status}" for j in result.jobs.values()]
    lines += ["", stack]
    return subject, "\n".join(lines)


def notify_failure(
    topic_arn: str,
    exc: BaseException,
    *,
    workflow: str | None = None,
    region: str | None = None,
) -> None:
    """Publish a failed run's error and stack trace to an SNS topic, e.g. one that
    feeds OpsGenie. Call it in the ``except`` around ``start_workflow``.

    It never raises: a failure to send is logged, so the original error is what the
    caller sees.
    """
    subject, message = failure_message(exc, workflow)
    try:
        publish_sns(topic_arn, subject, message, region=region)
        log.info("failure alert sent to %s", topic_arn)
    except Exception as send_exc:
        log.error("could not send the failure alert to %s: %s", topic_arn, send_exc)
