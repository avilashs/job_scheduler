"""Request/response models and per-type job specs. Validation here mirrors what the cluster will enforce."""
from __future__ import annotations

import re
from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .schedule import ScheduleError, as_utc, tzinfo

SECRET_LIKE = re.compile(r"(PASSWORD|SECRET|TOKEN|API_?KEY)", re.I)   # same rule as VAP jobsched-tier-ceiling
CPU_RE = re.compile(r"^(\d+m|\d+(\.\d+)?)$")
MEM_RE = re.compile(r"^\d+(Mi|Gi)$")
ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
TAG_RE = re.compile(r"^[a-z0-9][a-z0-9._:-]{0,39}$")
RUN_STATES = ("QUEUED", "RUNNING", "RETRYING", "SUCCESS", "FAILED", "CANCELLED", "EXPIRED")
TERMINAL = ("SUCCESS", "FAILED", "CANCELLED", "EXPIRED")
JOB_TYPES = ("script", "container", "spark")


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SecretEnv(_Strict):
    name: str
    secret_name: str = Field(pattern=r"^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$")
    key: str = Field(min_length=1, max_length=253)

    @field_validator("name")
    @classmethod
    def _name(cls, v: str) -> str:
        if not ENV_NAME.match(v):
            raise ValueError("invalid environment variable name")
        return v


class Resources(_Strict):
    cpu: str = "500m"
    memory: str = "512Mi"

    @field_validator("cpu")
    @classmethod
    def _cpu(cls, v: str) -> str:
        if not CPU_RE.match(v):
            raise ValueError("cpu must look like 500m or 2")
        return v

    @field_validator("memory")
    @classmethod
    def _mem(cls, v: str) -> str:
        if not MEM_RE.match(v):
            raise ValueError("memory must look like 512Mi or 4Gi")
        return v


class _WithEnv(_Strict):
    env: dict[str, str] = Field(default_factory=dict, max_length=50)
    secret_env: list[SecretEnv] = Field(default_factory=list, max_length=50)

    @field_validator("env")
    @classmethod
    def _env(cls, v: dict[str, str]) -> dict[str, str]:
        for k in v:
            if not ENV_NAME.match(k):
                raise ValueError(f"invalid environment variable name {k!r}")
            if SECRET_LIKE.search(k):
                raise ValueError(f"{k!r} looks like a secret: pass it with secret_env (a reference to a Kubernetes Secret), not as a literal")
        return v


class ScriptSpec(_WithEnv):
    """A Python script stored in S3. An init container downloads it (and checks the sha256 when given), then it runs."""
    uri: str = Field(pattern=r"^s3://[a-z0-9][a-z0-9.\-]{1,61}[a-z0-9]/[^\s]+\.py$")
    sha256: Optional[str] = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    args: list[str] = Field(default_factory=list, max_length=100)
    image: Optional[str] = None
    resources: Resources = Field(default_factory=Resources)


class ContainerSpec(_WithEnv):
    image: str = Field(min_length=1, max_length=512)
    command: Optional[list[str]] = None
    args: list[str] = Field(default_factory=list, max_length=100)
    resources: Resources = Field(default_factory=Resources)


class SparkSpec(_Strict):
    application: str = Field(min_length=1, max_length=1024)        # path of the jar / .py inside the image
    main_class: Optional[str] = None
    image: Optional[str] = None
    args: list[str] = Field(default_factory=list, max_length=100)
    driver_cores: int = Field(default=1, ge=1, le=16)
    driver_memory: str = Field(default="2g", pattern=r"^\d+[mg]$")
    executor_cores: int = Field(default=2, ge=1, le=16)
    executor_memory: str = Field(default="4g", pattern=r"^\d+[mg]$")
    num_executors: int = Field(default=2, ge=1, le=200)
    conf: dict[str, str] = Field(default_factory=dict, max_length=50)

    @model_validator(mode="after")
    def _check(self) -> "SparkSpec":
        from .spark_render import PROTECTED_CONF
        if not self.application.endswith(".py") and not self.main_class:
            raise ValueError("main_class is required for JVM applications")
        for k in self.conf:
            if PROTECTED_CONF.match(k):
                raise ValueError(f"spark conf {k} is managed by the platform and cannot be overridden")
        return self


SPEC_MODELS = {"script": ScriptSpec, "container": ContainerSpec, "spark": SparkSpec}


class ScheduleIn(_Strict):
    kind: Literal["immediate", "once", "cron"] = "immediate"
    run_at: Optional[datetime] = None
    cron: Optional[str] = None
    timezone: str = "UTC"

    @model_validator(mode="after")
    def _check(self) -> "ScheduleIn":
        if self.kind == "once":
            if self.run_at is None:
                raise ValueError("schedule.run_at is required for kind=once")
            self.run_at = as_utc(self.run_at)
        elif self.run_at is not None:
            raise ValueError("schedule.run_at is only valid for kind=once")
        if self.kind == "cron" and not self.cron:
            raise ValueError("schedule.cron is required for kind=cron")
        if self.kind != "cron" and self.cron:
            raise ValueError("schedule.cron is only valid for kind=cron")
        try:
            tzinfo(self.timezone)
        except ScheduleError as e:
            raise ValueError(str(e))
        return self


class JobIn(_Strict):
    name: str = Field(min_length=1, max_length=100)
    description: str = Field(default="", max_length=2000)
    tags: list[str] = Field(default_factory=list, max_length=10)
    type: Literal["script", "container", "spark"]
    spec: dict
    schedule: ScheduleIn = Field(default_factory=ScheduleIn)
    priority: int = Field(default=50, ge=1, le=101)
    max_retries: int = Field(default=3, ge=0, le=10)
    timeout_s: int = Field(default=3600, ge=1, le=86400)
    retry_backoff_s: Optional[int] = Field(default=None, ge=1, le=3600)
    # What happens to a run that waits in the queue too long: None = the platform default. queue_timeout_s=0 disables it.
    queue_timeout_s: Optional[int] = Field(default=None, ge=0, le=604800)
    on_queue_timeout: Optional[Literal["requeue", "expire"]] = None
    max_requeues: Optional[int] = Field(default=None, ge=0, le=10)

    @field_validator("tags")
    @classmethod
    def _tags(cls, v: list[str]) -> list[str]:
        for t in v:
            if not TAG_RE.match(t):
                raise ValueError(f"invalid tag {t!r} (lowercase letters, digits, . _ : -; at most 40 characters)")
        return sorted(set(v))

    @model_validator(mode="after")
    def _spec(self) -> "JobIn":
        self.spec = SPEC_MODELS[self.type].model_validate(self.spec).model_dump(exclude_none=True)
        return self

    def search_text(self) -> str:
        return " ".join([self.name, self.description, *self.tags, self.type])
