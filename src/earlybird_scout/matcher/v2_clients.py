from threading import RLock, local

import hashlib
import json
import logging
import math
import os
import re
from random import uniform
from time import monotonic, sleep
from html import unescape
from contextlib import nullcontext

import numpy as np
import requests
from sqlalchemy import text

from earlybird_scout.common.db import is_sqlite
from earlybird_scout.matcher.v2_config import CONFIG
from earlybird_scout.matcher.v2_prompts import PAIR_QUESTIONS, ROLE_QUESTION

log = logging.getLogger(__name__)

ROLE_QUESTION_VERSION = "role-v1"


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, default=str).encode()
    ).hexdigest()


def clean(value):
    return unescape(re.sub(r"<[^>]+>", " ", value or ""))


def job_text(job):
    return (
        (job.get("title") or "")
        + "\n"
        + (
            job["embedding_text"]
            if "embedding_text" in job
            else clean(job.get("description"))[: CONFIG.job_text_length]
        )
    )


def cost(provider, usage, model=None):
    if provider == "jev":
        return usage.get("input_tokens", 0) * 0.042 / 1e6
    if usage.get("cost") is not None:
        return float(usage["cost"])
    rates = {
        "openai/text-embedding-3-small": (0.02, 0),
        "mongodb/voyage-4-lite": (0.02, 0),
        "openai/gpt-6.1-terra-pro": (1, 5),
    }
    if model not in rates:
        raise ValueError(f"No fallback price for {model}")
    i, o = rates[model]
    return (
        usage.get("prompt_tokens", 0) * i + usage.get("completion_tokens", 0) * o
    ) / 1e6


def log_usage(
    engine,
    purpose,
    provider,
    model,
    usage,
    context=None,
    *,
    estimate=None,
    failed_call=True,
    conn=None,
):
    if engine is None:
        return
    try:
        with nullcontext(conn) if conn is not None else engine.begin() as conn:
            metadata_json = json.dumps(
                dict(
                    {
                        k: v
                        for k, v in (context or {}).items()
                        if k in ("count", "backfill")
                    },
                    **(
                        {"estimated": True, "failed_call": failed_call}
                        if estimate is not None
                        else {}
                    ),
                )
            )
            meta_expr = ":metadata" if is_sqlite(conn) else "CAST(:metadata AS jsonb)"
            result = conn.execute(
                text(
                    f"""INSERT INTO ai_usage(service,purpose,provider,model,input_tokens,output_tokens,cost_usd,search_profile_id,metadata)
                VALUES ('matcher',:purpose,:provider,:model,:i,:o,:cost,:sid,{meta_expr}) RETURNING id"""
                ),
                dict(
                    purpose=purpose,
                    provider=provider,
                    model=model,
                    i=usage.get("input_tokens", usage.get("prompt_tokens")),
                    o=usage.get("completion_tokens"),
                    cost=estimate
                    if estimate is not None
                    else cost(provider, usage, model),
                    sid=(context or {}).get("id"),
                    metadata=metadata_json,
                ),
            )
            return result.scalar()
    except Exception:
        log.warning("Could not record AI usage", exc_info=True)
        return None


class BudgetExhausted(RuntimeError):
    pass


class BudgetBusy(RuntimeError):
    pass


class UserBudgetExhausted(RuntimeError):
    pass


class Clients:
    def __init__(self, engine=None, budget=None, user_budget=None, user_spent=None):
        self._budget_lock = RLock()
        self._usage = local()
        self.engine = engine
        self.budget = budget
        self.spent = 0.0
        self.user_budget = user_budget
        self.user_spent = dict(user_spent or {})
        self.synchronize_budget = False
        self.search_count = 0

    @property
    def last_usage_id(self):
        return getattr(self._usage, "last_usage_id", None)

    @last_usage_id.setter
    def last_usage_id(self, value):
        self._usage.last_usage_id = value

    def call(self, provider, payload, purpose, context=None):
        if not self.synchronize_budget:
            return self._call(provider, payload, purpose, context)
        from earlybird_scout.matcher.v2 import budgeted_client

        with self._budget_lock:
            reserve = self.reserve(provider, payload, purpose)
            deadline = monotonic() + 2.0
            while True:
                with self.engine.begin() as conn:
                    acquired = conn.execute(
                        text("SELECT pg_try_advisory_xact_lock(7241815)")
                    ).scalar()
                    if acquired:
                        fresh = budgeted_client(self.engine, self.search_count)
                        self.budget = min(self.budget, self.spent + fresh.budget)
                        for uid, spent in fresh.user_spent.items():
                            self.user_spent[uid] = max(
                                self.user_spent.get(uid, 0), spent
                            )
                        uid = (context or {}).get("user_id")
                        if self.spent + reserve > self.budget:
                            raise BudgetExhausted("AI budget exhausted")
                        if (
                            uid is not None
                            and self.user_spent.get(uid, 0) + reserve > self.user_budget
                        ):
                            raise UserBudgetExhausted(
                                f"AI budget exhausted for user {uid}"
                            )
                        reservation = log_usage(
                            self.engine,
                            purpose,
                            provider,
                            payload["model"],
                            {},
                            context,
                            estimate=reserve,
                            conn=conn,
                        )
                        if reservation is None:
                            raise BudgetExhausted("Cannot persist spend reservation")
                        self.spent += reserve
                        if uid is not None:
                            self.user_spent[uid] = self.user_spent.get(uid, 0) + reserve
                        break
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise BudgetBusy("Spend reservation lock busy; retry soon")
                sleep(min(remaining, uniform(0.01, 0.05)))
        self.last_usage_id = None
        try:
            return self._call(provider, payload, purpose, context, reserved=True)
        finally:
            if self.last_usage_id is not None:
                try:
                    with self.engine.begin() as conn:
                        conn.execute(
                            text("DELETE FROM ai_usage WHERE id=:id"),
                            dict(id=reservation),
                        )
                except Exception:
                    log.warning(
                        "Could not release spend reservation %s",
                        reservation,
                        exc_info=True,
                    )

    @staticmethod
    def reserve(provider, payload, purpose):
        rates = (
            (0.042, 0)
            if provider == "jev"
            else ((0.02, 0) if purpose.startswith("embedding") else (1, 5))
        )
        return (
            (
                (len(json.dumps(payload).encode()) + 4096) * rates[0]
                + payload.get("max_tokens", 0) * rates[1]
            )
            / 1e6
            * 1.1
        )

    def _call(self, provider, payload, purpose, context=None, reserved=False):
        if provider == "openrouter":
            payload = {**payload, "provider": {**payload.get("provider", {}), "data_collection": "deny"}}
        model = payload["model"]
        reserve = self.reserve(provider, payload, purpose)
        with self._budget_lock:
            user_id = (context or {}).get("user_id")
            if not reserved:
                if self.budget is not None and self.spent + reserve > self.budget:
                    raise BudgetExhausted("AI budget exhausted")
                if (
                    self.user_budget is not None
                    and user_id is not None
                    and self.user_spent.get(user_id, 0.0) + reserve > self.user_budget
                ):
                    raise UserBudgetExhausted(f"AI budget exhausted for user {user_id}")
                key = os.environ[
                    "JEV_API_KEY" if provider == "jev" else "OPENROUTER_API_KEY"
                ]
                self.spent += reserve
                if user_id is not None:
                    self.user_spent[user_id] = (
                        self.user_spent.get(user_id, 0.0) + reserve
                    )
        if reserved:
            key = os.environ[
                "JEV_API_KEY" if provider == "jev" else "OPENROUTER_API_KEY"
            ]
        url = (
            "https://api.typesafe.ai/v1/systemone"
            if provider == "jev"
            else "https://openrouter.ai/api/v1/"
            + ("embeddings" if purpose.startswith("embedding") else "chat/completions")
        )
        try:
            response = requests.post(
                url,
                headers={"Authorization": "Bearer " + key},
                json=payload,
                timeout=100,
                allow_redirects=False,
            )
            if 300 <= response.status_code < 400:
                raise requests.HTTPError("Provider redirect refused", response=response)
            response.raise_for_status()
            data = response.json()
            usage = data.get("usage", {})
        except Exception:
            self.last_usage_id = log_usage(
                self.engine, purpose, provider, model, {}, context, estimate=reserve
            )
            raise
        try:
            actual = cost(provider, usage, model)
        except (ValueError, TypeError):
            self.last_usage_id = log_usage(
                self.engine,
                purpose,
                provider,
                model,
                usage,
                context,
                estimate=reserve,
                failed_call=False,
            )
            raise
        with self._budget_lock:
            self.spent += actual - reserve
            if user_id is not None:
                self.user_spent[user_id] += actual - reserve
        self.last_usage_id = log_usage(
            self.engine, purpose, provider, model, usage, context
        )
        return data

    def embed(self, texts, purpose, context=None):
        data = self.call(
            "openrouter",
            dict(
                model=CONFIG.embedding_model,
                provider={"data_collection": "deny"},
                input=texts,
                dimensions=CONFIG.dims,
                usage={"include": True},
                **(
                    {
                        "input_type": "query"
                        if purpose == "embedding_search"
                        else "document"
                    }
                    if "voyage" in CONFIG.embedding_model
                    else {}
                ),
            ),
            purpose,
            dict(context or {}, count=len(texts)),
        )
        vectors = np.array(
            [d["embedding"] for d in sorted(data["data"], key=lambda d: d["index"])],
            dtype=np.float32,
        )
        if vectors.shape != (len(texts), CONFIG.dims) or not np.isfinite(vectors).all():
            raise ValueError("Invalid embedding response")
        vectors /= np.maximum(np.linalg.norm(vectors, axis=1, keepdims=True), 1e-12)
        return vectors.astype("<f2")

    def score(self, candidate, job):
        questions = {k: dict(v) for k, v in PAIR_QUESTIONS.items()}
        if candidate.get("metros") != [] or not candidate.get("remote_ok", True):
            questions["eligibility"]["instructions"] = questions["eligibility"][
                "instructions"
            ].replace(
                "Candidate wants US remote only. Explicit hybrid/on-site or excluded location means no.",
                "Follow the candidate's remote_ok and metros location preferences. Excluded locations mean no.",
            )
        data = self.call(
            "jev",
            dict(
                model=CONFIG.jev_model,
                state=pair_state(candidate, job),
                questions=questions,
            ),
            "jev_match",
            candidate,
        )
        probabilities = {k: float(data["answers"][k]["noul"]) for k in questions}
        if any(not valid_probability(p) for p in probabilities.values()):
            raise ValueError("Invalid Jev probabilities")
        return math.prod(probabilities.values()), dict(
            probabilities=probabilities,
            model=CONFIG.jev_model,
            question_version=CONFIG.question_version,
        )

    def score_role(self, candidate, job):
        data = self.call(
            "jev",
            dict(
                model=CONFIG.jev_model,
                state=role_state(candidate, job),
                questions={"role": dict(ROLE_QUESTION)},
            ),
            "jev_match",
            candidate,
        )
        role = float(data["answers"]["role"]["noul"])
        if not valid_probability(role):
            raise ValueError("Invalid Jev probabilities")
        return role, dict(
            probabilities=dict(role=role),
            model=CONFIG.jev_model,
            question_version=ROLE_QUESTION_VERSION,
        )


def valid_probability(p):
    return math.isfinite(p) and 0 <= p <= 1


def pair_state(candidate, job):
    state = {
        "candidate": {
            k: candidate.get(k)
            for k in (
                "job_title",
                "related_titles",
                "resume_text",
                "remote_ok",
                "metros",
                "exclude",
            )
        },
        "posting": {
            k: clean(job.get(k))[: CONFIG.max_posting_chars]
            for k in ("title", "company_name", "location", "description")
        },
    }
    if state["candidate"]["resume_text"]:
        state["candidate"]["resume_text"] = state["candidate"]["resume_text"][
            : CONFIG.max_resume_chars
        ]
    return state


def role_state(candidate, job):
    """Pair state without the resume, so the role question compares only the search and posting."""
    levels = candidate.get("level") or []
    if isinstance(levels, str):
        levels = levels.split(",")
    return {
        "candidate": {
            **{
                k: candidate.get(k)
                for k in ("job_title", "related_titles", "remote_ok", "metros", "exclude")
            },
            "levels": [level.strip() for level in levels if level.strip()],
        },
        "posting": pair_state(candidate, job)["posting"],
    }


_default_clients: Clients | None = None


def _get_clients() -> Clients:
    global _default_clients
    if _default_clients is None:
        _default_clients = Clients()
    return _default_clients


def embed_texts(texts: list[str], purpose: str = "embed"):
    return _get_clients().embed(texts, purpose=purpose)


def score_pair(resume_text: str, job: dict):
    return _get_clients().score({"resume_text": resume_text}, job)
