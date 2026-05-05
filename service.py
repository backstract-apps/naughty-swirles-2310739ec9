from sqlalchemy.orm import Session, aliased
from database import SessionLocal
from sqlalchemy import and_, or_
from typing import *
from loguru import logger
from fastapi import Request, UploadFile, HTTPException, status
from fastapi.responses import RedirectResponse, StreamingResponse
import models, schemas
import boto3
import jwt
from datetime import datetime, timezone, date, time
import requests
import math
import os
import json
import random
import asyncio
from pathlib import Path
from dotenv import load_dotenv
from agents import (
    Agent,
    Runner,
    RunConfig,
    ModelSettings,
    InputGuardrail,
    OutputGuardrail,
)
import agent_session_store as store
from resources import ResourceManager

import redis


load_dotenv()


def convert_to_datetime(date_string):
    if date_string is None:
        return datetime.now()
    if not date_string.strip():
        return datetime.now()
    if "T" in date_string:
        try:
            return datetime.fromisoformat(date_string.replace("Z", "+00:00"))
        except ValueError:
            date_part = date_string.split("T")[0]
            try:
                return datetime.strptime(date_part, "%Y-%m-%d")
            except ValueError:
                return datetime.now()
    else:
        # Try to determine format based on first segment
        parts = date_string.split("-")
        if len(parts[0]) == 4:
            # Likely YYYY-MM-DD format
            try:
                return datetime.strptime(date_string, "%Y-%m-%d")
            except ValueError:
                return datetime.now()

        # Try DD-MM-YYYY format
        try:
            return datetime.strptime(date_string, "%d-%m-%Y")
        except ValueError:
            return datetime.now()

        # Fallback: try YYYY-MM-DD if not already tried
        if len(parts[0]) != 4:
            try:
                return datetime.strptime(date_string, "%Y-%m-%d")
            except ValueError:
                return datetime.now()

        return datetime.now()


class SessionStoreAdapter:

    def load_session(self, session_id: str) -> dict:
        return store.load_session_memory(session_id)

    def save_session(self, session_id: str, data: dict) -> None:
        store.save_session_memory(session_id, data)


_memory_adapter = SessionStoreAdapter()


async def agent_create_session(body: str):
    """Start a new chat session."""
    meta = store.create_session(title=body, session_id=body)
    return meta


async def agent_get_history(session_id: str):
    """Return the human-readable message history for a session."""
    if not store.get_session(session_id):
        raise HTTPException(404, "Session not found")
    messages = store.get_chat_history(session_id)
    return {"session_id": session_id, "messages": messages}


async def _agent_generate_title(
    first_message: str, run_config: RunConfig, agent: Agent
) -> str:
    """Ask the LLM for a short 4-word session title from the first user message."""
    try:
        result = await asyncio.wait_for(
            Runner.run(
                agent,
                f"Give a 4-word title (no quotes, no punctuation) that summarises this message: {first_message[:300]}",
                run_config=run_config,
            ),
            timeout=15,
        )
        title = str(result.final_output).strip()[:60]
        return title if title else first_message[:40]
    except Exception:
        return first_message[:40]


async def post_cache(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostCache,
):
    cache1: str = raw_data.cache1
    cache2: str = raw_data.cache2

    # Cache Set Operation - User Provisioned (credentials injected at deploy via K8s Secret)
    try:
        _cache_env_prefix = "CACHE_resource_cache_c176f7cce8f049bab8f321438a584b65_"
        _host = os.getenv(_cache_env_prefix + "HOST")
        _port_raw = os.getenv(_cache_env_prefix + "PORT")
        _db_raw = os.getenv(_cache_env_prefix + "DATABASE", "0")
        _password = os.getenv(_cache_env_prefix + "PASSWORD") or os.getenv(
            _cache_env_prefix + "AUTH_TOKEN"
        )
        _ssl = os.getenv(_cache_env_prefix + "SSL_ENABLED", "true").lower() in (
            "true",
            "1",
            "yes",
        )
        _missing_cache_env = [
            name
            for name, value in {
                _cache_env_prefix + "HOST": _host,
                _cache_env_prefix + "PORT": _port_raw,
            }.items()
            if value in (None, "")
        ]
        if _missing_cache_env:
            raise RuntimeError(
                "Missing cache resource env vars: " + ", ".join(_missing_cache_env)
            )
        _port = int(_port_raw)
        _db = int(_db_raw)

        redis_client = redis.Redis(
            host=_host,
            port=_port,
            db=_db,
            decode_responses=True,
            password=_password,
            ssl=_ssl,
        )

        result = redis_client.setex(str(cache1), 60, str(cache2))

        set_cache = {
            "success": bool(result),
            "key": cache1,
            "value": cache2,
            "ttl": 60,
            "size": len(str(cache2).encode("utf-8")),
            "metadata": {},
        }
    except Exception as e:
        set_cache = {"success": False, "error": str(e), "key": cache1}

    # Cache Get Operation - User Provisioned (credentials injected at deploy via K8s Secret)
    try:
        _cache_env_prefix = "CACHE_resource_cache_c176f7cce8f049bab8f321438a584b65_"
        _host = os.getenv(_cache_env_prefix + "HOST")
        _port_raw = os.getenv(_cache_env_prefix + "PORT")
        _db_raw = os.getenv(_cache_env_prefix + "DATABASE", "0")
        _password = os.getenv(_cache_env_prefix + "PASSWORD") or os.getenv(
            _cache_env_prefix + "AUTH_TOKEN"
        )
        _ssl = os.getenv(_cache_env_prefix + "SSL_ENABLED", "true").lower() in (
            "true",
            "1",
            "yes",
        )
        _missing_cache_env = [
            name
            for name, value in {
                _cache_env_prefix + "HOST": _host,
                _cache_env_prefix + "PORT": _port_raw,
            }.items()
            if value in (None, "")
        ]
        if _missing_cache_env:
            raise RuntimeError(
                "Missing cache resource env vars: " + ", ".join(_missing_cache_env)
            )
        _port = int(_port_raw)
        _db = int(_db_raw)

        redis_client = redis.Redis(
            host=_host,
            port=_port,
            db=_db,
            decode_responses=True,
            password=_password,
            ssl=_ssl,
        )

        value = redis_client.get(str(cache1))
        ttl = redis_client.ttl(str(cache1)) if value else -2

        get_cache = {
            "success": True,
            "key": cache1,
            "value": value,
            "exists": value is not None,
            "ttl": ttl,
            "size": len(value.encode("utf-8")) if value else 0,
        }
    except Exception as e:
        get_cache = {"success": False, "error": str(e), "key": cache1, "exists": False}

    # Cache Update Operation - User Provisioned (credentials injected at deploy via K8s Secret; strict: fails if key missing)
    try:
        _cache_env_prefix = "CACHE_resource_cache_c176f7cce8f049bab8f321438a584b65_"
        _host = os.getenv(_cache_env_prefix + "HOST")
        _port_raw = os.getenv(_cache_env_prefix + "PORT")
        _db_raw = os.getenv(_cache_env_prefix + "DATABASE", "0")
        _password = os.getenv(_cache_env_prefix + "PASSWORD") or os.getenv(
            _cache_env_prefix + "AUTH_TOKEN"
        )
        _ssl = os.getenv(_cache_env_prefix + "SSL_ENABLED", "true").lower() in (
            "true",
            "1",
            "yes",
        )
        _missing_cache_env = [
            name
            for name, value in {
                _cache_env_prefix + "HOST": _host,
                _cache_env_prefix + "PORT": _port_raw,
            }.items()
            if value in (None, "")
        ]
        if _missing_cache_env:
            raise RuntimeError(
                "Missing cache resource env vars: " + ", ".join(_missing_cache_env)
            )
        _port = int(_port_raw)
        _db = int(_db_raw)

        redis_client = redis.Redis(
            host=_host,
            port=_port,
            db=_db,
            decode_responses=True,
            password=_password,
            ssl=_ssl,
        )

        result = redis_client.set(str(cache2), str(cache1), xx=True, ex=60)

        if result is None:
            update_cache = {
                "success": False,
                "error": "Key does not exist",
                "key": cache2,
            }
        else:
            update_cache = {
                "success": True,
                "key": cache2,
                "value": cache1,
                "ttl": 60,
                "size": len(str(cache1).encode("utf-8")),
                "metadata": {},
            }
    except Exception as e:
        update_cache = {"success": False, "error": str(e), "key": cache2}

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {
            "get_cache": get_cache,
            "set_cache": set_cache,
            "update_cache": update_cache,
        },
    }
    return res
