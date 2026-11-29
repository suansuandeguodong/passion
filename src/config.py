# -*- coding: utf-8 -*-
"""
配置加载 + 校验。

单一真相源：config.yaml。所有模块从这里读配置，不散落硬编码。
支持 .env 注入敏感信息（API key），不入库。
"""
import os
from pathlib import Path
from typing import Any, Dict

import yaml
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
CONFIG_PATH = BASE_DIR / "config.yaml"


def _load_yaml() -> Dict[str, Any]:
    if not CONFIG_PATH.exists():
        raise FileNotFoundError(f"配置文件不存在: {CONFIG_PATH}")
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


# 模块加载即读配置 + 环境变量
_RAW = _load_yaml()
load_dotenv(BASE_DIR / ".env")


def get(key: str, default: Any = None) -> Any:
    """按点路径读取配置，如 get('two_batch.first_batch')。"""
    node = _RAW
    for part in key.split("."):
        if not isinstance(node, dict) or part not in node:
            return default
        node = node[part]
    return node


def get_bool(key: str, default: bool = False) -> bool:
    v = get(key, default)
    if isinstance(v, bool):
        return v
    return str(v).strip().lower() in ("true", "1", "yes", "on")


def get_float(key: str, default: float = 0.0) -> float:
    try:
        return float(get(key, default))
    except (TypeError, ValueError):
        return default


def get_int(key: str, default: int = 0) -> int:
    try:
        return int(get(key, default))
    except (TypeError, ValueError):
        return default


def get_str(key: str, default: str = "") -> str:
    v = get(key, default)
    return "" if v is None else str(v)


# ── 常用配置快捷访问 ──
def api_key() -> str:
    return os.getenv("BINANCE_API_KEY", "")


def api_secret() -> str:
    return os.getenv("BINANCE_API_SECRET", "")


def webhook_url() -> str:
    return os.getenv("WEBHOOK_URL", "")
