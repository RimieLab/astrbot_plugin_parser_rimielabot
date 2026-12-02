"""跨平台适配层。

插件原本按 OneBot（QQ）语义写死了几处逻辑，这里把平台差异收敛到一起：

- 判断“这条消息是否 @ 了本 Bot”
- 解析成功后如何回应（QQ 贴表情 / Telegram 放反应）
- 各平台发送媒体的体积上限

新增平台时优先在这里适配，不要散落到 sender/main 里。
"""

from __future__ import annotations

import re
from typing import Any

from astrbot.api import logger
from astrbot.api.message_components import At, Plain

# 各平台单条媒体的大小上限（MB）。None 表示不限制。
MEDIA_SIZE_LIMITS_MB: dict[str, int | None] = {
    # Telegram Bot API：机器人上传文件上限 50MB
    "telegram": 50,
}

# Telegram 可用的反应表情
TELEGRAM_OK_EMOJI = "👌"

_MENTION_TEXT_RE = re.compile(r"<@!?([^>\s]+)>")


def platform_name(event: Any) -> str:
    """取事件所属平台名，取不到时返回空串"""
    getter = getattr(event, "get_platform_name", None)
    if callable(getter):
        try:
            name = getter()
            if name:
                return str(name)
        except Exception:  # noqa: BLE001 - 各平台实现有差异，取不到就换下一种
            pass
    # QQ 官方机器人会用 qq_official 作为自助标识，保留这一别名
    if platform_name(event) == "qq_official":
        aliases.add("qq_official")

    meta = getattr(event, "platform_meta", None)
    name = getattr(meta, "name", None)
    return str(name) if name else ""


def is_telegram(event: Any) -> bool:
    return platform_name(event) == "telegram"


def is_onebot(event: Any) -> bool:
    """是否为 QQ（OneBot v11）平台事件"""
    try:
        from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event import (
            AiocqhttpMessageEvent,
        )
    except Exception:  # noqa: BLE001 - 未安装 aiocqhttp 时视为非 OneBot
        return False
    return isinstance(event, AiocqhttpMessageEvent)


def supports_merged_forward(event: Any) -> bool:
    """当前平台是否支持合并转发（Node/Nodes）。

    Telegram 适配器只处理 Plain/Image/File/Record/Video，不支持合并转发，
    强行使用会静默丢消息，因此这类平台要逐条发送。
    """
    return is_onebot(event)


def media_size_limit_mb(event: Any) -> int | None:
    """当前平台单条媒体的上传上限（MB），None 表示不限制"""
    return MEDIA_SIZE_LIMITS_MB.get(platform_name(event))


def collect_mentions(chain: list) -> set[str]:
    """收集消息中被 @ 的标识（统一转小写比较）。

    - QQ/OneBot：``At.qq`` 是数字 ID
    - Telegram：适配器把 ``At.qq`` 填成被 @ 的 username
    - 少数平台把 ``<@id>`` 写进文本，这里一并兼容
    """
    mentioned: set[str] = set()
    for seg in chain:
        if isinstance(seg, At):
            for value in (getattr(seg, "qq", None), getattr(seg, "name", None)):
                if value:
                    mentioned.add(str(value).lstrip("@").lower())
        elif isinstance(seg, Plain):
            for match in _MENTION_TEXT_RE.finditer(seg.text or ""):
                mentioned.add(match.group(1).lower())
    return mentioned


def _self_aliases(event: Any) -> set[str]:
    """本 Bot 可能出现的各种标识（小写）"""
    aliases: set[str] = set()
    self_id = str(event.get_self_id() or "")
    if self_id:
        aliases.add(self_id.lstrip("@").lower())

    # Telegram：self_id 是数字 ID，而 @ 拿到的是 username，需要额外比对用户名
    for attr in ("self_username", "bot_username"):
        value = getattr(event, attr, None)
        if isinstance(value, str) and value:
            aliases.add(value.lstrip("@").lower())

    # QQ 官方机器人会用 qq_official 作为自助标识，保留这一别名
    if platform_name(event) == "qq_official":
        aliases.add("qq_official")

    meta = getattr(event, "platform_meta", None)
    for attr in ("bot_username", "username"):
        value = getattr(meta, attr, None)
        if isinstance(value, str) and value:
            aliases.add(value.lstrip("@").lower())

    config = getattr(event, "platform_settings", None)
    if isinstance(config, dict):
        for key in ("telegram_bot_username", "bot_username", "username"):
            value = config.get(key)
            if isinstance(value, str) and value:
                aliases.add(value.lstrip("@").lower())

    return aliases


def is_self_mentioned(event: Any, chain: list) -> bool:
    """这条消息是否 @ 了本 Bot"""
    mentioned = collect_mentions(chain)
    if not mentioned:
        return False
    return bool(mentioned & _self_aliases(event))


def mentions_other_bot(event: Any, chain: list) -> bool:
    """这条消息是否 @ 了其他 Bot（而非本 Bot）"""
    mentioned = collect_mentions(chain)
    if not mentioned:
        return False
    return bool(mentioned - _self_aliases(event))


def strip_self_mention(event: Any, text: str) -> str:
    """去掉文本里对 @本 Bot 的提及。

    部分平台（如 Telegram 群）要求命令必须 @bot，文本里会残留
    ``@botname`` 或 ``/@botname``，直接参与链接匹配会干扰正则。
    """
    if not text:
        return text
    cleaned = text
    for alias in sorted(_self_aliases(event), key=len, reverse=True):
        cleaned = re.sub(
            rf"(?<![\w/])(?:/@?|@){re.escape(alias)}(?![\w])",
            " ",
            cleaned,
            flags=re.I,
        )
    return re.sub(r"\s+", " ", cleaned).strip()


async def react_success(event: Any) -> None:
    """解析发送成功后，在原消息上回应“成功”标记。

    - QQ（OneBot）：贴 /hd（OK）表情，沿用原有行为
    - Telegram：给原消息加 👌 反应
    """
    if is_telegram(event):
        try:
            await event.react(TELEGRAM_OK_EMOJI)
        except Exception as exc:  # noqa: BLE001 - 反应失败不影响主流程
            logger.debug(f"[Telegram] 添加反应失败: {exc}")
