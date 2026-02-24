from __future__ import annotations

import json
from typing import Any
from urllib.parse import urlparse

from openai import OpenAI

from .config import settings


class DeepSeekClient:
    def __init__(self) -> None:
        parsed = urlparse(settings.deepseek_base_url)
        if parsed.scheme.lower() != "https":
            raise RuntimeError("DEEPSEEK_BASE_URL must use https")
        self.client = OpenAI(api_key=settings.deepseek_api_key, base_url=settings.deepseek_base_url)
        self.model = settings.deepseek_model

    def tasks_from_context(self, context: str) -> list[dict[str, Any]]:
        prompt = (
            "Проанализируй цепочку сообщений на любом языке и верни задачи только на русском в формате JSON массива. "
            "Нужно выделить явные задачи и вероятные (uncertain=true). "
            "Сделай семантическую дедупликацию. "
            "Также определи адресата call-to-action с одним из значений call_target: "
            "all_participants | email_addressee | shepaland | other. "
            "Учитывай @mention, reply/цитирование, поля To/Cc и контекст диалога. "
            "Если задача обращена к shepaland (в т.ч. shepalan) или к почтовому адресату Алексей Шепелкин "
            "(a.shepelkin/shepelkin.a), ставь shepaland или email_addressee соответственно. "
            "Каждый объект: title, description, uncertain(boolean), dedupe_key(стабильный ключ), "
            "call_target, target_reason(кратко), target_confidence(0..100)."
        )
        resp = self.client.chat.completions.create(
            model=self.model,
            messages=[
                {"role": "system", "content": prompt},
                {"role": "user", "content": context},
            ],
            temperature=0.2,
        )
        text = resp.choices[0].message.content or "[]"
        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            start = text.find("[")
            end = text.rfind("]")
            if start >= 0 and end > start:
                data = json.loads(text[start : end + 1])
            else:
                return []
        if isinstance(data, list):
            return data
        if isinstance(data, dict) and isinstance(data.get("tasks"), list):
            return data["tasks"]
        return []
