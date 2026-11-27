"""
Clients LLM interchangeables :
  * OllamaClient   : modèle local (Llama 3.x) servi par le conteneur ollama
  * OpenAIClient   : GPT-4o via l'API OpenAI (si OPENAI_API_KEY est défini)
  * TemplateClient : génération déterministe de secours (aucun LLM disponible),
                     garantit que le pipeline va toujours jusqu'au bout.
"""
from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Dict, List

import requests


@dataclass
class LLMResponse:
    text: str
    model: str
    latency_s: float
    prompt_tokens: int = 0
    completion_tokens: int = 0


class LLMUnavailable(RuntimeError):
    pass


class OllamaClient:
    def __init__(self, base_url: str, model: str, temperature: float, max_tokens: int, timeout: int):
        self.base_url, self.model = base_url.rstrip("/"), model
        self.temperature, self.max_tokens, self.timeout = temperature, max_tokens, timeout

    @property
    def name(self) -> str:
        return f"ollama/{self.model}"

    def check(self) -> None:
        try:
            tags = requests.get(f"{self.base_url}/api/tags", timeout=5).json()
        except Exception as exc:
            raise LLMUnavailable(f"Ollama injoignable : {exc}") from exc
        names = {m.get("name") for m in tags.get("models", [])} | {m.get("model") for m in tags.get("models", [])}
        if self.model not in names and f"{self.model}:latest" not in names:
            raise LLMUnavailable(f"Modèle {self.model} absent d'Ollama (disponibles : {sorted(n for n in names if n)})")

    def chat(self, messages: List[Dict[str, str]]) -> LLMResponse:
        t = time.perf_counter()
        resp = requests.post(f"{self.base_url}/api/chat", timeout=self.timeout, json={
            "model": self.model, "messages": messages, "stream": False,
            "options": {"temperature": self.temperature, "num_predict": self.max_tokens, "seed": 42},
        })
        resp.raise_for_status()
        data = resp.json()
        return LLMResponse(text=data["message"]["content"].strip(), model=self.name,
                           latency_s=round(time.perf_counter() - t, 2),
                           prompt_tokens=data.get("prompt_eval_count", 0),
                           completion_tokens=data.get("eval_count", 0))


class OpenAIClient:
    URL = "https://api.openai.com/v1/chat/completions"

    def __init__(self, model: str, temperature: float, max_tokens: int, timeout: int):
        self.model, self.temperature, self.max_tokens, self.timeout = model, temperature, max_tokens, timeout
        self.key = os.environ.get("OPENAI_API_KEY", "")

    @property
    def name(self) -> str:
        return f"openai/{self.model}"

    def check(self) -> None:
        if not self.key:
            raise LLMUnavailable("OPENAI_API_KEY non défini")

    def chat(self, messages: List[Dict[str, str]]) -> LLMResponse:
        t = time.perf_counter()
        resp = requests.post(self.URL, timeout=self.timeout, headers={"Authorization": f"Bearer {self.key}"},
                             json={"model": self.model, "messages": messages, "temperature": self.temperature,
                                   "max_tokens": self.max_tokens})
        resp.raise_for_status()
        data = resp.json()
        usage = data.get("usage", {})
        return LLMResponse(text=data["choices"][0]["message"]["content"].strip(), model=self.name,
                           latency_s=round(time.perf_counter() - t, 2),
                           prompt_tokens=usage.get("prompt_tokens", 0),
                           completion_tokens=usage.get("completion_tokens", 0))


class TemplateClient:
    """Repli sans LLM : les textes sont construits par gabarit à partir des faits."""
    name = "template-fallback"

    def check(self) -> None:
        return None

    def chat(self, messages: List[Dict[str, str]]) -> LLMResponse:  # pragma: no cover - non utilisé
        raise NotImplementedError


def build_client(cfg):
    g = cfg["genai"]
    provider = g.get("provider", "ollama").lower()
    common = dict(temperature=g.getfloat("temperature"), max_tokens=g.getint("max_tokens"),
                  timeout=g.getint("timeout_seconds"))
    if provider == "openai":
        return OpenAIClient(model=g.get("openai_model", "gpt-4o"), **common)
    if provider == "template":
        return TemplateClient()
    return OllamaClient(base_url=os.environ.get("OLLAMA_URL", g.get("ollama_url")), model=g.get("model"), **common)
