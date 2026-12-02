"""Databricks Pay-Per-Token Foundation Model pricing table and USD cost helpers.

Rates are Databricks Standard Pay-Per-Token list prices (USD per 1M input / output tokens,
at $0.07/DBU) from https://www.databricks.com/product/pricing/proprietary-foundation-model-serving.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ModelPricing:
    """Published token list rates (USD per 1M tokens) and display metadata."""

    input_usd_per_mtok: float
    output_usd_per_mtok: float
    display_name: str
    provider: str  # "anthropic" | "openai" | "other"


# Canonical pricing table keyed by normalized model ID (with or without `system.ai.` / `databricks-` prefix).
MODEL_PRICING: dict[str, ModelPricing] = {
    "databricks-claude-haiku-5-5": ModelPricing(0.10, 0.50, "Claude Haiku 5.5", "anthropic"),
    "databricks-claude-sonnet-5-5": ModelPricing(2.00, 10.00, "Claude Sonnet 5.5", "anthropic"),
    "databricks-claude-opus-5-5": ModelPricing(4.00, 20.00, "Claude Opus 5.5", "anthropic"),
    "databricks-claude-sonnet-4-6": ModelPricing(3.00, 15.00, "Claude Sonnet 4.6", "anthropic"),
    "databricks-claude-opus-4-6": ModelPricing(5.00, 25.00, "Claude Opus 4.6", "anthropic"),
    "databricks-gpt-6-luna": ModelPricing(0.10, 0.50, "GPT-6 Luna", "openai"),
    "databricks-gpt-6-1-terra": ModelPricing(1.00, 5.00, "GPT-6.1 Terra", "openai"),
    "databricks-gpt-6-1-sol": ModelPricing(2.00, 10.00, "GPT-6.1 Sol", "openai"),
    "system.ai.gpt-6-2-sol": ModelPricing(2.00, 10.00, "GPT-6.2 Sol", "openai"),
    "databricks-gpt-6-2-sol": ModelPricing(2.00, 10.00, "GPT-6.2 Sol", "openai"),
    "system.ai.gpt-6-2-astra": ModelPricing(4.00, 20.00, "GPT-6.2 Astra", "openai"),
    "databricks-gpt-6-2-astra": ModelPricing(4.00, 20.00, "GPT-6.2 Astra", "openai"),
}

# Default 6-model sweep roster (3 Anthropic + 3 OpenAI via Unity Gateway).
DEFAULT_SWEEP_MODELS: tuple[str, ...] = (
    "databricks-claude-haiku-5-5",
    "databricks-claude-sonnet-5-5",
    "databricks-claude-opus-5-5",
    "databricks-gpt-6-luna",
    "databricks-gpt-6-1-terra",
    "system.ai.gpt-6-2-sol",
)


def lookup_model_pricing(model: str) -> ModelPricing | None:
    """Look up published pricing for a model identifier, handling Unity Gateway prefixes."""
    if model in MODEL_PRICING:
        return MODEL_PRICING[model]
    stripped = model.removeprefix("system.ai.").removeprefix("databricks-")
    for key, pricing in MODEL_PRICING.items():
        if key.removeprefix("system.ai.").removeprefix("databricks-") == stripped:
            return pricing
    return None


def display_name_for_model(model: str) -> str:
    """Return a crisp human-readable label for charts and tables."""
    pricing = lookup_model_pricing(model)
    if pricing is not None:
        return pricing.display_name
    return model.removeprefix("system.ai.").removeprefix("databricks-")


def provider_for_model(model: str) -> str:
    """Return provider family ('anthropic', 'openai', or 'other') for visual encoding."""
    pricing = lookup_model_pricing(model)
    if pricing is not None:
        return pricing.provider
    low = model.lower()
    if "claude" in low:
        return "anthropic"
    if "gpt" in low or "sol" in low or "terra" in low or "luna" in low:
        return "openai"
    return "other"


def compute_cost_usd(
    model: str,
    *,
    prompt_tokens: int,
    completion_tokens: int,
    input_usd_per_mtok: float | None = None,
    output_usd_per_mtok: float | None = None,
) -> float | None:
    """Compute exact USD cost for a trace from prompt + completion token counts.

    Returns None when the model is not in MODEL_PRICING and no explicit overrides are supplied.
    """
    if input_usd_per_mtok is not None and output_usd_per_mtok is not None:
        pin, pout = float(input_usd_per_mtok), float(output_usd_per_mtok)
    else:
        pricing = lookup_model_pricing(model)
        if pricing is None:
            return None
        pin, pout = pricing.input_usd_per_mtok, pricing.output_usd_per_mtok
    return round((prompt_tokens / 1_000_000.0) * pin + (completion_tokens / 1_000_000.0) * pout, 8)
