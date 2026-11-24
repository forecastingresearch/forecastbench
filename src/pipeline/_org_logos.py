"""The logo file of each team and model organization on the leaderboards, which their rows name."""

import re

from core.constants import BENCHMARK_NAME

# Keyed by the names the fri-utils lab registry gives the labs, which a ForecastBench LLM run's
# identity carries as its model organization.
LLM_LAB_ORG_TO_LOGO = {
    "Anthropic": "anthropic.svg",
    "DeepSeek": "deepseek.svg",
    "Moonshot AI": "moonshot.svg",
    "MiniMax": "minimax.svg",
    "Google DeepMind": "deepmind.svg",
    "Meta": "meta.svg",
    "Mistral AI": "mistral.svg",
    "OpenAI": "openai.svg",
    "Qwen": "qwen.svg",
    "xAI": "xai.svg",
    "Z.ai": "zai.svg",
}

LEGACY_ORG_TO_LOGO = {
    "Moonshot": "moonshot.svg",
    "Minimax": "minimax.svg",
    "Mistral": "mistral.svg",
}

EXTERNAL_TOURNAMENT_ORG_TO_LOGO = {
    "Anthral Labs": "anthral.svg",
    "Cassi-AI": "cassi-ai.png",
    "FractalAIResearch": "fractal-ai.png",
    "Lightning Rod Labs": "lightningrod.jpg",
    "LightningRodLabs": "lightningrod.jpg",
    "Mantic": "mantic.jpg",
    "Stochastic Radiant": "stochastic-radiant.svg",
    "limeforecast": "limeforecast.png",
    "Voicetree": "voicetree.png",
    "Artificial Judgement": "artificial-judgement.png",
    "FutureSearch": "futuresearch.svg",
    "Torchcast AI": "torchcastai.svg",
    "Vaticinus": "vaticinus.svg",
    "Hunchfox": "hunchfox.svg",
    "Knowable": "knowable.svg",
    "Outbound OS": "outbound-os.svg",
    "Cenva Intelligence": "cenva-intelligence.svg",
    "Quotient": "quotient.svg",
    "Thinking Machines Lab": "thinking-machines-lab.png",
    "PolyLedger": "polyledger.svg",
    "Google Cloud": "google-cloud.png",
    "Google": "google.svg",
    "yarrow": "yarrow.png",
    "Agentese Labs": "agentese-labs.svg",
    "PathFi": "pathfi.svg",
    "Phinomial Labs": "phinomial-labs.svg",
    "TRACES": "traces.svg",
    "Ryso AI": "ryso-ai.svg",
    "Yhat Labs": "yhat-labs.svg",
    "NeuroFusion": "neurofusion.svg",
    "Afterflow": "afterflow.svg",
    "Valory": "valory.png",
    "Gougu": "gougu.png",
    "CortexAlpha": "cortexalpha.svg",
}

ORG_TO_LOGO = {
    BENCHMARK_NAME: "fri.svg",
    **LLM_LAB_ORG_TO_LOGO,
    **LEGACY_ORG_TO_LOGO,
    **EXTERNAL_TOURNAMENT_ORG_TO_LOGO,
}

ANONYMOUS_TEAM_RE = re.compile(r"^anonymous\s+(\d+)$", re.IGNORECASE)


def get_org_logo(org: str) -> str:
    """Return the logo filename for a leaderboard organization or team."""
    logo = ORG_TO_LOGO.get(org)
    if logo is not None:
        return logo

    match = ANONYMOUS_TEAM_RE.match(org.strip())
    if match:
        num = int(match.group(1))
        if num >= 1:
            return f"anonymous_{num}.svg"

    return "default.svg"
