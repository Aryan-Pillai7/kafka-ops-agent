# Chooses the model behind the agent.

from kafka_ops import config
from kafka_ops.offline import OfflineModel


def choose(name="auto"):
    """'gemini' needs GEMINI_API_KEY. 'auto' uses Gemini if there is a key, and the offline rules if not."""
    if name == "offline" or (name == "auto" and not config.GEMINI_KEY):
        return "offline", OfflineModel()
    if not config.GEMINI_KEY:
        raise SystemExit("Set GEMINI_API_KEY to use Gemini")
    try:
        from langchain_google_genai import ChatGoogleGenerativeAI
    except ImportError:
        raise SystemExit('Install Gemini support first: pip install -e ".[gemini]"') from None
    model = ChatGoogleGenerativeAI(
        model=config.GEMINI_MODEL, google_api_key=config.GEMINI_KEY, temperature=0, timeout=60, max_retries=3
    )
    return config.GEMINI_MODEL, model
