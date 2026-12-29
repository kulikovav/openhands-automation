"""Conversation tag keys shared with the agent server.

The bleenk SDK fork exports these constants; released SDK builds do not, so
fall back to the same literal keys the upstream dispatcher writes.
"""

try:
    from openhands.sdk.automation import (
        AUTOMATION_ID_TAG,
        AUTOMATION_RUN_ID_TAG,
        AUTOMATION_RUNTIME_TAG,
    )
except ImportError:
    AUTOMATION_ID_TAG = "automationid"
    AUTOMATION_RUN_ID_TAG = "automationrunid"
    AUTOMATION_RUNTIME_TAG = "automationruntime"


__all__ = [
    "AUTOMATION_ID_TAG",
    "AUTOMATION_RUN_ID_TAG",
    "AUTOMATION_RUNTIME_TAG",
]
