# dTelecom Python server SDKs

Use Python 3.11 or later to issue dTelecom Cloud grants from your backend or to join a room from a Python process.

[![Python SDK tests](https://github.com/dTelecom/server-sdk-python/actions/workflows/check.yml/badge.svg?branch=main)](https://github.com/dTelecom/server-sdk-python/actions/workflows/check.yml)

| Package | Install | Use it for |
| --- | --- | --- |
| [Cloud SDK on PyPI](https://pypi.org/project/dtelecom-server-sdk/) | `python -m pip install dtelecom-server-sdk` | Issue and renew room grants, administer rooms, verify webhooks and call speech and AI services. [Cloud guide](cloud/README.md) |
| [RTC SDK on PyPI](https://pypi.org/project/dtelecom-rtc/) | `python -m pip install dtelecom-rtc` | Join rooms, receive and publish audio, send room data and reconnect using ranked node URLs. [RTC guide](rtc/README.md) |

## Make a first call

Follow the [FastAPI example](examples/fastapi/README.md) to issue a grant and connect two browser participants. The issuer reads `DTELECOM_CLOUD_URL`, `DTELECOM_API_KEY` and `DTELECOM_API_SECRET` on the backend. Each participant receives its own token, primary URL and ranked fallback URLs.

To make Python itself a participant, use the [RTC audio example](rtc/README.md). To build a speaking agent, start with the [standalone agent or Pipecat integration](https://github.com/dTelecom/agents-python).
