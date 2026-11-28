# Issue a room grant with FastAPI

Install `dtelecom-server-sdk`, `fastapi` and `uvicorn` in your virtual environment. Export `DTELECOM_API_KEY`, `DTELECOM_API_SECRET`, `DTELECOM_CLOUD_URL` and a `DTELECOM_EXAMPLE_ROOM` shared by your participants. Run these commands from this directory.

```sh
npm install
uvicorn app:app --host 127.0.0.1
```

Open http://127.0.0.1:8000 in two browser tabs. Click Join in each and allow microphone access. Use headphones or separate devices to avoid feedback.

Send a POST to `/token` from your application. Each request issues an independent participant identity. Use the returned `token`, `wsUrl` and `fallbackUrls` with the dTelecom room client. This local development issuer uses one server-configured room. Authenticate participants and derive room access from the signed-in user before hosting a public issuer.
