import asyncio
import itertools
import json
import os
from array import array
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from dtelecom_server import CloudClient
from playwright.async_api import async_playwright

from dtelecom_rtc import AudioSource, Room
from dtelecom_rtc.transport import Session, TransportError, ws_origin


async def main(recovery=False):
    room_name = "python-rtc-" + uuid4().hex
    async with CloudClient() as cloud:
        python_grant, browser_grant = await asyncio.gather(
            cloud.create_token(room_name, "python", ttl="3m"),
            cloud.create_token(room_name, "browser", ttl="3m"),
        )

    def public_grant(grant):
        return {
            "ws_url": grant.ws_url,
            "token": grant.token,
            "fallback_urls": grant.fallback_urls,
        }

    g, b = public_grant(python_grant), public_grant(browser_grant)
    room = Room()
    urls = [ws_origin(url) for url in g["fallback_urls"]]
    if recovery and len(urls) < 3:
        raise RuntimeError(
            "The ranked recovery case requires a grant listing three nodes"
        )
    blocked = {urls[0]} if recovery else set()
    attempts = []
    original_open = Session.open

    async def local_network(session, url, token, auto_subscribe, force_tls):
        attempts.append(urls.index(url))
        if url in blocked:
            raise TransportError("Endpoint offline on this test client")
        await original_open(session, url, token, auto_subscribe, force_tls)

    patcher = patch.object(Session, "open", local_network)
    patcher.start()
    ready = asyncio.Event()
    room.on("reconnected", ready.set)
    source = AudioSource(16000)
    evidence = {
        "browser_frames": 0,
        "python_tone_frames": 0,
        "python_data": 0,
        "ranks": len(g["fallback_urls"]),
    }

    @room.on("track_subscribed")
    async def track(track, pub, participant):
        if participant.identity != "browser":
            return
        async for frame in track.stream(sample_rate=16000):
            samples = array("h", frame.data)
            if samples and max(samples) > 300:
                crossings = sum(a <= 0 < bb for a, bb in itertools.pairwise(samples))
                if abs(crossings * 16000 / len(samples) - 640) < 95:
                    evidence["python_tone_frames"] += 1
            evidence["browser_frames"] += 1
            await source.capture_frame(frame)

    @room.on("data_received")
    async def echo(raw, peer, kind, topic):
        if raw == b"ping" and topic == "proof" and peer and peer.identity == "browser":
            evidence["python_data"] += 1
            await room.publish_data("echo", topic="proof")

    @room.on("disconnected")
    def disconnected(reason):
        print("room disconnected", reason, flush=True)

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(
            executable_path=os.getenv("CHROME_EXECUTABLE") or None,
            args=["--autoplay-policy=no-user-gesture-required"],
        )
        page = await browser.new_page()
        bundle = Path(os.environ["DTELECOM_BROWSER_MODULE"]).resolve()
        await page.route(
            "http://localhost/",
            lambda route: route.fulfill(
                content_type="text/html", body="<title>RTC verification</title>"
            ),
        )
        await page.route(
            "http://localhost/client.mjs",
            lambda route: route.fulfill(content_type="text/javascript", path=bundle),
        )
        await page.goto("http://localhost/")
        try:
            await room.connect(
                g["ws_url"],
                g["token"],
                fallback_urls=g["fallback_urls"],
                force_turn_tls=True,
            )
            print(
                "selected rank",
                g["fallback_urls"].index(room.connected_url),
                flush=True,
            )
            await room.publish_audio("echo", source, disable_dtx=True)
            print("published local audio", flush=True)
            await page.evaluate(
                Path(__file__).with_name("browser-echo.js").read_text(), b
            )
            print("browser connected and published", flush=True)
            for trial in range(25):
                await page.evaluate("window.sendProbe()")
                await asyncio.sleep(0.5)
                result = await page.evaluate("window.stats")
                if (
                    result["tone"] >= 15
                    and result["data"]
                    and evidence["python_tone_frames"] >= 15
                ):
                    break
            evidence["browser"] = result
            evidence["selected"] = {}
            for name, stats in (await room.transport_stats()).items():
                pairs = [
                    p
                    for p in stats.values()
                    if p.type == "candidate-pair"
                    and p.nominated
                    and p.state == "succeeded"
                ]
                evidence["selected"][name] = [
                    stats[p.localCandidateId].candidateType for p in pairs
                ]
            print(json.dumps(evidence), flush=True)
            assert result["data"] and evidence["python_data"]
            assert result["tone"] >= 15 and evidence["python_tone_frames"] >= 15
            assert all("relay" in kinds for kinds in evidence["selected"].values())
            if recovery:
                assert attempts == [0, 1]
                before_tone, before_data, python_tone = (
                    result["tone"],
                    result["data"],
                    evidence["python_tone_frames"],
                )
                before = room.local_publications[0]
                blocked.add(room.connected_url)
                await room._session.ws.close(
                    code=1011, reason="Local connectivity test"
                )
                await asyncio.wait_for(ready.wait(), 45)
                assert room.local_publications[0] is before
                assert room.connected_url == urls[2]
                for _ in range(50):
                    await page.evaluate("window.sendProbe()")
                    await asyncio.sleep(0.4)
                    after = await page.evaluate("window.stats")
                    if (
                        after["data"] > before_data
                        and after["tone"] >= before_tone + 15
                        and evidence["python_tone_frames"] >= python_tone + 15
                    ):
                        break
                evidence.update(
                    recovery_browser_tones=after["tone"] - before_tone,
                    recovery_browser_data=after["data"] - before_data,
                    recovery_python_tones=evidence["python_tone_frames"] - python_tone,
                    attempted_ranks=attempts,
                    restored_publications=len(room.local_publications),
                )
                print("after restart", json.dumps(evidence), flush=True)
                assert after["tone"] >= before_tone + 15 and after["data"] > before_data
                assert evidence["python_tone_frames"] >= python_tone + 15
            output = os.getenv("DTELECOM_TEST_REPORT")
            if output:
                Path(output).write_text(json.dumps(evidence, indent=2) + "\n")
        finally:
            try:
                await page.evaluate("window.closeProbe?.()")
            finally:
                await room.disconnect()
                source.close()
                await browser.close()
                patcher.stop()


if __name__ == "__main__":
    import sys

    asyncio.run(main(recovery="--recovery" in sys.argv))
