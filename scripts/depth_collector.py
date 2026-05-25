#!/usr/bin/env python3
"""
Depth-20 L2 collector for Binance combined-stream.

Subscribes to ~25 symbols (top of opportunity patterns + majors as baseline).
Each symbol gets `<symbol>@depth20@100ms` (top 20 levels, ~10 updates/sec).

Output: TSV gzipped, hourly rotation in /home/ubuntu/depth-data/YYYY-MM-DD-HH.tsv.gz
Each line: `<recv_ts_ms>\t<raw_binance_frame_json>\n`

Disk usage estimate (gzipped): ~3-5 GB/24h for 25 symbols.

Run via systemd; reconnect on disconnect with exponential backoff.
"""

import asyncio
import gzip
import logging
import os
import shutil
import signal
import sys
import time
from datetime import datetime, timezone

import websockets

SYMBOLS = [
    # Top 100 symbols observed in opportunity logs (Gemini Mod backtest review:
    # 25 statici → 100 dinamici per coprire long-tail midcap/fiat TRY/IDR esotici).
    # URL length ~2.7 KB con 100 symbols × 26 char + boundary, sotto 8 KB limit.
    "usdcusdt", "usdttry", "osmousdc", "osmousdt", "usdtidr",
    "allousdc", "allousdt", "usdctry", "haedalusdt", "seiusdt",
    "seiusdc", "asteridr", "asterusdt", "rezusdt", "wifidr",
    "wifusdt", "mubarakusdt", "cetustry", "cetususdt", "suiusdt",
    "haedalusdc", "rezusdc", "solvusdt", "bonkusdt", "solvtry",
    "acxtry", "acxusdt", "haedaltry", "mubaraktry", "bartry",
    "barusdt", "nomtry", "nomusdt", "susdt", "cgptusdc",
    "cgptusdt", "eurusdt", "suiidr", "luncusdt", "luncusdc",
    "sagausdt", "sagausdc", "lunctry", "zrotry", "beltry",
    "belusdt", "mubarakusdc", "seur", "kattry", "katusdt",
    "tlmusdt", "cetususdc", "reztry", "hemiusdc", "1000cattry",
    "xaiusdc", "xaiusdt", "fdusdusdt", "bonkfdusd", "bonkusdc",
    "tlmtry", "zrousdt", "mmtusdc", "mmtusdt", "1000catusdt",
    "gmtusdt", "suiusdc", "scrtry", "scrusdt", "hemitry",
    "allotry", "grttry", "grtusdt", "thetausdc", "zrousdc",
    "acmtry", "acmusdt", "hemiusdt", "qtumusdc", "gmttry",
    "raretry", "rareusdc", "susdc", "psgtry", "psgusdt",
    "qtumusdt", "suitry", "1000catusdc", "bananausdc", "ckbusdc",
    "ckbusdt", "tlmusdc", "seitry", "bananatry", "gmtusdc",
    "bonktry", "thetausdt", "poleur", "polusdt", "enstry",
    # Majors as baseline (Gemini: serve baseline anche se non in opp)
    "btcusdt", "ethusdt", "bnbusdt", "solusdt",
]

OUTPUT_DIR = "/home/ubuntu/depth-data"
DISK_WARN_PCT = 80  # log warn if root partition >= this
RECONNECT_INITIAL = 5
RECONNECT_MAX = 60


def stream_url():
    streams = "/".join(f"{s}@depth20@100ms" for s in SYMBOLS)
    return f"wss://stream.binance.com:9443/stream?streams={streams}"


def disk_pct():
    total, used, _ = shutil.disk_usage("/")
    return int(used * 100 / total)


async def collect():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    backoff = RECONNECT_INITIAL
    while True:
        try:
            async with websockets.connect(
                stream_url(),
                ping_interval=30,
                ping_timeout=60,
                close_timeout=10,
                max_size=2**20,
            ) as ws:
                logging.info(
                    "WS connected n_symbols=%d url_len=%d",
                    len(SYMBOLS),
                    len(stream_url()),
                )
                backoff = RECONNECT_INITIAL
                current_hour = None
                f = None
                msg_count = 0
                last_disk_check = 0
                async for msg in ws:
                    recv_ts = int(time.time() * 1000)
                    now = datetime.now(timezone.utc)
                    hour = now.strftime("%Y-%m-%d-%H")
                    if hour != current_hour:
                        if f is not None:
                            f.close()
                            logging.info(
                                "Rotated previous hour, msg_count=%d", msg_count
                            )
                            msg_count = 0
                        path = f"{OUTPUT_DIR}/{hour}.tsv.gz"
                        f = gzip.open(path, "at", encoding="utf-8")
                        current_hour = hour
                        logging.info("Opened %s", path)

                    f.write(f"{recv_ts}\t{msg}\n")
                    msg_count += 1

                    # Flush gzip buffer every 100 msg (~5-10s) to bound data loss
                    # on SIGTERM/crash to ≤100 msg.
                    if msg_count % 100 == 0:
                        f.flush()

                    # Periodic disk check (every 1000 msg = ~few sec)
                    if msg_count - last_disk_check >= 1000:
                        last_disk_check = msg_count
                        pct = disk_pct()
                        if pct >= DISK_WARN_PCT:
                            logging.warning(
                                "DISK USAGE %d%% — collector will keep writing "
                                "but consider rotating to S3 or stopping",
                                pct,
                            )
        except (websockets.exceptions.WebSocketException, OSError) as e:
            logging.error("WS error: %s; reconnect in %ds", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, RECONNECT_MAX)
        except KeyboardInterrupt:
            logging.info("Interrupted, exiting cleanly")
            return


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )
    # Install SIGTERM handler that raises KeyboardInterrupt so asyncio.run()
    # exits via the existing `except KeyboardInterrupt` path. This ensures the
    # gzip file is closed cleanly (buffer flushed) before the process dies.
    def _on_sigterm(signum, frame):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, _on_sigterm)
    asyncio.run(collect())


if __name__ == "__main__":
    main()
