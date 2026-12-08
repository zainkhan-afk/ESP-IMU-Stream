"""Receive MPU6050 samples from the ESP8266 over UDP and write them to InfluxDB Cloud.

Settings and secrets are read from the .env file next to this script.
Run: python3 stream_to_influx.py
"""

import gzip
import logging
import os
import socket
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from pathlib import Path

UDP_PORT = 5005  # must match PI_PORT in the firmware

HEADER = struct.Struct("<IB")  # seq, sample count
RECORD = struct.Struct("<Q6h")  # time_ms, ax, ay, az, gx, gy, gz
ACCEL_LSB_PER_G = 16384.0  # +-2 g range
GYRO_LSB_PER_DPS = 131.0  # +-250 deg/s range

UPLOAD_INTERVAL_S = 2
MAX_PACKETS_PER_POST = 500  # 5000 samples, ~0.5 MB of line protocol
BUFFER_PACKETS = 36_000  # 1 hour at 10 packets/s; beyond this the oldest are dropped
DEFAULT_RETRY_S = 30

log = logging.getLogger("imu")


def load_env(path):
    for line in path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            os.environ.setdefault(key.strip(), value)


def receive(sock, buffer):
    last_seq = None
    while True:
        data, addr = sock.recvfrom(2048)
        if len(data) < HEADER.size:
            continue
        seq, count = HEADER.unpack_from(data)
        if len(data) != HEADER.size + count * RECORD.size:
            log.warning("bad packet from %s (%d bytes)", addr[0], len(data))
            continue
        if last_seq is not None and seq != last_seq + 1:
            if seq > last_seq:
                log.warning("lost %d packets", seq - last_seq - 1)
            else:
                log.info("ESP restarted")
        last_seq = seq
        buffer.append(data)


def to_line_protocol(packets):
    lines = []
    for data in packets:
        _, count = HEADER.unpack_from(data)
        for i in range(count):
            t, ax, ay, az, gx, gy, gz = RECORD.unpack_from(data, HEADER.size + i * RECORD.size)
            lines.append(
                f"imu ax={ax / ACCEL_LSB_PER_G:.5f},ay={ay / ACCEL_LSB_PER_G:.5f},az={az / ACCEL_LSB_PER_G:.5f},"
                f"gx={gx / GYRO_LSB_PER_DPS:.3f},gy={gy / GYRO_LSB_PER_DPS:.3f},gz={gz / GYRO_LSB_PER_DPS:.3f} {t}"
            )
    return "\n".join(lines).encode()


def write(url, token, body):
    request = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Authorization": f"Token {token}",
            "Content-Type": "text/plain; charset=utf-8",
            "Content-Encoding": "gzip",
        },
    )
    with urllib.request.urlopen(request, timeout=30):
        pass


def upload(buffer, url, token):
    body, samples = None, 0
    uploaded, last_report = 0, time.monotonic()
    while True:
        if body is None:
            if len(buffer) < MAX_PACKETS_PER_POST:  # caught up: let data accumulate
                time.sleep(UPLOAD_INTERVAL_S)
            batch = []
            while buffer and len(batch) < MAX_PACKETS_PER_POST:
                batch.append(buffer.popleft())
            if not batch:
                continue
            body = gzip.compress(to_line_protocol(batch))
            samples = sum(HEADER.unpack_from(p)[1] for p in batch)

        try:
            write(url, token, body)
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace")[:500]
            if e.code == 400:  # data rejected; resending won't help
                log.error("InfluxDB rejected batch, dropping it: %s", detail)
                body = None
                continue
            try:
                wait = int(e.headers.get("Retry-After", DEFAULT_RETRY_S))
            except ValueError:
                wait = DEFAULT_RETRY_S
            log.warning("InfluxDB returned %d, retrying in %ds: %s", e.code, wait, detail)
            time.sleep(wait)
            continue
        except OSError as e:  # network errors, timeouts
            log.warning("upload failed (%s), retrying in %ds", e, DEFAULT_RETRY_S)
            time.sleep(DEFAULT_RETRY_S)
            continue

        body = None
        uploaded += samples
        if time.monotonic() - last_report >= 60:
            log.info("uploaded %d samples in the last minute, %d packets waiting", uploaded, len(buffer))
            uploaded, last_report = 0, time.monotonic()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_env(Path(__file__).with_name(".env"))

    query = urllib.parse.urlencode(
        {"org": os.environ["INFLUX_ORG"], "bucket": os.environ["INFLUX_BUCKET"], "precision": "ms"}
    )
    url = f"{os.environ['INFLUX_URL'].rstrip('/')}/api/v2/write?{query}"

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", UDP_PORT))
    log.info("listening on UDP port %d", UDP_PORT)

    buffer = deque(maxlen=BUFFER_PACKETS)
    threading.Thread(target=receive, args=(sock, buffer), daemon=True).start()
    upload(buffer, url, os.environ["INFLUX_TOKEN"])


if __name__ == "__main__":
    main()
