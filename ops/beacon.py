
import argparse
import getpass
import json
import os
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError


# Saarthi configuration
URL = "https://cdefohsbowuuafbohiyc.supabase.co/functions/v1/coding-grader"

API_KEY = "sb_publishable_RxOKU9t5jG9o3rRtkCRcAw_cbHu76vP"

METRICS_URL = "http://localhost:8000/metrics"

HACK = 1
TEAM = 10
INTERVAL = 10


# Get actual metrics from FraudShield API
def get_metrics():
    with urlopen(METRICS_URL, timeout=120) as response:
        return json.load(response)


# Calculate total processed records
def processed_count(data):
    return sum(data["processing"].values())


# Collect actual pipeline measurements
def collect_metrics(previous, current, elapsed):

    processed = processed_count(current)
    previous_processed = processed_count(previous)

    processed_delta = processed - previous_processed
    scored_delta = current["total"] - previous["total"]

    if processed_delta < 0 or scored_delta < 0:
        raise ValueError("Counter reset detected")

    metrics = {
        "kafka_eps": current.get("events_per_second"),
        "stream_eps": round(processed_delta / elapsed, 2),
        "lag": current.get("kafka_lag"),
        "ai_scored_ps": round(scored_delta / elapsed, 2),
        "processed_total": processed,
    }

    # Include latency only when new decisions exist.
    # The API calculates latency from its latest 1,000 decisions.
    if scored_delta > 0:
        metrics["ai_p95_ms"] = current.get("ai_p95_ms")
        metrics["e2e_p95_ms"] = current.get(
            "end_to_end_p95_ms"
        )

    for field in ("ws_clients", "gold_rows", "dq_checks"):
        if current.get(field) is not None:
            metrics[field] = current[field]

    return {
        key: value
        for key, value in metrics.items()
        if value is not None
    }


# Send actual metrics to Saarthi
def beacon(metrics, key):

    payload = {
        "action": "hack_beacon",
        "hack": HACK,
        "team": TEAM,
        "key": key,
        "m": metrics
    }

    request = Request(
        URL,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "apikey": API_KEY,
            "Content-Type": "application/json"
        },
        method="POST"
    )

    try:
        with urlopen(request, timeout=5) as response:

            body = response.read().decode(
                "utf-8", errors="replace"
            )

            print("\nSaarthi HTTP status:", response.status)

            print("Saarthi response:")
            print(body.replace(key, "[REDACTED]"))

            return True

    except HTTPError as error:

        body = error.read().decode(
            "utf-8", errors="replace"
        )

        print("\nSaarthi HTTP error:", error.code)
        print("Error reason:", error.reason)

        print("Saarthi response:")
        print(body.replace(key, "[REDACTED]"))

        # Stop repeated invalid requests
        if error.code in (400, 401, 403):
            return False

        return True

    except (URLError, TimeoutError) as error:

        print("Saarthi connection error:", error)

        return True


# Main execution
def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--send",
        action="store_true",
        help="Send actual metrics to Saarthi"
    )

    args = parser.parse_args()

    key = None

    if args.send:

        key = os.getenv("SAARTHI_BEACON_KEY")

        if not key:
            key = getpass.getpass(
                "Enter Saarthi beacon key: "
            )

        key = key.strip()

        if not key or key == "YOUR_BEACON_KEY":
            raise SystemExit(
                "Valid beacon key required."
            )

    print("\nFraudShield Saarthi Telemetry")

    print(
        "Mode:",
        "LIVE SUBMISSION" if args.send else "DRY RUN"
    )

    print("Hack ID:", HACK)
    print("Team ID:", TEAM)

    print("\nConnecting to FraudShield metrics API...")

    try:
        previous = get_metrics()
    except Exception as error:
        print("Local metrics API unavailable:", error)
        return

    previous_time = time.monotonic()

    print("Local metrics API connected successfully.")

    while True:

        time.sleep(INTERVAL)

        try:

            current = get_metrics()

            current_time = time.monotonic()

            elapsed = current_time - previous_time

            try:

                metrics = collect_metrics(
                    previous,
                    current,
                    elapsed
                )

            except ValueError:

                previous = current
                previous_time = current_time

                print("Counter baseline reset.")

                continue

            previous = current
            previous_time = current_time

            print("\n" + "=" * 50)

            print(
                "Measurement time:",
                time.strftime("%Y-%m-%d %H:%M:%S")
            )

            print("\nMeasured metrics:")

            print(json.dumps(metrics, indent=2))

            if args.send:

                print("\nSending metrics to Saarthi...")

                accepted = beacon(metrics, key)

                if not accepted:
                    print("\nSubmission rejected.")
                    print("Check the Saarthi response above.")
                    break

        except HTTPError as error:

            print("Local API HTTP error:", error.code)

            print(
                error.read().decode(
                    "utf-8", errors="replace"
                )
            )

        except (URLError, TimeoutError) as error:

            print("Connection error:", error)

        except Exception as error:

            print("Telemetry error:", error)


if __name__ == "__main__":

    try:
        main()

    except KeyboardInterrupt:

        print("\nTelemetry stopped.")

