"""
example.py — Demonstrates the message queue system.

Architecture:
  - 1 SimpleRecordManager  (shared state)
  - 1 SimpleMQueue         (queue + self-rescheduling TTL checker)
  - 3 SimpleConsumers      (passed to the queue; process_message is called by fan_out_messages)
  - 2 SimpleProducers      (each owns a self-rescheduling Timer thread that enqueues messages)
  - 1 Dispatcher thread    (calls mqueue.fan_out_messages on an interval)
  - 1 Reporter thread      (prints a status summary on an interval)

Note: fan_out_messages calls process_message synchronously, so the dispatcher
will block for the duration of each consumer's processing. For a non-blocking
alternative, replace the fan_out_messages call with a threaded dispatch wrapper.
"""

import threading
import time

from message import SimpleRecordManager, DeliveryStatus
from consumer import SimpleConsumer
from mqueue import SimpleMQueue
from producer import SimpleProducer


# ---------------------------------------------------------------------------
# Thread-safe printer
# ---------------------------------------------------------------------------
_print_lock = threading.Lock()

def tprint(*args, **kwargs):
    with _print_lock:
        print(*args, **kwargs)


# ---------------------------------------------------------------------------
# Dispatcher thread
# ---------------------------------------------------------------------------
def dispatcher_loop(
    mqueue: SimpleMQueue,
    interval: float,
    batch_size: int,
    stop_event: threading.Event,
) -> None:
    """Calls fan_out_messages every `interval` seconds until stop_event is set."""
    tprint(f"[Dispatcher] Started  (interval={interval}s, batch={batch_size})")

    while not stop_event.is_set():
        sent = mqueue.fan_out_messages(n=batch_size)
        if sent:
            tprint(f"[Dispatcher] Dispatched {sent} message(s).")

        stop_event.wait(interval)

    tprint("[Dispatcher] Stopped.")


# ---------------------------------------------------------------------------
# Reporter thread
# ---------------------------------------------------------------------------
def reporter_loop(
    mqueue: SimpleMQueue,
    interval: float,
    stop_event: threading.Event,
) -> None:
    """Prints a queue/record summary every `interval` seconds."""
    while not stop_event.is_set():
        stop_event.wait(interval)

        counts = {s: 0 for s in DeliveryStatus}
        for record in mqueue.rm.records.values():
            counts[record.status] += 1

        tprint(
            "\n── Status Report ──────────────────────────────"
            f"\n  Queue depth : {mqueue.queue._get_queue_length()}"
            f"\n  In-flight   : {len(mqueue.processing_queue)}"
            f"\n  DLQ depth   : {mqueue.queue._get_dlq_length()}"
            f"\n  QUEUED      : {counts[DeliveryStatus.QUEUED]}"
            f"\n  SENT        : {counts[DeliveryStatus.SENT]}"
            f"\n  COMPLETED   : {counts[DeliveryStatus.COMPLETED]}"
            f"\n  FAILED      : {counts[DeliveryStatus.FAILED]}"
            "\n───────────────────────────────────────────────\n"
        )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    RUN_SECONDS   = 60
    NUM_CONSUMERS = 3
    NUM_PRODUCERS = 2
    PRODUCE_EVERY = 8    # seconds between each producer's messages
    DISPATCH_EVERY = 3   # seconds between dispatcher ticks
    BATCH_SIZE = 4       # messages fanned out per tick

    # Shared infrastructure
    rm        = SimpleRecordManager()
    consumers = [SimpleConsumer(rm) for _ in range(NUM_CONSUMERS)]
    mqueue    = SimpleMQueue(rm=rm, consumers=consumers)

    tprint(f"[Main] {NUM_CONSUMERS} consumers ready.")

    # Producers manage their own Timer threads internally — just instantiate them.
    producers = [SimpleProducer(mqueue, time=PRODUCE_EVERY) for _ in range(NUM_PRODUCERS)]
    tprint(f"[Main] {NUM_PRODUCERS} producers started (every {PRODUCE_EVERY}s).")

    stop_event = threading.Event()

    threads = [
        threading.Thread(
            target=dispatcher_loop,
            args=(mqueue, DISPATCH_EVERY, BATCH_SIZE, stop_event),
            daemon=True,
            name="dispatcher",
        ),
        threading.Thread(
            target=reporter_loop,
            args=(mqueue, 10.0, stop_event),
            daemon=True,
            name="reporter",
        ),
    ]

    for t in threads:
        t.start()

    tprint(f"[Main] Running for {RUN_SECONDS}s — Ctrl+C to stop early.\n")

    try:
        time.sleep(RUN_SECONDS)
    except KeyboardInterrupt:
        tprint("\n[Main] Interrupted.")
    finally:
        stop_event.set()

        # Stop producer timers so they don't fire after shutdown
        for p in producers:
            p.produce_thread.cancel()

        for t in threads:
            t.join(timeout=5)

        # Stop the self-rescheduling TTL timer
        mqueue._ttl_thread.cancel()

        tprint("[Main] Shutdown complete.")


if __name__ == "__main__":
    main()