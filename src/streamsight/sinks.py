"""Where the producer sends events: a Kafka topic or a JSON Lines file."""

from pathlib import Path
from types import TracebackType
from typing import Any, Protocol, Self

from confluent_kafka import KafkaError, Producer

from streamsight.events import Event


class Sink(Protocol):
    def send(self, event: Event) -> None: ...
    def close(self) -> None: ...


class _ClosingSink:
    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        raise NotImplementedError


class KafkaSink(_ClosingSink):
    """Sends events with acks=all and an idempotent producer.

    The camera id is the message key, so events of one camera stay in order in one
    partition.
    """

    def __init__(self, bootstrap: str, topic: str, extra: dict[str, Any] | None = None) -> None:
        self._topic = topic
        self._failed = 0
        self._last_error: str | None = None
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "enable.idempotence": True,
                "compression.type": "lz4",
                "linger.ms": 50,
                **(extra or {}),
            }
        )

    def _on_delivery(self, error: KafkaError | None, _message: object) -> None:
        if error is not None:
            self._failed += 1
            self._last_error = str(error)

    def send(self, event: Event) -> None:
        while True:
            try:
                self._producer.produce(
                    self._topic,
                    key=event.camera_id,
                    value=event.to_json(),
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:  # the local queue is full: wait for deliveries, then retry
                self._producer.poll(0.5)
        self._producer.poll(0)
        if self._failed:
            raise RuntimeError(f"Kafka did not accept an event: {self._last_error}")

    def close(self) -> None:
        unsent = self._producer.flush(30)
        if unsent or self._failed:
            raise RuntimeError(
                f"{unsent} events not sent, {self._failed} failed: {self._last_error}"
            )


class JsonLinesSink(_ClosingSink):
    """Writes events to files of at most ``events_per_file`` lines.

    Several small files let Spark read them one micro-batch at a time, like a real stream.
    """

    def __init__(self, directory: str | Path, events_per_file: int = 500) -> None:
        self._directory = Path(directory)
        self._directory.mkdir(parents=True, exist_ok=True)
        self._events_per_file = events_per_file
        self._lines: list[str] = []
        self._files = 0

    def send(self, event: Event) -> None:
        self._lines.append(event.to_json())
        if len(self._lines) >= self._events_per_file:
            self._write()

    def _write(self) -> None:
        if not self._lines:
            return
        target = self._directory / f"events-{self._files:05d}.jsonl"
        # Write under a hidden name first: Spark ignores it, so it never sees half a file.
        partial = target.with_name(f".{target.name}.tmp")
        partial.write_text("\n".join(self._lines) + "\n", encoding="utf-8")
        partial.rename(target)
        self._files += 1
        self._lines = []

    def close(self) -> None:
        self._write()
