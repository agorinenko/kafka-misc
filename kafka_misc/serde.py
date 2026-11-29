"""Сериализация сообщений Kafka."""
import json


def encode_json(data: dict | list | str | bytes | None) -> bytes | None:
    """ Готовит payload для librdkafka: dict/list — JSON в utf-8

    bytes и str передаются как есть (сохранение исходного сообщения в DLQ),
    None остается None — tombstone без значения.
    """
    if data is None:
        return None
    if isinstance(data, bytes):
        return data
    if isinstance(data, bytearray):
        return bytes(data)
    if isinstance(data, str):
        return data.encode('utf-8')
    return json.dumps(data).encode('utf-8')
