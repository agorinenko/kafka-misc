"""Сериализация сообщений Kafka."""
import json


def encode_json(data: dict) -> bytes:
    """ Сериализует сообщение в JSON и кодирует в utf-8 """
    return json.dumps(data).encode('utf-8')
