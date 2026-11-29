import json

from kafka_misc.serde import encode_json


def test_encode_json__dict():
    """ Сообщение сериализуется в JSON и кодируется в utf-8 """
    value = encode_json({'event': 'paid', 'sum': 100})

    assert isinstance(value, bytes)
    assert json.loads(value.decode('utf-8')) == {'event': 'paid', 'sum': 100}


def test_encode_json__non_ascii():
    """ Кириллица кодируется в utf-8 и читается обратно """
    value = encode_json({'message': 'Оплата'})

    assert json.loads(value.decode('utf-8'))['message'] == 'Оплата'


def test_encode_json__bytes_passthrough():
    """ bytes передаются как есть: DLQ сохраняет исходный payload без перекодирования """
    assert encode_json(b'{"a": 1}') == b'{"a": 1}'


def test_encode_json__bytearray_encoded():
    """ bytearray приводится к bytes """
    assert encode_json(bytearray(b'raw')) == b'raw'


def test_encode_json__str_encoded():
    """ str кодируется в utf-8 без JSON-обертки """
    assert encode_json('текст') == 'текст'.encode('utf-8')


def test_encode_json__none_tombstone():
    """ None остается None: tombstone отправляется без значения """
    assert encode_json(None) is None
