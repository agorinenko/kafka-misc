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
