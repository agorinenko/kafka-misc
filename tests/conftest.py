"""Общие фикстуры и гейт интеграционных тестов."""
import os
import uuid

import pytest

INTEGRATION_ENV = 'KAFKA_MISC_INTEGRATION'
BOOTSTRAP_ENV = 'KAFKA_MISC_TEST_BOOTSTRAP_SERVERS'
DEFAULT_BOOTSTRAP_SERVERS = 'localhost:9092'


def pytest_collection_modifyitems(config, items):
    """ Интеграционные тесты выполняются только с реальной Kafka (KAFKA_MISC_INTEGRATION=1) """
    if os.environ.get(INTEGRATION_ENV) == '1':
        return

    skip = pytest.mark.skip(reason=f'нужен брокер: {INTEGRATION_ENV}=1')
    for item in items:
        if 'integration' in item.keywords:
            item.add_marker(skip)


@pytest.fixture
def bootstrap_servers() -> str:
    """ Адрес брокера для интеграционных тестов """
    return os.environ.get(BOOTSTRAP_ENV, DEFAULT_BOOTSTRAP_SERVERS)


@pytest.fixture
def topic() -> str:
    """ Уникальное имя топика для теста """
    return f'kafka-misc-test-{uuid.uuid4().hex}'
