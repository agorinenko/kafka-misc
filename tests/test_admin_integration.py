"""Интеграционные тесты admin-операций против реальной Kafka.

Требуют брокера: KAFKA_MISC_INTEGRATION=1, адрес в KAFKA_MISC_TEST_BOOTSTRAP_SERVERS
(по умолчанию localhost:9092). Имена топиков уникальны на тест. Создание
проверяется отдельным клиентом по метаданным кластера: число партиций отличает
явное создание от авто-создания брокером (auto.create.topics.enable=true в CI).
"""
import time

import pytest
from confluent_kafka.admin import AdminClient

from kafka_misc.admin import KafkaAdmin
from kafka_misc.config import KafkaConfig, build_admin_conf

pytestmark = pytest.mark.integration

WAIT_TIMEOUT_SEC = 30.0
METADATA_POLL_SEC = 0.2


def make_admin_config(bootstrap_servers: str, **kwargs) -> KafkaConfig:
    """ Конфигурация админ-клиента для интеграционного теста """
    values = {
        'bootstrap_servers': bootstrap_servers,
        'admin_operation_timeout': WAIT_TIMEOUT_SEC,
    }
    values.update(kwargs)
    return KafkaConfig(**values)


@pytest.fixture
def admin(bootstrap_servers):
    """ Админ-клиент с конфигурацией по умолчанию; закрывается после теста """
    client = KafkaAdmin(make_admin_config(bootstrap_servers))
    yield client
    client.close()


@pytest.fixture
def metadata(bootstrap_servers):
    """ Отдельный AdminClient для независимой проверки метаданных кластера """
    return AdminClient(build_admin_conf(make_admin_config(bootstrap_servers)))


def topic_partitions(metadata: AdminClient, name: str) -> int | None:
    """ Число партиций топика по метаданным; None, если топик отсутствует """
    topics = metadata.list_topics(timeout=WAIT_TIMEOUT_SEC).topics
    topic = topics.get(name)
    return len(topic.partitions) if topic is not None else None


def wait_topic(metadata: AdminClient, name: str, partitions: int | None = None,
               timeout: float = WAIT_TIMEOUT_SEC) -> int:
    """ Дожидается топика в метаданных; partitions — ожидаемое число (None — любое) """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        count = topic_partitions(metadata, name)
        if count is not None and (partitions is None or count == partitions):
            return count
        time.sleep(METADATA_POLL_SEC)

    raise AssertionError(
        f'топик "{name}" (партиций={partitions}) не появился в метаданных за {timeout} сек'
    )


def test_ensure_topics_exist__creates_missing(admin, metadata, topic):
    """ Отсутствующий топик создается и виден в метаданных кластера """
    created = admin.ensure_topics_exist([topic])

    assert created == [topic]
    wait_topic(metadata, topic)
    assert topic in admin.list_topics()
    health = admin.health()
    assert health['created'] == 1
    assert health['failed'] == 0


def test_ensure_topics_exist__idempotent(admin, metadata, topic):
    """ Повторный вызов не создает топик заново и не увеличивает счетчик """
    assert admin.ensure_topics_exist([topic]) == [topic]
    wait_topic(metadata, topic)

    assert admin.ensure_topics_exist([topic]) == []
    assert admin.health()['created'] == 1


def test_ensure_topics_exist__only_missing(admin, metadata, topic):
    """ Из списка создаются только отсутствующие топики """
    missing = f'{topic}-second'
    admin.ensure_topics_exist([topic])
    wait_topic(metadata, topic)

    created = admin.ensure_topics_exist([topic, missing])

    assert created == [missing]
    wait_topic(metadata, missing)
    names = admin.list_topics()
    assert topic in names
    assert missing in names


def test_create_topic__success_and_repeat(admin, metadata, topic):
    """ Первое создание — True, повторное (топик существует) — False без ошибки """
    assert admin.create_topic(topic) is True
    wait_topic(metadata, topic)

    assert admin.create_topic(topic) is False
    assert admin.health()['created'] == 1
    assert admin.health()['failed'] == 0


def test_create_topics__batch(admin, metadata, topic):
    """ Пачка создает все топики и возвращает их имена в исходном порядке """
    second = f'{topic}-b'

    created = admin.create_topics([topic, second])

    assert created == [topic, second]
    wait_topic(metadata, topic)
    wait_topic(metadata, second)
    assert admin.health()['created'] == 2


def test_create_topics__duplicates(admin, metadata, topic):
    """ Дубликаты в одном запросе не ломают брокер: топик создан один раз """
    created = admin.create_topics([topic, topic])

    assert created == [topic]
    wait_topic(metadata, topic)
    assert admin.health()['created'] == 1


def test_ensure_topics_exist__config_partitions(bootstrap_servers, metadata, topic):
    """ ensure_topics_exist берет число партиций из KafkaConfig (не авто-создание) """
    admin = KafkaAdmin(make_admin_config(bootstrap_servers, topic_num_partitions=3))
    try:
        assert admin.ensure_topics_exist([topic]) == [topic]
        assert wait_topic(metadata, topic, partitions=3) == 3
    finally:
        admin.close()


def test_create_topic__explicit_partitions(bootstrap_servers, metadata, topic):
    """ Явный num_partitions переопределяет конфигурацию и применяется брокером """
    admin = KafkaAdmin(make_admin_config(bootstrap_servers))
    try:
        assert admin.create_topic(topic, num_partitions=4) is True
        assert wait_topic(metadata, topic, partitions=4) == 4
    finally:
        admin.close()


def test_list_topics__contains_created(admin, topic):
    """ list_topics возвращает отсортированные имена, включая созданный топик """
    admin.create_topic(topic)

    names = admin.list_topics()

    assert topic in names
    assert names == sorted(names)
