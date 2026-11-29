import pytest
from confluent_kafka import KafkaError, KafkaException

from kafka_misc.admin import KafkaAdmin
from kafka_misc.config import KafkaConfig
from kafka_misc.errors import KafkaAdminError, KafkaConfigError, KafkaShutdownError
from kafka_misc.testing import FakeAdminClient, FakeRequestFuture, RecordingLogger


@pytest.fixture(autouse=True)
def fake_kafka(mocker):
    """ Подменяет AdminClient, сбрасывает состояние заглушки """
    FakeAdminClient.instances = []
    FakeAdminClient.next_topics = {}
    FakeAdminClient.next_error = None
    FakeAdminClient.next_list_error = None
    mocker.patch('kafka_misc.admin.AdminClient', FakeAdminClient)


def make_config(**kwargs) -> KafkaConfig:
    """ Конфигурация админ-клиента для тестов """
    values = {
        'bootstrap_servers': 'kafka:9092',
    }
    values.update(kwargs)
    return KafkaConfig(**values)


def already_exists() -> KafkaException:
    """ Ошибка TOPIC_ALREADY_EXISTS как от confluent-kafka """
    return KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS))


def test_start__lazy_one_instance():
    """ Повторные операции не создают второй админ-клиент """
    admin = KafkaAdmin(make_config())
    admin.list_topics()
    admin.list_topics()

    assert len(FakeAdminClient.instances) == 1
    assert admin.is_started is True


def test_start__conf():
    """ AdminClient получает конфигурацию из build_admin_conf """
    KafkaAdmin(make_config(client_id='admin-1')).list_topics()

    conf = FakeAdminClient.instances[0].conf
    assert conf['bootstrap.servers'] == 'kafka:9092'
    assert conf['client.id'] == 'admin-1'
    assert conf['request.timeout.ms'] == 40000


def test_start__invalid_config():
    """ Невалидная конфигурация отклоняется до создания клиента """
    admin = KafkaAdmin(KafkaConfig())

    with pytest.raises(KafkaConfigError):
        admin.list_topics()

    assert FakeAdminClient.instances == []


def test_start__invalid_topic_params():
    """ Нулевые партиции — ошибка конфигурации до создания клиента """
    admin = KafkaAdmin(make_config(topic_num_partitions=0))

    with pytest.raises(KafkaConfigError):
        admin.create_topic('events')

    assert FakeAdminClient.instances == []


def test_operations__after_close():
    """ После close операции запрещены """
    admin = KafkaAdmin(make_config())
    admin.list_topics()
    admin.close()

    with pytest.raises(KafkaShutdownError):
        admin.list_topics()


def test_close__idempotent():
    """ Повторный close не вызывает ошибок """
    admin = KafkaAdmin(make_config())
    admin.list_topics()

    admin.close()
    admin.close()

    assert admin.is_started is False
    assert admin.health()['healthy'] is False


def test_list_topics__names():
    """ list_topics возвращает отсортированные имена с таймаутом из конфига """
    FakeAdminClient.next_topics = {'logs': 1, 'audit': 3}

    assert KafkaAdmin(make_config()).list_topics() == ['audit', 'logs']
    assert FakeAdminClient.instances[0].list_topics_calls[0]['timeout'] == 30.0


def test_list_topics__empty():
    """ Пустой кластер — пустой список """
    assert KafkaAdmin(make_config()).list_topics() == []


def test_list_topics__error():
    """ Ошибка метаданных — KafkaAdminError и счетчик health """
    FakeAdminClient.next_list_error = KafkaException(KafkaError(KafkaError._ALL_BROKERS_DOWN))
    admin = KafkaAdmin(make_config())

    with pytest.raises(KafkaAdminError):
        admin.list_topics()

    health = admin.health()
    assert health['failed'] == 1
    assert health['last_error'] is not None


def test_create_topic__success():
    """ Создание топика с брокер-дефолтами из конфигурации """
    admin = KafkaAdmin(make_config())

    assert admin.create_topic('events') is True

    instance = FakeAdminClient.instances[0]
    new_topic = instance.create_topics_calls[0][0]
    assert new_topic.topic == 'events'
    assert new_topic.num_partitions == -1
    assert new_topic.replication_factor == -1
    health = admin.health()
    assert health['created'] == 1
    assert health['failed'] == 0


def test_create_topic__params_from_config():
    """ При num_partitions=None берутся значения KafkaConfig """
    admin = KafkaAdmin(make_config(topic_num_partitions=6, topic_replication_factor=2))
    admin.create_topic('events')

    new_topic = FakeAdminClient.instances[0].create_topics_calls[0][0]
    assert new_topic.num_partitions == 6
    assert new_topic.replication_factor == 2


def test_create_topic__explicit_params():
    """ Явные партиции и реплики переопределяют конфигурацию """
    admin = KafkaAdmin(make_config(topic_num_partitions=6))
    admin.create_topic('events', num_partitions=3, replication_factor=1)

    new_topic = FakeAdminClient.instances[0].create_topics_calls[0][0]
    assert new_topic.num_partitions == 3
    assert new_topic.replication_factor == 1


def test_create_topic__already_exists():
    """ Существующий топик — не ошибка: False и debug-лог """
    FakeAdminClient.next_topics = {'events': 1}
    logger = RecordingLogger()
    admin = KafkaAdmin(make_config(), logger=logger)

    assert admin.create_topic('events') is False

    assert any('уже существует' in msg for level, msg in logger.messages)
    health = admin.health()
    assert health['created'] == 0
    assert health['failed'] == 0


def test_create_topic__error():
    """ Ошибка создания — KafkaAdminError с именем топика и счетчиками """
    FakeAdminClient.next_error = KafkaException(
        KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED),
    )
    admin = KafkaAdmin(make_config())

    with pytest.raises(KafkaAdminError):
        admin.create_topic('events')

    health = admin.health()
    assert health['created'] == 0
    assert health['failed'] == 1
    assert 'events' in health['last_error']


def test_create_topics__batch():
    """ Пачка создает недостающие и возвращает имена созданных топиков """
    FakeAdminClient.next_topics = {'logs': 1}
    admin = KafkaAdmin(make_config())

    created = admin.create_topics(['audit', 'logs'])

    assert created == ['audit']
    assert FakeAdminClient.instances[0].topics == {'logs': 1, 'audit': 1}
    assert admin.health()['created'] == 1


def test_create_topics__logs_created():
    """ Успешное создание логируется на уровне INFO """
    logger = RecordingLogger()
    KafkaAdmin(make_config(), logger=logger).create_topics(['events'])

    assert ('info', 'Созданы топики Kafka: events') in logger.messages


def test_create_topics__empty_list():
    """ Пустой список топиков — ValueError, клиент не запускается """
    admin = KafkaAdmin(make_config())

    with pytest.raises(ValueError):
        admin.create_topics([])

    assert FakeAdminClient.instances == []


def test_create_topics__duplicates():
    """ Дубликаты имен убираются: в NewTopic уходит одна запись на топик """
    admin = KafkaAdmin(make_config())

    created = admin.create_topics(['events', 'events'])

    assert created == ['events']
    instance = FakeAdminClient.instances[0]
    assert [new_topic.topic for new_topic in instance.create_topics_calls[0]] == ['events']
    assert admin.health()['created'] == 1


def test_create_topics__empty_name():
    """ Пустое имя отклоняется до обращения к брокеру """
    admin = KafkaAdmin(make_config())

    with pytest.raises(ValueError):
        admin.create_topics(['events', ''])

    assert FakeAdminClient.instances == []


def test_create_topics__timeout(mocker):
    """ Не дождались результата создания — KafkaAdminError """
    admin = KafkaAdmin(make_config())
    admin.start()
    instance = FakeAdminClient.instances[0]
    mocker.patch.object(
        instance, 'create_topics',
        return_value={'events': FakeRequestFuture(error=TimeoutError())},
    )

    with pytest.raises(KafkaAdminError):
        admin.create_topic('events')

    assert admin.health()['failed'] == 1


def test_ensure_topics_exist__creates_only_missing():
    """ Создаются только отсутствующие в кластере топики """
    FakeAdminClient.next_topics = {'logs': 1}
    admin = KafkaAdmin(make_config())

    created = admin.ensure_topics_exist(['logs', 'audit'])

    assert created == ['audit']
    instance = FakeAdminClient.instances[0]
    assert [new_topic.topic for new_topic in instance.create_topics_calls[0]] == ['audit']
    assert len(instance.list_topics_calls) == 1


def test_ensure_topics_exist__all_present():
    """ Все топики существующие — ни одного запроса на создание """
    FakeAdminClient.next_topics = {'logs': 1, 'audit': 2}

    assert KafkaAdmin(make_config()).ensure_topics_exist(['logs']) == []
    assert FakeAdminClient.instances[0].create_topics_calls == []


def test_ensure_topics_exist__race_already_exists():
    """ Топик создан параллельным процессом — успех без created """
    FakeAdminClient.next_error = already_exists()
    admin = KafkaAdmin(make_config())

    assert admin.ensure_topics_exist(['events']) == []
    assert admin.health()['failed'] == 0


def test_ensure_topics_exist__duplicates():
    """ ensure_topics_exist с дубликатами создает топик один раз """
    admin = KafkaAdmin(make_config())

    assert admin.ensure_topics_exist(['events', 'events']) == ['events']
    instance = FakeAdminClient.instances[0]
    assert len(instance.create_topics_calls[0]) == 1


def test_ensure_topics_exist__empty_list():
    """ Пустой список топиков — ValueError """
    with pytest.raises(ValueError):
        KafkaAdmin(make_config()).ensure_topics_exist([])


def test_health__initial():
    """ health до старта: включен, не запущен, счетчики нулевые """
    assert KafkaAdmin(make_config()).health() == {
        'healthy': True,
        'enabled': True,
        'started': False,
        'created': 0,
        'failed': 0,
        'last_error': None,
    }
