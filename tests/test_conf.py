import pytest

from kafka_misc.config import (
    KafkaConfig,
    build_admin_conf,
    build_base_conf,
    build_consumer_conf,
    build_producer_conf,
    build_security_conf,
)

SSL_CONFIG_KWARGS = {
    'ssl_ca_location': '/etc/kafka/ca.pem',
    'ssl_certificate_location': '/etc/kafka/client.crt',
    'ssl_key_location': '/etc/kafka/client.key',
}


def test_build_base_conf__plaintext():
    """ PLAINTEXT: только bootstrap, протокол и client.id """
    conf = build_base_conf(KafkaConfig(
        bootstrap_servers='kafka:9092',
        client_id='producer-1',
    ))

    assert conf == {
        'bootstrap.servers': 'kafka:9092',
        'security.protocol': 'PLAINTEXT',
        'client.id': 'producer-1',
    }


def test_build_base_conf__without_client_id():
    """ Пустой client.id не попадает в конфигурацию """
    conf = build_base_conf(KafkaConfig(bootstrap_servers='kafka:9092'))

    assert 'client.id' not in conf


def test_build_base_conf__new_dict():
    """ Каждый вызов возвращает независимый словарь """
    config = KafkaConfig(bootstrap_servers='kafka:9092')
    first = build_base_conf(config)
    first['custom'] = True

    assert 'custom' not in build_base_conf(config)


def test_build_security_conf__plaintext():
    """ Для PLAINTEXT security-блок пуст """
    conf = build_security_conf(KafkaConfig(
        bootstrap_servers='kafka:9092',
        security_protocol='PLAINTEXT',
    ))

    assert conf == {}


@pytest.mark.parametrize('protocol, has_ssl, has_sasl', [
    ('PLAINTEXT', False, False),
    ('SSL', True, False),
    ('SASL_PLAINTEXT', False, True),
    ('SASL_SSL', True, True),
])
def test_build_security_conf__protocols(protocol, has_ssl, has_sasl):
    """ SSL/SASL-ключи добавляются согласно протоколу безопасности """
    config = KafkaConfig(
        bootstrap_servers='kafka:9092',
        security_protocol=protocol,
        **SSL_CONFIG_KWARGS,
        sasl_mechanism='PLAIN',
        sasl_username='user',
        sasl_password='secret',
    )

    conf = build_security_conf(config)

    assert ('ssl.ca.location' in conf) is has_ssl
    assert ('sasl.mechanism' in conf) is has_sasl
    assert 'bootstrap.servers' not in conf
    assert 'request.timeout.ms' not in conf


def test_build_security_conf__optional_ssl():
    """ Дополнительные SSL-настройки попадают в конфигурацию """
    config = KafkaConfig(
        bootstrap_servers='kafka:9092',
        security_protocol='SSL',
        ssl_ca_location='/ca.pem',
        ssl_certificate_location='/client.crt',
        ssl_key_location='/client.key',
        ssl_key_password='password',
        ssl_endpoint_identification_algorithm='https',
        ssl_enabled_protocols='TLSv1.2,TLSv1.3',
        ssl_cipher_suites='HIGH',
        certificate_verification=True,
    )

    conf = build_security_conf(config)

    assert conf['ssl.key.password'] == 'password'
    assert conf['ssl.endpoint.identification.algorithm'] == 'https'
    assert conf['ssl.enabled.protocols'] == 'TLSv1.2,TLSv1.3'
    assert conf['ssl.cipher.suites'] == 'HIGH'
    assert conf['enable.ssl.certificate.verification'] is True


def test_build_security_conf__optional_ssl_omitted():
    """ Незаданные SSL-настройки не попадают в конфигурацию """
    config = KafkaConfig(
        bootstrap_servers='kafka:9092',
        security_protocol='SSL',
        **SSL_CONFIG_KWARGS,
    )

    conf = build_security_conf(config)

    assert 'ssl.key.password' not in conf
    assert 'ssl.endpoint.identification.algorithm' not in conf
    assert 'ssl.enabled.protocols' not in conf
    assert 'ssl.cipher.suites' not in conf


def test_build_security_conf__sasl_credentials():
    """ SASL: mechanism и учетные данные попадают в конфигурацию """
    config = KafkaConfig(
        bootstrap_servers='kafka:9092',
        security_protocol='SASL_PLAINTEXT',
        sasl_mechanism='SCRAM-SHA-512',
        sasl_username='user',
        sasl_password='secret',
    )

    conf = build_security_conf(config)

    assert conf == {
        'sasl.mechanism': 'SCRAM-SHA-512',
        'sasl.username': 'user',
        'sasl.password': 'secret',
    }


def test_build_security_conf__sasl_without_credentials():
    """ Без логина и пароля SASL-конфигурация содержит только mechanism """
    config = KafkaConfig(
        bootstrap_servers='kafka:9092',
        security_protocol='SASL_PLAINTEXT',
        sasl_mechanism='PLAIN',
    )

    conf = build_security_conf(config)

    assert conf == {'sasl.mechanism': 'PLAIN'}


def test_build_producer_conf__keys():
    """ Продюсерская конфигурация содержит полный набор валидных ключей """
    config = KafkaConfig(bootstrap_servers='kafka:9092', client_id='producer-1')

    conf = build_producer_conf(config)

    assert set(conf) == {
        'bootstrap.servers',
        'security.protocol',
        'client.id',
        'request.timeout.ms',
        'delivery.timeout.ms',
        'enable.idempotence',
        'retries',
        'acks',
        'max.in.flight.requests.per.connection',
        'retry.backoff.ms',
        'compression.type',
        'batch.size',
        'linger.ms',
        'queue.buffering.max.kbytes',
    }


def test_build_producer_conf__values():
    """ Значения настроек продюсера переносятся из KafkaConfig """
    config = KafkaConfig(
        bootstrap_servers='kafka:9092',
        request_timeout_ms=1000,
        delivery_timeout_ms=2000,
        enable_idempotence=True,
        retries=5,
        acks='all',
        max_in_flight_requests_per_connection=3,
        retry_backoff_ms=50,
        compression_type='lz4',
        batch_size=1024,
        linger_ms=2,
        buffer_memory_bytes=1048576,
    )

    conf = build_producer_conf(config)

    assert conf['request.timeout.ms'] == 1000
    assert conf['delivery.timeout.ms'] == 2000
    assert conf['enable.idempotence'] is True
    assert conf['retries'] == 5
    assert conf['acks'] == 'all'
    assert conf['max.in.flight.requests.per.connection'] == 3
    assert conf['retry.backoff.ms'] == 50
    assert conf['compression.type'] == 'lz4'
    assert conf['batch.size'] == 1024
    assert conf['linger.ms'] == 2
    assert conf['queue.buffering.max.kbytes'] == 1024


def test_build_producer_conf__no_invalid_keys():
    """ В конфигурации нет несуществующего max.in.flight и debug """
    conf = build_producer_conf(KafkaConfig(bootstrap_servers='kafka:9092'))

    assert 'max.in.flight' not in conf
    assert 'debug' not in conf


def test_build_producer_conf__ssl():
    """ Продюсерская конфигурация включает SSL-ключи для SSL-протокола """
    config = KafkaConfig(
        bootstrap_servers='kafka:9092',
        security_protocol='SSL',
        **SSL_CONFIG_KWARGS,
    )

    conf = build_producer_conf(config)

    assert conf['ssl.ca.location'] == '/etc/kafka/ca.pem'
    assert conf['ssl.certificate.location'] == '/etc/kafka/client.crt'
    assert conf['ssl.key.location'] == '/etc/kafka/client.key'


def test_build_consumer_conf__keys():
    """ Консьюмерская конфигурация содержит полный набор валидных ключей """
    config = KafkaConfig(bootstrap_servers='kafka:9092', group_id='logs-group')

    conf = build_consumer_conf(config)

    assert set(conf) == {
        'bootstrap.servers',
        'security.protocol',
        'group.id',
        'auto.offset.reset',
        'enable.auto.commit',
        'heartbeat.interval.ms',
        'session.timeout.ms',
        'max.poll.interval.ms',
    }


def test_build_consumer_conf__values():
    """ Значения настроек консьюмера переносятся из KafkaConfig """
    config = KafkaConfig(
        bootstrap_servers='kafka:9092',
        group_id='logs-group',
        auto_offset_reset='latest',
        heartbeat_interval_ms=1000,
        session_timeout_ms=20000,
        max_poll_interval_ms=120000,
    )

    conf = build_consumer_conf(config)

    assert conf['group.id'] == 'logs-group'
    assert conf['auto.offset.reset'] == 'latest'
    assert conf['enable.auto.commit'] is False
    assert conf['heartbeat.interval.ms'] == 1000
    assert conf['session.timeout.ms'] == 20000
    assert conf['max.poll.interval.ms'] == 120000


def test_build_consumer_conf__no_producer_keys():
    """ В конфигурации консьюмера нет продюсерских настроек """
    conf = build_consumer_conf(KafkaConfig(bootstrap_servers='kafka:9092', group_id='g'))

    assert 'acks' not in conf
    assert 'enable.idempotence' not in conf
    assert 'retries' not in conf
    assert 'linger.ms' not in conf
    assert 'batch.size' not in conf
    assert 'queue.buffering.max.kbytes' not in conf
    assert 'max.in.flight.requests.per.connection' not in conf


def test_build_consumer_conf__ssl():
    """ Консьюмерская конфигурация включает SSL-ключи для SSL-протокола """
    config = KafkaConfig(
        bootstrap_servers='kafka:9092',
        group_id='logs-group',
        security_protocol='SSL',
        **SSL_CONFIG_KWARGS,
    )

    conf = build_consumer_conf(config)

    assert conf['ssl.ca.location'] == '/etc/kafka/ca.pem'
    assert conf['group.id'] == 'logs-group'


def test_build_admin_conf__keys():
    """ Админ-конфигурация содержит полный набор валидных ключей """
    conf = build_admin_conf(KafkaConfig(bootstrap_servers='kafka:9092'))

    assert set(conf) == {
        'bootstrap.servers',
        'security.protocol',
        'request.timeout.ms',
    }


def test_build_admin_conf__values():
    """ Значения настроек админ-клиента переносятся из KafkaConfig """
    config = KafkaConfig(
        bootstrap_servers='kafka:9092',
        client_id='admin-1',
        request_timeout_ms=15000,
    )

    conf = build_admin_conf(config)

    assert conf['bootstrap.servers'] == 'kafka:9092'
    assert conf['client.id'] == 'admin-1'
    assert conf['request.timeout.ms'] == 15000


def test_build_admin_conf__no_producer_consumer_keys():
    """ В конфигурации админа нет продюсерских и консьюмерских настроек """
    conf = build_admin_conf(KafkaConfig(bootstrap_servers='kafka:9092'))

    assert 'acks' not in conf
    assert 'enable.idempotence' not in conf
    assert 'delivery.timeout.ms' not in conf
    assert 'compression.type' not in conf
    assert 'group.id' not in conf
    assert 'auto.offset.reset' not in conf


def test_build_admin_conf__ssl():
    """ Админ-конфигурация включает SSL-ключи для SSL-протокола """
    config = KafkaConfig(
        bootstrap_servers='kafka:9092',
        security_protocol='SSL',
        **SSL_CONFIG_KWARGS,
    )

    conf = build_admin_conf(config)

    assert conf['ssl.ca.location'] == '/etc/kafka/ca.pem'
    assert conf['ssl.key.location'] == '/etc/kafka/client.key'
