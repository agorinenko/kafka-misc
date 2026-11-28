"""kafka_misc — утилитарная библиотека для работы с Apache Kafka.

Конфигурация, синхронный и асинхронный продюсеры поверх confluent-kafka
без зависимостей от веб-фреймворков.
"""
from kafka_misc.config import (
    KafkaConfig,
    build_base_conf,
    build_producer_conf,
    build_security_conf,
)
from kafka_misc.errors import (
    KafkaConfigError,
    KafkaDeliveryError,
    KafkaMiscError,
    KafkaShutdownError,
)
from kafka_misc.producer import (
    AsyncProducer,
    SyncProducer,
    asend_message,
    asend_message_with_ask,
    init_default_producer,
    init_default_sync_producer,
    send_message,
    send_message_with_ask,
    shutdown_default_producer,
    shutdown_default_sync_producer,
)

__all__ = [
    'AsyncProducer',
    'KafkaConfig',
    'KafkaConfigError',
    'KafkaDeliveryError',
    'KafkaMiscError',
    'KafkaShutdownError',
    'SyncProducer',
    'asend_message',
    'asend_message_with_ask',
    'build_base_conf',
    'build_producer_conf',
    'build_security_conf',
    'init_default_producer',
    'init_default_sync_producer',
    'send_message',
    'send_message_with_ask',
    'shutdown_default_producer',
    'shutdown_default_sync_producer',
]
