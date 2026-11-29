"""kafka_misc — утилитарная библиотека для работы с Apache Kafka.

Конфигурация, продюсеры и консьюмеры (синхронные и асинхронные) поверх
confluent-kafka без зависимостей от веб-фреймворков.
"""
from kafka_misc.config import (
    KafkaConfig,
    build_base_conf,
    build_consumer_conf,
    build_producer_conf,
    build_security_conf,
)
from kafka_misc.consumer import AsyncConsumer, SyncConsumer
from kafka_misc.errors import (
    KafkaConsumeError,
    KafkaConfigError,
    KafkaDeliveryError,
    KafkaMiscError,
    KafkaProcessError,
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
    'AsyncConsumer',
    'AsyncProducer',
    'KafkaConfig',
    'KafkaConfigError',
    'KafkaConsumeError',
    'KafkaDeliveryError',
    'KafkaMiscError',
    'KafkaProcessError',
    'KafkaShutdownError',
    'SyncConsumer',
    'SyncProducer',
    'asend_message',
    'asend_message_with_ask',
    'build_base_conf',
    'build_consumer_conf',
    'build_producer_conf',
    'build_security_conf',
    'init_default_producer',
    'init_default_sync_producer',
    'send_message',
    'send_message_with_ask',
    'shutdown_default_producer',
    'shutdown_default_sync_producer',
]
