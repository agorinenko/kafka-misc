"""Ошибки библиотеки kafka_misc."""


class KafkaMiscError(Exception):
    """ Базовая ошибка kafka_misc """


class KafkaConfigError(KafkaMiscError, ValueError):
    """ Некорректная конфигурация Kafka """


class KafkaDeliveryError(KafkaMiscError):
    """ Сообщение не доставлено в Kafka """


class KafkaShutdownError(KafkaMiscError, RuntimeError):
    """ Операция выполнена после остановки продюсера """
