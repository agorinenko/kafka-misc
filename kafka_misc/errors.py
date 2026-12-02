"""Ошибки библиотеки kafka_misc."""


def extract_error_code(error) -> str | None:
    """ Символический код ошибки librdkafka (например, 'UNKNOWN_TOPIC_OR_PART')

    У KafkaError код доступен через name(); у FakeError и старых версий — через
    code(). У KafkaException код лежит в args[0], поэтому ошибка разворачивается.
    """
    if error is None:
        return None

    name = getattr(error, 'name', None)
    if callable(name):
        try:
            return str(name())
        except Exception:  # pylint: disable=broad-except
            return None

    code = getattr(error, 'code', None)
    if callable(code):
        try:
            return str(code())
        except Exception:  # pylint: disable=broad-except
            return None

    args = getattr(error, 'args', None) or ()
    if args and args[0] is not error:
        return extract_error_code(args[0])

    return None


class KafkaMiscError(Exception):
    """ Базовая ошибка kafka_misc """

    def __init__(self, message: str, *, code: str | None = None):
        super().__init__(message)
        self.code = code


class KafkaConfigError(KafkaMiscError, ValueError):
    """ Некорректная конфигурация Kafka """


class KafkaDeliveryError(KafkaMiscError):
    """ Сообщение не доставлено в Kafka """


class KafkaShutdownError(KafkaMiscError, RuntimeError):
    """ Операция выполнена после остановки продюсера, консьюмера или админ-клиента """


class KafkaConsumeError(KafkaMiscError):
    """ Фатальная ошибка чтения сообщений или работы группы консьюмера """


class KafkaProcessError(KafkaMiscError):
    """ Сообщение не обработано после исчерпания ретраев и не попало в DLQ """


class KafkaAdminError(KafkaMiscError):
    """ Ошибка admin-операций Kafka """
