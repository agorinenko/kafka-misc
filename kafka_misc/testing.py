"""Тестовые фейки Kafka: клиенты librdkafka, продюсер библиотеки и admin.

Модуль нужен сервисам, чтобы тесты работали без внешней Kafka. Фейки
имитируют интерфейсы ``confluent_kafka.Producer``/``Consumer``,
``confluent_kafka.aio.AIOProducer``/``AIOConsumer``,
``confluent_kafka.admin.AdminClient`` и ``kafka_misc.SyncProducer``,
записывают вызовы и управляются через class-атрибуты.

Соглашения:
- ``instances`` — список созданных экземпляров (проверка ленивого старта);
- ``next_*`` — состояние, копируемое новым экземпляром при создании;
- ``*_calls`` / ``*_timeouts`` / ``commits`` — журнал вызовов для проверок;
- ``stop_cb`` у консьюмеров детерминированно завершает run() на пустой очереди.

Состояние class-атрибутов сбрасывается фикстурой теста перед каждым запуском:

.. code-block:: python

    @pytest.fixture(autouse=True)
    def fake_kafka(mocker):
        FakeConsumer.instances = []
        FakeConsumer.next_queue = []
        mocker.patch('kafka_misc.consumer.Consumer', FakeConsumer)
"""
import asyncio
from typing import Any

from confluent_kafka import KafkaError, KafkaException

# ============================================================================
# Сообщения librdkafka
# ============================================================================


class FakeError:  # pylint: disable=too-few-public-methods
    """ Ошибка librdkafka в тестовом сообщении """

    def __init__(self, code, text='error'):
        self._code = code
        self._text = text

    def code(self):
        """ Числовой код ошибки """
        return self._code

    def __str__(self):
        return self._text


class FakeMessage:
    """ confluent_kafka.Message для тестов """

    def __init__(self, value=b'{"a": 1}', key=b'key-1', topic='events',  # pylint: disable=too-many-arguments,too-many-positional-arguments
                 partition=2, offset=41, error=None):
        self._value = value
        self._key = key
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._error = error

    def error(self):
        """ Ошибка чтения или None """
        return self._error

    def topic(self):
        """ Имя топика сообщения """
        return self._topic

    def partition(self):
        """ Номер партиции """
        return self._partition

    def offset(self):
        """ Смещение в партиции """
        return self._offset

    def key(self):
        """ Ключ сообщения """
        return self._key

    def value(self):
        """ Тело сообщения """
        return self._value


# ============================================================================
# Консьюмеры librdkafka
# ============================================================================


class FakeConsumer:  # pylint: disable=too-many-instance-attributes
    """ Заглушка confluent_kafka.Consumer для тестов

    consume отдает до num_messages сообщений из queue; на пустой очереди
    вызывает stop_cb — run() завершается детерминированно, без потоков.
    poll оставлен для прямого использования. poll_error имитирует вызов
    error_cb из consume()/poll(), как это делает librdkafka. Поведение
    commit настраивается через next_commit_error (исключение) и
    next_commit_results (список TopicPartition-подобных объектов с .err).
    """

    instances = []
    next_queue = []
    next_commit_error = None
    next_commit_results: list = []

    def __init__(self, conf, **kwargs):
        self.conf = conf
        self.kwargs = kwargs
        self.queue = list(FakeConsumer.next_queue)
        self.subscribe_calls = []
        self.poll_timeouts = []
        self.consume_timeouts = []
        self.consume_sizes = []
        self.commits = []
        self.commit_error = FakeConsumer.next_commit_error
        self.commit_results = list(FakeConsumer.next_commit_results)
        self.unsubscribe_calls = 0
        self.close_calls = 0
        self.stop_cb = None
        self.poll_error = None
        FakeConsumer.instances.append(self)

    def subscribe(self, topics, on_assign=None, on_revoke=None):
        """ Подписка: записывает топики и колбэки ребаланса """
        self.subscribe_calls.append({
            'topics': topics,
            'on_assign': on_assign,
            'on_revoke': on_revoke,
        })

    def poll(self, timeout):
        """ Следующее сообщение из очереди (или None), с имитацией error_cb """
        self.poll_timeouts.append(timeout)
        if self.poll_error is not None:
            self.kwargs['error_cb'](self.poll_error)
        if self.queue:
            return self.queue.pop(0)
        if self.stop_cb is not None:
            self.stop_cb()
        return None

    def consume(self, num_messages=1, timeout=None):
        """ Пачка до num_messages сообщений из очереди (или []), с имитацией error_cb """
        self.consume_timeouts.append(timeout)
        self.consume_sizes.append(num_messages)
        if self.poll_error is not None:
            self.kwargs['error_cb'](self.poll_error)
        messages = [self.queue.pop(0) for _ in range(min(num_messages, len(self.queue)))]
        if messages:
            return messages
        if self.stop_cb is not None:
            self.stop_cb()
        return []

    def commit(self, message=None, asynchronous=False):
        """ Ручной коммит offset: journal + настраиваемый результат/ошибка """
        if self.commit_error is not None:
            raise self.commit_error
        self.commits.append({'message': message, 'asynchronous': asynchronous})
        return list(self.commit_results)

    def unsubscribe(self):
        """ Отписка от топиков """
        self.unsubscribe_calls += 1

    def close(self):
        """ Закрытие клиента """
        self.close_calls += 1


class FakeAIOConsumer:  # pylint: disable=too-many-instance-attributes
    """ Заглушка confluent_kafka.aio.AIOConsumer для тестов

    consume отдает до num_messages сообщений из queue; на пустой очереди
    вызывает stop_cb — run() завершается детерминированно. poll_error
    имитирует всплытие raise из error_cb через ожидающий вызов consume(),
    как это делает обертка. Поведение commit настраивается через
    next_commit_error (исключение) и next_commit_results (список
    TopicPartition-подобных объектов с .err).
    """

    instances = []
    next_queue = []
    next_commit_error = None
    next_commit_results: list = []

    def __init__(self, conf, **kwargs):
        self.conf = conf
        self.kwargs = kwargs
        self.queue = list(FakeAIOConsumer.next_queue)
        self.subscribe_calls = []
        self.consume_timeouts = []
        self.consume_sizes = []
        self.commits = []
        self.commit_error = FakeAIOConsumer.next_commit_error
        self.commit_results = list(FakeAIOConsumer.next_commit_results)
        self.unsubscribe_calls = 0
        self.close_calls = 0
        self.stop_cb = None
        self.poll_error = None
        FakeAIOConsumer.instances.append(self)

    async def subscribe(self, topics, on_assign=None, on_revoke=None):
        """ Подписка: записывает топики и колбэки ребаланса """
        self.subscribe_calls.append({
            'topics': topics,
            'on_assign': on_assign,
            'on_revoke': on_revoke,
        })

    async def consume(self, num_messages=1, timeout=None):
        """ Пачка до num_messages сообщений из очереди (или []), с имитацией error_cb """
        self.consume_timeouts.append(timeout)
        self.consume_sizes.append(num_messages)
        if self.poll_error is not None:
            await self.conf['error_cb'](self.poll_error)
        messages = [self.queue.pop(0) for _ in range(min(num_messages, len(self.queue)))]
        if messages:
            return messages
        if self.stop_cb is not None:
            self.stop_cb()
        return []

    async def commit(self, message=None, asynchronous=False):
        """ Ручной коммит offset: journal + настраиваемый результат/ошибка """
        if self.commit_error is not None:
            raise self.commit_error
        self.commits.append({'message': message, 'asynchronous': asynchronous})
        return list(self.commit_results)

    async def unsubscribe(self):
        """ Отписка от топиков """
        self.unsubscribe_calls += 1

    async def close(self):
        """ Закрытие клиента """
        self.close_calls += 1


# ============================================================================
# Продюсеры
# ============================================================================


class FakeAIOProducer:  # pylint: disable=too-many-instance-attributes
    """ Заглушка confluent_kafka.aio.AIOProducer для тестов """

    instances = []
    next_message = None
    next_error = None
    next_resolved = True

    def __init__(self, conf, **kwargs):
        self.conf = conf
        self.kwargs = kwargs
        self.produce_calls = []
        self.flush_calls = []
        self.close_calls = 0
        self.pending = 0
        self.last_future = None
        self.message = FakeAIOProducer.next_message
        self.fail_with = FakeAIOProducer.next_error
        self.resolved = FakeAIOProducer.next_resolved
        FakeAIOProducer.instances.append(self)

    async def produce(self, topic, value=None, key=None, **kwargs):
        """ Принимает сообщение и возвращает delivery-future """
        self.produce_calls.append({
            'topic': topic,
            'value': value,
            'key': key,
            'kwargs': kwargs,
        })
        future = asyncio.get_running_loop().create_future()
        self.last_future = future

        if not self.resolved:
            return future
        if self.fail_with is not None:
            future.set_exception(self.fail_with)
        else:
            future.set_result(self.message)

        return future

    async def flush(self, timeout=-1):
        """ Дожидается отправки буфера; возвращает 0 """
        self.flush_calls.append(timeout)
        return 0

    async def close(self):
        """ Закрытие клиента """
        self.close_calls += 1

    def __len__(self):
        return self.pending


class FakeSyncProducer:
    """ Заглушка SyncProducer для тестов """

    instances = []
    fail_with = None

    def __init__(self, config, **kwargs):
        self.config = config
        self.kwargs = kwargs
        self.calls = []
        self.close_calls = 0
        FakeSyncProducer.instances.append(self)

    def send(self, topic, data, *, key=None, headers=None,
             callback=None):  # pylint: disable=unused-argument
        """ Отправка без ожидания: записывает вызов или raises fail_with """
        if self.fail_with is not None:
            raise self.fail_with
        self.calls.append({
            'topic': topic,
            'data': data,
            'key': key,
            'headers': headers,
        })

    def send_and_wait(self, topic, data, *, key=None, headers=None,
                      timeout=None):  # pylint: disable=unused-argument
        """ Отправка с подтверждением: записывает вызов или raises fail_with """
        if self.fail_with is not None:
            raise self.fail_with
        self.calls.append({
            'topic': topic,
            'data': data,
            'key': key,
            'headers': headers,
        })

    def close(self):
        """ Закрытие продюсера """
        self.close_calls += 1


# ============================================================================
# Admin-операции
# ============================================================================


class FakeRequestFuture:
    """ Заглушка concurrent.futures.Future для результатов admin-операций """

    def __init__(self, result: Any = None, error: BaseException | None = None):
        self._result = result
        self._error = error

    def result(self, timeout=None):  # pylint: disable=unused-argument
        """ Возвращает результат операции или raises сохраненную ошибку """
        if self._error is not None:
            raise self._error
        return self._result

    def exception(self, timeout=None):  # pylint: disable=unused-argument
        """ Сохраненная ошибка операции или None """
        return self._error

    def done(self) -> bool:
        """ Операция завершена сразу: очередь событий брокера не крутится """
        return True


class FakePartitionMetadata:  # pylint: disable=too-few-public-methods
    """ Заглушка PartitionMetadata: leader и реплики партиции """

    def __init__(self, partition_id: int = 0, leader: int = 1):
        self.id = partition_id
        self.leader = leader
        self.replicas = (leader,)
        self.isr = (leader,)


class FakeTopicMetadata:  # pylint: disable=too-few-public-methods
    """ Заглушка TopicMetadata: партиции топика без ошибок """

    def __init__(self, topic: str, num_partitions: int = 1):
        self.topic = topic
        self.error = None
        self.partitions = {
            index: FakePartitionMetadata(index) for index in range(max(num_partitions, 1))
        }


class FakeMetadata:  # pylint: disable=too-few-public-methods
    """ Заглушка ClusterMetadata: словарь топиков по имени """

    def __init__(self, topics: dict[str, FakeTopicMetadata] | None = None):
        self.topics = topics if topics is not None else {}


class FakeAdminClient:  # pylint: disable=too-many-instance-attributes
    """ Заглушка confluent_kafka.admin.AdminClient для тестов

    list_topics возвращает метаданные текущего набора топиков экземпляра
    (ошибку можно задать через next_list_error); create_topics добавляет
    недостающие топики, а на уже существующие — как настоящий брокер —
    возвращает future с TOPIC_ALREADY_EXISTS. next_error переопределяет
    результат всех future создания. num_partitions=-1 (настройка брокера)
    в фейке дает одну партицию.
    """

    instances = []
    next_topics: dict[str, int] = {}
    next_error: BaseException | None = None
    next_list_error: BaseException | None = None

    def __init__(self, conf, **kwargs):
        self.conf = conf
        self.kwargs = kwargs
        self.topics = dict(FakeAdminClient.next_topics)
        self.error = FakeAdminClient.next_error
        self.list_error = FakeAdminClient.next_list_error
        self.create_topics_calls = []
        self.list_topics_calls = []
        self.poll_calls = 0
        FakeAdminClient.instances.append(self)

    def create_topics(self, new_topics, **kwargs):  # pylint: disable=unused-argument
        """ Создает топики в наборе заглушки и возвращает futures по имени """
        self.create_topics_calls.append(list(new_topics))
        futures = {}
        for new_topic in new_topics:
            if self.error is not None:
                futures[new_topic.topic] = FakeRequestFuture(error=self.error)
            elif new_topic.topic in self.topics:
                futures[new_topic.topic] = FakeRequestFuture(error=KafkaException(
                    KafkaError(KafkaError.TOPIC_ALREADY_EXISTS),
                ))
            else:
                self.topics[new_topic.topic] = max(new_topic.num_partitions or 1, 1)
                futures[new_topic.topic] = FakeRequestFuture()
        return futures

    def list_topics(self, topic=None, timeout=None):
        """ Метаданные кластера: текущий набор топиков экземпляра """
        self.list_topics_calls.append({'topic': topic, 'timeout': timeout})
        if self.list_error is not None:
            raise self.list_error
        return FakeMetadata({
            name: FakeTopicMetadata(name, partitions)
            for name, partitions in self.topics.items()
        })

    def poll(self, timeout=0.0):  # pylint: disable=unused-argument
        """ Очередь событий пуста: операции завершаются через futures """
        self.poll_calls += 1
        return 0


# ============================================================================
# Логгер
# ============================================================================


class RecordingLogger:
    """ Логгер-заглушка, собирает записи в список """

    def __init__(self):
        self.messages = []

    def _record(self, level, msg, args):
        self.messages.append((level, msg % args if args else msg))

    def debug(self, msg, *args):
        """ Запись уровня DEBUG """
        self._record('debug', msg, args)

    def info(self, msg, *args):
        """ Запись уровня INFO """
        self._record('info', msg, args)

    def error(self, msg, *args):
        """ Запись уровня ERROR """
        self._record('error', msg, args)
