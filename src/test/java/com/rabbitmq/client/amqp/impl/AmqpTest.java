// Copyright (c) 2024 Broadcom. All Rights Reserved.
// The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// If you have any questions regarding licensing, please contact us at
// info@rabbitmq.com.
package com.rabbitmq.client.amqp.impl;

import static com.rabbitmq.client.amqp.Management.ExchangeType.DIRECT;
import static com.rabbitmq.client.amqp.Management.ExchangeType.FANOUT;
import static com.rabbitmq.client.amqp.Management.OverflowStrategy.REJECT_PUBLISH;
import static com.rabbitmq.client.amqp.Management.QueueType.CLASSIC;
import static com.rabbitmq.client.amqp.Management.QueueType.QUORUM;
import static com.rabbitmq.client.amqp.Management.QueueType.STREAM;
import static com.rabbitmq.client.amqp.impl.Assertions.assertThat;
import static com.rabbitmq.client.amqp.impl.TestConditions.BrokerVersion.RABBITMQ_4_0_3;
import static com.rabbitmq.client.amqp.impl.TestConditions.BrokerVersion.RABBITMQ_4_2_0;
import static com.rabbitmq.client.amqp.impl.TestConditions.BrokerVersion.RABBITMQ_4_3_0;
import static com.rabbitmq.client.amqp.impl.TestConditions.BrokerVersion.RABBITMQ_4_4_0;
import static com.rabbitmq.client.amqp.impl.TestUtils.simulateActivity;
import static com.rabbitmq.client.amqp.impl.TestUtils.sync;
import static com.rabbitmq.client.amqp.impl.TestUtils.waitAtMost;
import static com.rabbitmq.client.amqp.impl.TestUtils.waitUntilStable;
import static com.rabbitmq.client.amqp.impl.Utils.threadFactory;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonMap;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.stream.IntStream.range;
import static java.util.stream.Stream.of;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Fail.fail;

import com.rabbitmq.client.amqp.AmqpException;
import com.rabbitmq.client.amqp.AmqpException.AmqpEntityDoesNotExistException;
import com.rabbitmq.client.amqp.AmqpException.AmqpMessageRejectedException;
import com.rabbitmq.client.amqp.AmqpException.AmqpResourceClosedException;
import com.rabbitmq.client.amqp.AmqpException.AmqpResourceInvalidStateException;
import com.rabbitmq.client.amqp.AmqpException.AmqpSecurityException;
import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.client.amqp.ConsumerBuilder;
import com.rabbitmq.client.amqp.Environment;
import com.rabbitmq.client.amqp.Management;
import com.rabbitmq.client.amqp.Message;
import com.rabbitmq.client.amqp.Publisher;
import com.rabbitmq.client.amqp.PublisherBuilder;
import com.rabbitmq.client.amqp.Resource;
import com.rabbitmq.client.amqp.impl.TestConditions.BrokerVersionAtLeast;
import com.rabbitmq.client.amqp.impl.TestUtils.DisabledIfAddressV1Permitted;
import com.rabbitmq.client.amqp.impl.TestUtils.Sync;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@AmqpTestInfrastructure
public class AmqpTest {

  private static final Logger LOGGER = LoggerFactory.getLogger(AmqpTest.class);

  Connection connection;
  Environment environment;
  String name;
  String brokerVersion;

  private static String uuid() {
    return UUID.randomUUID().toString();
  }

  private static Resource.StateListener closedListener(
      Sync sync, java.util.function.Consumer<Resource.Context> callback) {
    return context -> {
      if (context.currentState() == Resource.State.CLOSED) {
        callback.accept(context);
        sync.down();
      }
    };
  }

  private static Publisher.Callback acceptedCallback(Sync sync) {
    return ctx -> {
      if (ctx.status() == Publisher.Status.ACCEPTED) {
        sync.down();
      }
    };
  }

  @BeforeEach
  void init(TestInfo info) {
    this.name = TestUtils.name(info);
  }

  @Test
  void queueInfoTest() {
    Management management = connection.management();
    try {
      management.queue(name).quorum().queue().declare();

      Management.QueueInfo queueInfo = management.queueInfo(name);
      assertThat(queueInfo)
          .hasName(name)
          .is(QUORUM)
          .isDurable()
          .isNotAutoDelete()
          .isNotExclusive()
          .isEmpty()
          .hasNoConsumers()
          .hasArgument("x-queue-type", "quorum");

    } finally {
      management.queueDelete(name);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"foobar", "фообар"})
  void queueDeclareDeletePublishConsume(String subject) {
    try {
      connection.management().queue().name(name).classic().queue().declare();
      Publisher publisher = connection.publisherBuilder().queue(name).build();

      int messageCount = 100;
      Sync confirmSync = sync(messageCount);
      range(0, messageCount)
          .forEach(ignored -> {
            UUID messageId = UUID.randomUUID();
            publisher.publish(
                publisher.message("hello".getBytes(UTF_8)).messageId(messageId).subject(subject),
                acceptedCallback(confirmSync));
          });

      assertThat(confirmSync).completes();

      Management.QueueInfo queueInfo = connection.management().queueInfo(name);
      assertThat(queueInfo).hasName(name).hasNoConsumers().hasMessageCount(messageCount);

      AtomicReference<String> receivedSubject = new AtomicReference<>();
      Sync consumeSync = sync(messageCount);
      com.rabbitmq.client.amqp.Consumer consumer =
          connection
              .consumerBuilder()
              .queue(name)
              .messageHandler((context, message) -> {
                receivedSubject.set(message.subject());
                context.accept();
                consumeSync.down();
              })
              .build();

      assertThat(consumeSync).completes();
      assertThat(receivedSubject).doesNotHaveNullValue().hasValue(subject);

      queueInfo = connection.management().queueInfo(name);
      assertThat(queueInfo).hasConsumerCount(1).isEmpty();

      consumer.close();
      publisher.close();
    } finally {
      connection.management().queueDelete(name);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "foo,false",
    "foo,true",
    "фообар,true",
    "фообар,false",
    "фоо!бар,false",
    "фоо!бар,true",
  })
  void binding(String prefix, boolean addBindingArguments, TestInfo info) {
    String e1 = prefix + "-" + TestUtils.name(info);
    String e2 = prefix + "-" + TestUtils.name(info);
    String q = prefix + "-" + TestUtils.name(info);
    String rk = prefix + "-" + "foo";
    Map<String, Object> bindingArguments =
        addBindingArguments ? singletonMap("foo", prefix + "-bar") : emptyMap();
    Management management = connection.management();
    try {
      management.exchange().name(e1).type(DIRECT).declare();
      management.exchange().name(e2).type(FANOUT).declare();
      management.queue().name(q).type(QUORUM).declare();
      management
          .binding()
          .sourceExchange(e1)
          .destinationExchange(e2)
          .key(rk)
          .arguments(bindingArguments)
          .bind();
      management
          .binding()
          .sourceExchange(e2)
          .destinationQueue(q)
          .arguments(bindingArguments)
          .bind();

      Publisher publisher1 = connection.publisherBuilder().exchange(e1).key(rk).build();
      Publisher publisher2 = connection.publisherBuilder().exchange(e2).build();

      int messageCount = 1;
      Sync confirmSync = sync(messageCount * 2);

      java.util.function.Consumer<Publisher> publish =
          publisher ->
              publisher.publish(
                  publisher.message("hello".getBytes(UTF_8)), acceptedCallback(confirmSync));

      range(0, messageCount).forEach(ignored -> publish.accept(publisher1));
      range(0, messageCount).forEach(ignored -> publish.accept(publisher2));

      assertThat(confirmSync).completes();

      Sync consumeSync = sync(messageCount * 2);
      com.rabbitmq.client.amqp.Consumer consumer =
          connection
              .consumerBuilder()
              .queue(q)
              .messageHandler((context, message) -> {
                context.accept();
                consumeSync.down();
              })
              .build();
      assertThat(consumeSync).completes();
      publisher1.close();
      publisher2.close();
      consumer.close();
    } finally {
      management
          .unbind()
          .sourceExchange(e2)
          .destinationQueue(q)
          .arguments(bindingArguments)
          .unbind();
      management
          .unbind()
          .sourceExchange(e1)
          .destinationExchange(e2)
          .key(rk)
          .arguments(bindingArguments)
          .unbind();
      management.exchangeDelete(e2);
      management.exchangeDelete(e1);
      management.queueDelete(q);
    }
  }

  @Test
  void sameTypeMessagesInQueue() {
    String q = connection.management().queue().exclusive(true).declare().name();
    Publisher publisher = connection.publisherBuilder().queue(q).build();

    Set<byte[]> messageBodies = ConcurrentHashMap.newKeySet(2);
    CountDownLatch consumeLatch = new CountDownLatch(2);
    connection
        .consumerBuilder()
        .queue(q)
        .messageHandler((ctx, message) -> {
          ctx.accept();
          messageBodies.add(message.body());
          consumeLatch.countDown();
        })
        .build();

    publisher.publish(publisher.message("one".getBytes(UTF_8)), ctx -> {});
    publisher.publish(publisher.message("two".getBytes(UTF_8)), ctx -> {});

    assertThat(consumeLatch).completes();
    assertThat(messageBodies).hasSize(2).containsOnly("one".getBytes(UTF_8), "two".getBytes(UTF_8));
  }

  @Test
  void pauseShouldStopMessageArrivalUnpauseShouldResumeIt() {
    String q = connection.management().queue().exclusive(true).declare().name();
    Publisher publisher = connection.publisherBuilder().queue(q).build();
    int messageCount = 100;
    CountDownLatch publishLatch = new CountDownLatch(messageCount);
    Publisher.Callback callback = ctx -> publishLatch.countDown();
    range(0, messageCount).forEach(ignored -> publisher.publish(publisher.message(), callback));

    assertThat(publishLatch).completes();

    int initialCredits = 10;
    Set<com.rabbitmq.client.amqp.Consumer.Context> messageContexts = ConcurrentHashMap.newKeySet();
    com.rabbitmq.client.amqp.Consumer consumer =
        connection
            .consumerBuilder()
            .queue(q)
            .initialCredits(initialCredits)
            .messageHandler((ctx, msg) -> messageContexts.add(ctx))
            .build();

    waitAtMost(() -> messageContexts.size() == initialCredits);

    assertThat(connection.management().queueInfo(q)).hasMessageCount(messageCount - initialCredits);

    assertThat(Cli.queueInfo(q).unackedMessageCount()).isEqualTo(initialCredits);

    consumer.pause();
    new ArrayList<>(messageContexts).forEach(com.rabbitmq.client.amqp.Consumer.Context::accept);

    waitAtMost(() -> Cli.queueInfo(q).unackedMessageCount() == 0);
    waitAtMost(() -> messageContexts.size() == initialCredits);
    consumer.unpause();
    waitAtMost(() -> messageContexts.size() == initialCredits * 2);
    consumer.pause();
    messageContexts.forEach(com.rabbitmq.client.amqp.Consumer.Context::accept);
  }

  @Test
  void publisherShouldThrowWhenExchangeDoesNotExist() {
    String doesNotExist = uuid();
    assertThatThrownBy(() -> connection.publisherBuilder().exchange(doesNotExist).build())
        .isInstanceOf(AmqpEntityDoesNotExistException.class)
        .hasMessageContaining(doesNotExist)
        .satisfies(e -> {
          AmqpException amqpException = (AmqpException) e;
          assertThat(amqpException.errorCondition()).isEqualTo(ExceptionUtils.ERROR_NOT_FOUND);
          assertThat(amqpException.errorDescription()).contains(doesNotExist);
        });
  }

  @Test
  void publisherSendingShouldThrowWhenExchangeHasBeenDeleted() {
    connection.management().exchange(name).type(FANOUT).declare();
    Sync closedSync = sync();
    AtomicReference<Throwable> closedException = new AtomicReference<>();
    Publisher publisher =
        connection
            .publisherBuilder()
            .exchange(name)
            .listeners(closedListener(closedSync, ctx -> closedException.set(ctx.failureCause())))
            .build();
    try {
      String q = connection.management().queue().exclusive(true).declare().name();
      connection.management().binding().sourceExchange(name).destinationQueue(q).bind();
      Sync sync = sync();
      publisher.publish(publisher.message(), acceptedCallback(sync));
      assertThat(sync).completes();
    } finally {
      connection.management().exchangeDelete(name);
    }
    AtomicReference<Exception> exception = new AtomicReference<>();
    waitAtMost(() -> {
      try {
        publisher.publish(publisher.message(), ctx -> {});
        return false;
      } catch (AmqpEntityDoesNotExistException e) {
        exception.set(e);
        return true;
      }
    });
    assertThat(closedSync).completes();
    of(exception.get(), closedException.get())
        .forEach(e ->
            assertThat(e)
                .isInstanceOf(AmqpEntityDoesNotExistException.class)
                .hasMessageContaining(name)
                .hasMessageContaining(ExceptionUtils.ERROR_NOT_FOUND)
                .extracting(t -> ((AmqpException) t).errorCondition())
                .isEqualTo(ExceptionUtils.ERROR_NOT_FOUND));
  }

  @Test
  @DisabledIfAddressV1Permitted
  void publisherShouldThrowWhenQueueDoesNotExist() {
    String doesNotExist = uuid();
    assertThatThrownBy(() -> connection.publisherBuilder().queue(doesNotExist).build())
        .isInstanceOf(AmqpEntityDoesNotExistException.class)
        .hasMessageContaining(doesNotExist);
  }

  @Test
  void publisherSendingShouldThrowWhenQueueHasBeenDeleted() {
    connection.management().queue(name).declare();
    Sync closedSync = sync();
    AtomicReference<Throwable> closedException = new AtomicReference<>();
    Publisher publisher =
        connection
            .publisherBuilder()
            .queue(name)
            .listeners(closedListener(closedSync, ctx -> closedException.set(ctx.failureCause())))
            .build();
    try {
      Sync sync = sync();
      publisher.publish(publisher.message(), acceptedCallback(sync));
      assertThat(sync).completes();
    } finally {
      connection.management().queueDelete(name);
    }
    AtomicReference<Exception> exception = new AtomicReference<>();
    waitAtMost(() -> {
      try {
        publisher.publish(publisher.message(), ctx -> {});
        return false;
      } catch (AmqpEntityDoesNotExistException | AmqpResourceInvalidStateException e) {
        exception.set(e);
        return true;
      }
    });
    assertThat(closedSync).completes();

    assertThat(exception.get())
        .isInstanceOfAny(
            AmqpEntityDoesNotExistException.class, AmqpEntityDoesNotExistException.class);

    assertThat(closedException.get())
        .isInstanceOf(AmqpEntityDoesNotExistException.class)
        .hasMessageContaining(ExceptionUtils.ERROR_RESOURCE_DELETED);
  }

  @Test
  @BrokerVersionAtLeast(RABBITMQ_4_0_3)
  void publisherSendingShouldThrowWhenPublishingToNonExistingExchangeWithToProperty() {
    String doesNotExist = uuid();
    connection.management().queue(name).exclusive(true).declare();
    Publisher publisher = connection.publisherBuilder().build();
    Sync consumedSync = sync();
    connection
        .consumerBuilder()
        .queue(name)
        .messageHandler((ctx, msg) -> {
          ctx.accept();
          consumedSync.down();
        })
        .build();
    Sync acceptedSync = sync();
    publisher.publish(
        publisher.message().toAddress().queue(name).message(), ctx -> acceptedSync.down());
    assertThat(acceptedSync).completes();
    assertThat(consumedSync).completes();

    acceptedSync.reset();
    consumedSync.reset();

    Sync rejectedSync = sync();
    publisher.publish(
        publisher.message().toAddress().exchange(doesNotExist).message(),
        ctx -> rejectedSync.down());
    assertThat(rejectedSync).completes();

    assertThat(consumedSync).hasNotCompleted();
    publisher.publish(
        publisher.message().toAddress().queue(name).message(), ctx -> acceptedSync.down());
    assertThat(acceptedSync).completes();
    assertThat(consumedSync).completes();
  }

  @Test
  @DisabledIfAddressV1Permitted
  void consumerShouldThrowWhenQueueDoesNotExist() {
    String doesNotExist = uuid();
    assertThatThrownBy(() ->
            connection
                .consumerBuilder()
                .queue(doesNotExist)
                .messageHandler((ctx, msg) -> {})
                .build())
        .isInstanceOf(AmqpEntityDoesNotExistException.class)
        .hasMessageContaining(doesNotExist);
  }

  @Test
  void consumerShouldThrowWhenExclusiveQueueBelongsToAnotherConnection() {
    connection.management().queue(name).exclusive(true).declare();
    try (Connection otherConnection = environment.connectionBuilder().build()) {
      assertThatThrownBy(() ->
              otherConnection
                  .consumerBuilder()
                  .queue(name)
                  .messageHandler((ctx, msg) -> {})
                  .build())
          .isInstanceOfSatisfying(
              AmqpResourceClosedException.class,
              e -> {
                assertThat(e.errorCondition()).isEqualTo("amqp:resource-locked");
                assertThat(e.errorDescription()).contains(name);
              });
    }
  }

  @Test
  void consumerShouldGetClosedWhenQueueIsDeleted() {
    connection.management().queue(name).exclusive(true).declare();
    Sync consumeSync = sync();
    Sync closedSync = sync();
    AtomicReference<Throwable> exception = new AtomicReference<>();
    connection
        .consumerBuilder()
        .queue(name)
        .messageHandler((ctx, msg) -> {
          ctx.accept();
          consumeSync.down();
        })
        .listeners(context -> {
          if (context.currentState() == Resource.State.CLOSED) {
            exception.set(context.failureCause());
            closedSync.down();
          }
        })
        .build();
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    publisher.publish(publisher.message(), ctx -> {});
    assertThat(consumeSync).completes();
    connection.management().queueDelete(name);
    assertThat(closedSync).completes();
    assertThat(exception.get())
        .isInstanceOf(AmqpEntityDoesNotExistException.class)
        .hasMessageContaining(ExceptionUtils.ERROR_RESOURCE_DELETED);
  }

  @Test
  void consumerPauseThenClose() {
    connection.management().queue(name).exclusive(true).declare();
    int messageCount = 100;
    int initialCredits = messageCount / 10;
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Sync publishSync = sync(messageCount);
    range(0, messageCount)
        .forEach(ignored -> publisher.publish(publisher.message(), ctx -> publishSync.down()));
    assertThat(publishSync).completes();

    AtomicInteger receivedCount = new AtomicInteger(0);
    Set<com.rabbitmq.client.amqp.Consumer.Context> unsettledMessages =
        ConcurrentHashMap.newKeySet();
    com.rabbitmq.client.amqp.Consumer consumer =
        connection
            .consumerBuilder()
            .queue(name)
            .initialCredits(messageCount / 10)
            .messageHandler((ctx, msg) -> {
              if (receivedCount.incrementAndGet() <= initialCredits) {
                ctx.accept();
              } else {
                unsettledMessages.add(ctx);
              }
            })
            .build();

    int unsettledMessageCount = waitUntilStable(unsettledMessages::size);
    assertThat(unsettledMessageCount).isNotZero();
    consumer.pause();
    int receivedCountAfterPausing = receivedCount.get();
    unsettledMessages.forEach(com.rabbitmq.client.amqp.Consumer.Context::accept);
    consumer.close();
    assertThat(receivedCount).hasValue(receivedCountAfterPausing);
    assertThat(connection.management().queueInfo(name))
        .hasMessageCount(messageCount - receivedCount.get());
  }

  @Test
  void consumerGracefulShutdownExample() {
    connection.management().queue(name).exclusive(true).declare();
    int messageCount = 1000;
    int initialCredits = messageCount / 10;
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Sync publishSync = sync(messageCount);
    range(0, messageCount)
        .forEach(ignored -> publisher.publish(publisher.message(), ctx -> publishSync.down()));
    assertThat(publishSync).completes();

    AtomicInteger receivedCount = new AtomicInteger(0);
    Random random = new Random();
    com.rabbitmq.client.amqp.Consumer consumer =
        connection
            .consumerBuilder()
            .queue(name)
            .initialCredits(initialCredits)
            .messageHandler((ctx, msg) -> {
              receivedCount.incrementAndGet();
              int processTime = random.nextInt(10) + 1;
              TestUtils.simulateActivity(processTime);
              ctx.accept();
            })
            .build();

    waitAtMost(() -> receivedCount.get() > initialCredits * 2);
    consumer.pause();
    waitAtMost(() -> consumer.unsettledMessageCount() == 0);
    consumer.close();
    assertThat(connection.management().queueInfo(name))
        .hasMessageCount(messageCount - receivedCount.get());
  }

  @Test
  void consumerUnsettledMessagesGoBackToQueueAfterClosing() {
    connection.management().queue(name).exclusive(true).declare();
    int messageCount = 100;
    int initialCredits = messageCount / 10;
    int settledCount = initialCredits * 2;
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Sync publishSync = sync(messageCount);
    range(0, messageCount)
        .forEach(ignored -> publisher.publish(publisher.message(), ctx -> publishSync.down()));
    assertThat(publishSync).completes();

    AtomicInteger receivedCount = new AtomicInteger(0);
    com.rabbitmq.client.amqp.Consumer consumer =
        connection
            .consumerBuilder()
            .queue(name)
            .initialCredits(initialCredits)
            .messageHandler((ctx, msg) -> {
              receivedCount.incrementAndGet();
              if (receivedCount.get() <= settledCount) {
                ctx.accept();
              }
            })
            .build();

    waitAtMost(() -> receivedCount.get() > settledCount);
    consumer.close();
    assertThat(connection.management().queueInfo(name))
        .hasMessageCount(messageCount - settledCount);
  }

  @Test
  void consumerWithHigherPriorityShouldGetMessagesFirst() {
    int messageCount = 100;
    connection.management().queue(name).exclusive(true).declare();
    AtomicInteger lowCount = new AtomicInteger(0);
    AtomicInteger highCount = new AtomicInteger(0);
    Sync consumeSync = sync(messageCount);
    com.rabbitmq.client.amqp.Consumer lowPriorityConsumer =
        connection
            .consumerBuilder()
            .queue(name)
            .priority(1)
            .messageHandler((ctx, msg) -> {
              ctx.accept();
              lowCount.incrementAndGet();
              consumeSync.down();
            })
            .build();

    com.rabbitmq.client.amqp.Consumer highPriorityConsumer =
        connection
            .consumerBuilder()
            .queue(name)
            .priority(5)
            .messageHandler((ctx, msg) -> {
              ctx.accept();
              highCount.incrementAndGet();
              consumeSync.down();
            })
            .build();

    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Runnable publish =
        () ->
            IntStream.range(0, messageCount)
                .forEach(ignored -> publisher.publish(publisher.message(), ctx -> {}));

    publish.run();

    assertThat(consumeSync).completes();
    assertThat(lowCount).hasValue(0);
    assertThat(highCount).hasValue(messageCount);

    highPriorityConsumer.close();

    consumeSync.reset(messageCount);
    publish.run();
    assertThat(consumeSync).completes();
    assertThat(lowCount).hasValue(messageCount);
    assertThat(highCount).hasValue(messageCount);

    lowPriorityConsumer.close();
  }

  @Test
  void singleActiveConsumerOnQuorumQueue() {
    int messageCount = 100;
    connection.management().queue(name).quorum().queue().singleActiveConsumer(true).declare();
    try {
      Connection c1 = environment.connectionBuilder().build();
      Connection c2 = environment.connectionBuilder().build();
      Connection c3 = environment.connectionBuilder().build();

      AtomicInteger count1 = new AtomicInteger(0);
      AtomicInteger count2 = new AtomicInteger(0);
      AtomicInteger count3 = new AtomicInteger(0);

      Sync consumeSync = sync(messageCount);
      BiFunction<Connection, AtomicInteger, Consumer> createConsumer =
          (c, count) ->
              c.consumerBuilder()
                  .queue(name)
                  .messageHandler((ctx, msg) -> {
                    ctx.accept();
                    count.incrementAndGet();
                    consumeSync.down();
                  })
                  .build();
      Consumer consumer1 = createConsumer.apply(c1, count1);
      Consumer consumer2 = createConsumer.apply(c2, count2);
      Consumer consumer3 = createConsumer.apply(c3, count3);

      Publisher publisher = connection.publisherBuilder().queue(name).build();
      range(0, messageCount).forEach(ignored -> publisher.publish(publisher.message(), ctx -> {}));

      assertThat(consumeSync).completes();
      assertThat(count1).hasValue(messageCount);
      assertThat(count2).hasValue(0);
      assertThat(count3).hasValue(0);

      consumer1.close();
      c1.close();

      consumeSync.reset(messageCount);
      range(0, messageCount).forEach(ignored -> publisher.publish(publisher.message(), ctx -> {}));

      assertThat(consumeSync).completes();
      assertThat(count2.get() + count3.get()).isEqualTo(messageCount);

      consumer2.close();
      consumer3.close();
      publisher.close();
      c2.close();
      c3.close();
    } finally {
      connection.management().queueDelete(name);
    }
  }

  @Test
  void redeclareQueueWithDifferentArguments() {
    Management management = connection.management();
    management.queue(name).type(CLASSIC).declare();
    try {
      management.queue(name).type(QUORUM).declare();
      fail("Declaring an existing queue with different arguments should trigger an exception");
    } catch (AmqpException e) {
      // OK
    } finally {
      management.queueDelete(name);
    }
  }

  @Test
  void redeclareExchangesWithDifferentArguments() {
    Management management = connection.management();
    management.exchange(name).type(DIRECT).declare();
    try {
      management.exchange(name).type(FANOUT).declare();
      fail("Declaring an existing exchange with different arguments should trigger an exception");
    } catch (AmqpException e) {
      assertThat(e).hasMessageContaining("409");
      // OK
    } finally {
      management.exchangeDelete(name);
    }
  }

  @Test
  void declareInternalExchange() {
    Management management = connection.management();
    String source = name + "-source";
    String q = name + "-queue";
    try {
      management.exchange(name).type(FANOUT).internal(true).declare();
      // redeclaring with the same flag is idempotent
      management.exchange(name).type(FANOUT).internal(true).declare();
      assertThatThrownBy(() -> management.exchange(name).type(FANOUT).declare())
          .isInstanceOf(AmqpException.class)
          .hasMessageContaining("409");

      management.exchange(source).type(FANOUT).declare();
      management.queue(q).declare();
      management.binding().sourceExchange(source).destinationExchange(name).bind();
      management.binding().sourceExchange(name).destinationQueue(q).bind();

      assertThatThrownBy(() -> connection.publisherBuilder().exchange(name).build())
          .isInstanceOf(AmqpSecurityException.class)
          .hasMessageContaining("internal");

      try (Publisher publisher = connection.publisherBuilder().exchange(source).build()) {
        Sync confirmSync = sync();
        publisher.publish(publisher.message(), acceptedCallback(confirmSync));
        assertThat(confirmSync).completes();
        waitAtMost(() -> management.queueInfo(q).messageCount() == 1);
      }
    } finally {
      management.queueDelete(q);
      management.exchangeDelete(source);
      management.exchangeDelete(name);
    }
  }

  @Test
  void declareQueueWithUnsupportedArgument() {
    Management management = connection.management();
    List<java.util.function.Consumer<Management>> operations =
        List.of(
            m -> m.queue(name).type(CLASSIC).argument("x-max-age", "1000s").declare(),
            m -> m.queue(name).type(QUORUM).argument("x-max-age", "1000s").declare(),
            m -> m.queue(name).type(STREAM).deadLetterRoutingKey("not-supported").declare());
    operations.forEach(operation -> {
      try {
        operation.accept(management);
        fail("Creating a queue with unsupported arguments should trigger an exception");
      } catch (AmqpException e) {
        assertThat(e).hasMessageContaining("409");
      }
    });
  }

  @Test
  void publishedMessageShouldBeRejectedWhenQueueLimitIsReached(TestInfo info) {
    Management management = connection.management();
    String q = TestUtils.name(info);
    int maxLength = 10;
    try {
      management.queue(q).maxLength(maxLength).overflowStrategy(REJECT_PUBLISH).declare();
      CountDownLatch rejectedLatch = new CountDownLatch(1);
      AtomicReference<Throwable> exception = new AtomicReference<>();
      Publisher.Callback callback =
          context -> {
            if (context.status() == Publisher.Status.REJECTED) {
              exception.set(context.failureCause());
              rejectedLatch.countDown();
            }
          };
      Publisher publisher = connection.publisherBuilder().queue(q).build();
      IntStream.range(0, maxLength + 1)
          .forEach(ignored -> publisher.publish(publisher.message(), callback));
      assertThat(rejectedLatch).completes();
      if (TestUtils.atLeastVersion("4.3.0", this.brokerVersion)) {
        assertThat(exception.get())
            .isNotNull()
            .isInstanceOf(AmqpMessageRejectedException.class)
            .hasMessageContaining(q)
            .hasMessageContaining("exceeded")
            .hasMessageContaining("length")
            .satisfies(e -> {
              AmqpException amqpException = (AmqpException) e;
              assertThat(amqpException.errorCondition()).isEqualTo("amqp:resource-limit-exceeded");
              assertThat(amqpException.errorDescription()).contains(q);
            });
      }
    } finally {
      management.queueDelete(q);
    }
  }

  @Test
  void queuePurgeShouldRemoveAllMessages(TestInfo info) {
    Management management = connection.management();
    String q = TestUtils.name(info);
    management.queue(q).exclusive(true).declare();
    int messageCount = 100;
    Sync publishSync = sync(messageCount);
    Publisher.Callback callback =
        context -> {
          if (context.status() == Publisher.Status.ACCEPTED) {
            publishSync.down();
          }
        };
    Publisher publisher = connection.publisherBuilder().queue(q).build();
    IntStream.range(0, messageCount)
        .forEach(ignored -> publisher.publish(publisher.message(), callback));
    assertThat(publishSync).completes();
    assertThat(management.queueInfo(q)).hasMessageCount(messageCount);
    Management.PurgeStatus purgeStatus = management.queuePurge(q);
    assertThat(purgeStatus.messageCount()).isEqualTo(messageCount);
    assertThat(management.queueInfo(q)).isEmpty();
  }

  @Test
  void queuePurgeOnNonExistingQueueShouldThrowException(TestInfo info) {
    String q = TestUtils.name(info);
    assertThatThrownBy(() -> connection.management().queuePurge(q))
        .isInstanceOf(AmqpEntityDoesNotExistException.class)
        .hasMessageContaining(q);
  }

  @Test
  void types(TestInfo info) {
    Management management = connection.management();
    String q = TestUtils.name(info);
    management.queue(q).exclusive(true).declare();
    Sync publishSync = sync();
    Publisher.Callback callback =
        context -> {
          if (context.status() == Publisher.Status.ACCEPTED) {
            publishSync.down();
          }
        };
    float fValue = TestUtils.randomFloat();
    double dValue = TestUtils.randomDouble();
    Publisher publisher = connection.publisherBuilder().queue(q).build();
    publisher.publish(
        publisher
            .message()
            .property("key1", -1L)
            .property("float", fValue)
            .property("fMin", Float.MIN_VALUE)
            .property("fMax", Float.MAX_VALUE)
            .property("fNegInf", Float.NEGATIVE_INFINITY)
            .property("fPosInf", Float.POSITIVE_INFINITY)
            .property("double", dValue)
            .property("dMin", Double.MIN_VALUE)
            .property("dMax", Double.MAX_VALUE)
            .property("dNegInf", Double.NEGATIVE_INFINITY)
            .property("dPosInf", Double.POSITIVE_INFINITY),
        callback);
    assertThat(publishSync).completes();
    AtomicReference<Message> message = new AtomicReference<>();
    Sync consumeSync = sync();
    connection
        .consumerBuilder()
        .queue(q)
        .messageHandler((ctx, msg) -> {
          message.set(msg);
          ctx.accept();
          consumeSync.down();
        })
        .build();
    assertThat(consumeSync).completes();
    assertThat(message.get())
        .hasProperty("key1", -1L)
        .hasProperty("float", fValue)
        .hasProperty("fMin", Float.MIN_VALUE)
        .hasProperty("fMax", Float.MAX_VALUE)
        .hasProperty("fNegInf", Float.NEGATIVE_INFINITY)
        .hasProperty("fPosInf", Float.POSITIVE_INFINITY)
        .hasProperty("double", dValue)
        .hasProperty("dMin", Double.MIN_VALUE)
        .hasProperty("dMax", Double.MAX_VALUE)
        .hasProperty("dNegInf", Double.NEGATIVE_INFINITY)
        .hasProperty("dPosInf", Double.POSITIVE_INFINITY);
  }

  @Test
  void messagesAreDispatchedToEnvironmentConnectionExecutorService() {
    String envPrefix = "env-";
    String connPrefix = "conn-";
    ExecutorService envExecutor = newSingleThreadExecutor(threadFactory(envPrefix));
    ExecutorService connExecutor = newSingleThreadExecutor(threadFactory(connPrefix));
    Environment env = TestUtils.environmentBuilder().dispatchingExecutor(envExecutor).build();
    try {
      BiConsumer<Connection, String> operation =
          (c, prefix) -> {
            String q = c.management().queue().exclusive(true).declare().name();
            Publisher p = c.publisherBuilder().queue(q).build();
            p.publish(p.message(), ctx -> {});
            waitAtMost(() -> c.management().queueInfo(q).messageCount() == 1);
            Sync sync = sync();
            AtomicReference<String> threadName = new AtomicReference<>();
            c.consumerBuilder()
                .queue(q)
                .messageHandler((ctx, msg) -> {
                  ctx.accept();
                  threadName.set(Thread.currentThread().getName());
                  sync.down();
                })
                .build();
            assertThat(sync).completes();
            assertThat(threadName.get()).startsWith(prefix);
          };

      Connection c1 = env.connectionBuilder().build();
      Connection c2 = env.connectionBuilder().dispatchingExecutor(connExecutor).build();

      operation.accept(c1, envPrefix);
      operation.accept(c2, connPrefix);
    } finally {
      env.close();
      envExecutor.shutdown();
      connExecutor.shutdown();
    }
  }

  @Test
  void messageAnnotationsSupportListMapArray() {
    String q = connection.management().queue().exclusive(true).declare().name();
    Publisher publisher = connection.publisherBuilder().queue(q).build();

    Message message =
        publisher
            .message()
            .annotation(
                "x-list",
                List.of("1", "2", 3, List.of("1"), Map.of("k1", "v1"), new String[] {"1"}))
            .annotation(
                "x-map",
                Map.of(
                    "k1",
                    "v1",
                    "k2",
                    List.of("v2"),
                    "k3",
                    Map.of("k1", "v1"),
                    "k4",
                    new String[] {"1"}))
            .annotation("x-arrayString", new String[] {"1", "2", "3"})
            .annotation("x-arrayInteger", new Integer[] {1, 2, 3})
            .annotation("x-arrayInt", new Integer[] {4, 5, 6});

    publisher.publish(message, ctx -> {});
    Sync consumeSync = sync();
    AtomicReference<Message> inMessage = new AtomicReference<>();
    connection
        .consumerBuilder()
        .queue(q)
        .messageHandler((context, m) -> {
          inMessage.set(m);
          context.accept();
          consumeSync.down();
        })
        .build();

    assertThat(consumeSync).completes();
    Message m = inMessage.get();
    List<?> list = (List<?>) m.annotation("x-list");
    assertThat(list.get(0)).isEqualTo("1");
    assertThat(list.get(1)).isEqualTo("2");
    assertThat(list.get(2)).isEqualTo(3);
    assertThat(list.get(3)).isEqualTo(List.of("1"));
    assertThat(list.get(4)).isEqualTo(Map.of("k1", "v1"));
    assertThat(list.get(5)).isEqualTo(new String[] {"1"});

    Map<?, ?> map = (Map<?, ?>) m.annotation("x-map");
    assertThat(map.get("k1")).isEqualTo("v1");
    assertThat(map.get("k2")).isEqualTo(List.of("v2"));
    assertThat(map.get("k3")).isEqualTo(Map.of("k1", "v1"));
    assertThat(map.get("k4")).isEqualTo(new String[] {"1"});

    Object[] arrayString = (Object[]) m.annotation("x-arrayString");
    assertThat(arrayString).containsExactly("1", "2", "3");

    int[] ints = (int[]) m.annotation("x-arrayInteger");
    assertThat(ints).containsExactly(1, 2, 3);
    ints = (int[]) m.annotation("x-arrayInt");
    assertThat(ints).containsExactly(4, 5, 6);
  }

  @ParameterizedTest
  @CsvSource({
    "CLASSIC,true",
    "CLASSIC,false",
    "QUORUM,true",
    "QUORUM,false",
    "STREAM,true",
    "STREAM,false"
  })
  @BrokerVersionAtLeast(RABBITMQ_4_2_0)
  void explicitDurabilityShouldBeEnforced(Management.QueueType type, boolean durable) {
    try {
      connection.management().queue(this.name).type(type).declare();
      Publisher p = connection.publisherBuilder().queue(this.name).build();
      p.publish(p.message().durable(durable), ctx -> {});

      Sync consumeSync = sync();
      AtomicReference<Message> messageRef = new AtomicReference<>();
      ConsumerBuilder builder =
          connection
              .consumerBuilder()
              .queue(this.name)
              .messageHandler((context, message) -> {
                messageRef.set(message);
                context.accept();
                consumeSync.down();
              });
      if (type == STREAM) {
        builder.stream().offset(ConsumerBuilder.StreamOffsetSpecification.FIRST);
      }
      builder.build();
      assertThat(consumeSync).completes();
      Message message = messageRef.get();
      assertThat(message).isDurable(durable);
    } finally {
      connection.management().queueDelete(this.name);
    }
  }

  @Test
  @BrokerVersionAtLeast(RABBITMQ_4_3_0)
  void timedOutMessageMessageShouldBeRedeliveredOnceAcceptedWithConsumerTimeoutEnabled() {
    Duration timeout = Duration.ofSeconds(1);
    try {
      connection.management().queue(name).quorum().consumerTimeout(timeout).queue().declare();
      int messageCount = 10;
      Publisher publisher = connection.publisherBuilder().queue(name).build();
      Sync publishSync = sync(messageCount);
      range(0, messageCount)
          .forEach(
              i -> publisher.publish(publisher.message().messageId(i), ctx -> publishSync.down()));
      assertThat(publishSync).completes();

      AtomicBoolean oneTimedOut = new AtomicBoolean(false);

      Sync consumeSync = sync(messageCount + 1);
      AmqpConsumer consumer =
          (AmqpConsumer)
              connection
                  .consumerBuilder()
                  .queue(name)
                  .messageHandler((ctx, msg) -> {
                    if (oneTimedOut.compareAndSet(false, true)) {
                      new Thread(
                              () -> {
                                simulateActivity(timeout.plus(Duration.ofSeconds(1)));
                                ctx.accept();
                              })
                          .start();
                    } else {
                      ctx.accept();
                    }
                    consumeSync.down();
                  })
                  .build();

      assertThat(consumeSync).completes();

      consumer.close();
      waitAtMost(() -> connection.management().queueInfo(name).messageCount() == 0);
      assertThat(connection.management().queueInfo(name)).isEmpty();
    } finally {
      connection.management().queueDelete(this.name);
    }
  }

  @ParameterizedTest
  @EnumSource(Management.QueueType.class)
  void durableByDefault(Management.QueueType type) {
    try {
      connection.management().queue(this.name).type(type).declare();
      Publisher p = connection.publisherBuilder().queue(this.name).build();
      p.publish(p.message(), ctx -> {});

      Sync consumeSync = sync();
      AtomicReference<Message> messageRef = new AtomicReference<>();
      ConsumerBuilder builder =
          connection
              .consumerBuilder()
              .queue(this.name)
              .messageHandler((context, message) -> {
                messageRef.set(message);
                context.accept();
                consumeSync.down();
              });
      if (type == STREAM) {
        builder.stream().offset(ConsumerBuilder.StreamOffsetSpecification.FIRST);
      }
      builder.build();
      assertThat(consumeSync).completes();
      Message message = messageRef.get();
      assertThat(message).isDurable(true);
    } finally {
      connection.management().queueDelete(this.name);
    }
  }

  @Test
  void consumerPreSettled() {
    connection.management().queue(name).exclusive(true).declare();
    int messageCount = 100;
    int initialCredits = messageCount / 10;
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Sync publishSync = sync(messageCount);
    range(0, messageCount)
        .forEach(ignored -> publisher.publish(publisher.message(), ctx -> publishSync.down()));
    assertThat(publishSync).completes();

    AtomicReference<Exception> exception = new AtomicReference<>();
    Sync consumeSync = sync(messageCount);
    AmqpConsumer consumer =
        (AmqpConsumer)
            connection
                .consumerBuilder()
                .queue(name)
                .initialCredits(initialCredits)
                .preSettled()
                .messageHandler((ctx, msg) -> {
                  if (exception.get() == null) {
                    try {
                      ctx.accept();
                    } catch (Exception e) {
                      exception.set(e);
                    }
                  }
                  consumeSync.down();
                })
                .build();

    assertThat(consumeSync).completes();
    assertThat(exception)
        .doesNotHaveNullValue()
        .hasValueMatching(e -> e instanceof UnsupportedOperationException);

    waitAtMost(() -> !consumer.protonHasUnsettled());
    assertThat(consumer.unsettledMessageCount()).isZero();

    consumer.close();
    assertThat(connection.management().queueInfo(name)).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void publisherPreSettled(boolean anonymous) {
    connection.management().queue(name).exclusive(true).declare();
    int messageCount = 100;
    PublisherBuilder builder = connection.publisherBuilder().preSettled();
    Publisher publisher = anonymous ? builder.build() : builder.queue(name).build();
    Function<Integer, Message> messageFactory =
        i -> {
          Message message = publisher.message(String.valueOf(i).getBytes(UTF_8));
          return anonymous ? message.toAddress().queue(name).message() : message;
        };
    AtomicInteger callbackCount = new AtomicInteger();
    range(0, messageCount)
        .forEach(i ->
            publisher.publish(
                messageFactory.apply(i),
                i % 2 == 0 ? null : ctx -> callbackCount.incrementAndGet()));

    Set<String> received = ConcurrentHashMap.newKeySet();
    Sync consumeSync = sync(messageCount);
    connection
        .consumerBuilder()
        .queue(name)
        .messageHandler((ctx, msg) -> {
          received.add(new String(msg.body(), UTF_8));
          ctx.accept();
          consumeSync.down();
        })
        .build();
    assertThat(consumeSync).completes();
    assertThat(received).hasSize(messageCount);
    assertThat(callbackCount).hasValue(0);
  }

  @Test
  void preSettledAnonymousPublisherShouldBeClosedWhenTargetExchangeDoesNotExist() {
    AtomicReference<Throwable> closeCause = new AtomicReference<>();
    Sync closedSync = sync();
    Publisher publisher =
        connection
            .publisherBuilder()
            .preSettled()
            .listeners(ctx -> {
              if (ctx.currentState() == Resource.State.CLOSED) {
                closeCause.set(ctx.failureCause());
                closedSync.down();
              }
            })
            .build();
    Message message = publisher.message().toAddress().exchange(name).message();
    publisher.publish(message, null);
    // the broker detaches the link, the publisher is closed without another publish call
    assertThat(closedSync).completes();
    assertThat(closeCause.get())
        .isInstanceOf(AmqpEntityDoesNotExistException.class)
        .extracting(t -> ((AmqpException) t).errorCondition())
        .isEqualTo(ExceptionUtils.ERROR_NOT_FOUND);
    assertThatThrownBy(() -> publisher.publish(message, null))
        .isInstanceOf(AmqpEntityDoesNotExistException.class);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void exceptionInMessageHandlerShouldSettleMessage(boolean preSettled) {
    connection.management().queue(name).exclusive(true).declare();
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Sync publishSync = sync();
    publisher.publish(publisher.message(), ctx -> publishSync.down());
    assertThat(publishSync).completes();

    Sync consumeSync = sync();
    ConsumerBuilder builder = connection.consumerBuilder();
    if (preSettled) {
      builder.preSettled();
    }
    AmqpConsumer consumer =
        (AmqpConsumer)
            builder
                .queue(name)
                .messageHandler((ctx, msg) -> {
                  consumeSync.down();
                  throw new RuntimeException("simulated exception in message handler");
                })
                .build();

    assertThat(consumeSync).completes();
    waitAtMost(() -> !consumer.protonHasUnsettled());
    assertThat(consumer.unsettledMessageCount()).isZero();
    consumer.close();
    assertThat(connection.management().queueInfo(name)).isEmpty();
  }

  @Test
  void consumptionBacklogShouldNotDeadlockSending() {
    connection.management().queue(this.name).type(QUORUM).declare();
    String qname =
        connection
            .management()
            .queue("")
            .type(CLASSIC)
            .exclusive(true)
            .autoDelete(true)
            .declare()
            .name();
    Publisher publisher2 = connection.publisherBuilder().queue(qname).build();

    int messageCount = 10_000;
    AtomicInteger receivedCount = new AtomicInteger();
    connection
        .consumerBuilder()
        .queue(this.name)
        .preSettled()
        .initialCredits(messageCount / 10)
        .messageHandler((ctx, msg) -> {
          receivedCount.incrementAndGet();
          try {
            Thread.sleep(1);
            publisher2.publish(publisher2.message(), publishCtx -> {});
          } catch (Exception e) {
            // OK
          }
        })
        .build();

    Connection publisherConnection = environment.connectionBuilder().build();
    Publisher publisher = publisherConnection.publisherBuilder().queue(this.name).build();
    Runnable publish =
        () -> {
          Sync publishSync = sync(messageCount);
          Publisher.Callback callback = ctx -> publishSync.down();
          IntStream.range(0, messageCount)
              .forEach(ignored -> {
                publisher.publish(publisher.message(), callback);
              });
          assertThat(publishSync).completes();
        };

    publish.run();
    waitAtMost(() -> receivedCount.get() > messageCount / 5);
  }

  @ParameterizedTest
  @EnumSource(
      value = Management.QueueType.class,
      names = {"QUORUM", "CLASSIC"})
  void publishersSharingSessionShouldNotStallWhenSessionWindowReopens(Management.QueueType type) {
    // the session window can be reopened by a flow frame of another link
    int publisherCount = 4;
    int messageCount = 20_000;
    List<String> queues = new ArrayList<>();
    List<Publisher> publishers = new ArrayList<>();
    try {
      for (int i = 0; i < publisherCount; i++) {
        String q = this.name + "-" + i;
        connection.management().queue(q).type(type).declare();
        queues.add(q);
        publishers.add(
            connection.publisherBuilder().queue(q).publishTimeout(Duration.ofSeconds(10)).build());
      }
      byte[] body = new byte[1000];
      Sync confirmSync = sync(messageCount);
      for (int i = 0; i < messageCount; i++) {
        Publisher publisher = publishers.get(i % publisherCount);
        publisher.publish(publisher.message(body), acceptedCallback(confirmSync));
      }
      assertThat(confirmSync).completes();
    } finally {
      publishers.forEach(Publisher::close);
      queues.forEach(q -> connection.management().queueDelete(q));
    }
  }

  @Test
  void batchAcceptShouldAcceptAllMessages() {
    connection.management().queue(name).exclusive(true).declare();
    int messageCount = 100;
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Sync publishSync = sync(messageCount);
    range(0, messageCount)
        .forEach(ignored -> publisher.publish(publisher.message(), ctx -> publishSync.down()));
    assertThat(publishSync).completes();
    publisher.close();

    int batchSize = 10;
    Sync consumeSync = sync(messageCount);
    connection
        .consumerBuilder()
        .queue(name)
        .messageHandler(
            new Consumer.MessageHandler() {
              Consumer.BatchContext batch;

              @Override
              public void handle(Consumer.Context context, Message message) {
                if (batch == null) {
                  batch = context.batch(batchSize);
                }
                batch.add(context);
                if (batch.size() == batchSize) {
                  batch.accept();
                  batch = null;
                }
                consumeSync.down();
              }
            })
        .build();

    assertThat(consumeSync).completes();
    waitAtMost(() -> connection.management().queueInfo(name).messageCount() == 0);
  }

  @Test
  void batchDiscardShouldDiscardAllMessages() {
    connection.management().queue(name).exclusive(true).declare();
    int messageCount = 100;
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Sync publishSync = sync(messageCount);
    range(0, messageCount)
        .forEach(ignored -> publisher.publish(publisher.message(), ctx -> publishSync.down()));
    assertThat(publishSync).completes();
    publisher.close();

    int batchSize = 10;
    Sync consumeSync = sync(messageCount);
    connection
        .consumerBuilder()
        .queue(name)
        .messageHandler(
            new Consumer.MessageHandler() {
              Consumer.BatchContext batch;

              @Override
              public void handle(Consumer.Context context, Message message) {
                if (batch == null) {
                  batch = context.batch(batchSize);
                }
                batch.add(context);
                if (batch.size() == batchSize) {
                  batch.discard();
                  batch = null;
                }
                consumeSync.down();
              }
            })
        .build();

    assertThat(consumeSync).completes();
    waitAtMost(() -> connection.management().queueInfo(name).messageCount() == 0);
  }

  @Test
  void batchRequeueShouldRequeueAllMessages() {
    connection.management().queue(name).exclusive(true).declare();
    int messageCount = 20;
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Sync publishSync = sync(messageCount);
    range(0, messageCount)
        .forEach(ignored -> publisher.publish(publisher.message(), ctx -> publishSync.down()));
    assertThat(publishSync).completes();
    publisher.close();

    int batchSize = 10;
    AtomicInteger deliveryRound = new AtomicInteger(0);
    Sync consumeSync = sync(messageCount * 2);
    connection
        .consumerBuilder()
        .queue(name)
        .messageHandler(
            new Consumer.MessageHandler() {
              Consumer.BatchContext batch;

              @Override
              public void handle(Consumer.Context context, Message message) {
                if (batch == null) {
                  batch = context.batch(batchSize);
                }
                batch.add(context);
                if (batch.size() == batchSize) {
                  if (deliveryRound.getAndIncrement() < 2) {
                    batch.requeue();
                  } else {
                    batch.accept();
                  }
                  batch = null;
                }
                consumeSync.down();
              }
            })
        .build();

    assertThat(consumeSync).completes();
    waitAtMost(() -> connection.management().queueInfo(name).messageCount() == 0);
  }

  @Test
  void batchAcceptWithSomeMessagesDiscardedIndividually() {
    connection.management().queue(name).exclusive(true).declare();
    int messageCount = 100;
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Sync publishSync = sync(messageCount);
    range(0, messageCount)
        .forEach(i ->
            publisher.publish(
                publisher.message().body(String.valueOf(i).getBytes(UTF_8)),
                ctx -> publishSync.down()));
    assertThat(publishSync).completes();
    publisher.close();

    int batchSize = 10;
    AtomicInteger discardedCount = new AtomicInteger(0);
    Sync consumeSync = sync(messageCount);
    connection
        .consumerBuilder()
        .queue(name)
        .messageHandler(
            new Consumer.MessageHandler() {
              Consumer.BatchContext batch;

              @Override
              public void handle(Consumer.Context context, Message message) {
                if (batch == null) {
                  batch = context.batch(batchSize);
                }
                int index = Integer.parseInt(new String(message.body(), UTF_8));
                if (index % 5 == 0) {
                  context.discard();
                  discardedCount.incrementAndGet();
                } else {
                  batch.add(context);
                  if (batch.size() == batchSize) {
                    batch.accept();
                    batch = null;
                  }
                }
                consumeSync.down();
              }
            })
        .build();

    assertThat(consumeSync).completes();
    assertThat(discardedCount).hasValueGreaterThan(0);
    waitAtMost(() -> connection.management().queueInfo(name).messageCount() == 0);
  }

  @Test
  void batchAcceptWithPartialBatchSettlesRemainingMessages() {
    connection.management().queue(name).exclusive(true).declare();
    int messageCount = 25;
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Sync publishSync = sync(messageCount);
    range(0, messageCount)
        .forEach(ignored -> publisher.publish(publisher.message(), ctx -> publishSync.down()));
    assertThat(publishSync).completes();
    publisher.close();

    int batchSize = 10;
    AtomicReference<Consumer.BatchContext> lastBatch = new AtomicReference<>();
    Sync consumeSync = sync(messageCount);
    connection
        .consumerBuilder()
        .queue(name)
        .messageHandler(
            new Consumer.MessageHandler() {
              Consumer.BatchContext batch;

              @Override
              public void handle(Consumer.Context context, Message message) {
                if (batch == null) {
                  batch = context.batch(batchSize);
                }
                batch.add(context);
                if (batch.size() == batchSize) {
                  batch.accept();
                  batch = null;
                }
                lastBatch.set(batch);
                consumeSync.down();
              }
            })
        .build();

    assertThat(consumeSync).completes();
    Consumer.BatchContext remaining = lastBatch.get();
    assertThat(remaining).isNotNull();
    assertThat(remaining.size()).isEqualTo(messageCount % batchSize);
    remaining.accept();
    waitAtMost(() -> connection.management().queueInfo(name).messageCount() == 0);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 5})
  void consumerWithLittleInitialCreditsShouldReceiveAllMessages(int initialCredits) {
    // https://github.com/rabbitmq/rabbitmq-amqp-java-client/issues/358
    connection.management().queue(this.name).type(QUORUM).declare();
    try {
      int messageCount = 5;
      Publisher publisher = connection.publisherBuilder().queue(this.name).build();
      Sync publishSync = sync(messageCount);
      for (int i = 0; i < messageCount; i++) {
        publisher.publish(
            publisher.message().body(("msg-" + i).getBytes()), ctx -> publishSync.down());
      }
      assertThat(publishSync).completes();
      publisher.close();

      Sync consumeSync = sync(messageCount);
      Consumer consumer =
          connection
              .consumerBuilder()
              .queue(this.name)
              .initialCredits(initialCredits)
              .messageHandler((ctx, msg) -> {
                ctx.accept();
                consumeSync.down();
              })
              .build();

      assertThat(consumeSync).completes();
      consumer.close();
    } finally {
      connection.management().queueDelete(this.name);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 5})
  void batchAcceptWithLittleInitialCreditsShouldNotGetStuck(int batchSize) {
    connection.management().queue(this.name).type(QUORUM).declare();
    try {
      int messageCount = 20;
      Publisher publisher = connection.publisherBuilder().queue(this.name).build();
      Sync publishSync = sync(messageCount);
      for (int i = 0; i < messageCount; i++) {
        publisher.publish(publisher.message(), ctx -> publishSync.down());
      }
      assertThat(publishSync).completes();
      publisher.close();

      AtomicReference<Consumer.BatchContext> lastBatch = new AtomicReference<>();
      Sync consumeSync = sync(messageCount);
      Consumer consumer =
          connection
              .consumerBuilder()
              .queue(this.name)
              .initialCredits(batchSize)
              .messageHandler(
                  new Consumer.MessageHandler() {
                    Consumer.BatchContext batch;

                    @Override
                    public void handle(Consumer.Context context, Message message) {
                      if (batch == null) {
                        batch = context.batch(batchSize);
                      }
                      batch.add(context);
                      if (batch.size() == batchSize) {
                        batch.accept();
                        batch = null;
                      }
                      lastBatch.set(batch);
                      consumeSync.down();
                    }
                  })
              .build();

      assertThat(consumeSync).completes();
      Consumer.BatchContext remaining = lastBatch.get();
      if (remaining != null && remaining.size() > 0) {
        remaining.accept();
      }
      waitAtMost(() -> connection.management().queueInfo(this.name).messageCount() == 0);
      consumer.close();
    } finally {
      connection.management().queueDelete(this.name);
    }
  }

  @Test
  void publisherShouldThrowOnMessageSizeExceedsMaximum() {
    connection.management().queue(name).exclusive(true).declare();
    try {
      Publisher publisher = connection.publisherBuilder().queue(name).build();

      // First small message should succeed
      Sync firstConfirmSync = sync();
      byte[] smallMessage = "small".getBytes(UTF_8);
      publisher.publish(
          publisher.message(smallMessage),
          ctx -> {
            if (ctx.status() == Publisher.Status.ACCEPTED) {
              firstConfirmSync.down();
            }
          });
      assertThat(firstConfirmSync).completes();

      // Large message should trigger exception (16777216 is the default max, so use slightly
      // bigger)
      int maxMessageSize = 16777216;
      byte[] largeMessage = new byte[maxMessageSize + 1000];
      java.util.Arrays.fill(largeMessage, (byte) 'A');

      assertThatThrownBy(() -> publisher.publish(publisher.message(largeMessage), ctx -> {}))
          .isInstanceOf(AmqpException.AmqpInvalidMessageException.class)
          .hasMessageContaining("Message size exceeds maximum allowed size");

      // Second small message should succeed (publisher should still be valid)
      Sync secondConfirmSync = sync();
      byte[] anotherSmallMessage = "small2".getBytes(UTF_8);
      publisher.publish(
          publisher.message(anotherSmallMessage),
          ctx -> {
            if (ctx.status() == Publisher.Status.ACCEPTED) {
              secondConfirmSync.down();
            }
          });
      assertThat(secondConfirmSync).completes();

      // Verify queue has exactly 2 messages using the CLI
      assertThat(connection.management().queueInfo(name)).hasMessageCount(2);

      publisher.close();
    } finally {
      connection.management().queueDelete(name);
    }
  }

  @Test
  void asyncMessageAcceptanceWithExecutorService() {
    int messageCount = 10_000;
    int executorThreads = 100;

    connection.management().queue(name).classic().queue().declare();
    Publisher publisher = connection.publisherBuilder().queue(name).build();
    Consumer consumer = null;

    AtomicReference<ExecutorService> executorService = new AtomicReference<>();

    Sync consumeSync = sync(messageCount);
    AtomicInteger received = new AtomicInteger();
    AtomicInteger dispatched = new AtomicInteger();
    AtomicInteger executed = new AtomicInteger();
    AtomicInteger processed = new AtomicInteger();
    AtomicInteger accepted = new AtomicInteger();
    try {
      Sync publishSync = sync(messageCount);
      range(0, messageCount)
          .forEach(ignored ->
              publisher.publish(
                  publisher.message("hello".getBytes(UTF_8)), acceptedCallback(publishSync)));

      assertThat(publishSync).completes();
      publisher.close();
      LOGGER.debug("Published {} messages in queue '{}'", messageCount, name);

      executorService.set(Executors.newFixedThreadPool(executorThreads));
      long[] simulatedLatencies = new long[executorThreads];
      Random random = new Random();
      for (int i = 0; i < executorThreads; i++) {
        simulatedLatencies[i] = random.nextInt(4) + 1;
      }
      AtomicInteger count = new AtomicInteger();
      Supplier<Long> latency = () -> simulatedLatencies[count.getAndIncrement() % executorThreads];
      consumer =
          connection
              .consumerBuilder()
              .queue(name)
              .messageHandler((context, message) -> {
                received.incrementAndGet();
                executorService
                    .get()
                    .submit(() -> {
                      executed.incrementAndGet();
                      TestUtils.simulateActivity(latency.get());
                      processed.incrementAndGet();
                      context.accept();
                      accepted.incrementAndGet();
                      consumeSync.down();
                    });
                dispatched.incrementAndGet();
              })
              .build();

      // 10,000 messages flowing through a 100-credit window plus a 100-thread executor
      // take longer than the default timeout on slower (e.g. CI) machines
      assertThat(consumeSync).completes(Duration.ofSeconds(30));

      Management.QueueInfo queueInfo = connection.management().queueInfo(name);
      assertThat(queueInfo).hasName(name).hasMessageCount(0);
    } finally {
      if (consumer != null) {
        LOGGER.debug("Consumer state: '{}'", ((AmqpConsumer) consumer).diagnosticState());
      }
      LOGGER.debug(
          "Counters: received={}, dispatched={}, executed={}, processed={}, accepted={}",
          received.get(),
          dispatched.get(),
          executed.get(),
          processed.get(),
          accepted.get());
      LOGGER.debug("Consume latch: {}", consumeSync.count());
      LOGGER.debug("Queue info: {}", connection.management().queueInfo(name));

      if (consumer != null) {
        consumer.close();
      }
      if (executorService.get() != null) {
        executorService.get().shutdownNow();
      }
      connection.management().queueDelete(name);
    }
  }

  @Test
  @BrokerVersionAtLeast(RABBITMQ_4_4_0)
  void streamShouldStartAtInitialOffsetIfParameterSet() {
    try {
      // Clears the upper two bits via bitwise AND
      // to force the value into the safe 62-bit range [0, MAX_STREAM_INITIAL_OFFSET].
      long initialOffset =
          new Random().nextLong() & AmqpQueueSpecification.MAX_STREAM_INITIAL_OFFSET;
      connection.management().queue(this.name).stream()
          .initialOffset(initialOffset)
          .queue()
          .declare();
      Publisher p = connection.publisherBuilder().queue(this.name).build();
      Sync publishSync = sync();
      p.publish(p.message(), ctx -> publishSync.down());
      assertThat(publishSync).completes();
      p.close();

      Sync consumeSync = sync();
      AtomicLong firstOffset = new AtomicLong();
      ConsumerBuilder builder =
          connection.consumerBuilder().queue(this.name).stream()
              .offset(ConsumerBuilder.StreamOffsetSpecification.FIRST)
              .builder()
              .messageHandler((context, message) -> {
                firstOffset.set(((Number) message.annotation("x-stream-offset")).longValue());
                context.accept();
                consumeSync.down();
              });
      Consumer consumer = builder.build();
      assertThat(consumeSync).completes();
      assertThat(firstOffset).hasValue(initialOffset);
      consumer.close();
    } finally {
      connection.management().queueDelete(this.name);
    }
  }

  @Test
  @BrokerVersionAtLeast(RABBITMQ_4_4_0)
  void streamCreatorShouldThrowForIncorrectInitialOffset() {
    long initialOffset = AmqpQueueSpecification.MAX_STREAM_INITIAL_OFFSET + 1;
    assertThatThrownBy(() ->
            connection.management().queue(this.name).stream()
                .initialOffset(initialOffset)
                .queue()
                .declare())
        .isInstanceOf(IllegalArgumentException.class);
  }
}
