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

import static com.rabbitmq.client.amqp.impl.TestUtils.submitTask;
import static com.rabbitmq.client.amqp.impl.TestUtils.sync;
import static java.util.stream.IntStream.range;

import com.rabbitmq.client.amqp.AmqpException;
import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.client.amqp.Message;
import com.rabbitmq.client.amqp.Publisher;
import com.rabbitmq.client.amqp.PublisherBuilder;
import com.rabbitmq.client.amqp.impl.TestUtils.DisabledIfRabbitMqCtlNotSet;
import com.rabbitmq.client.amqp.impl.TestUtils.Sync;
import java.time.Duration;
import java.util.function.Supplier;
import org.apache.qpid.protonj2.client.exceptions.ClientSendTimedOutException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

@AmqpTestInfrastructure
@DisabledIfRabbitMqCtlNotSet
public class AlarmsTest {

  Connection connection;

  @ParameterizedTest
  @CsvSource({"disk,false", "disk,true", "memory,false", "memory,true"})
  void alarmShouldBlockPublisher(String alarmType, boolean anonymous) throws Exception {
    String q = connection.management().queue().exclusive(true).declare().name();
    PublisherBuilder builder = connection.publisherBuilder().publishTimeout(Duration.ofMillis(100));
    Publisher publisher = anonymous ? builder.build() : builder.queue(q).build();
    Supplier<Message> messageFactory =
        () -> {
          Message message = publisher.message();
          return anonymous ? message.toAddress().queue(q).message() : message;
        };
    int messageCount = 100;
    Sync publishSync = sync(messageCount);
    range(0, messageCount)
        .forEach(ignored -> publisher.publish(messageFactory.get(), ctx -> publishSync.down()));
    Assertions.assertThat(publishSync).completes();
    Sync consumeSync = sync(messageCount);
    try (AutoCloseable ignored = alarm(alarmType)) {
      Sync publishTimeoutSync = sync();
      submitTask(() -> {
        try {
          publisher.publish(messageFactory.get(), ctx -> {});
        } catch (AmqpException e) {
          if (e.getCause() instanceof ClientSendTimedOutException) publishTimeoutSync.down();
        }
      });
      Assertions.assertThat(publishTimeoutSync).completes();
      connection
          .consumerBuilder()
          .queue(q)
          .messageHandler((ctx, msg) -> {
            ctx.accept();
            consumeSync.down();
          })
          .build();
      Assertions.assertThat(consumeSync).completes();
      publishSync.reset(messageCount);
      consumeSync.reset(messageCount);

      // still possible to create publishers and consumers
      connection.publisherBuilder().queue(q).build();
      Consumer dummyConsumer =
          connection.consumerBuilder().queue(q).messageHandler((ctx, msg) -> {}).build();
      dummyConsumer.close();
    }

    range(0, messageCount)
        .forEach(ignored -> publisher.publish(messageFactory.get(), ctx -> publishSync.down()));
    Assertions.assertThat(publishSync).completes();
    Assertions.assertThat(consumeSync).completes();
  }

  private static AutoCloseable alarm(String type) throws Exception {
    if ("disk".equals(type)) {
      return Cli.diskAlarm();
    } else if ("memory".equals(type)) {
      return Cli.memoryAlarm();
    } else {
      throw new IllegalArgumentException();
    }
  }
}
