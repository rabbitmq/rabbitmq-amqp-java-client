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

import static com.rabbitmq.client.amqp.impl.Assertions.assertThat;
import static com.rabbitmq.client.amqp.impl.Cli.addUser;
import static com.rabbitmq.client.amqp.impl.Cli.addVhost;
import static com.rabbitmq.client.amqp.impl.Cli.deleteUser;
import static com.rabbitmq.client.amqp.impl.Cli.deleteVhost;
import static com.rabbitmq.client.amqp.impl.Cli.setPermissionsWithoutClosingConnections;
import static com.rabbitmq.client.amqp.impl.JwtTestUtils.token;
import static com.rabbitmq.client.amqp.impl.TestConditions.BrokerVersion.RABBITMQ_4_1_0;
import static com.rabbitmq.client.amqp.impl.TestUtils.closedOnSecurityExceptionListener;
import static com.rabbitmq.client.amqp.impl.TestUtils.sync;
import static java.lang.System.currentTimeMillis;
import static java.time.Duration.ofMinutes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.rabbitmq.client.amqp.AmqpException;
import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Environment;
import com.rabbitmq.client.amqp.Management;
import com.rabbitmq.client.amqp.Publisher;
import com.rabbitmq.client.amqp.impl.TestConditions.BrokerVersionAtLeast;
import com.rabbitmq.client.amqp.impl.TestUtils.DisabledIfOauth2AuthBackendNotEnabled;
import com.rabbitmq.client.amqp.impl.TestUtils.Sync;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

@AmqpTestInfrastructure
public class ManagementTest {

  Environment environment;
  AmqpConnection connection;
  AmqpManagement management;

  @AfterEach
  void tearDown() {
    if (this.management != null) {
      this.management.close();
    }
  }

  @Test
  void queueDeclareWithClientNamedQueueShouldBeRetriedIfNameAlreadyExists() {
    String q = Utils.NAME_SUPPLIER.get();
    AtomicInteger nameSupplierCallCount = new AtomicInteger();
    Supplier<String> nameSupplier =
        () -> {
          // simulate there is a duplicate in the name generation
          // it should be retried to get a new name
          if (nameSupplierCallCount.incrementAndGet() < 3) {
            return q;
          } else {
            return Utils.NAME_SUPPLIER.get();
          }
        };
    management =
        new AmqpManagement(new AmqpManagementParameters(connection).nameSupplier(nameSupplier));
    management.init();
    Management.QueueInfo queueInfo = management.queue().exclusive(true).autoDelete(true).declare();
    assertThat(queueInfo).hasName(q);
    assertThat(nameSupplierCallCount).hasValue(1);
    queueInfo = management.queue().exclusive(true).autoDelete(false).declare();
    assertThat(queueInfo.name()).isNotEqualTo(q);
    assertThat(nameSupplierCallCount).hasValue(1 + 2);
  }

  @ParameterizedTest
  @EnumSource(Management.QueueType.class)
  void queueDeclareWithLeaderLocatorShouldBeIdempotent(Management.QueueType type) {
    Management m = connection.management();
    for (Management.QueueLeaderLocator locator : Management.QueueLeaderLocator.values()) {
      String q = Utils.NAME_SUPPLIER.get();
      try {
        Management.QueueInfo info = m.queue(q).type(type).leaderLocator(locator).declare();
        assertThat(info).hasArgument("x-queue-leader-locator", locator.locator());
        assertThat(info.arguments()).doesNotContainKey("x-queue-master-locator");
        info = m.queue(q).leaderLocator(locator).type(type).declare();
        assertThat(info).hasArgument("x-queue-leader-locator", locator.locator());
      } finally {
        m.queueDelete(q);
      }
    }
  }

  @Test
  void queueDeclareWithLeaderLocatorWithoutTypeShouldSetLeaderLocator() {
    Management m = connection.management();
    String q = Utils.NAME_SUPPLIER.get();
    try {
      for (int i = 0; i < 2; i++) {
        Management.QueueInfo info =
            m.queue(q).leaderLocator(Management.QueueLeaderLocator.BALANCED).declare();
        assertThat(info).hasArgument("x-queue-leader-locator", "balanced");
      }
    } finally {
      m.queueDelete(q);
    }
  }

  @Test
  void initShouldFailWithConnectionExceptionWhenNativeConnectionIsNotAvailable() {
    AmqpConnection c = mock(AmqpConnection.class);
    when(c.environment()).thenReturn((AmqpEnvironment) environment);
    when(c.name()).thenReturn("test-connection");
    management = new AmqpManagement(new AmqpManagementParameters(c));
    assertThatThrownBy(() -> management.init())
        .isInstanceOf(AmqpException.AmqpConnectionException.class)
        .hasMessage("Connection not available");
  }

  @Test
  void queueInfoShouldThrowDoesNotExistExceptionWhenQueueDoesNotExist() {
    assertThatThrownBy(() -> connection.management().queueInfo("do not exists"))
        .isInstanceOf(AmqpException.AmqpEntityDoesNotExistException.class);
  }

  @Test
  void receiveLoopShouldStopAfterBeingIdle() {
    management =
        new AmqpManagement(
            new AmqpManagementParameters(connection)
                .receiveLoopIdleTimeout(Duration.ofMillis(500)));
    management.init();
    assertThat(management.hasReceiveLoop()).isFalse();
    Management.QueueInfo info1 = management.queue().exclusive(true).autoDelete(true).declare();
    assertThat(management.hasReceiveLoop()).isTrue();
    TestUtils.waitAtMost(() -> !management.hasReceiveLoop());
    Management.QueueInfo info2 = management.queue().exclusive(true).autoDelete(true).declare();
    assertThat(management.hasReceiveLoop()).isTrue();
    assertThat(management.queueInfo(info1.name())).hasName(info1.name());
    assertThat(management.queueInfo(info2.name())).hasName(info2.name());
  }

  @Test
  void getManagementFromConnectionAfterManagementHasBeenClosed() {
    AmqpManagement m1 = (AmqpManagement) connection.management();
    String q = m1.queue().exclusive(true).declare().name();
    assertThat(m1.queueInfo(q)).isEmpty();
    assertThat(m1.isClosed()).isFalse();
    m1.close();
    assertThat(m1.isClosed()).isTrue();
    assertThatThrownBy(() -> m1.queueInfo(q))
        .isInstanceOf(AmqpException.AmqpResourceClosedException.class);
    AmqpManagement m2 = (AmqpManagement) connection.management();
    assertThat(m2.isClosed()).isFalse();
    assertThat(m2.queueInfo(q)).isEmpty();
    assertThat(m2).isSameAs(m1);
  }

  @Test
  void exclusiveQueueCreationShouldFailWhenTryingToCreateWithSameName() {
    Management.QueueInfo firstQueueInfo =
        connection.management().queue().exclusive(true).autoDelete(true).declare();
    final String queueName = firstQueueInfo.name();

    try (Connection c = environment.connectionBuilder().build()) {
      assertThatThrownBy(() -> c.management().queue(queueName).exclusive(true).declare())
          .isInstanceOf(AmqpException.class)
          .matches(e -> AmqpUtils.EXCLUSIVE_ACCESS_EXCEPTION_PREDICATE.test((Exception) e));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @BrokerVersionAtLeast(RABBITMQ_4_1_0)
  void sessionShouldGetClosedAfterPermissionsChangedAndSetTokenCalled(
      boolean isolateResources, TestInfo info) {
    String username = "foo";
    String password = "bar";
    String vh = "/";
    String q = TestUtils.name(info);

    try {
      addUser(username, password);
      setPermissionsWithoutClosingConnections(username, vh, ".*");
      sessionShouldGetClosedAfterPermissionsNarrowedAndSetTokenCalled(
          q,
          () ->
              ((AmqpConnectionBuilder) environment.connectionBuilder())
                  .isolateResources(isolateResources)
                  .username(username)
                  .password(password)
                  .build(),
          c -> {
            setPermissionsWithoutClosingConnections(username, vh, "foobar");
            ((AmqpManagement) c.management()).setToken(password);
          });
    } finally {
      this.connection.management().queueDelete(q);
      deleteUser(username);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @BrokerVersionAtLeast(RABBITMQ_4_1_0)
  @DisabledIfOauth2AuthBackendNotEnabled
  void sessionShouldGetClosedAfterSetTokenCalledWithNarrowerScopes(
      boolean isolateResources, TestInfo info) {
    String vh = "set_token_narrower_scopes";
    String q = TestUtils.name(info);
    long expiration = currentTimeMillis() + ofMinutes(10).toMillis();

    try {
      addVhost(vh);
      sessionShouldGetClosedAfterPermissionsNarrowedAndSetTokenCalled(
          q,
          () ->
              ((AmqpConnectionBuilder) environment.connectionBuilder())
                  .isolateResources(isolateResources)
                  .virtualHost(vh)
                  .username("")
                  .password(token(expiration, scopes(vh, "*")))
                  .build(),
          c ->
              ((AmqpManagement) c.management())
                  .setToken(token(expiration, scopes(vh, "passthrough-*"))));
    } finally {
      deleteVhost(vh);
    }
  }

  private static void sessionShouldGetClosedAfterPermissionsNarrowedAndSetTokenCalled(
      String q,
      Supplier<Connection> connectionFactory,
      Consumer<Connection> narrowPermissionsAndSetToken) {
    Connection c = connectionFactory.get();
    try {
      c.management().queue(q).declare();
      Sync consumeSync = sync();
      Sync publisherClosedSync = sync();
      Sync consumerClosedSync = sync();
      Publisher p =
          c.publisherBuilder()
              .queue(q)
              .listeners(closedOnSecurityExceptionListener(publisherClosedSync))
              .build();
      c.consumerBuilder()
          .queue(q)
          .messageHandler((ctx, msg) -> {
            ctx.accept();
            consumeSync.down();
          })
          .listeners(closedOnSecurityExceptionListener(consumerClosedSync))
          .build();

      p.publish(p.message(), ctx -> {});
      assertThat(consumeSync).completes();

      narrowPermissionsAndSetToken.accept(c);
      assertThat(publisherClosedSync).completes();
      assertThat(consumerClosedSync).completes();
    } finally {
      c.close();
    }
  }

  private static List<String> scopes(String vhost, String resources) {
    return List.of(
        "rabbitmq.configure:" + vhost + "/" + resources,
        "rabbitmq.write:" + vhost + "/" + resources,
        "rabbitmq.read:" + vhost + "/" + resources);
  }
}
