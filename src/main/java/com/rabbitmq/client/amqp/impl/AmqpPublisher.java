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

import static com.rabbitmq.client.amqp.Resource.State.OPEN;
import static com.rabbitmq.client.amqp.impl.AmqpUtils.mapToPublishDisposition;
import static com.rabbitmq.client.amqp.impl.Utils.maybeClose;

import com.rabbitmq.client.amqp.AmqpException;
import com.rabbitmq.client.amqp.Message;
import com.rabbitmq.client.amqp.ObservationCollector;
import com.rabbitmq.client.amqp.Publisher;
import com.rabbitmq.client.amqp.metrics.MetricsCollector;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.qpid.protonj2.client.ConnectionOptions;
import org.apache.qpid.protonj2.client.DeliveryMode;
import org.apache.qpid.protonj2.client.DeliveryState;
import org.apache.qpid.protonj2.client.Sender;
import org.apache.qpid.protonj2.client.SenderOptions;
import org.apache.qpid.protonj2.client.Session;
import org.apache.qpid.protonj2.client.Tracker;
import org.apache.qpid.protonj2.client.exceptions.ClientException;
import org.apache.qpid.protonj2.client.exceptions.ClientIllegalStateException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class AmqpPublisher extends ResourceBase implements Publisher {

  private static final AtomicLong ID_SEQUENCE = new AtomicLong(0);

  private static final Logger LOGGER = LoggerFactory.getLogger(AmqpPublisher.class);

  private final Long id;
  private volatile Sender sender;
  private final ExecutorService executorService;
  private final String address;
  private final AmqpConnection connection;
  private final AtomicBoolean closed = new AtomicBoolean(false);
  // package-private for testing: runs after the native sender has been reopened during
  // recovery, immediately before the publisher is moved to OPEN
  volatile Runnable beforeActivateHook = () -> {};
  private final MetricsCollector metricsCollector;
  private final ObservationCollector observationCollector;
  private final Function<Message, Tracker> publishCall;
  private final DefaultAddressBuilder.DestinationSpec destinationSpec;
  private final Duration publishTimeout;
  private final boolean preSettled;
  private final SessionHandler sessionHandler;
  private volatile ObservationCollector.ConnectionInfo connectionInfo;
  private final java.util.function.Consumer<ClientException> nativeCloseHandler;

  AmqpPublisher(AmqpPublisherBuilder builder) {
    super(builder.listeners(), builder.connection().environment().executorService());
    this.id = ID_SEQUENCE.getAndIncrement();
    this.executorService = builder.connection().environment().publisherExecutorService();
    this.address = builder.address();
    this.destinationSpec = builder.destination();
    this.connection = builder.connection();
    this.publishTimeout = builder.publishTimeout();
    this.preSettled = builder.isPreSettled();
    this.sessionHandler = this.connection.createSessionHandler();
    this.nativeCloseHandler =
        e -> {
          this.executorService.submit(() -> {
            // get result to make spotbugs happy
            boolean ignored = maybeCloseResourceOnException(this, e);
          });
        };
    this.sender =
        this.createSender(
            sessionHandler.session(),
            this.address,
            this.publishTimeout,
            this.preSettled,
            this.nativeCloseHandler);
    this.metricsCollector = this.connection.metricsCollector();
    this.observationCollector = this.connection.observationCollector();
    this.state(OPEN);
    this.metricsCollector.openPublisher();
    this.publishCall =
        msg -> {
          try {
            return this.doSend((AmqpMessage) msg);
          } catch (ClientIllegalStateException e) {
            if (this.sessionHandler.sessionFailureHandledByConnection()
                && ExceptionUtils.sessionRemotelyClosed(e)) {
              // the connection is about to recover, the publisher must not be closed
              LOGGER.debug("Error while publishing: '{}'. Session closed.", e.getMessage());
              throw new AmqpException.AmqpResourceInvalidStateException(
                  "Publisher session closed, recovery pending", e);
            }
            // the link is closed
            LOGGER.debug("Error while publishing: '{}'. Closing publisher.", e.getMessage());
            this.close(ExceptionUtils.convert(e));
            throw ExceptionUtils.convert(e);
          } catch (ClientException e) {
            LOGGER.debug("Error while publishing: '{}'.", e.getMessage());
            throw ExceptionUtils.convert(e);
          }
        };
    this.connectionInfo = new Utils.ObservationConnectionInfo(this.connection.connectionAddress());
  }

  @Override
  public Message message() {
    return new AmqpMessage();
  }

  @Override
  public Message message(byte[] body) {
    return new AmqpMessage(body);
  }

  @Override
  public void publish(Message message, Callback callback) {
    checkOpen();
    Tracker tracker =
        this.observationCollector.publish(
            destinationSpec.exchange(),
            destinationSpec.routingKey(),
            message,
            this.connectionInfo,
            publishCall);
    if (this.preSettled) {
      // no outcome from the broker, so no callback
      this.metricsCollector.publish();
      return;
    }
    tracker
        .settlementFuture()
        .handleAsync(
            (t, ex) -> {
              Status status;
              if (ex == null) {
                DeliveryState remoteDelState = t.remoteState();
                status = AmqpUtils.mapDeliveryState(remoteDelState);
                ex = AmqpUtils.maybeMapToRejectedException(remoteDelState);
              } else {
                status = Status.REJECTED;
                ex = ExceptionUtils.convertPublishFailure(ex);
              }
              DefaultContext defaultContext = new DefaultContext(message, status, ex);
              this.metricsCollector.publishDisposition(mapToPublishDisposition(status));
              callback.handle(defaultContext);
              return null;
            },
            this.executorService);
    this.metricsCollector.publish();
  }

  private Tracker doSend(AmqpMessage msg) throws ClientException {
    msg.enforceDurability();
    return this.sender.send(msg.nativeMessage());
  }

  void recoverAfterConnectionFailure(RecoveryGuard guard) {
    if (this.closed.get()) {
      LOGGER.debug("Publisher {} is closed, skipping recovery", this.id);
      return;
    }
    this.connectionInfo = new Utils.ObservationConnectionInfo(this.connection.connectionAddress());
    Sender newSender =
        this.createSender(
            this.sessionHandler.sessionNoCheck(),
            this.address,
            this.publishTimeout,
            this.preSettled,
            this.nativeCloseHandler);

    // Check again after sender creation
    if (this.closed.get()) {
      LOGGER.debug("Publisher {} was closed during recovery, cleaning up new sender", this.id);
      try {
        newSender.close();
      } catch (Exception e) {
        LOGGER.debug("Error while closing sender during cleanup: {}", e.getMessage());
      }
      return;
    }

    this.beforeActivateHook.run();
    try {
      guard.runIfCurrent(() -> {
        this.sender = newSender;
        this.state(OPEN);
      });
    } catch (StaleRecoveryException e) {
      LOGGER.debug("Recovery of publisher {} is stale, closing new sender", this.id);
      maybeClose(newSender, ex -> LOGGER.debug("Error while closing sender: {}", ex.getMessage()));
      throw e;
    }
  }

  @Override
  public void close() {
    this.close(null);
  }

  // internal API

  private Sender createSender(
      Session session,
      String address,
      Duration publishTimeout,
      boolean preSettled,
      Consumer<ClientException> nativeCloseHandler) {
    DeliveryMode deliveryMode = preSettled ? DeliveryMode.AT_MOST_ONCE : DeliveryMode.AT_LEAST_ONCE;
    SenderOptions senderOptions =
        new SenderOptions()
            .deliveryMode(deliveryMode)
            .sendTimeout(
                publishTimeout.isNegative()
                    ? ConnectionOptions.INFINITE
                    : publishTimeout.toMillis())
            .closeHandler(nativeCloseHandler);
    try {
      Sender s =
          address == null
              ? session.openAnonymousSender(new SenderOptions().deliveryMode(deliveryMode))
              : session.openSender(address, senderOptions);
      return ExceptionUtils.wrapGet(s.openFuture());
    } catch (ClientException e) {
      throw ExceptionUtils.convert(e, "Error while creating publisher to %s", address);
    }
  }

  void close(Throwable cause) {
    if (this.closed.compareAndSet(false, true)) {
      this.state(State.CLOSING, cause);
      this.connection.removePublisher(this);
      maybeClose(this.sender, e -> LOGGER.info("Error while closing sender", e));
      maybeClose(
          this.sessionHandler,
          e -> LOGGER.info("Error while closing publisher session handler", e));
      this.state(State.CLOSED, cause);
      MetricsCollector mc = this.metricsCollector;
      if (mc != null) {
        mc.closePublisher();
      }
    }
  }

  private static boolean maybeCloseResourceOnException(AmqpPublisher publisher, Exception ex) {
    return ExceptionUtils.maybeCloseOnException(
        publisher::close, ex, publisher.sessionHandler.sessionFailureHandledByConnection());
  }

  private static class DefaultContext implements Publisher.Context {

    private final Message message;
    private final Status status;
    private final Throwable failureCause;

    private DefaultContext(Message message, Status status, Throwable failureCause) {
      this.message = message;
      this.status = status;
      this.failureCause = failureCause;
    }

    @Override
    @SuppressFBWarnings("EI_EXPOSE_REP")
    public Message message() {
      return this.message;
    }

    @Override
    public Status status() {
      return this.status;
    }

    @Override
    @SuppressFBWarnings("EI_EXPOSE_REP")
    public Throwable failureCause() {
      return this.failureCause;
    }
  }

  Long id() {
    return this.id;
  }

  String address() {
    return this.address;
  }

  @Override
  public String toString() {
    return "AmqpPublisher{" + "id=" + id + ", address='" + address + '\'' + '}';
  }
}
