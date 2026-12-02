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

import static com.rabbitmq.client.amqp.impl.ExceptionUtils.ERROR_NOT_FOUND;
import static com.rabbitmq.client.amqp.impl.ExceptionUtils.ERROR_RESOURCE_DELETED;
import static com.rabbitmq.client.amqp.impl.ExceptionUtils.ERROR_UNAUTHORIZED_ACCESS;
import static com.rabbitmq.client.amqp.impl.ExceptionUtils.convert;
import static com.rabbitmq.client.amqp.impl.ExceptionUtils.convertPublishFailure;
import static com.rabbitmq.client.amqp.impl.ExceptionUtils.maybeCloseOnException;
import static com.rabbitmq.client.amqp.impl.ExceptionUtils.noRunningStreamMemberOnNode;
import static com.rabbitmq.client.amqp.impl.ExceptionUtils.operationTimedOut;
import static com.rabbitmq.client.amqp.impl.ExceptionUtils.quorumQueueConsumeFailed;
import static com.rabbitmq.client.amqp.impl.ExceptionUtils.sessionRemotelyClosed;
import static com.rabbitmq.client.amqp.impl.ExceptionUtils.transientConsumerRecoveryFailure;
import static org.assertj.core.api.Assertions.assertThat;

import com.rabbitmq.client.amqp.AmqpException;
import com.rabbitmq.client.amqp.AmqpException.AmqpConnectionException;
import com.rabbitmq.client.amqp.AmqpException.AmqpResourceClosedException;
import io.netty.channel.ConnectTimeoutException;
import java.net.NoRouteToHostException;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLException;
import org.apache.qpid.protonj2.client.ErrorCondition;
import org.apache.qpid.protonj2.client.exceptions.ClientConnectionRemotelyClosedException;
import org.apache.qpid.protonj2.client.exceptions.ClientConnectionSecurityException;
import org.apache.qpid.protonj2.client.exceptions.ClientException;
import org.apache.qpid.protonj2.client.exceptions.ClientIllegalStateException;
import org.apache.qpid.protonj2.client.exceptions.ClientLinkRemotelyClosedException;
import org.apache.qpid.protonj2.client.exceptions.ClientMessageFormatViolationException;
import org.apache.qpid.protonj2.client.exceptions.ClientOperationTimedOutException;
import org.apache.qpid.protonj2.client.exceptions.ClientSessionRemotelyClosedException;
import org.junit.jupiter.api.Test;

public class ExceptionUtilsTest {

  @Test
  void convertTest() {
    assertThat(
            convert(
                new ClientSessionRemotelyClosedException(
                    "", errorCondition(ERROR_UNAUTHORIZED_ACCESS))))
        .isInstanceOf(AmqpException.AmqpSecurityException.class);
    assertThat(
            convert(new ClientSessionRemotelyClosedException("", errorCondition(ERROR_NOT_FOUND))))
        .isInstanceOf(AmqpException.AmqpEntityDoesNotExistException.class);
    assertThat(convert(new ClientSessionRemotelyClosedException("")))
        .isInstanceOf(AmqpResourceClosedException.class);
    assertThat(convert(new ClientLinkRemotelyClosedException("", errorCondition(ERROR_NOT_FOUND))))
        .isInstanceOf(AmqpException.AmqpEntityDoesNotExistException.class);
    assertThat(
            convert(
                new ClientLinkRemotelyClosedException("", errorCondition(ERROR_RESOURCE_DELETED))))
        .isInstanceOf(AmqpException.AmqpEntityDoesNotExistException.class);
    assertThat(convert(new ClientLinkRemotelyClosedException("")))
        .isInstanceOf(AmqpResourceClosedException.class);
    assertThat(convert(new ClientConnectionRemotelyClosedException("connection reset")))
        .isInstanceOf(AmqpConnectionException.class);
    assertThat(convert(new ClientConnectionRemotelyClosedException("connection refused")))
        .isInstanceOf(AmqpConnectionException.class);
    assertThat(convert(new ClientConnectionRemotelyClosedException("connection forced")))
        .isInstanceOf(AmqpConnectionException.class);
    assertThat(convert(new ClientConnectionRemotelyClosedException("", new RuntimeException())))
        .isInstanceOf(AmqpConnectionException.class)
        .hasCauseInstanceOf(ClientConnectionRemotelyClosedException.class);
    assertThat(convert(new ClientConnectionRemotelyClosedException("", new SSLException(""))))
        .isInstanceOf(AmqpException.AmqpSecurityException.class)
        .hasCauseInstanceOf(SSLException.class);
    assertThat(convert(new ClientException("")))
        .isInstanceOf(AmqpException.class)
        .hasCauseInstanceOf(ClientException.class);

    assertThat(
            convert(
                new ClientIllegalStateException(
                    "The Sender was explicitly closed",
                    new ClientLinkRemotelyClosedException(
                        "", errorCondition(ERROR_RESOURCE_DELETED)))))
        .isInstanceOf(AmqpException.AmqpEntityDoesNotExistException.class)
        .hasCauseInstanceOf(ClientLinkRemotelyClosedException.class);

    assertThat(convert(new ClientMessageFormatViolationException("Message size exceeds limit")))
        .isInstanceOf(AmqpException.AmqpInvalidMessageException.class)
        .hasCauseInstanceOf(ClientMessageFormatViolationException.class);
  }

  @Test
  void errorConditionShouldBeExposed() {
    ErrorCondition notFound = ErrorCondition.create(ERROR_NOT_FOUND, "no queue 'q'", null);
    assertThat(convert(new ClientLinkRemotelyClosedException("", notFound)))
        .isInstanceOf(AmqpException.AmqpEntityDoesNotExistException.class)
        .returns(ERROR_NOT_FOUND, AmqpException::errorCondition)
        .returns("no queue 'q'", AmqpException::errorDescription);
    assertThat(
            convert(
                new ClientIllegalStateException(
                    "The Sender was explicitly closed",
                    new ClientLinkRemotelyClosedException("", notFound))))
        .isInstanceOf(AmqpException.AmqpEntityDoesNotExistException.class)
        .returns(ERROR_NOT_FOUND, AmqpException::errorCondition)
        .returns("no queue 'q'", AmqpException::errorDescription);
    assertThat(
            convert(
                new ClientSessionRemotelyClosedException(
                    "", errorCondition(ERROR_UNAUTHORIZED_ACCESS))))
        .isInstanceOf(AmqpException.AmqpSecurityException.class)
        .returns(ERROR_UNAUTHORIZED_ACCESS, AmqpException::errorCondition)
        .returns(null, AmqpException::errorDescription);
    assertThat(
            convert(
                new ClientConnectionRemotelyClosedException(
                    "", errorCondition("amqp:connection:forced"))))
        .isInstanceOf(AmqpConnectionException.class)
        .returns("amqp:connection:forced", AmqpException::errorCondition);
    assertThat(
            convert(
                new ClientConnectionSecurityException(
                    "", errorCondition(ERROR_UNAUTHORIZED_ACCESS))))
        .isInstanceOf(AmqpException.AmqpSecurityException.class)
        .returns(ERROR_UNAUTHORIZED_ACCESS, AmqpException::errorCondition);
    assertThat(convert(new ClientConnectionSecurityException("SASL failure")))
        .isInstanceOf(AmqpException.AmqpSecurityException.class)
        .returns(null, AmqpException::errorCondition);
    assertThat(convert(new ClientLinkRemotelyClosedException("")))
        .returns(null, AmqpException::errorCondition)
        .returns(null, AmqpException::errorDescription);
    assertThat(convert(new ClientException("")))
        .returns(null, AmqpException::errorCondition)
        .returns(null, AmqpException::errorDescription);
    assertThat(new AmqpException("foo"))
        .returns(null, AmqpException::errorCondition)
        .returns(null, AmqpException::errorDescription);
    assertThat(
            new AmqpException.AmqpMessageRejectedException(
                "rejected", "amqp:precondition-failed", "queue full"))
        .returns("amqp:precondition-failed", AmqpException::errorCondition)
        .returns("queue full", AmqpException::errorDescription);
  }

  @Test
  void connectFailuresShouldBeConnectionExceptions() {
    // as reported by protonj2 when the connection cannot be established
    List.of(
            new ConnectTimeoutException("connection timed out after 3000 ms: /10.255.255.1:5672"),
            new UnknownHostException("does-not-exist.invalid"),
            new NoRouteToHostException("No route to host"),
            new SocketException("Host is down"))
        .forEach(cause ->
            assertThat(
                    convert(new ClientConnectionRemotelyClosedException(cause.getMessage(), cause)))
                .isInstanceOf(AmqpConnectionException.class)
                .hasCauseInstanceOf(ClientConnectionRemotelyClosedException.class));
  }

  @Test
  void testNoRunningStreamMemberOnNode() {
    assertThat(
            noRunningStreamMemberOnNode(
                new AmqpResourceClosedException(
                    "stream queue 'stream-RecoveryClusterTest_clusterRestart-a69d-db752afee52a' in vhost '/' does not have a running replica on the local node [condition = amqp:internal-error]")))
        .isTrue();
    assertThat(
            noRunningStreamMemberOnNode(
                new AmqpResourceClosedException(
                    "Session error: {case_clause,{error,noproc}} [{rabbit_stream_queue,query_local_pid,1,[]}]")))
        .isTrue();
    assertThat(
            noRunningStreamMemberOnNode(
                new AmqpResourceClosedException(
                    "failed consuming from quorum queue 'qq' in vhost '/': noproc [condition = amqp:internal-error]")))
        .isFalse();
    assertThat(noRunningStreamMemberOnNode(new AmqpResourceClosedException("foo"))).isFalse();
    assertThat(noRunningStreamMemberOnNode(new AmqpConnectionException("foo", null))).isFalse();
  }

  @Test
  void transientConsumerRecoveryFailureTest() {
    // as thrown by the receiver creation when the link open times out
    AmqpException linkOpenTimedOut =
        convert(
            new ClientOperationTimedOutException(
                "Link open timed out waiting for remote to respond"),
            "Error while creating receiver from '%s'",
            "/queues/qq");
    assertThat(linkOpenTimedOut).isNotInstanceOf(AmqpResourceClosedException.class);
    assertThat(operationTimedOut(linkOpenTimedOut)).isTrue();
    assertThat(transientConsumerRecoveryFailure(linkOpenTimedOut)).isTrue();

    // as thrown when the server gives up on the checkout of a quorum queue
    AmqpException consumeTimedOut =
        convert(
            new ClientLinkRemotelyClosedException(
                "timed out consuming from quorum queue 'qq' in vhost '/': {'%2F_qq',rabbit@node1} "
                    + "[condition = amqp:internal-error]",
                ErrorCondition.create(
                    "amqp:internal-error",
                    "timed out consuming from quorum queue 'qq' in vhost '/': {'%2F_qq',rabbit@node1}",
                    null)));
    assertThat(consumeTimedOut).isInstanceOf(AmqpResourceClosedException.class);
    assertThat(quorumQueueConsumeFailed(consumeTimedOut)).isTrue();
    assertThat(transientConsumerRecoveryFailure(consumeTimedOut)).isTrue();

    // as thrown when the last member of a quorum queue tried by the server is not running
    AmqpException consumeFailed =
        convert(
            new ClientLinkRemotelyClosedException(
                "failed consuming from quorum queue 'qq' in vhost '/': noproc "
                    + "[condition = amqp:internal-error]",
                ErrorCondition.create(
                    "amqp:internal-error",
                    "failed consuming from quorum queue 'qq' in vhost '/': noproc",
                    null)));
    assertThat(consumeFailed).isInstanceOf(AmqpResourceClosedException.class);
    assertThat(quorumQueueConsumeFailed(consumeFailed)).isTrue();
    assertThat(transientConsumerRecoveryFailure(consumeFailed)).isTrue();
    assertThat(
            transientConsumerRecoveryFailure(
                new AmqpResourceClosedException(
                    "failed consuming from quorum queue 'qq' in vhost '/': nodedown [condition = amqp:internal-error]")))
        .isTrue();

    assertThat(
            transientConsumerRecoveryFailure(
                new AmqpResourceClosedException(
                    "stream queue 's' in vhost '/' does not have a running replica on the local node [condition = amqp:internal-error]")))
        .isTrue();

    // permanent failures
    assertThat(
            transientConsumerRecoveryFailure(
                new AmqpResourceClosedException(
                    "Could not operate on queue 'cq' in vhost '/': {absent,{resource,<<\"/\">>,queue,<<\"cq\">>},stopped} [condition = amqp:internal-error]")))
        .isFalse();
    assertThat(
            transientConsumerRecoveryFailure(
                convert(
                    new ClientLinkRemotelyClosedException("", errorCondition(ERROR_NOT_FOUND)))))
        .isFalse();
    assertThat(transientConsumerRecoveryFailure(new AmqpException("foo"))).isFalse();
    assertThat(
            quorumQueueConsumeFailed(
                new AmqpException("timed out consuming from quorum queue 'qq' in vhost '/'")))
        .isFalse();
    assertThat(
            quorumQueueConsumeFailed(
                new AmqpException("failed consuming from quorum queue 'qq' in vhost '/': noproc")))
        .isFalse();
    assertThat(operationTimedOut(null)).isFalse();
  }

  ErrorCondition errorCondition(String condition) {
    return ErrorCondition.create(condition, null);
  }

  @Test
  void sessionRemotelyClosedTest() {
    ClientSessionRemotelyClosedException sessionClosed =
        new ClientSessionRemotelyClosedException("");
    assertThat(sessionRemotelyClosed(sessionClosed)).isTrue();
    assertThat(sessionRemotelyClosed(convert(sessionClosed))).isTrue();
    assertThat(sessionRemotelyClosed(new ClientIllegalStateException("", sessionClosed))).isTrue();
    assertThat(sessionRemotelyClosed(convert(new ClientIllegalStateException("", sessionClosed))))
        .isTrue();
    assertThat(sessionRemotelyClosed(new ClientLinkRemotelyClosedException(""))).isFalse();
    assertThat(sessionRemotelyClosed(new ClientIllegalStateException(""))).isFalse();
    assertThat(sessionRemotelyClosed(null)).isFalse();
  }

  @Test
  void convertPublishFailureTest() {
    ClientException e =
        new ClientSessionRemotelyClosedException(
            "closed", ErrorCondition.create(ERROR_UNAUTHORIZED_ACCESS, "no access", null));
    assertThat(convertPublishFailure(e)).isInstanceOf(AmqpException.AmqpSecurityException.class);
    assertThat(convertPublishFailure(new CompletionException(e)))
        .isInstanceOf(AmqpException.AmqpSecurityException.class);
    Error error = new Error("fatal");
    assertThat(convertPublishFailure(error)).isSameAs(error);
  }

  @Test
  void maybeCloseOnExceptionTest() {
    AtomicReference<Throwable> cause = new AtomicReference<>();
    ClientException internalError =
        new ClientSessionRemotelyClosedException(
            "", ErrorCondition.create("amqp:internal-error", "internal error", null));
    assertThat(maybeCloseOnException(cause::set, internalError, true)).isFalse();
    assertThat(cause).hasNullValue();
    assertThat(maybeCloseOnException(cause::set, internalError, false)).isTrue();
    assertThat(cause.get()).isInstanceOf(AmqpResourceClosedException.class);

    cause.set(null);
    ClientException linkInternalError =
        new ClientLinkRemotelyClosedException(
            "", ErrorCondition.create("amqp:internal-error", "internal error", null));
    assertThat(maybeCloseOnException(cause::set, linkInternalError, false)).isFalse();
    assertThat(cause).hasNullValue();
    assertThat(
            maybeCloseOnException(
                cause::set,
                new ClientLinkRemotelyClosedException("", errorCondition(ERROR_NOT_FOUND)),
                true))
        .isTrue();
    assertThat(cause.get()).isInstanceOf(AmqpException.AmqpEntityDoesNotExistException.class);
  }
}
