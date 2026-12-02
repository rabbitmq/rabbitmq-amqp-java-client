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
package com.rabbitmq.client.amqp;

/** Exception classes. */
public class AmqpException extends RuntimeException {

  private final String errorCondition;
  private final String errorDescription;

  public AmqpException(Throwable cause) {
    super(cause);
    this.errorCondition = null;
    this.errorDescription = null;
  }

  public AmqpException(String format, Object... args) {
    super(args.length == 0 ? format : String.format(format, args));
    this.errorCondition = null;
    this.errorDescription = null;
  }

  public AmqpException(String message, Throwable cause) {
    this(message, cause, null, null);
  }

  /**
   * Constructor with the AMQP error the broker sent with the failure.
   *
   * @param message exception message
   * @param cause cause
   * @param errorCondition AMQP error condition, can be <code>null</code>
   * @param errorDescription description of the AMQP error condition, can be <code>null</code>
   * @since 1.8.0
   */
  public AmqpException(
      String message, Throwable cause, String errorCondition, String errorDescription) {
    super(message, cause);
    this.errorCondition = errorCondition;
    this.errorDescription = errorDescription;
  }

  /**
   * The AMQP error condition the broker sent with the failure, if any.
   *
   * <p>This is the symbolic value of the error the broker attached when it closed the link, the
   * session, or the connection, or when it rejected a published message, e.g. <code>
   * amqp:not-found</code>, <code>amqp:unauthorized-access</code>, <code>amqp:resource-locked
   * </code>.
   *
   * <p>The value is <code>null</code> when the failure does not come with an AMQP error condition,
   * e.g. for a client-side failure or for an error response to a management operation.
   *
   * @return the AMQP error condition, or <code>null</code> if not available
   * @see #errorDescription()
   * @since 1.8.0
   */
  public String errorCondition() {
    return this.errorCondition;
  }

  /**
   * The description of the AMQP error condition the broker sent with the failure, if any.
   *
   * @return the description of the AMQP error condition, or <code>null</code> if not available
   * @see #errorCondition()
   * @since 1.8.0
   */
  public String errorDescription() {
    return this.errorDescription;
  }

  /** Exception related to connectivity problems. */
  public static class AmqpConnectionException extends AmqpException {

    public AmqpConnectionException(String message, Throwable cause) {
      super(message, cause);
    }

    /**
     * Constructor with the AMQP error the broker sent with the failure.
     *
     * @param message exception message
     * @param cause cause
     * @param errorCondition AMQP error condition, can be <code>null</code>
     * @param errorDescription description of the AMQP error condition, can be <code>null</code>
     * @since 1.8.0
     */
    public AmqpConnectionException(
        String message, Throwable cause, String errorCondition, String errorDescription) {
      super(message, cause, errorCondition, errorDescription);
    }
  }

  /** Exception related to security (authentication, permission, etc). */
  public static class AmqpSecurityException extends AmqpException {

    public AmqpSecurityException(String message, Throwable cause) {
      super(message, cause);
    }

    public AmqpSecurityException(Throwable cause) {
      super(cause);
    }

    /**
     * Constructor with the AMQP error the broker sent with the failure.
     *
     * @param message exception message
     * @param cause cause
     * @param errorCondition AMQP error condition, can be <code>null</code>
     * @param errorDescription description of the AMQP error condition, can be <code>null</code>
     * @since 1.8.0
     */
    public AmqpSecurityException(
        String message, Throwable cause, String errorCondition, String errorDescription) {
      super(message, cause, errorCondition, errorDescription);
    }
  }

  /** Exception thrown when an entity (exchange, queue) does not exit. */
  public static class AmqpEntityDoesNotExistException extends AmqpException {

    public AmqpEntityDoesNotExistException(String message, Throwable cause) {
      super(message, cause);
    }

    public AmqpEntityDoesNotExistException(String message) {
      super(message);
    }

    /**
     * Constructor with the AMQP error the broker sent with the failure.
     *
     * @param message exception message
     * @param cause cause
     * @param errorCondition AMQP error condition, can be <code>null</code>
     * @param errorDescription description of the AMQP error condition, can be <code>null</code>
     * @since 1.8.0
     */
    public AmqpEntityDoesNotExistException(
        String message, Throwable cause, String errorCondition, String errorDescription) {
      super(message, cause, errorCondition, errorDescription);
    }
  }

  /**
   * Exception thrown when a resource is not in an appropriate state.
   *
   * <p>An example is a connection that is initializing.
   */
  public static class AmqpResourceInvalidStateException extends AmqpException {

    public AmqpResourceInvalidStateException(String format, Object... args) {
      super(format, args);
    }

    public AmqpResourceInvalidStateException(String message, Throwable cause) {
      super(message, cause);
    }

    /**
     * Constructor with the AMQP error the broker sent with the failure.
     *
     * @param message exception message
     * @param cause cause
     * @param errorCondition AMQP error condition, can be <code>null</code>
     * @param errorDescription description of the AMQP error condition, can be <code>null</code>
     * @since 1.8.0
     */
    public AmqpResourceInvalidStateException(
        String message, Throwable cause, String errorCondition, String errorDescription) {
      super(message, cause, errorCondition, errorDescription);
    }
  }

  /** Exception thrown when a resource is not usable because it is closed. */
  public static class AmqpResourceClosedException extends AmqpResourceInvalidStateException {

    public AmqpResourceClosedException(String message) {
      super(message);
    }

    public AmqpResourceClosedException(String message, Throwable cause) {
      super(message, cause);
    }

    /**
     * Constructor with the AMQP error the broker sent with the failure.
     *
     * @param message exception message
     * @param cause cause
     * @param errorCondition AMQP error condition, can be <code>null</code>
     * @param errorDescription description of the AMQP error condition, can be <code>null</code>
     * @since 1.8.0
     */
    public AmqpResourceClosedException(
        String message, Throwable cause, String errorCondition, String errorDescription) {
      super(message, cause, errorCondition, errorDescription);
    }
  }

  /**
   * Exception thrown when a message is rejected by the broker.
   *
   * @since 1.1.0
   */
  public static class AmqpMessageRejectedException extends AmqpException {

    public AmqpMessageRejectedException(String message) {
      super(message);
    }

    /**
     * Constructor with the error of the rejected outcome.
     *
     * @param message exception message
     * @param errorCondition AMQP error condition, can be <code>null</code>
     * @param errorDescription description of the AMQP error condition, can be <code>null</code>
     * @since 1.8.0
     */
    public AmqpMessageRejectedException(
        String message, String errorCondition, String errorDescription) {
      super(message, null, errorCondition, errorDescription);
    }
  }

  /**
   * Exception thrown when a message is invalid or violates message format constraints.
   *
   * <p>This exception is typically thrown when:
   *
   * <ul>
   *   <li>A message exceeds the maximum allowed message size configured on the broker
   *   <li>A message has an invalid format or structure
   *   <li>A message violates broker-specific validation rules
   * </ul>
   *
   * <p>Unlike other AMQP exceptions, this exception is often thrown on the client side before the
   * message is sent to the broker, preventing connection or link closure that would occur if the
   * broker rejected the message.
   *
   * @since 1.1.0
   */
  public static class AmqpInvalidMessageException extends AmqpException {
    public AmqpInvalidMessageException(String message, Throwable cause) {
      super(message, cause);
    }
  }
}
