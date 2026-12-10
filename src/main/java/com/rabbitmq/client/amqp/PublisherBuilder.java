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

import java.time.Duration;

/** API to configure and create a {@link Publisher}. */
public interface PublisherBuilder extends AddressBuilder<PublisherBuilder> {

  /**
   * Add {@link com.rabbitmq.client.amqp.Resource.StateListener}s to the publisher.
   *
   * @param listeners listeners
   * @return this builder instance
   */
  PublisherBuilder listeners(Resource.StateListener... listeners);

  /**
   * The timeout to wait for a response from the broker.
   *
   * @param timeout publish timeout
   * @return this builder instance
   */
  PublisherBuilder publishTimeout(Duration timeout);

  /**
   * Configures the link to use <b>At-Most-Once</b> delivery by sending messages in a "pre-settled"
   * state.
   *
   * <p>By default, this library uses <b>At-Least-Once</b> delivery, meaning the broker sends back
   * an outcome (accepted, rejected, released) for each message and the library invokes the publish
   * {@link Publisher.Callback} with it. Calling this method changes that behavior.
   *
   * <h3>How it works:</h3>
   *
   * <p>When enabled, the library sends each message already settled. The broker does not send any
   * outcome (disposition frame) back, so <b>no outcome is reported</b> to the application: the
   * library <b>never</b> invokes the callback passed to {@link Publisher#publish(Message,
   * Publisher.Callback)}, which can be <code>null</code>. This includes messages the broker drops,
   * e.g. because they are unroutable or the target queue is full.
   *
   * <h3>Performance vs. Reliability:</h3>
   *
   * <ul>
   *   <li><b>Performance:</b> This is the fastest publishing mode. It eliminates the disposition
   *       frames from the broker and their processing in the library.
   *   <li><b>Reliability:</b> The application does not learn if the broker accepted, rejected or
   *       could not route a message. If the connection fails before the broker has processed a
   *       message, the message is lost.
   * </ul>
   *
   * <p>Errors detected when the message is sent (e.g. the publisher is closed or the publish
   * timeout expires while waiting for link credit) are still thrown by {@link
   * Publisher#publish(Message, Publisher.Callback)}. The broker reports some failures only by
   * detaching the link (e.g. a message sent with an anonymous publisher to an exchange that does
   * not exist), the publisher is then closed.
   *
   * <p>Use this for high-throughput data where the loss of an occasional message is acceptable
   * (e.g., log streaming, sensor telemetry).
   *
   * @return this builder instance
   * @since 1.8.0
   */
  PublisherBuilder preSettled();

  /**
   * Build the configured instance.
   *
   * @return
   */
  Publisher build();
}
