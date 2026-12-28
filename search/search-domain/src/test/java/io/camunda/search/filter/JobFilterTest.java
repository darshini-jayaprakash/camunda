/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.search.filter;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class JobFilterTest {

  @Test
  void shouldMapMultipleBusinessIdsToInOperation() {
    // given / when
    final var filter = FilterBuilders.job(f -> f.businessIds("order-1", "order-2"));

    // then
    assertThat(filter.businessIdOperations()).containsExactly(Operation.in("order-1", "order-2"));
  }

  @Test
  void shouldRetainBusinessIdOperationsWhenRebuilding() {
    // given
    final var filter =
        FilterBuilders.job(
            f -> f.businessIdOperations(Operation.like("order-*")).types("create-shipment"));

    // when
    final var rebuilt = filter.toBuilder().build();

    // then
    assertThat(rebuilt).isEqualTo(filter);
    assertThat(rebuilt.businessIdOperations()).containsExactly(Operation.like("order-*"));
  }

  @Test
  void shouldHaveNoBusinessIdOperationsWhenNotSet() {
    // given / when
    final var filter = FilterBuilders.job(f -> f.types("create-shipment"));

    // then
    assertThat(filter.businessIdOperations()).isEmpty();
  }
}
