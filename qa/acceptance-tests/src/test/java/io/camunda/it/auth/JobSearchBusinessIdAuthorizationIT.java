/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.it.auth;

import static io.camunda.client.api.search.enums.PermissionType.CREATE;
import static io.camunda.client.api.search.enums.PermissionType.CREATE_PROCESS_INSTANCE;
import static io.camunda.client.api.search.enums.PermissionType.READ_PROCESS_INSTANCE;
import static io.camunda.client.api.search.enums.ResourceType.PROCESS_DEFINITION;
import static io.camunda.client.api.search.enums.ResourceType.RESOURCE;
import static org.assertj.core.api.Assertions.assertThat;

import io.camunda.client.CamundaClient;
import io.camunda.client.api.search.response.Job;
import io.camunda.qa.util.auth.Authenticated;
import io.camunda.qa.util.auth.Permissions;
import io.camunda.qa.util.auth.TestUser;
import io.camunda.qa.util.auth.UserDefinition;
import io.camunda.qa.util.multidb.CamundaMultiDBExtension;
import io.camunda.qa.util.multidb.MultiDbTest;
import io.camunda.qa.util.multidb.MultiDbTestApplication;
import io.camunda.zeebe.model.bpmn.Bpmn;
import io.camunda.zeebe.qa.util.cluster.TestStandaloneBroker;
import java.util.List;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;

@MultiDbTest
@DisabledIfSystemProperty(named = "test.integration.camunda.database.type", matches = "AWS_OS")
class JobSearchBusinessIdAuthorizationIT {

  @MultiDbTestApplication
  static final TestStandaloneBroker BROKER =
      new TestStandaloneBroker().withBasicAuth().withAuthorizationsEnabled();

  private static final String ALLOWED_PROCESS_ID = "job_business_id_allowed";
  private static final String RESTRICTED_PROCESS_ID = "job_business_id_restricted";
  private static final String BUSINESS_ID = "order-job-business-id-authorization";
  private static final String ADMIN = "admin";
  private static final String RESTRICTED = "restrictedUser";

  @UserDefinition
  private static final TestUser ADMIN_USER =
      new TestUser(
          ADMIN,
          "password",
          List.of(
              new Permissions(RESOURCE, CREATE, List.of("*")),
              new Permissions(PROCESS_DEFINITION, CREATE_PROCESS_INSTANCE, List.of("*")),
              new Permissions(PROCESS_DEFINITION, READ_PROCESS_INSTANCE, List.of("*"))));

  @UserDefinition
  private static final TestUser RESTRICTED_USER =
      new TestUser(
          RESTRICTED,
          "password",
          List.of(
              new Permissions(
                  PROCESS_DEFINITION, READ_PROCESS_INSTANCE, List.of(ALLOWED_PROCESS_ID))));

  @BeforeAll
  static void setUp(@Authenticated(ADMIN) final CamundaClient adminClient) {
    for (final String processId : List.of(ALLOWED_PROCESS_ID, RESTRICTED_PROCESS_ID)) {
      deployServiceTaskProcess(adminClient, processId);
      adminClient
          .newCreateInstanceCommand()
          .bpmnProcessId(processId)
          .latestVersion()
          .businessId(BUSINESS_ID)
          .send()
          .join();
    }
    Awaitility.await("should receive data from secondary storage")
        .atMost(CamundaMultiDBExtension.TIMEOUT_DATA_AVAILABILITY)
        .ignoreExceptions()
        .untilAsserted(
            () ->
                assertThat(
                        adminClient
                            .newJobSearchRequest()
                            .filter(f -> f.businessId(BUSINESS_ID))
                            .send()
                            .join()
                            .items())
                    .hasSize(2));
  }

  @Test
  void shouldReturnOnlyAuthorizedJobsForBusinessId(
      @Authenticated(RESTRICTED) final CamundaClient userClient) {
    // when
    final var result =
        userClient.newJobSearchRequest().filter(f -> f.businessId(BUSINESS_ID)).send().join();

    // then
    assertThat(result.items())
        .extracting(Job::getProcessDefinitionId)
        .containsExactly(ALLOWED_PROCESS_ID);
    assertThat(result.page().totalItems()).isEqualTo(1);
  }

  @Test
  void shouldReturnEmptyResultForBusinessIdOfUnauthorizedJobs(
      @Authenticated(RESTRICTED) final CamundaClient userClient) {
    // when
    final var result =
        userClient
            .newJobSearchRequest()
            .filter(f -> f.businessId(BUSINESS_ID).processDefinitionId(RESTRICTED_PROCESS_ID))
            .send()
            .join();

    // then
    assertThat(result.items()).isEmpty();
    assertThat(result.page().totalItems()).isZero();
  }

  private static void deployServiceTaskProcess(
      final CamundaClient adminClient, final String processId) {
    adminClient
        .newDeployResourceCommand()
        .addProcessModel(
            Bpmn.createExecutableProcess(processId)
                .startEvent()
                .serviceTask("task", t -> t.zeebeJobType(processId + "-job"))
                .endEvent()
                .done(),
            processId + ".bpmn")
        .send()
        .join();
  }
}
