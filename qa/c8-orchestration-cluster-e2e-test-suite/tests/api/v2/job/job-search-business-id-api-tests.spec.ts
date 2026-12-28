/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */

import {expect, test, type APIRequestContext} from '@playwright/test';
import {randomUUID} from 'crypto';
import {
  assertBadRequest,
  assertStatusCode,
  buildUrl,
  jsonHeaders,
} from '../../../../utils/http';
import {
  cancelProcessInstance,
  deployWithSubstitutions,
} from '../../../../utils/zeebeClient';
import {
  defaultAssertionOptions,
  uniqueBusinessId,
} from '../../../../utils/constants';
import {cleanupUsers} from '../../../../utils/usersCleanup';
import {validateResponse} from 'json-body-assertions';
import {
  createComponentAuthorization,
  createUserWithResourceGrant,
  type UserWithToken,
} from '@requestHelpers';
import {searchJobKey} from '../../../../utils/requestHelpers/job-requestHelpers';

const runSuffix = randomUUID().slice(0, 8);
// Business IDs are unique per process definition while an instance is active,
// so jobs sharing a business ID come from two separately deployed definitions.
const firstProcessId = `jobBusinessIdFirst-${runSuffix}`;
const firstTaskType = `jobBusinessIdFirstTask-${runSuffix}`;
const secondProcessId = `jobBusinessIdSecond-${runSuffix}`;
const secondTaskType = `jobBusinessIdSecondTask-${runSuffix}`;
const restrictedProcessId = `jobBusinessIdRestricted-${runSuffix}`;
const restrictedTaskType = `jobBusinessIdRestrictedTask-${runSuffix}`;

const JOB_SEARCH_ENDPOINT = '/jobs/search';

type JobItem = {
  jobKey: string;
  processInstanceKey: string;
  processDefinitionId: string;
  type: string;
  businessId?: string | null;
};

async function startInstance(
  request: APIRequestContext,
  processDefinitionId: string,
  businessId?: string,
): Promise<string> {
  const res = await request.post(buildUrl('/process-instances'), {
    headers: jsonHeaders(),
    data: businessId
      ? {processDefinitionId, businessId}
      : {processDefinitionId},
  });
  await assertStatusCode(res, 200);
  return (await res.json()).processInstanceKey;
}

async function searchJobs(
  request: APIRequestContext,
  body: Record<string, unknown>,
  token?: string,
) {
  const res = await request.post(buildUrl(JOB_SEARCH_ENDPOINT), {
    headers: jsonHeaders(token),
    data: body,
  });
  await assertStatusCode(res, 200);
  await validateResponse(
    {path: JOB_SEARCH_ENDPOINT, method: 'POST', status: '200'},
    res,
  );
  return (await res.json()) as {
    items: JobItem[];
    page: {totalItems: number};
  };
}

/* eslint-disable playwright/expect-expect */
test.describe('Job Search API - Business ID filter', () => {
  let createdProcessInstanceKeys: string[] = [];

  async function startTrackedInstance(
    request: APIRequestContext,
    processDefinitionId: string,
    businessId?: string,
  ): Promise<string> {
    const processInstanceKey = await startInstance(
      request,
      processDefinitionId,
      businessId,
    );
    createdProcessInstanceKeys.push(processInstanceKey);
    await searchJobKey(request, processInstanceKey);
    return processInstanceKey;
  }

  test.beforeAll(async () => {
    await deployWithSubstitutions('./resources/job_api_process.bpmn', {
      jobApiProcess: firstProcessId,
      jobApiTaskType: firstTaskType,
    });
    await deployWithSubstitutions('./resources/job_api_process.bpmn', {
      jobApiProcess: secondProcessId,
      jobApiTaskType: secondTaskType,
    });
  });

  test.afterEach(async () => {
    for (const processInstanceKey of createdProcessInstanceKeys) {
      await cancelProcessInstance(processInstanceKey);
    }
    createdProcessInstanceKeys = [];
  });

  test('Search jobs by exact Business ID - returns all jobs of that Business ID', async ({
    request,
  }) => {
    // given
    const businessId = uniqueBusinessId('job-eq');
    const first = await startTrackedInstance(
      request,
      firstProcessId,
      businessId,
    );
    const second = await startTrackedInstance(
      request,
      secondProcessId,
      businessId,
    );
    await startTrackedInstance(
      request,
      firstProcessId,
      uniqueBusinessId('other'),
    );

    await expect(async () => {
      // when
      const body = await searchJobs(request, {filter: {businessId}});

      // then
      expect(body.page.totalItems).toBe(2);
      expect(body.items.map((item) => item.processInstanceKey).sort()).toEqual(
        [first, second].sort(),
      );
      for (const item of body.items) {
        expect(item.businessId).toBe(businessId);
      }
    }).toPass(defaultAssertionOptions);
  });

  test('Search jobs by Business ID with $eq operator - success', async ({
    request,
  }) => {
    // given
    const businessId = uniqueBusinessId('job-eq-op');
    const processInstanceKey = await startTrackedInstance(
      request,
      firstProcessId,
      businessId,
    );

    await expect(async () => {
      // when
      const body = await searchJobs(request, {
        filter: {businessId: {$eq: businessId}},
      });

      // then
      expect(body.items.map((item) => item.processInstanceKey)).toEqual([
        processInstanceKey,
      ]);
    }).toPass(defaultAssertionOptions);
  });

  test('Search jobs by Business ID with $in operator - success', async ({
    request,
  }) => {
    // given
    const firstBusinessId = uniqueBusinessId('job-in-a');
    const secondBusinessId = uniqueBusinessId('job-in-b');
    const first = await startTrackedInstance(
      request,
      firstProcessId,
      firstBusinessId,
    );
    const second = await startTrackedInstance(
      request,
      firstProcessId,
      secondBusinessId,
    );

    await expect(async () => {
      // when
      const body = await searchJobs(request, {
        filter: {businessId: {$in: [firstBusinessId, secondBusinessId]}},
      });

      // then
      expect(body.items.map((item) => item.processInstanceKey).sort()).toEqual(
        [first, second].sort(),
      );
    }).toPass(defaultAssertionOptions);
  });

  test('Search jobs by Business ID with $like operator - success', async ({
    request,
  }) => {
    // given
    const prefix = uniqueBusinessId('job-like');
    const processInstanceKey = await startTrackedInstance(
      request,
      firstProcessId,
      `${prefix}-0001`,
    );

    await expect(async () => {
      // when
      const body = await searchJobs(request, {
        filter: {businessId: {$like: `${prefix}-*`}},
      });

      // then
      expect(body.items.map((item) => item.processInstanceKey)).toEqual([
        processInstanceKey,
      ]);
    }).toPass(defaultAssertionOptions);
  });

  test('Search jobs by Business ID combined with job type - only matching jobs', async ({
    request,
  }) => {
    // given
    const businessId = uniqueBusinessId('job-combined');
    const expected = await startTrackedInstance(
      request,
      firstProcessId,
      businessId,
    );
    await startTrackedInstance(request, secondProcessId, businessId);

    await expect(async () => {
      // when
      const body = await searchJobs(request, {
        filter: {businessId, type: firstTaskType},
      });

      // then
      expect(body.page.totalItems).toBe(1);
      expect(body.items[0].processInstanceKey).toBe(expected);
      expect(body.items[0].type).toBe(firstTaskType);
    }).toPass(defaultAssertionOptions);
  });

  test('Search jobs by Business ID with $neq - jobs without Business ID excluded', async ({
    request,
  }) => {
    // given
    const excludedBusinessId = uniqueBusinessId('job-neq-excluded');
    const excluded = await startTrackedInstance(
      request,
      firstProcessId,
      excludedBusinessId,
    );
    const expected = await startTrackedInstance(
      request,
      firstProcessId,
      uniqueBusinessId('job-neq-kept'),
    );
    const withoutBusinessId = await startTrackedInstance(
      request,
      firstProcessId,
    );

    await expect(async () => {
      // when
      const body = await searchJobs(request, {
        filter: {
          processInstanceKey: {$in: [excluded, expected, withoutBusinessId]},
          businessId: {$neq: excludedBusinessId},
        },
      });

      // then
      expect(body.items.map((item) => item.processInstanceKey)).toEqual([
        expected,
      ]);
    }).toPass(defaultAssertionOptions);
  });

  test('Search jobs by Business ID with $exists false - only jobs without Business ID', async ({
    request,
  }) => {
    // given
    const withBusinessId = await startTrackedInstance(
      request,
      firstProcessId,
      uniqueBusinessId('job-exists'),
    );
    const withoutBusinessId = await startTrackedInstance(
      request,
      firstProcessId,
    );

    await expect(async () => {
      // when
      const body = await searchJobs(request, {
        filter: {
          processInstanceKey: {$in: [withBusinessId, withoutBusinessId]},
          businessId: {$exists: false},
        },
      });

      // then
      expect(body.items.map((item) => item.processInstanceKey)).toEqual([
        withoutBusinessId,
      ]);
      expect(body.items[0].businessId ?? null).toBeNull();
    }).toPass(defaultAssertionOptions);
  });

  test('Search jobs by unknown Business ID - empty result', async ({
    request,
  }) => {
    // when
    const body = await searchJobs(request, {
      filter: {businessId: uniqueBusinessId('job-unknown')},
    });

    // then
    expect(body.items).toHaveLength(0);
    expect(body.page.totalItems).toBe(0);
  });

  test('Search jobs by Business ID with pagination - totalItems counts all matches', async ({
    request,
  }) => {
    // given
    const businessId = uniqueBusinessId('job-page');
    await startTrackedInstance(request, firstProcessId, businessId);
    await startTrackedInstance(request, secondProcessId, businessId);

    await expect(async () => {
      // when
      const body = await searchJobs(request, {
        filter: {businessId},
        page: {limit: 1},
      });

      // then
      expect(body.items).toHaveLength(1);
      expect(body.page.totalItems).toBe(2);
    }).toPass(defaultAssertionOptions);
  });

  test('Search jobs with Business ID of invalid type - bad request', async ({
    request,
  }) => {
    // when
    const res = await request.post(buildUrl(JOB_SEARCH_ENDPOINT), {
      headers: jsonHeaders(),
      data: {filter: {businessId: []}},
    });

    // then
    await assertBadRequest(res, /filter\.businessId/);
  });

  test('Batch update jobs with empty Business ID filter - bad request', async ({
    request,
  }) => {
    // when
    const res = await request.post(buildUrl('/jobs/batch-update'), {
      headers: jsonHeaders(),
      data: {
        filter: {businessId: {$in: []}},
        changeset: {priority: 10},
      },
    });

    // then
    // A dropped empty filter would widen the batch to every job, so it is rejected.
    await assertBadRequest(
      res,
      "The filter property 'businessId' must contain at least one value.",
      'INVALID_ARGUMENT',
    );
  });
});

test.describe('Job Search API - Business ID filter authorization', () => {
  let createdProcessInstanceKeys: string[] = [];
  let userWithReadPermission: UserWithToken;

  test.beforeAll(async ({request}) => {
    await deployWithSubstitutions('./resources/job_api_process.bpmn', {
      jobApiProcess: `${firstProcessId}-auth`,
      jobApiTaskType: `${firstTaskType}-auth`,
    });
    await deployWithSubstitutions('./resources/job_api_process.bpmn', {
      jobApiProcess: restrictedProcessId,
      jobApiTaskType: restrictedTaskType,
    });

    userWithReadPermission = await createUserWithResourceGrant(request);
    await createComponentAuthorization(request, {
      ownerId: userWithReadPermission.username,
      ownerType: 'USER',
      resourceId: `${firstProcessId}-auth`,
      resourceType: 'PROCESS_DEFINITION',
      permissionTypes: ['READ_PROCESS_INSTANCE'],
    });
  });

  test.afterEach(async () => {
    for (const processInstanceKey of createdProcessInstanceKeys) {
      await cancelProcessInstance(processInstanceKey);
    }
    createdProcessInstanceKeys = [];
  });

  test.afterAll(async ({request}) => {
    if (userWithReadPermission)
      await cleanupUsers(request, [userWithReadPermission.username]);
  });

  test('Search jobs by Business ID - only jobs of readable process definitions returned', async ({
    request,
  }) => {
    // given
    const businessId = uniqueBusinessId('job-auth');
    const readable = await startInstance(
      request,
      `${firstProcessId}-auth`,
      businessId,
    );
    const restricted = await startInstance(
      request,
      restrictedProcessId,
      businessId,
    );
    createdProcessInstanceKeys.push(readable, restricted);
    await searchJobKey(request, readable);
    await searchJobKey(request, restricted);

    await expect(async () => {
      // when
      const body = await searchJobs(
        request,
        {filter: {businessId}},
        userWithReadPermission.token,
      );

      // then
      // READ_PROCESS_INSTANCE is granted on one process only, so the other
      // job is left out of both the items and the total count.
      expect(body.items.map((item) => item.processInstanceKey)).toEqual([
        readable,
      ]);
      expect(body.page.totalItems).toBe(1);
    }).toPass(defaultAssertionOptions);
  });
});
