# CCMS Integration and Functional Test Cases

## 1. Document Information

| Item | Value |
|---|---|
| Document | CCMS Integration and Functional Test Cases |
| Purpose | Reference test-case format for the integration test specification |
| Scope | CCS, CCMS, MPD, task control, protection thresholds, and rack-status reporting |
| Version | 0.1 |
| Date | 2026-10-19 |
| Status | Draft for review |

## 2. Test-Case Format

Each test case shall contain the following information:

1. **Objective** – What function is being verified.
2. **Preconditions** – Required system state, configuration, and connected devices.
3. **Test Data / Stimulus** – Request, response, sensor value, timeout, or fault condition to be applied.
4. **Test Procedure** – The actions performed by the tester.
5. **Expected Result** – The observable result required for the test to pass.
6. **Failure Scenario** – The negative condition that shall be injected and the expected CCMS response.
7. **Evidence** – Message capture, database record, alarm record, log, or screenshot required for traceability.

Unless otherwise stated, a failure scenario is a separate negative test variation of the same test case.

## 3. Common Test Conditions

- CCMS, CCS, and the MPD test doubles or physical devices shall be connected through the configured communication interfaces.
- The test mapping shall contain 84 Storehouses, 168 Pallets, and 1,008 Cell positions.
- Each Storehouse shall contain a left pallet and a right pallet, with six cell positions per pallet.
- Test messages shall contain valid transaction identifiers, line identifiers, Storehouse identifiers, SerialBoardIDs, ProtectBoardIDs, and QRCodeIDs unless the test intentionally injects an invalid value.
- All timestamps shall be recorded in a common time zone and shall be traceable to the test execution time.
- The tester shall collect the request, response, CCMS log, task state, rack status, and alarm snapshot for every failed case.
- `ReturnCode` values used in these test cases are:

  | ReturnCode | Meaning |
  |---:|---|
  | 0 | OK |
  | 1 | NG |
  | 2 | Water |
  | 3 | NoResponse |

- Rack-status aggregation priority shall be **Water > NG > NoResponse > Other > OK**.

## 4. Test Case Summary

| ID | Test Item Name | Main Expected Result |
|---|---|---|
| C01-1 | Time Synchronization (W0001) | CCMS obtains the current time from CCS and updates the time successfully. |
| C01-2 | Alive Report (W0002) | CCMS reports its Online status to CCS. |
| C01-3 | Task Ready Timeout | CCMS closes the task connection when task startup is not ready within the allowed time. |
| C01-4 | MPD Heartbeat Timeout | CCMS stops monitoring and closes the task connection after an MPD heartbeat timeout. |
| C02-1 | Set Protection Parameters for MPD (W2002) | CCMS accepts the rack charging recipe and sends the configuration to the MPDs. |
| C02-2 | Switch Protection Parameter (W2003) | CCMS switches the MPD step through REST, CC, and END successfully. |
| C03-1 | Rack Status (W2004) – OK | CCMS reports `OK` when both pallet statuses are normal. |
| C03-2 | Rack Status (W2004) – NG | CCMS reports `NG` when at least one pallet reports NG. |
| C03-3 | Rack Status (W2004) – Water | CCMS reports `Water` when at least one pallet reports Water. |
| C04-1 | Rack Status (W2004) – NoResponse | CCMS reports `NoResponse` when the MPD status is missing or stale. |
| C05-1 | Stop Rack Operation (W2005) | CCMS completes the rack stop request and returns the correct result. |
| C06-1 | Two-Rack, Two-Round Routine Test | CCMS changes assignments only after the previous round has stopped. |
| C07-1 | Protection Activation Delay Time | Protection is activated only after the configured 60-second delay. |
| C07-2 | Over Voltage | Protection is activated at or above 4.18 V. |
| C07-3 | Under Voltage | Protection is activated at or below 0 V. |
| C07-4 | Over Voltage Slope | Protection is activated for a voltage increase of at least 300 mV within 5 seconds. |
| C07-5 | Over Wire Voltage | Protection is activated at or above 1,500 mV. |
| C07-6 | Over Wire Voltage Slope | Protection is activated for a wire-voltage increase of at least 1,500 mV within 4 seconds. |
| C07-7 | Over Current | Protection is activated at or above 25 A. |
| C07-8 | Under Current | Protection is activated at or below -1.5 A. |
| C07-9 | Over Temperature | Protection is activated at or above 45 °C. |
| C07-10 | Over Temperature Slope | Protection is activated for a temperature increase of at least 3.2 °C within 4 seconds. |
| C07-11 | Over Water Temperature | The second-stage temperature protection reports Water at or above 90.1 °C. |
| C07-12 | Over Setting Time | Protection is activated when the operating time reaches 210 minutes. |
| C07-13 | Over Temperature Frame | Protection is activated when the frame temperature rise reaches 3 °C. |

## 5. Detailed Test Cases

### C01-1 – Time Synchronization (W0001)

**Objective**

Verify that CCMS requests the current time from CCS and accepts a valid time response.

**Preconditions**

- CCMS is connected to CCS.
- CCS has a valid system time.
- No active task is required for this test.

**Test Data / Stimulus**

- Send a `SyncTimeRequest` using W0001.
- Return a valid current time and a valid transaction ID.
- The time difference shall be within the configured synchronization tolerance.

**Test Procedure**

1. Record the CCS reference time.
2. Send the W0001 request from CCMS to CCS.
3. Return a valid time response.
4. Verify the CCMS time and the generated W0001 XML fields.

**Expected Result**

- The message name is `SyncTimeRequest`.
- `RETURN/RETURNCODE` is `0`.
- `LINE_ID` is `SECCHARGE0100`.
- `TRANSACTIONID`, `TRX_ID`, and `TIME` are present.
- CCMS accepts the time and records a successful synchronization event.

**Failure Scenario**

- Return an invalid timestamp, a timestamp outside the allowed tolerance, or a malformed time string such as `not-a-time`.
- CCMS shall reject the time update, keep the previous valid time, record an error, and expose the failure in the test log.
- The test shall fail if CCMS accepts the invalid time or reports successful synchronization.

**Evidence**

- W0001 request and response.
- Before-and-after CCMS time.
- Synchronization log and return code.

### C01-2 – Alive Report (W0002)

**Objective**

Verify that CCMS reports its Online status to CCS through W0002.

**Preconditions**

- CCMS is running and connected to CCS.
- The communication channel is available.

**Test Data / Stimulus**

- Send an `AliveRequest` from CCMS.

**Test Procedure**

1. Trigger the W0002 alive-report operation.
2. Capture the XML message.
3. Validate the header, transaction fields, line ID, and return code.

**Expected Result**

- The message name is `AliveRequest`.
- `RETURN/RETURNCODE` is `0`.
- `LINE_ID` is `SECCHARGE0100`.
- `TRANSACTIONID` and `TRX_ID` are present.
- CCS records the CCMS status as Online.

**Failure Scenario**

- Disconnect the CCS channel, return a nonzero return code, or omit `TRANSACTIONID` or `TRX_ID`.
- CCMS shall record the alive-report failure and shall not mark the channel as successfully Online.
- The test shall fail if a malformed or failed alive report is treated as successful.

**Evidence**

- W0002 message capture.
- CCS Online-status record.
- CCMS communication log.

### C01-3 – Task Ready Timeout

**Objective**

Verify that CCMS waits for both MPD tasks to become ready and terminates startup when the ready condition is not achieved.

**Preconditions**

- A rack task is created for two SerialBoardIDs, for example `C00001` and `C00002`.
- Both task records exist in the task database.

**Test Data / Stimulus**

- Normal variation: both task records have `pid > 0`.
- Failure variation: only one task has `pid > 0`; the other task remains not ready until the maximum attempts are reached.

**Test Procedure**

1. Create the two task records.
2. Start the task-ready check.
3. Verify that CCMS requires both SerialBoardIDs to be ready.
4. For the failure variation, keep one task in the not-ready state.

**Expected Result**

- The normal variation returns task-ready success only when both tasks are ready.
- The failure variation returns task-ready failure after the configured timeout or maximum attempts.
- CCMS shall not continue the task as ready and shall close the task connection or task startup sequence.

**Failure Scenario**

- One MPD process fails to start, has no valid PID, or does not update its task record.
- CCMS shall not start the charging flow with only one ready MPD.
- The test shall fail if the task proceeds with a missing MPD or remains active indefinitely.

**Evidence**

- Task table records before and after the timeout.
- Task-ready polling log.
- Process and connection state.

### C01-4 – MPD Heartbeat Timeout

**Objective**

Verify that CCMS stops monitoring and closes the task connection when an MPD heartbeat timeout occurs.

**Preconditions**

- An active MPD task is running.
- Active MPD heartbeat timeout is configured to 60 seconds.
- A standby MPD shall use the 7,200-second timeout threshold.

**Test Data / Stimulus**

- Stop returning heartbeat responses from the active MPD.

**Test Procedure**

1. Record the last successful heartbeat time.
2. Suppress the MPD heartbeat response.
3. Verify the behavior immediately before the timeout.
4. Verify the behavior at and after 60 seconds.

**Expected Result**

- No task termination occurs before the active 60-second threshold.
- At 60 seconds without a heartbeat response, the MPD connection is timed out.
- CCMS stops monitoring the MPD, clears the active task record, closes the task connection, and records a heartbeat-timeout alarm.
- A standby MPD is evaluated against the 7,200-second threshold.

**Failure Scenario**

- The MPD remains silent beyond the configured threshold, but CCMS continues monitoring or continues writing the task as active.
- CCMS shall stop monitoring and close the task connection.
- The test shall fail if CCMS reports the MPD as healthy after timeout or if the task remains active without a valid heartbeat.

**Evidence**

- Heartbeat timestamps and response history.
- Task-table clear operation.
- CCMS error log and alarm snapshot.

### C02-1 – Set Protection Parameters for MPD (W2002)

**Objective**

Verify that CCMS accepts the rack recipe and sends valid protection parameters to both MPDs.

**Preconditions**

- The rack mapping contains valid left and right MPD assignments.
- The W2002 request contains the expected recipe and protection-parameter keys.
- The standard recipe contains `START_CC`, `REST`, and `END` steps.

**Test Data / Stimulus**

- Send a W2002 `StoreHouseStatusRequest` with the configured protection parameters.
- The required threshold values include 4.18 V, 0 V, 300 mV/5 s, 25 A, -1.5 A, 45 °C, 3.2 °C/4 s, 1,500 mV, 60 s, 210 min, 90.1 °C, and 3 °C frame rise.

**Test Procedure**

1. Send the W2002 request for one Storehouse.
2. Verify that three recipe steps are generated.
3. Verify that both MPDs receive the correct configuration.
4. Return successful MPD acknowledgements.
5. Verify the W2002 reply and task state.

**Expected Result**

- CCMS accepts the W2002 request.
- The recipe contains the expected steps and protection parameters.
- Both MPDs receive the configuration.
- The reply is `StoreHouseStatusReply` with `RETURN/RETURNCODE = 0`.
- The task enters the configured operating state.

**Failure Scenario**

Inject one of the following conditions:

- A required protection key is missing.
- An unknown protection key is present.
- A key uses incorrect case.
- A numeric protection value is invalid.
- A protection value differs between the CCS request and the CCMS configuration.
- One MPD does not acknowledge the configuration.

CCMS shall reject the complete W2002 configuration, shall not apply a partial recipe, shall return an NG/failure result, and shall record the validation or communication error. The test shall fail if the request is partially accepted or if the task starts with an invalid recipe.

**Evidence**

- W2002 request and reply.
- MPD configuration messages.
- Parsed recipe and protection-parameter record.
- Task state and validation log.

### C02-2 – Switch Protection Parameter (W2003)

**Objective**

Verify that CCMS switches the MPD operating step through `REST`, `CC`, and `END`.

**Preconditions**

- A W2002 task has completed successfully.
- Both MPDs are connected and ready.
- The next recipe step is known by CCMS.

**Test Data / Stimulus**

- Send W2003 step requests for `REST`, `CC`, and `END`.
- Return `ReturnCode = 0` from both MPDs for the positive variation.

**Test Procedure**

1. Request the next step through W2003.
2. Verify the step and protection parameters sent to both MPDs.
3. Return MPD acknowledgements.
4. Verify the W2003 reply and task-step update.
5. Repeat for `REST`, `CC`, and `END`.

**Expected Result**

- The MPD step changes to the requested step.
- The task step is updated only after the required acknowledgements are received.
- The reply is `StoreHouseStepCheckReply`.
- `NGStatus` is `OK` and `RETURN/RETURNCODE` is `0`.

**Failure Scenario**

- One MPD returns `ReturnCode = 1`, returns an incorrect message name, returns a mismatched step, or does not respond.
- CCMS shall return an NG/failure result, shall not report the step as successfully completed, and shall not advance the shared task state as if both MPDs had accepted the step.
- The test shall fail if one MPD fails while the W2003 reply is still reported as `OK`.

**Evidence**

- W2003 request and reply.
- MPD step-switch messages and acknowledgements.
- Task-step record before and after the request.

### C03-1 – Rack Status (W2004) – OK

**Objective**

Verify that W2004 reports a normal rack when both pallet statuses are `OK`.

**Preconditions**

- Valid and current status data exists for both left and right pallets.
- Both pallets report `ReturnCode = 0`.

**Test Data / Stimulus**

- Left pallet: `ReturnCode = 0`.
- Right pallet: `ReturnCode = 0`.

**Test Procedure**

1. Submit a W2004 `StoreHouseNGCheckRequest`.
2. Read the combined rack response.
3. Verify the status and return code.

**Expected Result**

- The reply is `StoreHouseNGCheckReply`.
- `BODY/NGStatus` is `OK`.
- `RETURN/RETURNCODE` is `0`.
- The Storehouse ID and transaction identifiers match the request.

**Failure Scenario**

- Provide stale, missing, or malformed status for one pallet while the other pallet reports `OK`.
- The rack shall not be reported as `OK`; the missing or invalid pallet shall be handled as `NoResponse` or as the applicable higher-priority status.
- The test shall fail if old status data is incorrectly reported as current `OK`.

**Evidence**

- W2004 request and reply.
- Cached left/right pallet status.
- Status age and source message timestamps.

### C03-2 – Rack Status (W2004) – NG

**Objective**

Verify that W2004 reports `NG` when one pallet reports NG and no higher-priority Water condition exists.

**Preconditions**

- Both pallet statuses are current.
- One pallet reports `ReturnCode = 1` and the other reports `ReturnCode = 0`.

**Test Data / Stimulus**

- Left pallet: `ReturnCode = 1` with an NG error message.
- Right pallet: `ReturnCode = 0`.

**Test Procedure**

1. Submit W2004.
2. Verify the aggregated status.
3. Verify the error information identifies the affected pallet.

**Expected Result**

- `BODY/NGStatus` is `NG`.
- `RETURN/RETURNCODE` is `1`.
- The affected pallet is included in the error information when applicable.
- The normal pallet does not hide the NG result.

**Failure Scenario**

- Send `ReturnCode = 1` from one pallet and `ReturnCode = 0` from the other, but omit or corrupt the NG information.
- CCMS shall still report `NG` and shall not downgrade the rack to `OK`.
- The test shall fail if the reply is `OK` or if the wrong pallet is identified.

**Evidence**

- Both pallet status payloads.
- W2004 reply.
- Error information and rack-status cache.

### C03-3 – Rack Status (W2004) – Water

**Objective**

Verify that Water has priority over NG and OK in rack-status aggregation.

**Preconditions**

- Both pallet statuses are current.
- At least one pallet reports `ReturnCode = 2`.

**Test Data / Stimulus**

- Left pallet: `ReturnCode = 2`.
- Right pallet: `ReturnCode = 1` or `ReturnCode = 0`.

**Test Procedure**

1. Submit W2004.
2. Verify the status priority and return code.
3. Verify that Water information is preserved in the response and alarm record.

**Expected Result**

- `BODY/NGStatus` is `Water`.
- `RETURN/RETURNCODE` is `2`.
- Water is reported even when the other pallet reports NG or OK.
- The affected pallet and relevant error information are traceable.

**Failure Scenario**

- Send one Water status together with one NG or OK status.
- CCMS shall not report `NG` or `OK`; Water shall remain the aggregated result.
- The test shall fail if the priority order is incorrect or if Water is downgraded.

**Evidence**

- Left/right return codes.
- W2004 reply.
- Alarm snapshot and error information.

### C04-1 – Rack Status (W2004) – NoResponse

**Objective**

Verify that CCMS reports `NoResponse` when an MPD does not provide a current rack status.

**Preconditions**

- The rack status validity period is configured.
- The W3001/MPD status source is available for the positive variation.

**Test Data / Stimulus**

- Failure variation: omit a pallet response or provide a status older than the validity period.

**Test Procedure**

1. Submit a W2004 request without a valid current response from one or both pallets.
2. Allow the status timeout to expire.
3. Verify the generated status cache and W2004 reply.

**Expected Result**

- Missing or stale pallet data is replaced by a `NoResponse` record.
- The affected record contains `MessageName = NoResponse` and `ReturnCode = 3`.
- If no higher-priority fault exists, `BODY/NGStatus` is `NoResponse`.
- `RETURN/RETURNCODE` is `3`.

**Failure Scenario**

- Send no response from the left MPD, the right MPD, or both MPDs.
- CCMS shall not reuse stale data as a current healthy status.
- The test shall fail if the reply is `OK`, if the missing side is not identified, or if the request waits indefinitely.

**Evidence**

- Last valid status timestamp.
- Generated `NoResponse` cache record.
- W2004 request and reply.

### C05-1 – Stop Rack Operation (W2005)

**Objective**

Verify that CCMS processes the rack stop request and returns the correct completion status.

**Preconditions**

- A rack task is active or has a completion status available.
- Both pallet records are associated with the same Storehouse.

**Test Data / Stimulus**

- Positive variation: both pallets return `ReturnCode = 0`.
- Failure variation: one pallet returns `ReturnCode = 1` with a stop-failure message.

**Test Procedure**

1. Send a W2005 `JudgmentCompletionNotificationRequest`.
2. Return the completion status from both pallets.
3. Verify the task state, response message, and return code.

**Expected Result**

- The reply is `JudgmentCompletionNotificationReply`.
- When both pallets return OK, `RETURN/RETURNCODE` is `0`.
- The active task is completed or cleared according to the configured stop procedure.

**Failure Scenario**

- One pallet returns `ReturnCode = 1` and a nonempty `ReturnMessage`.
- CCMS shall return `RETURN/RETURNCODE = 1`, preserve the failure message, and record the stop failure.
- The test shall fail if a failed stop is reported as successful or if the failed pallet information is lost.

**Evidence**

- W2005 request and reply.
- Completion payloads from both pallets.
- Task-table state and stop-failure log.

### C06-1 – Two-Rack, Two-Round Routine Test

**Objective**

Verify that two Storehouses can complete two consecutive operating rounds and that the second-round mapping is applied only after the first round has stopped.

**Preconditions**

- Round 1 contains two active Storehouses.
- Each Storehouse has left and right pallet assignments.
- Round 2 contains a different valid assignment.

**Test Data / Stimulus**

- Round 1 example:
  - Storehouse 1: `C00001` / `C00002`
  - Storehouse 2: `C00003` / `C00004`
- Round 2 example:
  - Storehouse 1: `C00003` / `C00004`
  - Storehouse 2: `C00001` / `C00009`

**Test Procedure**

1. Start Round 1 with W2002.
2. Verify both racks are active with the Round 1 assignments.
3. Stop both racks with W2005.
4. Switch the mapping to Round 2.
5. Start Round 2 with W2002.
6. Verify the new assignments and event order.

**Expected Result**

- Both Round 1 racks complete their stop sequence.
- The mapping changes only after the required W2005 operations.
- Round 2 starts with the new assignments.
- The expected order is:

  ```text
  W2005:Storehouse 1
  W2005:Storehouse 2
  Mapping switch
  W2002:Storehouse 1
  W2002:Storehouse 2
  ```

**Failure Scenario**

- Attempt to apply Round 2 before one Round 1 rack has completed W2005.
- CCMS shall reject or defer the new assignment and shall not mix Round 1 and Round 2 tasks.
- The test shall fail if a new MPD assignment is active while the previous task is still running or if the wrong SerialBoardID is sent to a Storehouse.

**Evidence**

- Mapping snapshots for both rounds.
- W2002/W2005 message sequence.
- Task records and event trace.

## 6. Protection Threshold Test Cases

The following C07 cases shall be executed with a normal value below the threshold, a boundary value at the threshold, and a value above the threshold where applicable. The negative variation shall confirm that a value just below the threshold does not trigger the corresponding protection.

For each triggered protection, the tester shall verify the MPD protection status, CCMS alarm handling, W1001 report where applicable, task state, and recorded measurement value.

### C07-1 – Protection Activation Delay Time

- **Threshold:** 60 seconds.
- **Stimulus:** Create a protection condition and maintain it continuously.
- **Pass condition:** No protection action occurs before 60 seconds; protection is reported at or after 60 seconds.
- **Failure scenario:** The condition is removed before 60 seconds. No protection event shall be reported. The test fails if CCMS reports protection early or fails to report a continuously maintained condition after the delay.

### C07-2 – Over Voltage

- **Threshold:** `Cell voltage >= 4.18 V`.
- **Stimulus:** Apply 4.17 V, then 4.18 V, then a value above 4.18 V.
- **Pass condition:** 4.17 V does not trigger over-voltage protection; 4.18 V and higher trigger the configured protection response.
- **Failure scenario:** Apply 4.17 V for the complete evaluation period. No over-voltage alarm shall be generated. The test fails if the boundary is handled incorrectly.

### C07-3 – Under Voltage

- **Threshold:** `Cell voltage <= 0 V`.
- **Stimulus:** Apply 0.01 V, then 0 V, then a negative test value if the test equipment supports it.
- **Pass condition:** 0.01 V does not trigger under-voltage protection; 0 V or lower triggers the configured protection response.
- **Failure scenario:** Maintain a value above 0 V. No under-voltage alarm shall be generated. The test fails if a positive voltage is treated as under-voltage.

### C07-4 – Over Voltage Slope

- **Threshold:** Voltage increase `>= 300 mV within 5 seconds`.
- **Stimulus:** Apply a voltage increase of 299 mV within 5 seconds, then 300 mV within 5 seconds.
- **Pass condition:** 299 mV does not trigger the slope protection; 300 mV or higher triggers the protection response.
- **Failure scenario:** Apply the same 300 mV increase over more than 5 seconds. The slope condition shall not be considered satisfied. The test fails if the time window is ignored.

### C07-5 – Over Wire Voltage

- **Threshold:** `Wire voltage >= 1,500 mV`.
- **Stimulus:** Apply 1,499 mV and then 1,500 mV to the monitored wire-voltage channel.
- **Pass condition:** 1,499 mV does not trigger protection; 1,500 mV or higher triggers the wire-voltage protection response.
- **Failure scenario:** Keep all wire-voltage channels below 1,500 mV. No over-wire-voltage alarm shall be generated. The test fails if a below-threshold value is reported as abnormal.

### C07-6 – Over Wire Voltage Slope

- **Threshold:** Wire-voltage increase `>= 1,500 mV within 4 seconds`.
- **Stimulus:** Apply a 1,499 mV increase within 4 seconds, then a 1,500 mV increase within 4 seconds.
- **Pass condition:** Only the boundary value or higher within the configured time window triggers the slope protection.
- **Failure scenario:** Apply the same increase over more than 4 seconds. The protection shall not be triggered by slope alone. The test fails if the time window or boundary comparison is incorrect.

### C07-7 – Over Current

- **Threshold:** `Current >= 25 A`.
- **Stimulus:** Apply 24.99 A, then 25 A, then a value above 25 A.
- **Pass condition:** 24.99 A does not trigger over-current protection; 25 A or higher triggers the configured protection response.
- **Failure scenario:** Maintain current below 25 A. No over-current alarm shall be generated. The test fails if the alarm is generated below the threshold.

### C07-8 – Under Current

- **Threshold:** `Current <= -1.5 A`.
- **Stimulus:** Apply -1.49 A, then -1.5 A, then a value below -1.5 A.
- **Pass condition:** -1.49 A does not trigger under-current protection; -1.5 A or lower triggers the configured protection response.
- **Failure scenario:** Apply a current above -1.5 A. No under-current alarm shall be generated. The test fails if the sign or boundary comparison is reversed.

### C07-9 – Over Temperature

- **Threshold:** `Cell temperature >= 45 °C`.
- **Stimulus:** Apply 44.9 °C, then 45 °C, then a value above 45 °C.
- **Pass condition:** 44.9 °C does not trigger over-temperature protection; 45 °C or higher triggers the configured protection response.
- **Failure scenario:** Maintain temperature below 45 °C. No over-temperature alarm shall be generated. The test fails if a below-threshold value triggers protection.

### C07-10 – Over Temperature Slope

- **Threshold:** Temperature increase `>= 3.2 °C within 4 seconds`.
- **Stimulus:** Apply a 3.19 °C increase within 4 seconds, then a 3.2 °C increase within 4 seconds.
- **Pass condition:** 3.19 °C does not trigger the slope protection; 3.2 °C or higher within 4 seconds triggers protection.
- **Failure scenario:** Apply a 3.2 °C increase over more than 4 seconds. The slope condition shall not be considered satisfied. The test fails if the time window is ignored.

### C07-11 – Over Water Temperature

- **Threshold:** `Cell temperature >= 90.1 °C`.
- **Stimulus:** Apply 90.0 °C, then 90.1 °C, then a value above 90.1 °C.
- **Pass condition:** 90.0 °C does not trigger the Water condition; 90.1 °C or higher causes the MPD to report `ReturnCode = 2` and CCMS to report `Water`.
- **Failure scenario:** Apply 90.1 °C or higher but return `ReturnCode = 1` or `OK`. The test fails if CCMS does not preserve the Water result or downgrades it to NG.

### C07-12 – Over Setting Time

- **Threshold:** Operating time `>= 210 minutes`.
- **Stimulus:** Run the task for 209 minutes, then reach 210 minutes.
- **Pass condition:** No timeout protection is reported before 210 minutes; the configured timeout response is reported at or after 210 minutes.
- **Failure scenario:** Stop or reset the timer before 210 minutes. No timeout alarm shall be generated. The test fails if the timer is not started, is reset unexpectedly, or triggers early.

### C07-13 – Over Temperature Frame

- **Threshold:** Frame temperature rise `>= 3 °C`.
- **Stimulus:** Apply a 2.9 °C frame rise, then a 3.0 °C frame rise.
- **Pass condition:** 2.9 °C does not trigger frame-temperature protection; 3.0 °C or higher triggers the configured protection response.
- **Failure scenario:** Apply a temperature rise below 3 °C across the configured frame window. No frame-temperature alarm shall be generated. The test fails if a single-cell value is incorrectly treated as a frame rise or if the boundary is handled incorrectly.

## 7. Failure-Case Recording Format

For every failed or negative test variation, record the following information:

| Field | Required Content |
|---|---|
| Test Case ID | For example, `C04-1-N01` |
| Trigger Condition | Exact invalid message, timeout, sensor value, or missing response |
| Expected Protection | Expected alarm, status, return code, task action, or connection action |
| Actual Result | Actual message, status, return code, and task state |
| First Failure Time | Timestamp of the first incorrect or missing behavior |
| Evidence | Message capture, log, database record, alarm snapshot, and screenshot if applicable |
| Result | Pass, Fail, Blocked, or Not Executed |
| Defect Reference | Issue number or corrective-action reference |

## 8. Current Automation Traceability

The following existing automated tests provide implementation traceability for this reference document:

| Test Area | Existing Automated Test Source |
|---|---|
| W0001/W0002 | `tests/test_functional_automation.py` – `test_c01_time_sync_boundary_and_invalid_input`, `test_c01_time_sync_and_alive_xml_contract` |
| Task-ready timeout | `test_c01_task_ready_requires_both_serial_tasks` |
| Active MPD heartbeat timeout | `test_c01_mpd_heartbeat_timeout_uses_60_second_threshold` |
| W2002 recipe and protection parameters | `test_c02_w2002_has_three_steps_and_all_c07_thresholds`, `test_c02_w2002_config_parser_accepts_exact_recipe_and_rejects_whole_request_on_mismatch` |
| W2003 step switching | `test_c02_w2003_switch_protection_parameter_reply` |
| W2004 OK/NG/Water | `test_c03_w2004_status_priority_ok_ng_water` |
| W2004 NoResponse | `test_c04_w2004_missing_rack_is_no_response`, `test_w2004_stale_w3001_status_becomes_no_response` |
| W2005 stop result | `test_c05_w2005_stop_reply_ok_and_exception` |
| Two-rack/two-round sequence | `test_c06_two_rack_two_round_sequence_changes_assignments_only_after_stop` |
| C07 thresholds | `test_c07_threshold_values_match_function_test_table`, `test_c07_remaining_wire_and_delay_thresholds` |
| Alarm escalation | `test_w1001_alarm_report_is_driven_by_esp_return_code`, `test_w1001_w2005_w2004_message_order_is_explicit` |
| End-to-end message flow | `tests/test_e2e_ccms_flow.py` |

## 9. Test Execution Record

The tester shall execute the following command before formal integration testing and attach the output to the test report:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The test report shall include the execution date, software revision, configuration revision, test environment, test operator, and the pass/fail result of every case.
