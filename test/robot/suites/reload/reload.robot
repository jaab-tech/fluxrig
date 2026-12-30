# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0

*** Settings ***
Documentation     A scenario reload, or a Rack that restarts, loses no message on a
...               guaranteed wire. rack-a sends numbered messages to rack-b over a
...               guaranteed wire. The scenario is activated again twice while
...               traffic runs, so both Racks stop their gears and wires and start
...               them again. Then rack-b stops and starts again, once with the
...               consumer of its wire still on the server and once without it. A
...               publisher outside the Racks keeps sending on the same subject the
...               whole time. Every message the stream holds must reach the
...               receiver: the wire of rack-b resumes where it stopped, or, when
...               its consumer is gone, at the activation.
Resource          ../../resources/common.resource
Library           fluxrigLibrary
Library           NATSLibrary
Library           OperatingSystem
Suite Setup       Initialize Reload Suite    ${CURDIR}
Suite Teardown    Teardown Test Environment

*** Variables ***
# Every port below is moved by FLUXRIG_TEST_PORT_OFFSET (lib/ports.py).
${PORT_OFFSET}    %{FLUXRIG_TEST_PORT_OFFSET=0}
${MIXER_PORT}     ${{ str(8090 + int($PORT_OFFSET)) }}
${NATS_URL}       nats://localhost:${{ 4222 + int($PORT_OFFSET) }}
${SUBJECT}        flux.msg.rack-a.sender.out
${STREAM}         flux-msg
${RACK_B_WIRES}    fw_rack-b_
${WORK_DIR}       ${EMPTY}

*** Test Cases ***
Start The Cluster
    [Documentation]    One Mixer and two Racks, both active before the scenario.
    Generate Cluster Key    work_dir=${WORK_DIR}/mixer
    Start Mixer    config_file=${MIXER_CONFIG}    work_dir=${WORK_DIR}/mixer    alias=mixer
    Wait For Healthy    port=${MIXER_PORT}
    Start Rack    config_file=${SUITE_DIR}/configs/racks/rack_a.toml    work_dir=${WORK_DIR}/rack-a    mixer_home=${WORK_DIR}/mixer    alias=rack-a
    Ensure Rack Active    rack-a
    Start Rack    config_file=${SUITE_DIR}/configs/racks/rack_b.toml    work_dir=${WORK_DIR}/rack-b    mixer_home=${WORK_DIR}/mixer    alias=rack-b
    Ensure Rack Active    rack-b

Traffic Flows Before The Reload
    [Documentation]    The receiver writes what it handles before anything reloads.
    Import Scenario    mixer_port=${MIXER_PORT}    file_path=${SCENARIO}
    Wait Until Keyword Succeeds    60s    1s    Received At Least    20

Two Reloads While Traffic Runs Lose Nothing
    [Documentation]    Each activation makes both Racks apply the scenario again.
    ...    A publisher outside the Racks sends on the wire subject the
    ...    whole time, so messages reach the bus while rack-b has no
    ...    consumer. The check compares the receiver with what the stream
    ...    holds.
    [Teardown]    Run Keyword And Ignore Error    Stop Background Publisher
    Start Background Publisher    ${SUBJECT}    interval_ms=2    url=${NATS_URL}
    ${before}=    Received Lines
    Import Scenario    mixer_port=${MIXER_PORT}    file_path=${SCENARIO}
    Wait Until Keyword Succeeds    60s    1s    Received More Than    ${before + 100}
    ${between}=    Received Lines
    Import Scenario    mixer_port=${MIXER_PORT}    file_path=${SCENARIO}
    Wait Until Keyword Succeeds    60s    1s    Received More Than    ${between + 100}
    ${sent}=    Stop Background Publisher
    # The whole stream, from the first activation on: rack-b starts its wire
    # at the time of the activation, so what rack-a sent before rack-b
    # subscribed arrives too.
    ${streamed}=    Every Streamed Message Should Arrive    ${SUBJECT}    ${RECEIVED_FILE}
    ...    timeout=120    quiet=5    url=${NATS_URL}
    Log    ${streamed} messages crossed two reloads, ${sent} of them from the publisher, none lost

A Rack That Restarts Gets What Was Sent While It Was Down
    [Documentation]    rack-b stops while the publisher keeps sending on its wire,
    ...    and starts again. Its wire binds the consumer it left on the
    ...    server, so what reached the bus while it was down arrives.
    [Teardown]    Run Keyword And Ignore Error    Stop Background Publisher
    Restart Rack B While Traffic Runs    delete_consumer=${FALSE}

A Rack Whose Consumer Is Gone Starts At The Activation
    [Documentation]    The same, with the consumer of rack-b's wire deleted while
    ...    rack-b is down, as the server does once the inactivity limit
    ...    passes. rack-b creates it again when it gets the scenario, at the
    ...    time of the activation, so what reached the bus while it was down
    ...    still arrives. Some messages arrive twice.
    [Teardown]    Run Keyword And Ignore Error    Stop Background Publisher
    Restart Rack B While Traffic Runs    delete_consumer=${TRUE}

*** Keywords ***
Initialize Reload Suite
    [Arguments]    ${suite_path}
    Force Cleanup Environment
    ${wd}=    Setup Workspace    ${suite_path}    output_dir=${OUTPUT_DIR}
    Set Suite Variable    ${WORK_DIR}    ${wd}
    Set Suite Variable    ${SUITE_DIR}    ${suite_path}
    Set Suite Variable    ${MIXER_CONFIG}    ${suite_path}/configs/mixer/fluxrig-mixer.toml
    Set Suite Variable    ${SCENARIO}    ${suite_path}/scenarios/reload.yaml
    # The Rack runs in its own directory, where the receiver writes.
    Set Suite Variable    ${RECEIVED_FILE}    ${wd}/rack-b/received.jsonl

Ensure Rack Active
    [Arguments]    ${name}
    Wait For Rack Registration    mixer_port=${MIXER_PORT}    rack_name=${name}
    ${status}=    Get Rack Status By Name    mixer_port=${MIXER_PORT}    rack_name=${name}
    ${adopted}=    Set Variable    ${FALSE}
    IF    '${status}' == 'pending'
        ${mid}=    Wait For Pending Rack    mixer_port=${MIXER_PORT}
        Adopt Rack    mixer_port=${MIXER_PORT}    machine_id=${mid}    name=${name}
        ${adopted}=    Set Variable    ${TRUE}
    END
    Wait Until Keyword Succeeds    30s    1s    Rack Should Be Active    ${name}
    # An adopted Rack restarts its session with the new passport. A scenario
    # activated during that restart reaches it later, as the push of a Rack
    # that connects, and its wires then start at new messages.
    Wait Until Keyword Succeeds    30s    500ms    Rack Should Listen For Scenarios    ${name}    ${adopted}

Rack Should Listen For Scenarios
    [Arguments]    ${name}    ${restarted}
    ${log}=    Get File    ${WORK_DIR}/${name}/logs/rack.log
    ${listening}=    Evaluate    $log.rfind("Listening for scenario updates")
    ${restart}=    Evaluate    $log.rfind("Restarting Session")
    Should Be True    ${listening} >= 0    ${name} does not listen for scenarios yet
    IF    ${restarted}
        Should Be True    ${restart} >= 0 and ${listening} > ${restart}
        ...    ${name} has not restarted its session after the adoption yet
    END

Restart Rack B While Traffic Runs
    [Arguments]    ${delete_consumer}
    Start Background Publisher    ${SUBJECT}    interval_ms=2    url=${NATS_URL}
    ${before}=    Received Lines
    Wait Until Keyword Succeeds    60s    1s    Received More Than    ${before + 50}
    Stop Process    rack-b
    IF    ${delete_consumer}
        ${deleted}=    Delete Consumers    ${STREAM}    ${RACK_B_WIRES}    url=${NATS_URL}
        Should Be Equal As Integers    ${deleted}    1    rack-b reads one wire
    END
    # Messages reach the bus while rack-b is down.
    ${down}=    Streamed Message Count    ${SUBJECT}    url=${NATS_URL}
    Wait Until Keyword Succeeds    30s    500ms    Streamed More Than    ${down + 200}
    ${received}=    Received Lines
    Start Rack    config_file=${SUITE_DIR}/configs/racks/rack_b.toml    work_dir=${WORK_DIR}/rack-b    mixer_home=${WORK_DIR}/mixer    alias=rack-b
    Wait Until Keyword Succeeds    60s    1s    Received More Than    ${received + 200}
    ${sent}=    Stop Background Publisher
    ${streamed}=    Every Streamed Message Should Arrive    ${SUBJECT}    ${RECEIVED_FILE}
    ...    timeout=120    quiet=5    url=${NATS_URL}
    Log    ${streamed} messages crossed a restart of rack-b, ${sent} of them from the publisher, none lost

Streamed More Than
    [Arguments]    ${n}
    ${count}=    Streamed Message Count    ${SUBJECT}    url=${NATS_URL}
    Should Be True    ${count} > ${n}    the stream holds ${count} messages on ${SUBJECT}, waiting for more than ${n}

Rack Should Be Active
    [Arguments]    ${name}
    ${status}=    Get Rack Status By Name    mixer_port=${MIXER_PORT}    rack_name=${name}
    Should Be Equal    ${status}    active

Received Lines
    ${exists}=    Run Keyword And Return Status    File Should Exist    ${RECEIVED_FILE}
    IF    not ${exists}    RETURN    ${0}
    ${count}=    Get Line Count    ${RECEIVED_FILE}
    RETURN    ${count}

Received At Least
    [Arguments]    ${n}
    ${count}=    Received Lines
    Should Be True    ${count} >= ${n}    the receiver wrote ${count} messages, waiting for ${n}

Received More Than
    [Arguments]    ${n}
    ${count}=    Received Lines
    Should Be True    ${count} > ${n}    the receiver wrote ${count} messages, still ${n} after the reload

Get Line Count
    [Arguments]    ${path}
    ${content}=    Get File    ${path}
    ${lines}=    Get Line Count From Text    ${content}
    RETURN    ${lines}

Get Line Count From Text
    [Arguments]    ${text}
    ${lines}=    Evaluate    len([l for l in $text.splitlines() if l.strip()])
    RETURN    ${lines}
