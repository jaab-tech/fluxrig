# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0

*** Settings ***
Documentation     What an operator does to a running deployment, end to end, through
...               the Mixer API and a real Rack: pause, resume and restart a gear,
...               inject a message, share a tap between two viewers, retire and
...               restore versions of a scenario and a spec, set the log level of
...               a Rack, and shut it down. rack-a runs a sender and a receiver on
...               an internal wire. The receiver writes the FluxID of each message
...               it handles, so the suite sees what reached it.
Resource          ../../resources/common.resource
Library           fluxrigLibrary
Library           OperatorLibrary
Library           SpecLibrary
Library           OperatingSystem
Library           Collections
Suite Setup       Initialize Operator Actions Suite    ${CURDIR}
Suite Teardown    Teardown Test Environment

*** Variables ***
# Every port below is moved by FLUXRIG_TEST_PORT_OFFSET (lib/ports.py).
${PORT_OFFSET}    %{FLUXRIG_TEST_PORT_OFFSET=0}
${MIXER_PORT}     ${{ str(8090 + int($PORT_OFFSET)) }}
${API}            http://127.0.0.1:${MIXER_PORT}/api/v1
${SCENARIO_NAME}    operator_actions
${WORK_DIR}       ${EMPTY}
# The receiver handles a message every 100 ms. A pause is watched for longer
# than ten of those, so a gear that kept taking messages would show it.
${QUIET}          1.5s

*** Test Cases ***
Start The Rack
    [Documentation]    One Mixer and one Rack, and the scenario active.
    Generate Cluster Key    work_dir=${WORK_DIR}/mixer
    Start Mixer    config_file=${MIXER_CONFIG}    work_dir=${WORK_DIR}/mixer    alias=mixer
    Wait For Healthy    port=${MIXER_PORT}
    Start Rack    config_file=${SUITE_DIR}/configs/racks/rack_a.toml    work_dir=${WORK_DIR}/rack-a    mixer_home=${WORK_DIR}/mixer    alias=rack-a
    Ensure Rack Active    rack-a
    Import Scenario    mixer_port=${MIXER_PORT}    file_path=${SCENARIO_V1}
    Wait Until Keyword Succeeds    60s    1s    Received At Least    10

The Rack Lists Its Gears As Running
    ${g}=    Gear State    ${API}    rack-a    receiver
    Should Be Equal    ${g}[state]    running
    Should Contain    ${g}[inputs]    in    the receiver takes injected messages on its input port

A Paused Gear Takes No Message
    [Documentation]    A pause stops the receiver. The sender goes on, and its
    ...    messages wait in the lane of the wire.
    ${body}=    Create Dictionary    reason=a quiet hour for the suite
    Api Call    POST    ${API}/racks/rack-a/gears/receiver/pause    ${body}
    ${g}=    Gear State    ${API}    rack-a    receiver
    Should Be Equal    ${g}[state]    paused
    Should Be Equal    ${g}[reason]    a quiet hour for the suite
    ${before}=    Received Lines
    Sleep    ${QUIET}    reason=the receiver would write about fifteen messages in this time if it ran
    ${after}=    Received Lines
    Should Be Equal As Integers    ${after}    ${before}    the paused receiver wrote ${after} - ${before} messages

A Resumed Gear Takes Messages Again
    ${paused}=    Received Lines
    Api Call    POST    ${API}/racks/rack-a/gears/receiver/resume
    ${g}=    Gear State    ${API}    rack-a    receiver
    Should Be Equal    ${g}[state]    running
    Wait Until Keyword Succeeds    30s    500ms    Received More Than    ${paused + 5}

A Restarted Gear Runs Again
    ${received}=    Received Lines
    Api Call    POST    ${API}/racks/rack-a/gears/sender/restart
    ${g}=    Gear State    ${API}    rack-a    sender
    Should Be Equal    ${g}[state]    running
    Should Be True    ${g}[restarts] >= 1    the sender reports ${g}[restarts] restarts
    Wait Until Keyword Succeeds    30s    500ms    Received More Than    ${received + 5}

An Injected Message Reaches The Gear
    [Documentation]    The injection takes the path a wire delivers on. The answer
    ...    names the message, and the receiver writes its FluxID.
    ${body}=    Create Dictionary    payload_text={"injected": true}
    ${answer}=    Api Call    POST    ${API}/racks/rack-a/gears/receiver/ports/in/inject    ${body}
    Should Not Be Empty    ${answer}[flux_id]
    Wait Until Keyword Succeeds    30s    500ms    The Receiver Has Handled    ${answer}[flux_id]

An Injection Into An Unknown Port Is Refused
    ${body}=    Create Dictionary    payload_text=x
    Api Call    POST    ${API}/racks/rack-a/gears/receiver/ports/nope/inject    ${body}    expect_status=404

A Tap Stays Open While Another Viewer Holds It
    [Documentation]    Two viewers open the same tap. The first leaves and the tap
    ...    stays, with one viewer. The second leaves and the tap closes.
    ${tap}=    Set Variable    ${API}/racks/rack-a/gears/receiver/ports/in/tap
    ${one}=    Create Dictionary    ttl=1m    viewer=suite-one
    ${two}=    Create Dictionary    ttl=1m    viewer=suite-two
    Api Call    POST    ${tap}    ${one}
    Api Call    POST    ${tap}    ${two}
    ${t}=    Open Tap Of    ${API}    rack-a    receiver    in
    Should Be Equal As Integers    ${t}[viewers]    2
    Api Call    DELETE    ${tap}?viewer=suite-one
    ${t}=    Open Tap Of    ${API}    rack-a    receiver    in
    Should Not Be Equal    ${t}    ${None}    the tap closed while suite-two held it
    Should Be Equal As Integers    ${t}[viewers]    1
    Api Call    DELETE    ${tap}?viewer=suite-two
    ${t}=    Open Tap Of    ${API}    rack-a    receiver    in
    Should Be Equal    ${t}    ${None}    the tap stayed open after its last viewer left

A Retired Scenario Version Cannot Be Activated
    [Documentation]    Both versions go to the content store and v1.1.0 becomes
    ...    active, so v1.0.0 can be retired. The listing marks it, an
    ...    activation is refused, and a restore lifts the mark.
    Upload Scenario    ${API}    ${SCENARIO_V1}
    Upload Scenario    ${API}    ${SCENARIO_V1_1}
    Api Call    POST    ${API}/scenarios/${SCENARIO_NAME}/v1.1.0/activate
    ${body}=    Create Dictionary    reason=replaced by v1.1.0
    ${answer}=    Api Call    POST    ${API}/scenarios/${SCENARIO_NAME}/v1.0.0/retire    ${body}
    Should Be Equal    ${answer}[retired][reason]    replaced by v1.1.0
    ${items}=    Api Call    GET    ${API}/scenarios/${SCENARIO_NAME}
    ${old}=    Version Of    ${items}    v1.0.0
    Dictionary Should Contain Key    ${old}    retired
    Api Call    POST    ${API}/scenarios/${SCENARIO_NAME}/v1.0.0/activate    expect_status=409
    Api Call    DELETE    ${API}/scenarios/${SCENARIO_NAME}/v1.0.0/retire
    ${items}=    Api Call    GET    ${API}/scenarios/${SCENARIO_NAME}
    ${old}=    Version Of    ${items}    v1.0.0
    Dictionary Should Not Contain Key    ${old}    retired

The Active Scenario Version Cannot Be Retired
    Api Call    POST    ${API}/scenarios/${SCENARIO_NAME}/v1.1.0/retire    expect_status=409

A Spec Version Can Be Retired And Restored
    ${spec}=    Repository Path    examples    specs    iso8583-v87-ascii.yaml
    ${up}=    Upload Spec    mixer_port=${MIXER_PORT}    file_path=${spec}
    ${tag}=    Evaluate    $up["urn"].rsplit(":", 1)[-1]
    Api Call    POST    ${API}/specs/iso8583-v87-ascii/${tag}/retire
    ${items}=    Api Call    GET    ${API}/specs/iso8583-v87-ascii
    ${v}=    Version Of    ${items}    ${tag}
    Dictionary Should Contain Key    ${v}    retired
    Api Call    DELETE    ${API}/specs/iso8583-v87-ascii/${tag}/retire
    ${items}=    Api Call    GET    ${API}/specs/iso8583-v87-ascii
    ${v}=    Version Of    ${items}    ${tag}
    Dictionary Should Not Contain Key    ${v}    retired

The Log Level Of A Rack Can Be Set
    ${id}=    Rack Id By Name    ${API}    rack-a
    ${body}=    Create Dictionary    level=debug
    Api Call    POST    ${API}/racks/${id}/log-level    ${body}
    Wait Until Keyword Succeeds    30s    500ms    Rack Log Should Contain    Log Level Dynamically Updated

A Shut Down Rack Stops
    [Documentation]    The answer comes once, and the Rack drains and exits. Studio
    ...    cannot start it again: whatever started the Rack does.
    ${id}=    Rack Id By Name    ${API}    rack-a
    ${answer}=    Api Call    POST    ${API}/racks/${id}/shutdown
    Should Be Equal    ${answer}[status]    shutdown_command_sent
    Wait Until Keyword Succeeds    30s    500ms    Rack Log Should Contain    Received Shutdown Command
    Wait Until Keyword Succeeds    60s    1s    Process Should Have Exited    rack-a

*** Keywords ***
Initialize Operator Actions Suite
    [Arguments]    ${suite_path}
    Force Cleanup Environment
    ${wd}=    Setup Workspace    ${suite_path}    output_dir=${OUTPUT_DIR}
    Set Suite Variable    ${WORK_DIR}    ${wd}
    Set Suite Variable    ${SUITE_DIR}    ${suite_path}
    Set Suite Variable    ${MIXER_CONFIG}    ${suite_path}/configs/mixer/fluxrig-mixer.toml
    Set Suite Variable    ${SCENARIO_V1}    ${suite_path}/scenarios/operator_actions.yaml
    Set Suite Variable    ${SCENARIO_V1_1}    ${suite_path}/scenarios/operator_actions_v1_1.yaml
    # The Rack runs in its own directory, where the receiver writes.
    Set Suite Variable    ${RECEIVED_FILE}    ${wd}/rack-a/received.jsonl

Ensure Rack Active
    [Arguments]    ${name}
    Wait For Rack Registration    mixer_port=${MIXER_PORT}    rack_name=${name}
    ${status}=    Get Rack Status By Name    mixer_port=${MIXER_PORT}    rack_name=${name}
    IF    '${status}' == 'pending'
        ${mid}=    Wait For Pending Rack    mixer_port=${MIXER_PORT}
        Adopt Rack    mixer_port=${MIXER_PORT}    machine_id=${mid}    name=${name}
    END
    Wait Until Keyword Succeeds    30s    1s    Rack Should Be Active    ${name}
    Wait Until Keyword Succeeds    30s    500ms    Rack Log Should Contain    Listening for scenario updates

Rack Should Be Active
    [Arguments]    ${name}
    ${status}=    Get Rack Status By Name    mixer_port=${MIXER_PORT}    rack_name=${name}
    Should Be Equal    ${status}    active

Rack Log Should Contain
    [Arguments]    ${text}
    ${log}=    Get File    ${WORK_DIR}/rack-a/logs/rack.log
    Should Contain    ${log}    ${text}    rack-a has not logged "${text}" yet

Received Lines
    ${exists}=    Run Keyword And Return Status    File Should Exist    ${RECEIVED_FILE}
    IF    not ${exists}    RETURN    ${0}
    ${content}=    Get File    ${RECEIVED_FILE}
    ${lines}=    Evaluate    len([l for l in $content.splitlines() if l.strip()])
    RETURN    ${lines}

Received At Least
    [Arguments]    ${n}
    ${count}=    Received Lines
    Should Be True    ${count} >= ${n}    the receiver wrote ${count} messages, waiting for ${n}

Received More Than
    [Arguments]    ${n}
    ${count}=    Received Lines
    Should Be True    ${count} > ${n}    the receiver wrote ${count} messages, waiting for more than ${n}

The Receiver Has Handled
    [Arguments]    ${flux_id}
    ${ids}=    Flux Ids Received    ${RECEIVED_FILE}
    Should Contain    ${ids}    ${flux_id}    the receiver has not written ${flux_id}
