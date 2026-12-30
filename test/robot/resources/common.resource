Library    ISO8583Library
Library    fluxrigLibrary

*** Variables ***
# Every port below is moved by FLUXRIG_TEST_PORT_OFFSET (lib/ports.py).
${PORT_OFFSET}    %{FLUXRIG_TEST_PORT_OFFSET=0}
${ISO_HOST}      localhost
${ISO_PORT}      ${{ str(8583 + int($PORT_OFFSET)) }}
${MOCK_PORT}     ${{ str(8590 + int($PORT_OFFSET)) }}
${REPORT_DIR}    ${CURDIR}/../results    # Robot Framework global results

*** Keywords ***
Setup Test Environment
    [Documentation]    Starts the Go Echo Server for Performance tests
    Start Echo Server  port=${MOCK_PORT}

Teardown Test Environment
    [Documentation]    Stops any active artifacts and processes
    Run Keyword And Ignore Error    Stop Echo Server
    Run Keyword And Ignore Error    Stop All Load Generators
    Run Keyword And Ignore Error    Stop All Processes
