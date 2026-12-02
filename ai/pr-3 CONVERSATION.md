>show minimum start and startrun
>show minimum test executor workflow with single command
use mocks available, including adapter
>create db mock and happy path
>show executor outcome test similar to adapter suite
>why is basic acceptance still failing
❯ ./scripts/acceptance.sh "Triple Assay"
run: run-1613edfbf86b
>Move the driver mocks the executor uses into a shared test package. This is the one real boundary breach.
Move the driver's JetStream setup from adapter.go to nats.go.
Move required to common, and dataKey to messages.
>move multiple tests to suite shape
>use list of tests like in outcomes files for ease of use
>Stream-manager seam so Start and connectStreams can be unit-tested. 
>Test executor/nats.go with the bus fakes, including ack-only-on-nil. 
>results and scheduler are the same - scheduler owns step orchestration and returns decision to service
>move results to service and move dispatch to scheduler