Instruments: 
* liquid handler
* incubator
* plate reader

One thing at a time: each one is blocked whilst working

plate reader produces a data file for every read
* input: single read
* output: data file
* can access NATS/Storage

driver: runs next to each instrument and connects to system
* sidecar to communicate for orchestration
* driver = adapter + instrument
* can access NATS/Storage

workflow: DAG of steps
* each step:
** device that runs it: instrument
** previous steps
* DAG means no cycle

executor:
* owns runs: one or many workflows?
* runs' steps
* services the API
* only one allowed to access PG / security policy
* executor main does lots of checks, could be done with linting but we to rerun in memory

1. messaging robust: 
* communication between executor and drivers on both ways
* assume driver to instrument is stable?
* network, process and instrument are not reliable
** NATS fails / connection network fails on either side - local infra
** PG fails / connection network fails - local infra
** S3 connection fails - third party
** drivr fails

* GraphQL
* schema represents a run record, served from executor /graphql same port
* user reads the record through schema, tools also use it to start run and follow state

Adapter Serve	// TODO
Executor Service Start //TODO
Executor service StartRun //TODO
CancelRun	// TODO

First clean domain is adapter, can be unit tested to run command on instrument
Starting with happy path and adding instrument edge cases from interface