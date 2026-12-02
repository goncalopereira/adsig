> show me go testify mock for instrument with full interface and happy path states
> Mock must have constructor for other tests with different sequences of states
>refactor state list to mock
>write mocks to driver/instrument/mocks
write happy path test to driver/instrument
>use mock ledger in memory
>show me red adapter unit test for single instrument run
>show me nats mock
>use nats mock in adapter test
>show me store mock
>use store mock on adapter test
>show me serve logic for loop
>write adapter serve red unit test single comamnd
>can we write commandhandler as a validator and pas handlecommand directly on serveWith? show
>show adapter happy path test same as instrument
>review serve loop, only take command if in safe final state like idle
>show me diagram
>move nat mock to jetstream
>mock only, and mock unit test happy path
>show me list of unit tests for Adapter states
>show me 5-10 and possible refactor for simplicity
>show remaining tests proposal
>code smell handlecommand length and abstraction
>adapter boundaries review
>untested/unseen instrument scenarios