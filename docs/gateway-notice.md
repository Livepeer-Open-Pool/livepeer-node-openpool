# What gateways are told

The text below is what goes to everyone who sends work to the pool's orchestrator. Fill in the time; nothing else in it depends on the day.

It was checked with Livepeer's published gateway SDK (`livepeer-gateway` 1.0.0): given its signer's address and an app's name and nothing else, it finds a runner, pays and is answered by the new arrangement, with certificate checking on (`./e2e.sh`). A gateway that does what the SDK does needs nothing changed. What was not checked is any gateway that does more.

---

**Open Pool, `orch-eu-central.open-pool.com`: a change on `<DATE AND TIME, UTC>`**

On `<DATE AND TIME, UTC>` the pool's orchestrator moves from go-livepeer, which Livepeer has retired, to livepeer/node. It takes a few minutes. The address does not change.

**What you will notice**

- **Sessions open at that moment end.** Start them again afterwards.
- **For a few minutes the orchestrator lists no runners.** Each of the pool's machines reconnects and is tested before it is listed again.
- **The orchestrator's certificate is now one a certificate authority signed.** If your gateway was told to skip certificate checking for this orchestrator, it no longer needs to be, and should not be.

**What you may have to change**

- **Nothing,** if your gateway pays through `livepeer signer` and finds runners through the signer's `/discover-orchestrators`, as Livepeer's gateway SDK does. The signer's `Orchestrators` (or its discovery webhook) should name `https://orch-eu-central.open-pool.com`.
- **If you called `/pool/<app>/…` on the orchestrator, or read the `apps` list in its discovery:** both were go-livepeer's and are gone. Take the runners that discovery lists for the app's name, and call a runner's own address.
- **Your signer's limits.** livepeer/node issues tickets of a size the operator sets: face value `<TICKET_FACE_VALUE>` wei, worth `<EXPECTED VALUE>` wei on average. Your signer's `MaxTicketEV` and `MaxBatchEV` must admit that, and its deposit must cover the face value.

**Prices** are the same, in US dollars, per hour or per request.

Questions: `<CONTACT>`.
