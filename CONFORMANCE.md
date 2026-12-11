# MQTT conformance

IndiMQ implements MQTT 3.1, 3.1.1 and 5.0 as a server. This file lists each
feature area and what the broker does. The **Test** column names the file in
`crates/indimqd/tests/` that exercises it.

## MQTT 3.1.1 (and 3.1)

| Area | Status | Notes | Test |
| --- | --- | --- | --- |
| CONNECT validation (protocol name/level, reserved flag, will flags, first packet, second CONNECT) | Full | A second CONNECT closes the connection | e2e |
| Client identifiers | Full | An empty id with clean_session=0 is refused (0x02). An empty id with clean_session=1 is assigned. Ids are not limited to 23 characters (leniency the spec permits) | e2e |
| Keep-alive | Full | 1.5 × keep-alive, then disconnect and publish the will | e2e |
| QoS 0 / 1 / 2 in both directions | Full | QoS 2 uses method A: deliver on PUBLISH, de-duplicate until PUBREL | e2e |
| DUP and redelivery | Full | Unacknowledged messages are re-sent with DUP set on session resume | e2e |
| Retained messages | Full | An empty payload clears the retained message. The retain flag is set only for messages sent because of a new subscription | e2e |
| Last will | Full | Published on abnormal close, not on DISCONNECT | e2e |
| Persistent sessions | Full | Subscriptions and QoS 1/2 messages are queued offline. With `[persistence]` they survive restarts and crashes, including the unacknowledged in-flight window | e2e, persistence |
| Topic wildcards `+` `#`, `$`-topics | Full | `#` also matches the parent level. Wildcards never match `$` topics at the first level | e2e, router unit tests |
| SUBSCRIBE / SUBACK / UNSUBSCRIBE / UNSUBACK | Full | A re-subscribe replaces the subscription and re-sends retained messages | e2e |
| Overlapping subscriptions | Full | One copy is delivered, at the highest granted QoS | e2e |
| Message ordering | Full | Each session has one ordered queue | e2e |
| `$share/<group>/` shared subscriptions | Extension | Round-robin across the group, preferring connected members | e2e |

## MQTT 5.0

| Area | Status | Notes | Test |
| --- | --- | --- | --- |
| All packet types, including AUTH | Full | | codec tests |
| Reason codes on every ack, plus server DISCONNECT | Full | Includes 0x10, 0x11, 0x87, 0x8E, 0x8D, 0x8B, 0x94, 0x93, 0x95, 0x97, 0x98 and 0x99 | mqtt5 |
| Session Expiry Interval, Clean Start | Full | The broker caps expiry at `max_session_expiry` and reports the cap in CONNACK. DISCONNECT can shorten expiry | mqtt5 |
| Message Expiry Interval | Full | Expired messages are dropped. The remaining lifetime is forwarded. Retained messages expire too | mqtt5 |
| Topic Alias, both directions | Full | The inbound limit is advertised. Outbound aliases are assigned up to the client's maximum | mqtt5 |
| Receive Maximum, both directions | Full | The broker enforces its inbound limit (0x93) and honours the client's limit on outbound messages | mqtt5 |
| Maximum Packet Size, both directions | Full | Messages larger than the client's limit are dropped, not sent | mqtt5 |
| Subscription options: No Local, Retain As Published, Retain Handling | Full | No Local on a `$share` subscription is a protocol error | mqtt5 |
| Subscription Identifiers | Full | Overlapping subscriptions deliver one message carrying every matching id | mqtt5 |
| User Properties, Content Type, Response Topic, Correlation Data | Full | Forwarded unchanged and stripped for 3.x subscribers. A Response Topic containing wildcards is a protocol error | mqtt5 |
| Payload Format Indicator | Full | If the indicator is 1 and the payload is not valid UTF-8, the broker replies 0x99 (the spec allows this check) | mqtt5 |
| Will properties, Will Delay Interval | Full | The will is cancelled if the client reconnects within the delay. The delay is limited to the session expiry | mqtt5 |
| Assigned Client Identifier, Server Keep Alive | Full | | mqtt5 |
| Enhanced authentication (AUTH), including re-authentication | Full | SCRAM-SHA-256 is built in. Other methods can be added through the `Hook` trait | enhanced_auth |
| Request Problem Information | Full | The broker sends no reason strings, so nothing to suppress | — |
| Request Response Information / Response Information | Full | Returned when the client asks and `response_information` is configured (`{client_id}`, `{username}` templates) | protocol |
| Server Reference (redirect, 0x9C / 0x9D) | Full | In CONNACK when `redirect` is set, and in DISCONNECT when draining connected clients | protocol |
| Maximum QoS < 2, Retain Available = 0 | Not applicable | The broker supports QoS 2 and retain | — |
