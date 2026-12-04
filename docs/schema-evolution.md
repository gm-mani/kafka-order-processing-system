# Schema evolution

Subject: `orders-topic-value` | Compatibility: BACKWARD | Source: `order-events/src/main/avro/OrderCreatedEvent.avsc`

## Rules under BACKWARD

| Change | Allowed | Why |
| --- | --- | --- |
| Add a field with a default | Yes | The new reader fills the default when reading old data |
| Remove a field | Yes | The new reader ignores the extra field in old data |
| Add a field without a default | No | The new reader has no value for old data |
| Change a field's type incompatibly | No | Old data cannot be read as the new type |

Upgrade order: consumers first, then producers. A new consumer can read old and new events.

## Versions

| Version | Change |
| --- | --- |
| 1 | eventId, orderId, productName, price |
| 2 | Added `currency` (default `INR`) |
| 3 | Added `eventType` (enum `OrderEventType`, default `ORDER_CREATED`) and `version` (long, default `1`) |

## Evidence

### v2 accepted

(paste the script output here)

### v3 accepted

(paste the script output here)

The record keeps the name `OrderCreatedEvent`. Renaming a record changes its full name, which the registry treats as a different type, so a rename would be a breaking change. It now carries every lifecycle event.

### Breaking draft rejected

(paste the script output here)