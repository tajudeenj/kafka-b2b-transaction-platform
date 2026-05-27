# 📨 Kafka B2B Transaction Platform

> Kafka Producer/Consumer for Inter-Bank B2B Transactions  
> Built by [Tajudeen Jalaudin](https://github.com/Tajudeenj)

## Overview

Event-driven B2B transaction platform using **Apache Kafka** for FX rates, payments, settlement, and trade messages between banks. Based on real Kafka B2B platform delivery at Ahli United Bank, Bahrain.

## Topics

| Transaction Type | Kafka Topic |
|-----------------|-------------|
| FX Rate | `b2b.fx.rates` |
| Payment | `b2b.payments` |
| Settlement | `b2b.settlement` |
| Trade | `b2b.trade.messages` |

## Quick Start

```bash
git clone https://github.com/Tajudeenj/kafka-b2b-transaction-platform.git
cd kafka-b2b-transaction-platform
pip install -r requirements.txt
uvicorn main:app --reload --port 8003
```

## Sample Request

```json
POST /api/v1/transactions/publish
{
  "sender_bank": "ADIB",
  "receiver_bank": "ENBD",
  "amount": 500000,
  "currency": "AED",
  "transaction_type": "PAYMENT",
  "payload": {"reference": "INV-2024-001"}
}
```

## Related Skills

`Apache Kafka` `Event-Driven Architecture` `Spring Boot` `MQ Series` `B2B Integration` `Banking`

---
*Part of the [Tajudeen Jalaudin](https://github.com/Tajudeenj) Banking Tech Portfolio*
