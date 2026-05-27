# "Come With Me..."

Come with me to build foundational system design components in Python! Each section contains an analogy of the component's use-case, as well as details of the implementation. 

Feel free to add/use/revamp!

---

## Components
1. [message_queue](#-message-queue)

### 📬 Message Queue
> `MessageQueue/*`

### An Apple Analogy 🍎
Suppose you own a successful apple farm company. You have many farms that produce apples, and many clients that want to buy apples. However, as your company gets more successful, keeping track of orders and relations between farms and clients becomes more challenging.

The farmers ony care about farming apples, nothing more and nothing less. Clients only care about the apple supply and not the farms. Furthermore, some clients are picky and may want a certain type of apple; some clients may be a higher priority. 

What if we had a middleman, taking apples from farms and distributing them to clients without constant 2-way communication between farmers and clients? Then we would have a message queue!

**Key design features:**
- Abstract base classes for `Producer`, `Consumer`, `MQueue`, and `RecordManager` — swap implementations without changing interfaces
- Heap-based scheduling by `scheduled_at` with sequence tiebreaking
- Automatic retry up to `max_retries`; failed messages are moved to a dead letter queue
- Self-rescheduling TTL checker thread that `ack`s completed and `nack`s failed or expired in-flight messages
- Round-robin fan-out across available consumers

---

## Structure

```
ComeWithMe/
│
├── message_queue/
│   ├── message.py       # Message dataclasses, DeliveryStatus, RecordManager
│   ├── consumer.py      # Abstract Consumer + SimpleConsumer
│   ├── producer.py      # Abstract Producer + SimpleProducer
│   ├── mqueue.py        # BaseQueue, abstract MQueue + SimpleMQueue
│   └── example.py       # Runnable demo with producers, dispatcher, and reporter
│
└── README.md
```

---

## Running the Message Queue Example

```bash
cd MessageQueue
python example.py
```

Spins up 2 producers, 3 consumers, a dispatcher, and a status reporter. Runs for 60 seconds by default — adjust the constants at the top of `main()`.

**Requirements:** Python 3.10+ 

---

## Coming Soon

- [ ] Load Balancer
- [ ] Rate Limiter
- [ ] Cache
- [ ] Write-Ahead Log
- [ ] Distributed Lock

---

## Why "Come With Me"?

Because the point isn't to hand you the answer — it's to take you through the process of building it. The bugs, the reviews, the rewrites. Come with me.