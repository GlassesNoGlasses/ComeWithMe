# "Come With Me..."

##### A New Grad's System Design Journey

#### What is this: 
The more you code, the less you **code**. At some point, coding becomes a design problem instead of lines and files, and there is not better example than *system design*.

Scaling, fault-tolerance, traffic requests, compute optimizations, storage, read/writes. The code is easy when you have the plan. This repo documents my journey into system design, the components used, as well as the thought process.

Feel free to use/fork.

---

## Components
1. [Message Queue](#-message-queue)
2. [Rate Limiter](#-rate-limiter)

### 📬 Message Queue
> `MessageQueue/*`

#### An Apple Analogy 🍎
Suppose you own a successful apple farm company. You have many farms that produce apples, and many clients that want to buy apples. However, as your company gets more successful, keeping track of orders and relations between farms and clients becomes more challenging.

The farmers ony care about farming apples. Clients only care about the apple supply and not the farms. Furthermore, some clients are picky and may want a certain type of apple; some clients may be a higher priority. 

What if we had a middleman, taking apples from farms and distributing them to clients without constant 2-way communication between farmers and clients? Then we would have a message queue!

---

### 🚦 Rate Limiter
> `RateLimiter/*`

#### A Nightclub Analogy 🚪

Suppose you run the hottest club in town. Everyone wants in, all at once — but the club only holds so many people, and the fire marshal is watching. So you hire a bouncer.

Different bouncers work different doors. One hands out wristbands from a jar that refills at a steady drip — no wristband, no entry (token bucket). One keeps a strict appointment book and knows, to the second, when the next guest is "on schedule" (GCRA). One lets 100 people in per hour and flips the counter to zero on the hour, every hour (fixed window). And the most meticulous one keeps a clipboard of exactly who entered in the last 60 minutes, crossing names off as they age out (sliding window).

Same job — protect the club — four different door policies. That's a rate limiter.

---

## Coming Soon

- [ ] Load Balancer
- [ ] Cache
- [ ] Write-Ahead Log
- [ ] Distributed Lock
