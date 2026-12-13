# PulseStream — Distributed Internals Visualizer (Casio F-91W Edition)

Interactive **Redis**, **BullMQ**, and **Apache Kafka (KRaft)** internals visualizer styled after the 1989 Casio F-91W digital LCD quartz watch.

## Quick Start (Full Stack with Docker Compose)

```bash
docker compose up -d --build
```

Open **http://localhost:3000** (Backend API & Socket.io on **http://localhost:4000**).

## Local Development (Hot Reload)

1. Start Redis 7 and Apache Kafka 3.7 (KRaft):
   ```bash
   docker compose up -d redis kafka
   ```
2. Start the backend engine:
   ```bash
   cd backend && npm install && npm run dev
   ```
3. Start the Casio F-91W frontend:
   ```bash
   cd frontend && npm install && npm run dev
   ```

## Watch Pushers & Experiments

| Pusher | Endpoint | Experiment |
| :--- | :--- | :--- |
| **◀ LIGHT** | `POST /sim/burst` | Fires 100 concurrent checkouts to test Redis `SET NX` locking + atomic Lua decrement (`STOCK` hits `0000`, never negative) and triggers `#78E046` LCD backlight flash. |
| **◀ MODE** | `POST /sim/toggle-consumer` | Pauses/resumes Kafka `notification-group` to observe crimson `#9E2A2B` consumer lag buildup and zero-loss catch-up. |
| **ALARM ON-OFF ▶** | `POST /sim/reset` | Resets `stock:item_1` to `0100`, clears rate-limit/order keys, and resets counters. |
| **START / STOP ▶** | `POST /sim/start` / `POST /sim/stop` | Toggles continuous random traffic (`300ms–1200ms`) with deterministic `userId` partition hashing and 20% chaos (abandoned carts + BullMQ retries/DLQ). |
