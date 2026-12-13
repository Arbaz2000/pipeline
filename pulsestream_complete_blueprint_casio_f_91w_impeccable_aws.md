# PulseStream: Distributed Internals Visualizer (Casio F-91W Edition)

**A unified, end-to-end blueprint for building an interactive Redis, BullMQ, and Apache Kafka visualizer in Google Antigravity IDE—styled after the 1989 Casio F-91W LCD watch, enforced with Impeccable anti-slop rules, and deployable on AWS Free Tier.**

---

## 1. Architecture Overview & Visual Workflow Tables

**PulseStream** is a Flash-Sale & Event Streaming Engine paired with a **Live X-Ray Hardware LCD Dashboard**. Instead of hiding distributed systems behind generic SaaS cards, every internal state mutation is streamed via WebSockets (`Socket.io`) into recessed liquid-crystal telemetry screens.

### Table 1: End-to-End Visual Workflow Pipeline
| Step | Stage / Action | Technology | Internal Mechanism Observed | Casio F-91W LCD Visual Feedback |
| :--- | :--- | :--- | :--- | :--- |
| **1** | **Checkout Request** | **Redis** (`SET NX`) | **Distributed Locking:** Acquires `lock:item_1` (`EX 5 NX`) to serialize concurrent flash-sale buyers. | Redis LCD screen flashes `#78E046` micro-LED backlight for `150ms`. |
| **2** | **Stock & Rate Check** | **Redis** (Lua) | **Atomic Lua Script:** Checks rate limit + decrements `stock:item_1` atomically (zero negative stock). | 7-segment `STOCK` counter ticks down (`0050` $\rightarrow$ `0049`) over ghost `8888` traces. |
| **3** | **Payment Timeout** | **BullMQ** (Delayed) | **Sorted Sets (`ZSET`):** Stores delayed job in `bull:order-tasks:delayed` scored by future Unix timestamp. | `DELAYED` LCD column displays a ticking 7-segment countdown (`01:59`). |
| **4** | **Order Confirmed** | **Kafka** (Producer) | **Partition Hashing:** Hashes `userId` to route events deterministically to Partition `0`, `1`, or `2`. | Segmented LCD block illuminates in `PARTITION [0/1/2]` bar graph. |
| **5** | **Parallel Fan-Out** | **Kafka** (Consumers) | **Consumer Groups:** `analytics-group` and `notification-group` read independently & commit offsets. | Dual segmented progress bars advance; **Consumer Lag** (`Watermark - Offset`) updates live. |
| **6** | **Receipt / Retries** | **BullMQ** (Worker) | **State Machine:** Moves `wait` $\rightarrow$ `active` $\rightarrow$ `failed` (simulated) $\rightarrow$ `delayed` (exponential backoff). | Job count increments across the 5-column LCD Kanban matrix. |
| **7** | **Live Telemetry** | **Redis** (`PUBLISH`) | **Pub/Sub:** Workers publish state transitions to Redis; Node gateway broadcasts via Socket.io. | Zero-reload hardware telemetry sync every `250ms`–`1000ms`. |

### Table 2: Deep-Dive Internals Matrix
| Engine | Internal Data Structures Exposed | How It Renders in the F-91W LCD UI |
| :--- | :--- | :--- |
| **Redis** | Keys, TTLs, `STRING`, `HASH`, `ZSET`, `INFO memory` | **Viewport 1 (Redis Module):** Live keyspace table running `SCAN` + `TTL` with LCD memory readout (`KB`) and active lock indicators. |
| **BullMQ** | `bull:order-tasks:delayed`, `wait`, `active`, `completed`, `failed` | **Viewport 2 (BullMQ Module):** 5-column flat LCD matrix showing live counts, retry attempts (`1/3`), and ZSET delay timers. |
| **Kafka** | Topic `order-events` (3 Partitions), High Watermark, Committed Offsets | **Viewport 3 (Kafka Module):** Watch-chime style segmented bar graphs per partition displaying `HWM`, `OFFSET`, and hard crimson `#9E2A2B` `LAG` alerts. |

---

## 2. Project Folder Structure

Create a root workspace named `pulsestream` and open it in **Google Antigravity IDE**:

```text
pulsestream/
├── DESIGN.md                # Casio F-91W tokens & Impeccable anti-slop rules
├── docker-compose.yml       # Redis 7 + Apache Kafka 3.7 (KRaft mode, tuned for EC2)
├── backend/                 # Node.js + TypeScript + Fastify + Socket.io
│   ├── src/
│   │   ├── infra/           # ioredis, BullMQ queues, and KafkaJS clients
│   │   ├── lua/             # reserveStock.lua (atomic lock + rate limit + decrement)
│   │   ├── workers/         # BullMQ receipt worker & Kafka consumer groups
│   │   ├── simulator/       # Random traffic & flash-sale burst generator
│   │   └── inspector/       # Polls Redis/BullMQ/Kafka internals for Socket.io
└── frontend/                # React + Vite + Tailwind CSS + Socket.io Client
```

---

## 3. UI Design Spec (`DESIGN.md` — Casio F-91W & Impeccable)

Save the following specification as `DESIGN.md` in your project root so **Impeccable** enforces the hardware aesthetic and blocks generic AI UI patterns.

### 3.1 Install Impeccable in Antigravity IDE
```bash
# 1. Install Impeccable skill (choose Google Antigravity when prompted)
npx impeccable install

# 2. Reload Antigravity IDE, then run in your agent chat:
/impeccable init

# 3. Run automated AI-slop detection anytime during development:
npx impeccable detect
```

### 3.2 Casio F-91W Module 593 Design Tokens
* **Reference Object:** 1989 Casio F-91W digital LCD watch face inside a matte black resin bezel.
* **Strict Color Tokens (No other hex codes permitted):**
  * `--bezel-bg`: `#141517` (Matte black resin outer housing)
  * `--bezel-panel`: `#1E2024` (Recessed module framing)
  * `--bezel-line-blue`: `#1D5B9E` (Classic F-91W silk-screened accent pinstripe)
  * `--bezel-line-gold`: `#B5892E` (Secondary silk-screened mode rule)
  * `--bezel-text`: `#E5E7EB` (Crisp white silk-screened bezel typography)
  * `--lcd-bg`: `#9BA592` (Reflective olive-grey liquid crystal display surface)
  * `--lcd-bg-lit`: `#78E046` (Green micro-LED backlight pulse on active Redis locks)
  * `--lcd-ink`: `#181C16` (High-contrast polarized black liquid crystal segments)
  * `--lcd-ghost`: `rgba(24, 28, 22, 0.11)` (Inactive `8888` 7-segment ghost traces)
  * `--lcd-alert`: `#9E2A2B` (Hard crimson segment for dead-letter failures / lag spikes)
* **Typography:**
  * **Bezel Labels:** `'JetBrains Mono'`, `'IBM Plex Mono'`, monospace — uppercase, `0.08em` tracking.
  * **LCD Numeric Readouts:** `'DSEG7 Classic'`, `'Orbitron'`, monospace — `font-variant-numeric: tabular-nums`.
* **Hardware Geometry & Anti-Slop Prohibitions:**
  * `2px` max border-radius on LCD cutouts; `0px` on tables, buttons, and internal dividers.
  * Physical side pushers (`LIGHT`, `MODE`, `ALARM ON-OFF`, `START/STOP`) with `1px` solid borders and `translateY(1px)` active click feedback.
  * **Forbidden:** Purple/teal gradients, glassmorphism, soft drop shadows, rounded pill badges, nested cards (`card > card > card`), and decorative background grids.

---

## 4. Antigravity IDE Agent Prompts (Build Sequence)

Run these prompts in order inside your Antigravity IDE Agent Manager:

### Prompt 1: Infrastructure (`docker-compose.yml`)
> "Create a `docker-compose.yml` for `pulsestream` with `redis` (`redis:7-alpine` with `--maxmemory 128mb --maxmemory-policy allkeys-lru` and appendonly enabled) and `kafka` (`apache/kafka:3.7.0` in KRaft mode with no Zookeeper, `KAFKA_NUM_PARTITIONS=3`, `KAFKA_HEAP_OPTS='-Xmx384m -Xms256m'`, exposed on `localhost:9092`)."

### Prompt 2: Backend Engine, Lua Script & Internals Inspector
> "Build a TypeScript Node.js backend in `/backend` using Fastify, `ioredis`, `bullmq`, `kafkajs`, and `socket.io`.
> 1. Create `src/lua/reserveStock.lua` to enforce per-user rate limiting and atomically decrement `stock:item_1` only if `stock > 0`.
> 2. Create a BullMQ queue `order-tasks` with exponential backoff (`attempts: 3, backoff: { type: 'exponential', delay: 2000 }`) plus a delayed payment-timeout job (`15000ms`).
> 3. Configure a Kafka producer on `order-events` (3 partitions) and two consumer groups: `analytics-group` (instant) and `notification-group` (800ms simulated latency so consumer lag is visible).
> 4. Create `src/inspector/inspector.ts` to poll Redis keys/TTLs/memory, BullMQ job counts, and Kafka partition watermarks + consumer group offsets every `500ms`, emitting snapshots over Socket.io."

### Prompt 3: Random Data & Chaos Simulator
> "Create `/backend/src/simulator/trafficGenerator.ts` with REST endpoints:
> * `POST /sim/start` & `POST /sim/stop`: Emits random orders every `300ms–1200ms` with random `userId`s (to test Kafka partition hashing), random quantities, and a 20% chance of simulated payment failure or cart abandonment.
> * `POST /sim/burst`: Fires 100 concurrent checkout requests at once to stress-test Redis `SET NX` locking and Lua atomicity.
> * `POST /sim/toggle-consumer`: Pauses or resumes `notification-group` to demonstrate Kafka consumer lag buildup and recovery.
> * `POST /sim/reset`: Resets `stock:item_1` to `100`."

### Prompt 4: Casio F-91W LCD Frontend (with Impeccable)
> "Read `DESIGN.md` and use `/impeccable shape` to build the React + Tailwind CSS dashboard in `/frontend`.
> 1. Render a matte black resin bezel (`#141517`) with `PULSESTREAM // MOD-593` branding, `#1D5B9E` blue and `#B5892E` gold pinstripes, and a live 24H UTC/IST LCD clock.
> 2. Map the 4 simulator controls (`Start/Stop Traffic`, `100x Flash Burst`, `Pause/Resume Consumer`, `Reset Stock`) to physical watch side-pusher buttons.
> 3. Build 3 recessed olive-grey LCD viewports (`#9BA592`) for **Redis**, **BullMQ**, and **Kafka** with inactive ghost `8888` segment traces behind all 7-segment numbers (`Stock`, `Memory`, `Queue Counts`, `Partition Offsets`, `Lag`). Trigger a `150ms` `#78E046` LCD backlight flash whenever Redis acquires a lock.
> 4. Run `/impeccable audit` against `DESIGN.md` to ensure zero generic SaaS styling."

---

## 5. Random Data Experiments (How to Observe Internals)

| Experiment | Watch Control Action | Internal Behavior to Observe on LCD |
| :--- | :--- | :--- |
| **1. Partition Hashing** | Press **START/STOP** (Random Traffic) | Watch `userId` keys hash consistently to the same Kafka Partition (`P0`, `P1`, or `P2`) to guarantee per-user event ordering. |
| **2. Lock & Lua Atomicity** | Press **LIGHT** (100x Flash Burst) | Watch Redis LCD flash `#78E046` green as `lock:item_1` (`SET NX`) cycles and `STOCK` drops cleanly to `0000` without ever going negative. |
| **3. BullMQ ZSET Timers** | Trigger Abandoned Cart in Random Traffic | Inspect Redis keys: `bull:order-tasks:delayed` (`ZSET`) holds the job scored by Unix timestamp until BullMQ's internal Lua script promotes it to `wait`. |
| **4. Consumer Lag & Rebalance** | Press **MODE** (Pause Notification Worker) | Watch `analytics-group` offset keep advancing while `notification-group` freezes and `LAG` climbs in crimson `#9E2A2B`. Resume to watch zero-loss catch-up. |

---

## 6. Hosting on AWS Free Tier (Zero-Cost Setup)

> **⚠️ AWS Billing Guardrail:** Managed **AWS MSK** is **not** free (\~\$150+/mo). Run Docker Compose on a single **Free-Tier EC2 instance** with a 2 GB swap file so Kafka + Redis + Node fit comfortably inside 1 GB RAM.

### Step 1: Launch Free-Tier EC2 Instance
1. Open **AWS Console** $\rightarrow$ **EC2** $\rightarrow$ **Launch Instance**.
2. **AMI:** Ubuntu Server 24.04 LTS (64-bit x86).
3. **Instance Type:** **`t2.micro`** or **`t3.micro`** (*Free tier eligible* in your region, e.g., `ap-south-1`).
4. **Storage:** **20 GB `gp3`** EBS volume (Free Tier includes up to 30 GB/month).
5. **Security Group Inbound Rules:**
   * `22` (SSH — restrict to *My IP*)
   * `3000` (Casio F-91W Frontend Dashboard)
   * `4000` (Backend API & Socket.io)

### Step 2: Enable 2 GB Swap Memory (Prevents Kafka OOM Crashes)
```bash
sudo fallocate -l 2G /swapfile
sudo chmod 600 /swapfile
sudo mkswap /swapfile
sudo swapon /swapfile
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
free -h
```

### Step 3: Deploy with Docker Compose
```bash
sudo apt update && sudo apt install -y docker.io docker-compose-v2 git
sudo usermod -aG docker ubuntu
newgrp docker

git clone <your-repo-url> pulsestream
cd pulsestream
docker compose up -d --build
```
Access your live hardware dashboard at `http://<YOUR_EC2_PUBLIC_IP>:3000`.

### Step 4: Set a \$1 AWS Zero-Spend Budget Alert
1. Go to **AWS Billing and Cost Management** $\rightarrow$ **Budgets** $\rightarrow$ **Create budget**.
2. Choose **Zero spend budget** (or set a **\$1.00** threshold) and add your email for instant alerts.