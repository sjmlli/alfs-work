<div align="center">

# ⚙️ ALFS — Anushiravan-Level Fair Scheduler

**A Deterministic, User-Space Fair CPU Scheduler in C Inspired by Linux CFS**

![Language](https://img.shields.io/badge/Language-C11-blue.svg?style=flat-square&logo=c)
![Platform](https://img.shields.io/badge/Platform-Linux%20User--Space-lightgrey.svg?style=flat-square&logo=linux)
![IPC](https://img.shields.io/badge/IPC-Unix%20Domain%20Sockets-green.svg?style=flat-square)
![Scheduling](https://img.shields.io/badge/Algorithm-Two--Level%20Min--Heap-orange.svg?style=flat-square)

📄 **[Read Technical Report (PDF)](report/REPORT.pdf)** • 🌐 **[English](#-english)** • 🇮🇷 **[نسخه فارسی](#-فارسی)**

</div>

---

# 🌐 English

**ALFS** (*Anushiravan-Level Fair Scheduler*) is a deterministic, user-space CPU process scheduler implemented in pure **C** (`src/alfs.c`). Inspired by the **Linux Completely Fair Scheduler (CFS)**, ALFS models proportional-share CPU allocation using virtual runtime (`vruntime`) without kernel-space complexity, making scheduling decisions fully transparent, reproducible, and trace-verifiable.

---

## 🏗️ System Architecture & Data Flow

ALFS operates as an event-driven user-space client communicating with a workload trace driver over **Unix Domain Sockets (UDS)**:

```text
┌────────────────────────┐      Streaming JSON (No Delimiter)       ┌───────────────────────────────┐
│   Trace Harness / UDS  │ ───────────────────────────────────────▶ │   Brace/Bracket JSON Framer   │
│    (tests/server.py)   │        TimeFrame Workload Events         │    (Zero-Alloc jsmn.h Parser) │
└────────────────────────┘                                          └───────────────┬───────────────┘
            ▲                                                                       │
            │                                                                       ▼
            │                                                       ┌───────────────────────────────┐
            │   JSON Decision + Metadata                            │   Two-Level Min-Heap Engine   │
            │  (preemptions, migrations)                            │  1. Cgroup Min-Heap (vruntime)│
            └───────────────────────────────────────────────────────┤  2. Task Min-Heap   (vruntime)│
                                                                    └───────────────┬───────────────┘
                                                                                    │
                                                                                    ▼
                                                                    ┌───────────────────────────────┐
                                                                    │  Multi-CPU Tick Allocator     │
                                                                    │ • Affinity & Quota Checks     │
                                                                    │ • CPU Burst (freeze/pushback) │
                                                                    │ • Tie-Break: (vruntime,seq,id)│
                                                                    └───────────────────────────────┘
```

---

## 🧠 Core Scheduling Mechanics

| Component | Technical Specification |
| :--- | :--- |
| **Fairness Metric** | `vruntime += delta_exec * NICE_0_WEIGHT / weight`, where `delta_exec = quanta_us` |
| **Data Structure** | Dual **Min-Heap** (replacing CFS Red-Black Tree) for $O(1)$ minimum `vruntime` lookup and simpler formal verification |
| **Hierarchical `cgroups`** | Two-level scheduling: selects the lowest-`vruntime` `cgroup`, then dispatches the lowest-`vruntime` runnable task within it |
| **Determinism** | Fixed CPU iteration order per tick; deterministic tie-breaking via `(vruntime, seq, id)` |
| **CPU Burst Policies** | Configurable temporary execution without `vruntime` penalty: `freeze`, `freeze + pushback`, and `track` |
| **Streaming IPC** | Delimiter-free JSON stream framing over **UDS** via balanced `{}` and `[]` counting |
| **Behavioral Telemetry** | Per-frame tracking of `preemptions` and cross-CPU `migrations` for white-box decision auditing |

---

## 📁 Repository Layout

```text
alfs-work/
├── src/
│   └── alfs.c                      # Core C scheduler engine, two-level heaps & UDS client
├── third_party/
│   └── jsmn.h                      # Minimalist zero-allocation JSON tokenizer
├── tests/
│   ├── server.py                   # UDS trace server & single/multi-CPU test harness
│   ├── trace_demo.jsonl            # Baseline multi-task workload trace
│   ├── trace1_nice.jsonl           # Nice priority weight proportionality benchmark
│   ├── trace2_block_affinity.jsonl # CPU core affinity & migration constraint trace
│   └── trace3_cgroup_quota.jsonl   # Hierarchical cgroup bandwidth throttling trace
├── report/
│   └── REPORT.pdf                  # Detailed architectural analysis & evaluation report
├── alfs_antirisk.patch             # Starvation & tail-latency mitigation patch
└── Makefile                        # GCC build configuration
```

---

## 🚀 Build & Execution

### 1. Compile from Source
```bash
git clone [https://github.com/sjmlli/alfs-work.git](https://github.com/sjmlli/alfs-work.git)
cd alfs-work
make
```

### 2. Run Trace-Driven Simulation
```bash
python3 tests/server.py
```

### 3. Apply Anti-Risk Patch (Optional)
```bash
git apply alfs_antirisk.patch
make clean && make
```

---

# 🇮🇷 فارسی

**ALFS** (*Anushiravan-Level Fair Scheduler*) یک شبیه‌ساز زمان‌بند پردازنده در فضای کاربر (**User-Space**) به زبان **C** است که با الهام از **Linux Completely Fair Scheduler (CFS)** پیاده‌سازی شده است. هدف این پروژه بازآفرینی منطق زمان‌بندی منصفانه مبتنی بر `vruntime` در ساختاری شفاف، ماژولار و کاملاً قطعی (**Deterministic**) بدون پیچیدگی‌های فضای کرنل است.

---

## 🧠 ویژگی‌ها و معماری فنی

| بخش سیستم | مشخصات فنی و پیاده‌سازی |
| :--- | :--- |
| **معیار عدالت (`vruntime`)** | به‌روزرسانی متناسب با وزن هر تسک طبق فرمول `vruntime += delta_exec * NICE_0_WEIGHT / weight` |
| **ساختمان داده Min-Heap** | جایگزینی درخت قرمز-سیاه CFS با **Min-Heap** برای دسترسی سریع به کمترین `vruntime` و تحلیل ساده‌تر الگوریتم |
| **زمان‌بندی دوسطحی (`cgroups`)** | ساختار دو لایه: ابتدا انتخاب `cgroup` با کمترین `vruntime` و سپس انتخاب تسک با کمترین `vruntime` در آن گروه |
| **قطعیت کامل (Determinism)** | پیمایش پردازنده‌ها به ترتیب ثابت در هر tick و شکستن تساوی با سه‌تایی `(vruntime, seq, id)` |
| **پشتیبانی از CPU Burst** | امکان اجرای موقت بدون افزایش `vruntime` در سه حالت قابل تنظیم: `freeze`، `freeze + pushback` و `track` |
| **ارتباط جریانی روی UDS** | دریافت جریان پیوسته JSON بدون کاراکتر جداکننده روی **Unix Domain Socket** با شمارش آکولاد `{}` و براکت `[]` |
| **متادیتای تحلیلی** | ثبت دقیق تعداد `preemptions` (قطع اجرا) و `migrations` (جابجایی بین هسته‌ها) در خروجی هر `TimeFrame` |

---

## 🚀 کامپایل و اجرا

### ۱. کامپایل پروژه
```bash
git clone [https://github.com/sjmlli/alfs-work.git](https://github.com/sjmlli/alfs-work.git)
cd alfs-work
make
```

### ۲. اجرای سناریوهای تست (تک‌CPU و چندCPU)
```bash
python3 tests/server.py
```

### ۳. اعمال پچ ضدریسک (اختیاری)
```bash
git apply alfs_antirisk.patch
make clean && make
```
