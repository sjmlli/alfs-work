# ⚙️ ALFS — Anushiravan-Level Fair Scheduler (User-Space)

**A Deterministic, Heap-Based Fair CPU Scheduler in C Inspired by Linux CFS**

* **Technical Report:** [report/REPORT.pdf](report/REPORT.pdf)
* **Sections:** [English Version](#-english) | [نسخه فارسی](#-فارسی)

---

## 🌐 English

**ALFS** (*Anushiravan-Level Fair Scheduler*) is a deterministic, user-space CPU scheduler simulator written in pure **C** (`src/alfs.c`), inspired by the core concepts of the Linux Completely Fair Scheduler (CFS). Rather than replacing the Linux kernel scheduler, ALFS is engineered to model proportional-share fair scheduling in a cleaner, more transparent, and reproducible architecture for learning, analysis, and testing.

### 🎯 Motivation & Key Ideas

Linux CFS distributes CPU time proportionally to task weights using virtual runtime (`vruntime`) as its core fairness metric. ALFS preserves this fundamental principle without kernel-level complexity:

* **Proportional CPU Share:** Each task receives CPU time proportional to its weight (`nice` value).
* **Virtual Runtime Tracking:** Tasks with less accumulated CPU time maintain a lower `vruntime` and are prioritized for subsequent execution.
* **Deterministic Execution:** Given an identical workload trace, the scheduler guarantees exact, repeatable decisions.

### 🏗️ Design Overview

1. **User-Space Architecture:** Running entirely in user-space without modifying the Linux kernel simplifies implementation, enables transparent behavioral analysis, and makes debugging and trace-driven testing straightforward.
2. **Min-Heap Scheduling (Replacing RB-Tree):** While Linux CFS uses a Red-Black Tree, ALFS uses a **Min-Heap** since the next scheduled entity is almost always the one with the minimum `vruntime`, yielding lower structural complexity and clearer algorithmic analysis.
3. **Two-Level Hierarchical Scheduling (`cgroups`):** ALFS supports hierarchical `cgroup` scheduling using a two-tier Min-Heap structure: first selecting the `cgroup` with the lowest `vruntime`, then selecting the runnable task with the lowest `vruntime` inside that `cgroup`.
4. **Scheduling Formula:** Virtual runtime updates follow the proportional formula: `vruntime += delta_exec * NICE_0_WEIGHT / weight` where `delta_exec = quanta_us`.
5. **Multi-CPU Support & Strict Determinism:** On every tick, CPUs are iterated in a fixed order and assigned a task if it is runnable, not throttled by cgroup bandwidth quotas (`trace3_cgroup_quota`), compliant with its CPU affinity mask (`trace2_block_affinity`), and not already scheduled on another CPU during the same tick. Ties are broken deterministically via `(vruntime, seq, id)`.
6. **Configurable CPU Burst Support:** ALFS models CPU burst allowances where a task may execute temporarily without accumulating `vruntime`, supporting three configurable policies: `freeze`, `freeze + pushback`, and `track`.
7. **Streaming JSON I/O over Unix Domain Sockets (UDS):** The scheduler communicates as a client over UDS. Input `TimeFrame` workloads arrive as a continuous JSON stream without assumed delimiters; complete JSON objects are framed dynamically by tracking balanced braces `{}` and brackets `[]` using `jsmn.h`. Produces a structured JSON decision output per `TimeFrame`, enriched with behavioral metadata (`preemptions` and `migrations`).

### 📁 Repository Structure

* `src/alfs.c` — Core user-space scheduler & UDS JSON stream client in C
* `third_party/jsmn.h` — Lightweight zero-allocation JSON tokenizer
* `tests/server.py` — UDS trace server & single/multi-CPU test harness
* `tests/trace_demo.jsonl` — Baseline workload trace
* `tests/trace1_nice.jsonl` — Nice weight proportionality test trace
* `tests/trace2_block_affinity.jsonl` — CPU affinity constraint test trace
* `tests/trace3_cgroup_quota.jsonl` — Cgroup bandwidth throttling test trace
* `report/REPORT.pdf` — Detailed conceptual & experimental report
* `alfs_antirisk.patch` — Anti-risk scheduling patch
* `Makefile` — Build configuration

### 🚀 Build & Run

* **Compile:** Run `make` in the root directory.
* **Run Trace Evaluation:** Run `python3 tests/server.py` to start the UDS test harness.
* **Apply Anti-Risk Patch (Optional):** Run `git apply alfs_antirisk.patch` followed by `make clean && make`.

---

## 🇮🇷 فارسی

**ALFS** (*Anushiravan-Level Fair Scheduler*) یک شبیه‌ساز زمان‌بند (Scheduler) در فضای کاربر (**User-Space**) به زبان **C** است که از ایده‌های اصلی **Linux Completely Fair Scheduler (CFS)** الهام گرفته شده است. این پروژه قرار نیست جایگزین زمان‌بند کرنل لینوکس شود؛ بلکه هدف آن پیاده‌سازی مفاهیم زمان‌بندی منصفانه به شکلی ساده‌تر، شفاف‌تر و کاملاً قطعی (**Deterministic**) برای یادگیری، تحلیل و تست است.

### 🎯 انگیزه و ایده‌های کلیدی

زمان‌بند CFS تلاش می‌کند پردازنده را به‌صورت منصفانه و متناسب با وزن هر تسک تقسیم کند و معیار اصلی این عدالت، مفهومی به نام `vruntime` است:

* **سهم متناسب از CPU:** هر تسک متناسب با وزن (`nice`) خود زمان پردازنده دریافت می‌کند.
* **اولویت‌بندی بر اساس `vruntime`:** تسکی که سهم کمتری از CPU گرفته باشد، `vruntime` کمتری دارد و در اولویت انتخاب قرار می‌گیرد.
* **رفتار قطعی و تکرارپذیر:** خروجی زمان‌بند برای یک ورودی مشخص همیشه یکسان و قابل پیش‌بینی است.

### 🏗️ معماری و طراحی سیستم

1. **اجرا در فضای کاربر (User-Space):** اجرای کامل ALFS در فضای کاربر بدون دست‌کاری کرنل لینوکس باعث می‌شود پیاده‌سازی ساده‌تر باشد، رفتار سیستم راحت‌تر تحلیل شود و دیباگ و تست با فایل‌های Trace به‌آسانی انجام گیرد.
2. **زمان‌بندی مبتنی بر Min-Heap (به جای Red-Black Tree):** برخلاف CFS واقعی که از درخت قرمز-سیاه استفاده می‌کند، در ALFS از **Min-Heap** استفاده شده است؛ زیرا انتخاب بعدی تقریباً همیشه تسک با کمترین `vruntime` است و Min-Heap ضمن سادگی، تحلیل الگوریتم را بسیار شفاف‌تر می‌کند.
3. **زمان‌بندی دوسطحی (`cgroups`):** ALFS از زمان‌بندی سلسله‌مراتبی `cgroup` با دو سطح Min-Heap پشتیبانی می‌کند: ابتدا انتخاب `cgroup` دارای کمترین `vruntime` و سپس انتخاب تسک دارای کمترین `vruntime` از Heap داخلی همان `cgroup`.
4. **فرمول به‌روزرسانی `vruntime`:** محاسبه زمان اجرای مجازی بر اساس فرمول `vruntime += delta_exec * NICE_0_WEIGHT / weight` که در آن `delta_exec = quanta_us` است انجام می‌شود.
5. **پشتیبانی از چند پردازنده (Multi-CPU) و قطعیت کامل:** در هر tick، پردازنده‌ها به ترتیب ثابت بررسی می‌شوند و تسک زمانی انتخاب می‌شود که `runnable` باشد، توسط سهمیه `cgroup` محدود (`throttled`) نشده باشد، محدودیت `CPU affinity` را نقض نکند و در همان tick روی CPU دیگری انتخاب نشده باشد. شکستن تساوی بین تسک‌ها با سه‌تایی قطعی `(vruntime, seq, id)` انجام می‌شود.
6. **پشتیبانی از CPU Burst:** قابلیت اجرای موقت تسک‌ها بدون افزایش `vruntime` برای شبیه‌سازی سیاست‌های مختلف در سه حالت قابل تنظیم `freeze`، `freeze + pushback` و `track`.
7. **مدل ورودی/خروجی جریانی روی Unix Domain Socket (UDS):** زمان‌بند به‌عنوان کلاینت از طریق UDS متصل می‌شود و ورودی‌ها را به‌صورت جریان (Stream) از اشیای JSON بدون کاراکتر جداکننده دریافت می‌کند. مرز هر شیء JSON کامل از طریق شمارش آکولادها `{}` و براکت‌ها `[]` استخراج شده و برای هر `TimeFrame`، خروجی JSON همراه با متادیتای تحلیلی (`preemptions` و `migrations`) تولید می‌شود.

### 🚀 کامپایل و تست

* **کامپایل پروژه:** دستور `make` را در ریشه مخزن اجرا کنید.
* **اجرای ابزار تست (تک‌CPU و چندCPU):** دستور `python3 tests/server.py` را اجرا کنید.
* **اعمال پچ ضدریسک (اختیاری):** دستور `git apply alfs_antirisk.patch` و سپس `make clean && make` را اجرا کنید.
