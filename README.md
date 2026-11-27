<div align="center">

# ⚙️ ALFS — Anushiravan-Level Fair Scheduler (User-Space)

**A Deterministic, Heap-Based Fair CPU Scheduler in C Inspired by Linux CFS**

📄 **Technical Report:** [`report/REPORT.pdf`](report/REPORT.pdf)

[English Version](#-english) • [نسخه فارسی](#-فارسی)

</div>

---

# 🌐 English

**ALFS** (*Anushiravan-Level Fair Scheduler*) is a deterministic, user-space CPU scheduler simulator written in pure **C** (`src/alfs.c`), inspired by the core concepts of the Linux Completely Fair Scheduler (CFS). Rather than replacing the Linux kernel scheduler, ALFS is engineered to model proportional-share fair scheduling in a cleaner, more transparent, and reproducible architecture for learning, analysis, and testing.

---

## 🎯 Motivation & Key Ideas

Linux CFS distributes CPU time proportionally to task weights using virtual runtime (`vruntime`) as its core fairness metric. ALFS preserves this fundamental principle without kernel-level complexity:
* **Proportional CPU Share:** Each task receives CPU time proportional to its weight (`nice` value).
* **Virtual Runtime Tracking:** Tasks with less accumulated CPU time maintain a lower `vruntime` and are prioritized for subsequent execution.
* **Deterministic Execution:** Given an identical workload trace, the scheduler guarantees exact, repeatable decisions.

---

## 🏗️ Design Overview

### 1. User-Space Architecture
Running entirely in user-space without modifying the Linux kernel simplifies implementation, enables transparent behavioral analysis, and makes debugging and trace-driven testing straightforward.

### 2. Min-Heap Scheduling (Replacing RB-Tree)
While Linux CFS uses a Red-Black Tree, ALFS uses a **Min-Heap**:
* The next scheduled entity is almost always the one with the minimum `vruntime`.
* A Min-Heap fits this access pattern with lower structural complexity and clearer algorithmic explanation.

### 3. Two-Level Hierarchical Scheduling (`cgroups`)
ALFS supports hierarchical `cgroup` scheduling using a two-tier Min-Heap structure:
1. Select the `cgroup` with the lowest `vruntime` from the global cgroup Min-Heap.
2. Select the runnable task with the lowest `vruntime` from that cgroup's internal task Min-Heap.

### 4. Scheduling Formula
Virtual runtime updates follow the standard CFS proportional formula:
```text
vruntime += delta_exec * NICE_0_WEIGHT / weight
where delta_exec = quanta_us
5. Multi-CPU Support & Strict Determinism
On every tick, CPUs are iterated in a fixed order and assigned a task if it is:

Runnable and not throttled by cgroup bandwidth quotas (trace3_cgroup_quota)

Compliant with its CPU affinity mask (trace2_block_affinity)

Not already scheduled on another CPU during the same tick

Ties are broken deterministically via the tuple (vruntime, seq, id).

6. Configurable CPU Burst Support
ALFS models CPU burst allowances where a task may execute temporarily without accumulating vruntime, supporting three configurable policies:

freeze

freeze + pushback

track (standard accounting)

7. Streaming JSON I/O over Unix Domain Sockets (UDS)
The scheduler communicates as a client over a Unix Domain Socket (UDS).

Input TimeFrame workloads arrive as a continuous JSON stream without assumed delimiters; complete JSON objects are framed dynamically by tracking balanced braces {} and brackets [] using jsmn.h.

Produces a structured JSON decision output per TimeFrame, enriched with behavioral metadata (preemptions and migrations) to explain why decisions occurred.

📁 Repository Structure
Plaintext
alfs-work/
├── src/
│   └── alfs.c                      # Core user-space scheduler & UDS JSON stream client in C
├── third_party/
│   └── jsmn.h                      # Lightweight zero-allocation JSON tokenizer
├── tests/
│   ├── server.py                   # UDS trace server & single/multi-CPU test harness
│   ├── trace_demo.jsonl            # Baseline workload trace
│   ├── trace1_nice.jsonl           # Nice weight proportionality test trace
│   ├── trace2_block_affinity.jsonl # CPU affinity constraint test trace
│   └── trace3_cgroup_quota.jsonl   # Cgroup bandwidth throttling test trace
├── report/
│   └── REPORT.pdf                  # Detailed conceptual & experimental report
├── alfs_antirisk.patch             # Anti-risk scheduling patch
└── Makefile                        # Build configuration
🚀 Build & Run
1. Compile
Bash
make
2. Run Trace Evaluation
Start the UDS test harness or pass traces to the scheduler:

Bash
python3 tests/server.py
3. Apply Patch (Optional)
Bash
git apply alfs_antirisk.patch
make clean && make
🇮🇷 فارسی
ALFS (Anushiravan-Level Fair Scheduler) یک شبیه‌ساز زمان‌بند (Scheduler) در فضای کاربر (User-Space) به زبان C است که از ایده‌های اصلی Linux Completely Fair Scheduler (CFS) الهام گرفته شده است. این پروژه قرار نیست جایگزین زمان‌بند کرنل لینوکس شود؛ بلکه هدف آن پیاده‌سازی مفاهیم زمان‌بندی منصفانه به شکلی ساده‌تر، شفاف‌تر و کاملاً قطعی (Deterministic) برای یادگیری، تحلیل و تست است.

🎯 انگیزه و ایده‌های کلیدی
زمان‌بند CFS تلاش می‌کند پردازنده را به‌صورت منصفانه و متناسب با وزن هر تسک تقسیم کند و معیار اصلی این عدالت، مفهومی به نام vruntime است:

سهم متناسب از CPU: هر تسک متناسب با وزن (nice) خود زمان پردازنده دریافت می‌کند.

اولویت‌بندی بر اساس vruntime: تسکی که سهم کمتری از CPU گرفته باشد، vruntime کمتری دارد و در اولویت انتخاب قرار می‌گیرد.

رفتار قطعی و تکرارپذیر: خروجی زمان‌بند برای یک ورودی مشخص همیشه یکسان و قابل پیش‌بینی است.

🏗️ معماری و طراحی سیستم
۱. اجرا در فضای کاربر (User-Space)
اجرای کامل ALFS در فضای کاربر بدون دست‌کاری کرنل لینوکس باعث می‌شود پیاده‌سازی ساده‌تر باشد، رفتار سیستم راحت‌تر تحلیل شود و دیباگ و تست با فایل‌های Trace به‌آسانی انجام گیرد.

۲. زمان‌بندی مبتنی بر Min-Heap (به جای Red-Black Tree)
برخلاف CFS واقعی که از درخت قرمز-سیاه استفاده می‌کند، در ALFS از Min-Heap استفاده شده است؛ زیرا انتخاب بعدی تقریباً همیشه تسک با کمترین vruntime است و Min-Heap ضمن سادگی، تحلیل الگوریتم را بسیار شفاف‌تر می‌کند.

۳. زمان‌بندی دوسطحی (cgroups)
ALFS از زمان‌بندی سلسله‌مراتبی cgroup با دو سطح Min-Heap پشتیبانی می‌کند:

انتخاب cgroup دارای کمترین vruntime از Heap مربوط به گروهها.

انتخاب تسک دارای کمترین vruntime از Heap داخلی همان cgroup.

۴. فرمول به‌روزرسانی vruntime
Plaintext
vruntime += delta_exec * NICE_0_WEIGHT / weight
delta_exec = quanta_us
۵. پشتیبانی از چند پردازنده (Multi-CPU) و قطعیت کامل
در هر tick، پردازنده‌ها به ترتیب ثابت بررسی می‌شوند و یک تسک زمانی انتخاب می‌شود که:

در وضعیت runnable باشد و توسط سهمیه cgroup محدود (throttled) نشده باشد.

محدودیت CPU affinity را نقض نکند.

در همان tick روی CPU دیگری انتخاب نشده باشد.

برای شکستن تساوی (Tie-break) بین تسک‌ها از سه‌تایی قطعی (vruntime, seq, id) استفاده می‌شود.

۶. پشتیبانی از CPU Burst
قابلیت اجرای موقت تسک‌ها بدون افزایش vruntime برای شبیه‌سازی سیاست‌های مختلف در سه حالت قابل تنظیم:

freeze

freeze + pushback

track (رفتار استاندارد)

۷. مدل ورودی/خروجی جریانی روی Unix Domain Socket (UDS)
زمان‌بند به‌عنوان کلاینت از طریق UDS متصل می‌شود و ورودی‌ها را به‌صورت جریان (Stream) از اشیای JSON دریافت می‌کند.

بدون فرض گرفتن کاراکتر جداکننده (Delimiter)، مرز هر شیء JSON کامل از طریق شمارش آکولادها {} و براکت‌ها [] استخراج می‌شود.

برای هر TimeFrame، یک خروجی JSON همراه با متادیتای تحلیلی (preemptions و migrations) تولید می‌شود تا دلیل تصمیم‌گیری‌های زمان‌بند قابل بررسی باشد.

🚀 کامپایل و تست
۱. کامپایل پروژه
Bash
make
۲. اجرای ابزار تست (تک‌CPU و چندCPU)
Bash
python3 tests/server.py
۳. اعمال پچ ضدریسک (اختیاری)
Bash
git apply alfs_antirisk.patch
make clean && make
