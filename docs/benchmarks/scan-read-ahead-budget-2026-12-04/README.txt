Read-ahead budget measurements, 2026-12-04
==========================================

Cold scans against the local filesystem, with a 25 ms wait before each request. Each shape ran
once on a newly opened database, so the block cache and the SST metadata were cold. On this host,
a difference under about 5% is noise. Same host and harness as ../scan-read-ahead-2026-12-04.

Summary
-------

- A budget per scan (ReadAheadGauge::with_budget) replaces blobtree's source-count cap. Light
  tenants keep the speed of no cap. Heavy tenants stay near the budget.
- Light tenant, 16 MiB: 1420 ms and 93 GETs with the budget, 1791 ms and 165 GETs with the cap.
- Heavy tenant, 16 MiB: the budget holds 18.2 MB and the cap 22.8 MB. The budget is 11% slower.
  At 32 MiB both take 2.1 s; the budget holds 33.6 MB and the cap 44.8 MB.
- The 9% gap is real and was in this code: the read-ahead grew by 4 times per request, and each
  step waits a round trip. It now grows by 16 times. A cold 100 MiB scan went from 516 to 463 ms
  (l0) and from 678 to 640 ms (run). The fixed 2 MiB x 4 workaround still takes 342 and 544 ms.

Modes
-----

  auto        read_ahead_bytes 1 (one block), max_read_ahead_bytes 2 MiB, max_fetch_tasks 4
  auto_b16    auto, with ReadAheadGauge::with_budget(16 MiB)
  auto_b32    auto, with ReadAheadGauge::with_budget(32 MiB)
  srccap16    blobtree's cap at 5eeb94c4: 16 MiB split by 23 sources sets max_read_ahead_bytes
              and max_fetch_tasks (256 KiB x 2 here)
  srccap32    the same with 32 MiB (512 KiB x 2 here)
  long        read_ahead_bytes 2 MiB, max_fetch_tasks 4: blobtree's workaround (d5f0295a)
  growth4     auto, built with the old growth of 4 times per request
  auto512     max_read_ahead_bytes 512 KiB, max_fetch_tasks 4 (reference only)

Data
----

cell: 100 tenants, written as 3 sorted runs (size-tiered compaction of 4 flushes each), then 20 L0
SSTs. Each scan opens 23 sources. Rows are 14-byte keys and 200-byte values, half random. LZ4,
4 KiB blocks.

  light   200k rows. Each L0 SST has 621 updates (128 KiB) across the tenant's range.
  heavy   200k rows. Each L0 SST has 9939 updates (2 MiB) across the tenant's range.

l0 and run: the trees of ../scan-read-ahead-2026-12-04 (one or few sources).

Cell: time (ms) and GETs
------------------------

  shape                      auto     auto_b16     auto_b32     srccap16     srccap32
  light_full           1497   90    1420   93    1350   93    1791  165    1501  120
  light_full_desc      1473   87    1397   93    1328   92    1794  165    1507  120
  light_limit100k      1364   90    1293   89    1234   92    1461  123    1305  102
  heavy_full           2743  130    2668  264    2099  148    2395  265    2110  180
  heavy_full_desc      2186  107    2036  248    1599  154    1815  245    1551  160
  heavy_limit100k      1818  101    2037  192    1764  136    1883  199    1735  156

Cell: peak held (MB, ReadAheadGauge::peak)
------------------------------------------

The budgets are 16.8 and 33.6 MB.

  shape                   auto  auto_b16  auto_b32  srccap16  srccap32
  light_full              28.1      16.8      26.2       5.7       8.5
  light_full_desc         25.3      16.8      26.1       5.6       8.5
  light_limit100k         28.1      16.8      26.2       5.7       8.5
  heavy_full              47.3      18.2      33.6      22.8      44.8
  heavy_full_desc         44.3      18.4      33.6      22.8      45.8
  heavy_limit100k         47.3      16.7      33.6      22.8      44.8

Bytes read: the full shapes read 26.0 MB (light) and 47.9 MB (heavy) in every mode. The 100k-row
limit reads 14 to 26 MB (light) and 29 to 35 MB (heavy), as each mode reads ahead past the limit.

One or few sources: time (ms) and GETs
--------------------------------------

  layout shape               growth4         auto     auto_b16     auto_b32         long
  l0     limit1_100m         58   2       56   2       56   2       56   2       61   5
  l0     range40_100m        83   3       83   3       83   3       83   3       55   2
  l0     full_1m            176   6      117   4      118   4      118   4       60   2
  l0     full_10m           229   9      192   7      192   7      186   7      100   4
  l0     full_10m_desc      258   9      188   7      181   7      187   7       93   4
  l0     full_100m          516  36      463  34      595  34      484  34      342  31
  run    limit1_100m         57   2       55   2       55   2       55   2       60   5
  run    range40_100m        85   3       82   3       82   3       82   3       54   2
  run    full_1m            175   6      119   4      116   4      118   4       62   2
  run    full_10m           230   9      184   7      188   7      195   7      108   4
  run    full_10m_desc      260   9      183   7      192   7      193   7      100   4
  run    full_100m          678  37      640  35      675  35      634  35      544  33

Peak held at full_100m: 16.7 MB (auto, auto_b32), 12.5 MB (auto_b16), 27.0 MB (long, l0).

How the budget works
--------------------

- Each SST iterator with blocks left to fetch has an equal share. A request must fit in the share
  and in the budget. Read-ahead starts only if half of the share is free, so it makes no small
  GETs.
- An SST with nothing left to fetch leaves its share to the others. This is why light tenants
  keep their speed: their L0 SSTs are done after two requests, and the sorted runs take the rest.
- A request that the scan waits on always starts. It can take an equal share for each iterator
  with blocks left to fetch or to read, above the budget if needed. This is the only way past the
  budget (heavy_full at 16 MiB: +1.4 MB).
- The first request after a scan starts or seeks is one block. The iterators of a scan open one
  by one, so the shares are not known yet. Without this, early iterators took the budget.
- Once one request takes half of the share, the iterator reads ahead below the 2 MiB maximum.
  This took heavy_full at 32 MiB from about 2.8 s to 2.1 s.
- The gauge counts a request in flight at its stored size times the decode ratio seen so far. It
  releases each block when the iterator moves onto it.

Notes
-----

- srccap passes its budget by about 35%: it splits stored bytes, and LZ4 blocks decode to about
  1.7 times their size. The budget counts decoded bytes.
- Heavy scans are slow in every mode because each of the 23 sources grows its own requests, and
  the merge waits on each step in turn. A smaller maximum reads ahead sooner: auto512 takes
  2043 ms on heavy_full without a budget, but 985 ms on the l0 full_100m (auto: 463).
- long is faster on cold scans because it skips growth and fetches every SST at open. It also
  makes 3 more GETs and reads 8.4 MB more for LIMIT 1. Under a budget, the first request is one
  block in any mode.
- The cell budgets at 16 MiB are below one request per source for heavy scans (16 MiB / 23 is
  0.7 MB, under 2 MiB). No scan stalled.

Files
-----

  cell-<mode>.csv            the cell, each mode
  <layout>-<mode>.csv        l0 and run, each mode
  growth4-<layout>-auto.csv  auto with the budget code of this commit and the old growth of 4
  cell-auto512*.csv, l0-auto512.csv   reference runs

Reproduce
---------

  cargo build -p slatedb --profile bench --features lz4 --example scan_read_ahead
  B=target/release/examples/scan_read_ahead
  $B setup --dir C --layout cell
  cp -cR C C-auto_b16         # one copy per run
  $B measure --dir C-auto_b16 --layout cell --mode auto_b16 --latency-ms 25 --label cell \
    --out cell-auto_b16.csv

For growth4, set READ_AHEAD_GROWTH to 4 in slatedb/src/sst_iter.rs and build again.
