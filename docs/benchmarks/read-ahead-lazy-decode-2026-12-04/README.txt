Lazy decode of read-ahead blocks, 2026-12-04
============================================

Fetched SST blocks now stay compressed until the iterator reaches them. These runs compare the
budget commit cc97c0c0 ("eager") with this commit ("lazy"). Both binaries use the example of
this commit, so they have the same columns. The store is the local filesystem, with a 25 ms
wait before each request. Each shape ran once. On this host, a difference under about 5% is
noise. Same host and harness as ../scan-read-ahead-budget-2026-12-04.

Summary
-------

- Compaction of highly compressible data: the peak heap goes from 268 MB to 22.8 MB. Time and
  GETs do not change.
- Compaction of ordinary data: the peak heap goes from 289 MB to 177 MB. Time and GETs do not
  change.
- Scans without a budget: time and GETs do not change. The peak heap drops by about a third.
- Scans with a 16 MiB budget: the budget now counts stored bytes, so heavy scans read ahead
  more. They are 11 to 19% faster with 24 to 38% fewer GETs, and hold about the same heap.

Compaction
----------

4 L0 SSTs of 64 MiB of values each, decoded. Each SST spans the whole key range. The
size-tiered compactor merges them into one sorted run with its defaults: 2 MiB requests, 4 fetch
tasks and 4 subcompactions. The time runs from the open of the database until L0 is empty.

  compressible   512 KiB values of one byte. LZ4 compresses them about 250 times.
  ordinary       the 200-byte values of the trees, half random (about 1.7 times).

  data           eager ms  GETs  peak heap MB | lazy ms  GETs  peak heap MB
  compressible       1509    36         268.3 |    1476    36          22.8
  ordinary           2672   100         288.5 |    2711   100         177.0

Peak heap is the most that the process held above its heap at the start, from a counting
allocator. A compressible SST takes about 256 KiB, so one request reads it all, and eager
decodes all 256 MiB at once. Lazy holds the compressed requests and a few decoded blocks per
input. With ordinary data, lazy can still hold 4 requests of 2 MiB per input and subcompaction:
128 MiB here.

Scans
-----

Time (ms), range GETs and peak heap (MB). Mode auto: one block up to 2 MiB x 4. Mode auto_b16:
auto with ReadAheadGauge::with_budget(16 MiB).

  layout mode      shape               eager ms  GETs   heap | lazy ms  GETs   heap
  l0     auto      limit1_100m               58     2    1.1 |      58     2    1.1
  l0     auto      range40_100m              86     3    1.1 |      85     3    1.1
  l0     auto      full_1m                  124     4    2.2 |     119     4    1.7
  l0     auto      full_10m                 193     7   14.9 |     195     7    9.9
  l0     auto      full_10m_desc            195     7   15.0 |     193     7   10.4
  l0     auto      full_100m                483    34   24.7 |     502    34   16.7
  run    auto      limit1_100m               57     2    0.6 |      56     2    0.6
  run    auto      range40_100m              85     3    0.6 |      85     3    0.6
  run    auto      full_1m                  119     4    2.0 |     120     4    1.5
  run    auto      full_10m                 179     7   14.8 |     194     7   10.0
  run    auto      full_10m_desc            184     7   14.6 |     203     7   10.0
  run    auto      full_100m                655    35   25.3 |     672    35   17.4
  cell   auto      light_full              1479    90   34.5 |    1477    90   21.3
  cell   auto      light_full_desc         1486    87   31.0 |    1489    87   19.3
  cell   auto      light_limit100k         1387    90   34.5 |    1384    90   21.3
  cell   auto      heavy_full              2714   130   53.7 |    2718   130   31.4
  cell   auto      heavy_full_desc         2197   107   47.6 |    2186   107   27.4
  cell   auto      heavy_limit100k         1826   101   53.8 |    1808   101   31.4
  cell   auto_b16  light_full              1419    93   21.1 |    1384    93   20.1
  cell   auto_b16  light_full_desc         1418    93   19.4 |    1373    92   18.5
  cell   auto_b16  light_limit100k         1308    89   21.2 |    1281    92   20.3
  cell   auto_b16  heavy_full              2686   264   20.9 |    2220   180   19.4
  cell   auto_b16  heavy_full_desc         2088   248   21.2 |    1695   154   20.2
  cell   auto_b16  heavy_limit100k         2097   192   18.8 |    1862   145   20.3

Each scan read the same bytes before and after, except the 100k-row limits with a budget. They
read further past the limit: light 20.0 to 25.0 MB, heavy 29.0 to 33.3 MB.

Notes
-----

- run full_10m was 8 to 10% slower in the table. A second run of the run layout gave 190 and
  189 ms (full_10m), 201 and 198 ms (full_10m_desc), and 657 and 675 ms (full_100m), eager then
  lazy (recheck-run-auto-*.csv). The 10 MiB gap is noise.
- The 100 MiB scans were about 3% slower in both layouts and both runs. This is under the noise
  level, but it can be real: the scan now decodes each block on its own task. Before, a fetch
  task decoded its blocks in parallel with the scan.
- The budget counted decoded bytes before. It now counts stored bytes, plus the decoded block
  that each SST iterator reads. Thus at 16 MiB the scans hold the same heap as before, but with
  more read-ahead in it.

Files
-----

  compact-<data>-<binary>.csv       compaction, each data set
  <layout>-<mode>-<binary>.csv      scans
  recheck-run-auto-<binary>.csv     the second run of three run shapes

Reproduce
---------

  cargo build -p slatedb --profile bench --features lz4 --example scan_read_ahead
  B=target/release/examples/scan_read_ahead
  $B setup --dir P --layout compressible
  cp -cR P P-lazy                   # one copy per run
  $B compact --dir P-lazy --layout compressible --latency-ms 25 --label lazy \
    --out compact-compressible-lazy.csv

For eager, build the same example in a checkout of cc97c0c0. The scan data are those of
../scan-read-ahead-budget-2026-12-04.
