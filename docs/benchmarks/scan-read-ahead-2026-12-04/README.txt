Scan read-ahead measurements, 2026-12-04
========================================

Cold scans against the local filesystem, with a 25 ms wait before each request. Each shape ran
once on a newly opened database, so the block cache and the SST metadata were cold. On this host,
a difference under about 5% is noise.

Binaries
--------

  before   971d0fd6, default ScanOptions: one 4 KiB block per request, one request at a time.
  after    95682217, --mode auto: read_ahead_bytes 1 (the default), max_read_ahead_bytes 2 MiB,
           max_fetch_tasks 4, and a ReadAheadGauge.

Host: Apple M5 Max, 18 cores, 128 GiB, macOS 27.2.1, system allocator.

Data
----

Three trees of 5k, 50k and 500k rows, about 1, 10 and 100 MiB. A row has an 11-byte key and a
200-byte value. Half of each value is random. LZ4, 4 KiB blocks.

  l0    two L0 SSTs of 32 MB.
  run   one sorted run of four SSTs of 14 to 17 MB.

Shapes
------

  limit1_100m     the first row of the second half of the 100 MiB tree
  range40_100m    40 rows from the middle of the 100 MiB tree
  full_<size>     all rows of a tree, ascending
  full_10m_desc   all rows of the 10 MiB tree, descending

Results
-------

GETs are range GETs. Each shape read the same bytes before and after. "Peak RA" is the peak of
ReadAheadGauge::held(). "In flight" is the peak count of store requests at one time.

  layout shape          before ms  GETs  after ms  GETs  speedup  peak RA KiB  in flight
  l0     limit1_100m           59     2        58     2     1.0x            4          1
  l0     range40_100m         113     4        83     3     1.4x            8          3
  l0     full_1m             7754   279       176     6      44x          676          3
  l0     full_10m           80215  2780       234     9     343x         6660          3
  l0     full_10m_desc      78452  2780       262     9     299x         4804          3
  l0     full_100m         760596 27781       562    36    1355x        10250          4
  run    limit1_100m           58     2        58     2     1.0x            4          3
  run    range40_100m         113     4        84     3     1.3x            8          3
  run    full_1m             7757   279       178     6      44x          676          3
  run    full_10m           77033  2780       255     9     302x         6660          3
  run    full_10m_desc      77124  2780       288     9     268x         4804          3
  run    full_100m         771945 27785       705    37    1095x        10216          4

Notes
-----

- LIMIT 1 reads one data block, as before. The 40-row range reads one block, then its other two
  blocks in one request. Before, it read three single blocks.
- A full scan makes one request per 2 MiB once it reaches the maximum. A 100 MiB scan takes 36 or
  37 GETs. No more than 4 data requests run at one time per SST iterator.
- The gauge counts the encoded size of a request in flight. After arrival, it counts the larger
  of the encoded and decoded sizes. Thus the run layout peaks at 10.0 MiB, above its stored bound
  of 4 x (2 MiB + one block).
- The sorted run is slower than L0 at 100 MiB. At each SST change, the run reads the index of the
  next SST before its first data request, in the middle of the scan.
- The default does not change. In fixed mode, the after binary made the same requests and read
  the same bytes as before (after-fixed-*.csv).
- The shared scan size (95682217) took the L0 100 MiB scan from 667 ms and 39 GETs to 562 ms and
  36 GETs (a9bd904c-auto-*.csv). The run layout went from 665 ms to 705 ms. That is near noise:
  at a9bd904c, a sorted run already kept its size across SSTs.

Files
-----

  before-fixed-{l0,run}.csv     971d0fd6, all shapes
  after-auto-{l0,run}.csv       95682217, auto mode, all shapes
  after-fixed-{l0,run}.csv      95682217, default options with a gauge, three short shapes
  a9bd904c-auto-{l0,run}.csv    a9bd904c, auto mode, without the shared scan size

Reproduce
---------

  cargo build -p slatedb --profile bench --features lz4 --example scan_read_ahead
  B=target/release/examples/scan_read_ahead
  $B setup --dir D-l0 --layout l0
  $B setup --dir D-run --layout run
  cp -cR D-l0 D-l0-before         # one copy per binary
  $B measure --dir D-l0 --mode auto --latency-ms 25 --label after-l0 --out after-auto-l0.csv

For "before", copy slatedb/examples/scan_read_ahead.rs and its [[example]] entry into a checkout
of 971d0fd6. Build it with RUSTFLAGS="--cfg slatedb_before_read_ahead" and run --mode fixed.

`measure` opens the database as its writer. Two binaries on one copy fence each other.
