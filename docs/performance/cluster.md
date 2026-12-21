# Spark benchmark evidence

The counters below come from the run with the median elapsed time. Task times include scheduling overhead. Bytes are Spark task metrics.

| Workload | Variant | Median ms | Tasks | Input B | Shuffle read B | Shuffle write B | Disk spill B | Memory spill B | Max task ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| window | expanded | 1,911.11 | 20 | 637,428 | 245,667 | 245,667 | 0 | 0 | 434 |
| window | grouped | 618.85 | 20 | 637,428 | 6,873 | 6,873 | 0 | 0 | 134 |
| scan | flat | 755.50 | 12 | 1,787,532 | 1,313 | 1,313 | 0 | 0 | 307 |
| scan | pruned | 422.42 | 9 | 149,400 | 329 | 329 | 0 | 0 | 79 |
| format | csv | 1,311.72 | 16 | 33,618,131 | 12,969 | 12,969 | 0 | 0 | 376 |
| format | parquet | 442.40 | 12 | 637,428 | 6,591 | 6,591 | 0 | 0 | 157 |
| refresh | full | 512.54 | 12 | 637,428 | 6,591 | 6,591 | 0 | 0 | 148 |
| refresh | incremental | 680.63 | 19 | 143,083 | 5,587 | 5,587 | 0 | 0 | 104 |
| join | merge | 1,258.06 | 21 | 678,316 | 2,102,427 | 2,102,427 | 0 | 0 | 457 |
| join | adaptive | 1,233.84 | 24 | 678,316 | 2,102,913 | 2,102,667 | 0 | 0 | 309 |
| join | salt | 1,224.15 | 21 | 4,906,420 | 5,340,219 | 5,340,219 | 0 | 0 | 290 |
| join | preaggregate | 843.80 | 21 | 678,316 | 2,123 | 2,123 | 0 | 0 | 164 |
| join | broadcast | 682.41 | 13 | 678,316 | 1,256 | 1,256 | 0 | 0 | 229 |

## Most heavily loaded shuffle stage per join strategy

The two lists align by task partition. The stage with the largest single shuffle input is shown. A broadcast join shuffles aggregate results only.

| Variant | Stage | Shuffle records per task | Duration per task in ms |
|---|---:|---|---|
| merge | 129 | 854423 · 0 · 45731 · 49292 · 0 · 50560 · 0 · 0 | 457 · 14 · 96 · 57 · 22 · 48 · 12 · 21 |
| adaptive | 135 | 213241 · 214064 · 213215 · 213906 · 0 · 45731 · 49292 · 0 · 50560 · 0 · 0 | 309 · 299 · 148 · 128 · 15 · 40 · 44 · 11 · 37 · 15 · 12 |
| salt | 160 | 103940 · 206089 · 106914 · 0 · 106779 · 209243 · 106687 · 160372 | 140 · 290 · 136 · 36 · 105 · 182 · 103 · 160 |
| preaggregate | 70 | 5 · 0 · 6 · 6 · 0 · 5 · 0 · 0 | 120 · 27 · 74 · 56 · 17 · 56 · 25 · 17 |
| broadcast | 153 | 4 · 0 · 4 · 0 · 4 · 4 · 0 · 0 | 43 · 17 · 46 · 34 · 50 · 32 · 26 · 11 |

## Run details

```text
v1-medium-42-skewed-KUL-clean
rows=1000000 warmups=1 runs=3
spark=3.5.7 master=spark://master:7077 parallelism=2
java=17.0.21.1 os=Linux arch=aarch64
driverProcessors=3 maxHeap=805306368
adaptive.enabled=true only for adaptive variant
adaptive.advisoryPartitionSizeInBytes=262144
adaptive.coalescePartitions.enabled=false
adaptive.enabled=false
adaptive.skewJoin.enabled=true
adaptive.skewJoin.skewedPartitionFactor=2
adaptive.skewJoin.skewedPartitionThresholdInBytes=65536
autoBroadcastJoinThreshold=-1
files.maxPartitionBytes=8388608
shuffle.partitions=8
KUL=854422
SIN=50559
CGK=49290
BKK=45729
late=36623
source	files	bytes
flat	8	9107380
months	12	8842310
csv	8	33357415
base	1	1879
delta	2	304107
airports	1	1466
before=4 after=1 differences=0
```

## Formatted plans

## expanded

```text
== Physical Plan ==
* Filter (14)
+- Window (13)
   +- WindowGroupLimit (12)
      +- * Sort (11)
         +- Exchange (10)
            +- WindowGroupLimit (9)
               +- * Sort (8)
                  +- * HashAggregate (7)
                     +- * HashAggregate (6)
                        +- Window (5)
                           +- * Sort (4)
                              +- Exchange (3)
                                 +- * ColumnarToRow (2)
                                    +- Scan parquet  (1)


(1) Scan parquet 
Output [2]: [origin#1539, period#1541]
Batched: true
Location: InMemoryFileIndex [file:RUN/flat]
ReadSchema: struct<origin:string,period:int>

(2) ColumnarToRow [codegen id : 1]
Input [2]: [origin#1539, period#1541]

(3) Exchange
Input [2]: [origin#1539, period#1541]
Arguments: hashpartitioning(origin#1539, period#1541, 8), ENSURE_REQUIREMENTS, [plan_id=2604]

(4) Sort [codegen id : 2]
Input [2]: [origin#1539, period#1541]
Arguments: [origin#1539 ASC NULLS FIRST, period#1541 ASC NULLS FIRST], false, 0

(5) Window
Input [2]: [origin#1539, period#1541]
Arguments: [count(1) windowspecdefinition(origin#1539, period#1541, specifiedwindowframe(RowFrame, unboundedpreceding$(), unboundedfollowing$())) AS passengers#2387L], [origin#1539, period#1541]

(6) HashAggregate [codegen id : 3]
Input [3]: [origin#1539, period#1541, passengers#2387L]
Keys [3]: [origin#1539, period#1541, passengers#2387L]
Functions: []
Aggregate Attributes: []
Results [3]: [origin#1539, period#1541, passengers#2387L]

(7) HashAggregate [codegen id : 3]
Input [3]: [origin#1539, period#1541, passengers#2387L]
Keys [3]: [origin#1539, period#1541, passengers#2387L]
Functions: []
Aggregate Attributes: []
Results [3]: [origin#1539, period#1541, passengers#2387L]

(8) Sort [codegen id : 3]
Input [3]: [origin#1539, period#1541, passengers#2387L]
Arguments: [origin#1539 ASC NULLS FIRST, passengers#2387L DESC NULLS LAST, period#1541 ASC NULLS FIRST], false, 0

(9) WindowGroupLimit
Input [3]: [origin#1539, period#1541, passengers#2387L]
Arguments: [origin#1539], [passengers#2387L DESC NULLS LAST, period#1541 ASC NULLS FIRST], row_number(), 1, Partial

(10) Exchange
Input [3]: [origin#1539, period#1541, passengers#2387L]
Arguments: hashpartitioning(origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=2615]

(11) Sort [codegen id : 4]
Input [3]: [origin#1539, period#1541, passengers#2387L]
Arguments: [origin#1539 ASC NULLS FIRST, passengers#2387L DESC NULLS LAST, period#1541 ASC NULLS FIRST], false, 0

(12) WindowGroupLimit
Input [3]: [origin#1539, period#1541, passengers#2387L]
Arguments: [origin#1539], [passengers#2387L DESC NULLS LAST, period#1541 ASC NULLS FIRST], row_number(), 1, Final

(13) Window
Input [3]: [origin#1539, period#1541, passengers#2387L]
Arguments: [row_number() windowspecdefinition(origin#1539, passengers#2387L DESC NULLS LAST, period#1541 ASC NULLS FIRST, specifiedwindowframe(RowFrame, unboundedpreceding$(), currentrow$())) AS rank#2399], [origin#1539], [passengers#2387L DESC NULLS LAST, period#1541 ASC NULLS FIRST]

(14) Filter [codegen id : 5]
Input [4]: [origin#1539, period#1541, passengers#2387L, rank#2399]
Condition : (rank#2399 = 1)
```

## grouped

```text
== Physical Plan ==
* Filter (12)
+- Window (11)
   +- WindowGroupLimit (10)
      +- * Sort (9)
         +- Exchange (8)
            +- WindowGroupLimit (7)
               +- * Sort (6)
                  +- * HashAggregate (5)
                     +- Exchange (4)
                        +- * HashAggregate (3)
                           +- * ColumnarToRow (2)
                              +- Scan parquet  (1)


(1) Scan parquet 
Output [2]: [origin#1539, period#1541]
Batched: true
Location: InMemoryFileIndex [file:RUN/flat]
ReadSchema: struct<origin:string,period:int>

(2) ColumnarToRow [codegen id : 1]
Input [2]: [origin#1539, period#1541]

(3) HashAggregate [codegen id : 1]
Input [2]: [origin#1539, period#1541]
Keys [2]: [origin#1539, period#1541]
Functions [1]: [partial_count(1)]
Aggregate Attributes [1]: [count#2379L]
Results [3]: [origin#1539, period#1541, count#2380L]

(4) Exchange
Input [3]: [origin#1539, period#1541, count#2380L]
Arguments: hashpartitioning(origin#1539, period#1541, 8), ENSURE_REQUIREMENTS, [plan_id=2512]

(5) HashAggregate [codegen id : 2]
Input [3]: [origin#1539, period#1541, count#2380L]
Keys [2]: [origin#1539, period#1541]
Functions [1]: [count(1)]
Aggregate Attributes [1]: [count(1)#2368L]
Results [3]: [origin#1539, period#1541, count(1)#2368L AS passengers#2369L]

(6) Sort [codegen id : 2]
Input [3]: [origin#1539, period#1541, passengers#2369L]
Arguments: [origin#1539 ASC NULLS FIRST, passengers#2369L DESC NULLS LAST, period#1541 ASC NULLS FIRST], false, 0

(7) WindowGroupLimit
Input [3]: [origin#1539, period#1541, passengers#2369L]
Arguments: [origin#1539], [passengers#2369L DESC NULLS LAST, period#1541 ASC NULLS FIRST], row_number(), 1, Partial

(8) Exchange
Input [3]: [origin#1539, period#1541, passengers#2369L]
Arguments: hashpartitioning(origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=2518]

(9) Sort [codegen id : 3]
Input [3]: [origin#1539, period#1541, passengers#2369L]
Arguments: [origin#1539 ASC NULLS FIRST, passengers#2369L DESC NULLS LAST, period#1541 ASC NULLS FIRST], false, 0

(10) WindowGroupLimit
Input [3]: [origin#1539, period#1541, passengers#2369L]
Arguments: [origin#1539], [passengers#2369L DESC NULLS LAST, period#1541 ASC NULLS FIRST], row_number(), 1, Final

(11) Window
Input [3]: [origin#1539, period#1541, passengers#2369L]
Arguments: [row_number() windowspecdefinition(origin#1539, passengers#2369L DESC NULLS LAST, period#1541 ASC NULLS FIRST, specifiedwindowframe(RowFrame, unboundedpreceding$(), currentrow$())) AS rank#2374], [origin#1539], [passengers#2369L DESC NULLS LAST, period#1541 ASC NULLS FIRST]

(12) Filter [codegen id : 4]
Input [4]: [origin#1539, period#1541, passengers#2369L, rank#2374]
Condition : (rank#2374 = 1)
```

## flat

```text
== Physical Plan ==
* HashAggregate (6)
+- Exchange (5)
   +- * HashAggregate (4)
      +- * Filter (3)
         +- * ColumnarToRow (2)
            +- Scan parquet  (1)


(1) Scan parquet 
Output [3]: [origin#1539, seat#1540, period#1541]
Batched: true
Location: InMemoryFileIndex [file:RUN/flat]
PushedFilters: [IsNotNull(period), IsNotNull(seat), EqualTo(period,6), GreaterThan(seat,10)]
ReadSchema: struct<origin:string,seat:int,period:int>

(2) ColumnarToRow [codegen id : 1]
Input [3]: [origin#1539, seat#1540, period#1541]

(3) Filter [codegen id : 1]
Input [3]: [origin#1539, seat#1540, period#1541]
Condition : (((isnotnull(period#1541) AND isnotnull(seat#1540)) AND (period#1541 = 6)) AND (seat#1540 > 10))

(4) HashAggregate [codegen id : 1]
Input [3]: [origin#1539, seat#1540, period#1541]
Keys [2]: [period#1541, origin#1539]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2352L, sum#2353L]
Results [4]: [period#1541, origin#1539, count#2354L, sum#2355L]

(5) Exchange
Input [4]: [period#1541, origin#1539, count#2354L, sum#2355L]
Arguments: hashpartitioning(period#1541, origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=2447]

(6) HashAggregate [codegen id : 2]
Input [4]: [period#1541, origin#1539, count#2354L, sum#2355L]
Keys [2]: [period#1541, origin#1539]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2344L, sum(seat#1540)#2346L]
Results [4]: [period#1541, origin#1539, count(1)#2344L AS passengers#2345L, sum(seat#1540)#2346L AS seatSum#2347L]
```

## pruned

```text
== Physical Plan ==
* HashAggregate (6)
+- Exchange (5)
   +- * HashAggregate (4)
      +- * Filter (3)
         +- * ColumnarToRow (2)
            +- Scan parquet  (1)


(1) Scan parquet 
Output [3]: [origin#1551, seat#1552, period#1555]
Batched: true
Location: InMemoryFileIndex [file:RUN/months]
PartitionFilters: [isnotnull(period#1555), (period#1555 = 6)]
PushedFilters: [IsNotNull(seat), GreaterThan(seat,10)]
ReadSchema: struct<origin:string,seat:int>

(2) ColumnarToRow [codegen id : 1]
Input [3]: [origin#1551, seat#1552, period#1555]

(3) Filter [codegen id : 1]
Input [3]: [origin#1551, seat#1552, period#1555]
Condition : (isnotnull(seat#1552) AND (seat#1552 > 10))

(4) HashAggregate [codegen id : 1]
Input [3]: [origin#1551, seat#1552, period#1555]
Keys [2]: [period#1555, origin#1551]
Functions [2]: [partial_count(1), partial_sum(seat#1552)]
Aggregate Attributes [2]: [count#2328L, sum#2329L]
Results [4]: [period#1555, origin#1551, count#2330L, sum#2331L]

(5) Exchange
Input [4]: [period#1555, origin#1551, count#2330L, sum#2331L]
Arguments: hashpartitioning(period#1555, origin#1551, 8), ENSURE_REQUIREMENTS, [plan_id=2405]

(6) HashAggregate [codegen id : 2]
Input [4]: [period#1555, origin#1551, count#2330L, sum#2331L]
Keys [2]: [period#1555, origin#1551]
Functions [2]: [count(1), sum(seat#1552)]
Aggregate Attributes [2]: [count(1)#2320L, sum(seat#1552)#2322L]
Results [4]: [period#1555, origin#1551, count(1)#2320L AS passengers#2321L, sum(seat#1552)#2322L AS seatSum#2323L]
```

## csv

```text
== Physical Plan ==
* HashAggregate (4)
+- Exchange (3)
   +- * HashAggregate (2)
      +- Scan csv  (1)


(1) Scan csv 
Output [3]: [origin#1571, seat#1572, period#1573]
Batched: false
Location: InMemoryFileIndex [file:RUN/csv]
ReadSchema: struct<origin:string,seat:int,period:int>

(2) HashAggregate [codegen id : 1]
Input [3]: [origin#1571, seat#1572, period#1573]
Keys [2]: [period#1573, origin#1571]
Functions [2]: [partial_count(1), partial_sum(seat#1572)]
Aggregate Attributes [2]: [count#2301L, sum#2302L]
Results [4]: [period#1573, origin#1571, count#2303L, sum#2304L]

(3) Exchange
Input [4]: [period#1573, origin#1571, count#2303L, sum#2304L]
Arguments: hashpartitioning(period#1573, origin#1571, 8), ENSURE_REQUIREMENTS, [plan_id=2366]

(4) HashAggregate [codegen id : 2]
Input [4]: [period#1573, origin#1571, count#2303L, sum#2304L]
Keys [2]: [period#1573, origin#1571]
Functions [2]: [count(1), sum(seat#1572)]
Aggregate Attributes [2]: [count(1)#2293L, sum(seat#1572)#2295L]
Results [4]: [period#1573, origin#1571, count(1)#2293L AS passengers#2294L, sum(seat#1572)#2295L AS seatSum#2296L]
```

## parquet

```text
== Physical Plan ==
* HashAggregate (5)
+- Exchange (4)
   +- * HashAggregate (3)
      +- * ColumnarToRow (2)
         +- Scan parquet  (1)


(1) Scan parquet 
Output [3]: [origin#1539, seat#1540, period#1541]
Batched: true
Location: InMemoryFileIndex [file:RUN/flat]
ReadSchema: struct<origin:string,seat:int,period:int>

(2) ColumnarToRow [codegen id : 1]
Input [3]: [origin#1539, seat#1540, period#1541]

(3) HashAggregate [codegen id : 1]
Input [3]: [origin#1539, seat#1540, period#1541]
Keys [2]: [period#1541, origin#1539]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2277L, sum#2278L]
Results [4]: [period#1541, origin#1539, count#2279L, sum#2280L]

(4) Exchange
Input [4]: [period#1541, origin#1539, count#2279L, sum#2280L]
Arguments: hashpartitioning(period#1541, origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=2339]

(5) HashAggregate [codegen id : 2]
Input [4]: [period#1541, origin#1539, count#2279L, sum#2280L]
Keys [2]: [period#1541, origin#1539]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2269L, sum(seat#1540)#2271L]
Results [4]: [period#1541, origin#1539, count(1)#2269L AS passengers#2270L, sum(seat#1540)#2271L AS seatSum#2272L]
```

## full

```text
== Physical Plan ==
* HashAggregate (5)
+- Exchange (4)
   +- * HashAggregate (3)
      +- * ColumnarToRow (2)
         +- Scan parquet  (1)


(1) Scan parquet 
Output [3]: [origin#1539, seat#1540, period#1541]
Batched: true
Location: InMemoryFileIndex [file:RUN/flat]
ReadSchema: struct<origin:string,seat:int,period:int>

(2) ColumnarToRow [codegen id : 1]
Input [3]: [origin#1539, seat#1540, period#1541]

(3) HashAggregate [codegen id : 1]
Input [3]: [origin#1539, seat#1540, period#1541]
Keys [2]: [period#1541, origin#1539]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2253L, sum#2254L]
Results [4]: [period#1541, origin#1539, count#2255L, sum#2256L]

(4) Exchange
Input [4]: [period#1541, origin#1539, count#2255L, sum#2256L]
Arguments: hashpartitioning(period#1541, origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=2307]

(5) HashAggregate [codegen id : 2]
Input [4]: [period#1541, origin#1539, count#2255L, sum#2256L]
Keys [2]: [period#1541, origin#1539]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2245L, sum(seat#1540)#2247L]
Results [4]: [period#1541, origin#1539, count(1)#2245L AS passengers#2246L, sum(seat#1540)#2247L AS seatSum#2248L]
```

## incremental

```text
== Physical Plan ==
* HashAggregate (11)
+- Exchange (10)
   +- * HashAggregate (9)
      +- Union (8)
         :- * ColumnarToRow (2)
         :  +- Scan parquet  (1)
         +- * HashAggregate (7)
            +- Exchange (6)
               +- * HashAggregate (5)
                  +- * ColumnarToRow (4)
                     +- Scan parquet  (3)


(1) Scan parquet 
Output [4]: [period#1582, origin#1583, passengers#1584L, seatSum#1585L]
Batched: true
Location: InMemoryFileIndex [file:RUN/base]
ReadSchema: struct<period:int,origin:string,passengers:bigint,seatSum:bigint>

(2) ColumnarToRow [codegen id : 1]
Input [4]: [period#1582, origin#1583, passengers#1584L, seatSum#1585L]

(3) Scan parquet 
Output [3]: [origin#1591, seat#1592, period#1593]
Batched: true
Location: InMemoryFileIndex [file:RUN/delta]
ReadSchema: struct<origin:string,seat:int,period:int>

(4) ColumnarToRow [codegen id : 2]
Input [3]: [origin#1591, seat#1592, period#1593]

(5) HashAggregate [codegen id : 2]
Input [3]: [origin#1591, seat#1592, period#1593]
Keys [2]: [period#1593, origin#1591]
Functions [2]: [partial_count(1), partial_sum(seat#1592)]
Aggregate Attributes [2]: [count#2225L, sum#2226L]
Results [4]: [period#1593, origin#1591, count#2227L, sum#2228L]

(6) Exchange
Input [4]: [period#1593, origin#1591, count#2227L, sum#2228L]
Arguments: hashpartitioning(period#1593, origin#1591, 8), ENSURE_REQUIREMENTS, [plan_id=2252]

(7) HashAggregate [codegen id : 3]
Input [4]: [period#1593, origin#1591, count#2227L, sum#2228L]
Keys [2]: [period#1593, origin#1591]
Functions [2]: [count(1), sum(seat#1592)]
Aggregate Attributes [2]: [count(1)#2197L, sum(seat#1592)#2199L]
Results [4]: [period#1593, origin#1591, count(1)#2197L AS passengers#2198L, sum(seat#1592)#2199L AS seatSum#2200L]

(8) Union

(9) HashAggregate [codegen id : 4]
Input [4]: [period#1582, origin#1583, passengers#1584L, seatSum#1585L]
Keys [2]: [period#1582, origin#1583]
Functions [2]: [partial_sum(passengers#1584L), partial_sum(seatSum#1585L)]
Aggregate Attributes [2]: [sum#2221L, sum#2222L]
Results [4]: [period#1582, origin#1583, sum#2223L, sum#2224L]

(10) Exchange
Input [4]: [period#1582, origin#1583, sum#2223L, sum#2224L]
Arguments: hashpartitioning(period#1582, origin#1583, 8), ENSURE_REQUIREMENTS, [plan_id=2260]

(11) HashAggregate [codegen id : 5]
Input [4]: [period#1582, origin#1583, sum#2223L, sum#2224L]
Keys [2]: [period#1582, origin#1583]
Functions [2]: [sum(passengers#1584L), sum(seatSum#1585L)]
Aggregate Attributes [2]: [sum(passengers#1584L)#2213L, sum(seatSum#1585L)#2215L]
Results [4]: [period#1582, origin#1583, sum(passengers#1584L)#2213L AS passengers#2214L, sum(seatSum#1585L)#2215L AS seatSum#2216L]
```

## merge

```text
== Physical Plan ==
* HashAggregate (16)
+- Exchange (15)
   +- * HashAggregate (14)
      +- * Project (13)
         +- * SortMergeJoin Inner (12)
            :- * Sort (5)
            :  +- Exchange (4)
            :     +- * Filter (3)
            :        +- * ColumnarToRow (2)
            :           +- Scan parquet  (1)
            +- * Sort (11)
               +- Exchange (10)
                  +- * Project (9)
                     +- * Filter (8)
                        +- * ColumnarToRow (7)
                           +- Scan parquet  (6)


(1) Scan parquet 
Output [2]: [origin#1539, seat#1540]
Batched: true
Location: InMemoryFileIndex [file:RUN/flat]
PushedFilters: [IsNotNull(origin)]
ReadSchema: struct<origin:string,seat:int>

(2) ColumnarToRow [codegen id : 1]
Input [2]: [origin#1539, seat#1540]

(3) Filter [codegen id : 1]
Input [2]: [origin#1539, seat#1540]
Condition : isnotnull(origin#1539)

(4) Exchange
Input [2]: [origin#1539, seat#1540]
Arguments: hashpartitioning(origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=2144]

(5) Sort [codegen id : 2]
Input [2]: [origin#1539, seat#1540]
Arguments: [origin#1539 ASC NULLS FIRST], false, 0

(6) Scan parquet 
Output [2]: [code#1562, country#1564]
Batched: true
Location: InMemoryFileIndex [file:RUN/airports]
PushedFilters: [IsNotNull(code)]
ReadSchema: struct<code:string,country:string>

(7) ColumnarToRow [codegen id : 3]
Input [2]: [code#1562, country#1564]

(8) Filter [codegen id : 3]
Input [2]: [code#1562, country#1564]
Condition : isnotnull(code#1562)

(9) Project [codegen id : 3]
Output [2]: [code#1562 AS origin#2161, country#1564]
Input [2]: [code#1562, country#1564]

(10) Exchange
Input [2]: [origin#2161, country#1564]
Arguments: hashpartitioning(origin#2161, 8), ENSURE_REQUIREMENTS, [plan_id=2154]

(11) Sort [codegen id : 4]
Input [2]: [origin#2161, country#1564]
Arguments: [origin#2161 ASC NULLS FIRST], false, 0

(12) SortMergeJoin [codegen id : 5]
Left keys [1]: [origin#1539]
Right keys [1]: [origin#2161]
Join type: Inner
Join condition: None

(13) Project [codegen id : 5]
Output [2]: [seat#1540, country#1564]
Input [4]: [origin#1539, seat#1540, origin#2161, country#1564]

(14) HashAggregate [codegen id : 5]
Input [2]: [seat#1540, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2182L, sum#2183L]
Results [3]: [country#1564, count#2184L, sum#2185L]

(15) Exchange
Input [3]: [country#1564, count#2184L, sum#2185L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=2163]

(16) HashAggregate [codegen id : 6]
Input [3]: [country#1564, count#2184L, sum#2185L]
Keys [1]: [country#1564]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2175L, sum(seat#1540)#2177L]
Results [3]: [country#1564, count(1)#2175L AS passengers#2176L, sum(seat#1540)#2177L AS seatSum#2178L]
```

## adaptive

```text
== Physical Plan ==
AdaptiveSparkPlan (34)
+- == Final Plan ==
   * HashAggregate (21)
   +- ShuffleQueryStage (20), Statistics(sizeInBytes=280.0 B, rowCount=7)
      +- Exchange (19)
         +- * HashAggregate (18)
            +- * Project (17)
               +- * SortMergeJoin(skew=true) Inner (16)
                  :- * Sort (7)
                  :  +- AQEShuffleRead (6)
                  :     +- ShuffleQueryStage (5), Statistics(sizeInBytes=30.5 MiB, rowCount=1.00E+6)
                  :        +- Exchange (4)
                  :           +- * Filter (3)
                  :              +- * ColumnarToRow (2)
                  :                 +- Scan parquet  (1)
                  +- * Sort (15)
                     +- AQEShuffleRead (14)
                        +- ShuffleQueryStage (13), Statistics(sizeInBytes=360.0 B, rowCount=9)
                           +- Exchange (12)
                              +- * Project (11)
                                 +- * Filter (10)
                                    +- * ColumnarToRow (9)
                                       +- Scan parquet  (8)
+- == Initial Plan ==
   HashAggregate (33)
   +- Exchange (32)
      +- HashAggregate (31)
         +- Project (30)
            +- SortMergeJoin Inner (29)
               :- Sort (24)
               :  +- Exchange (23)
               :     +- Filter (22)
               :        +- Scan parquet  (1)
               +- Sort (28)
                  +- Exchange (27)
                     +- Project (26)
                        +- Filter (25)
                           +- Scan parquet  (8)


(1) Scan parquet 
Output [2]: [origin#1539, seat#1540]
Batched: true
Location: InMemoryFileIndex [file:RUN/flat]
PushedFilters: [IsNotNull(origin)]
ReadSchema: struct<origin:string,seat:int>

(2) ColumnarToRow [codegen id : 1]
Input [2]: [origin#1539, seat#1540]

(3) Filter [codegen id : 1]
Input [2]: [origin#1539, seat#1540]
Condition : isnotnull(origin#1539)

(4) Exchange
Input [2]: [origin#1539, seat#1540]
Arguments: hashpartitioning(origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=1917]

(5) ShuffleQueryStage
Output [2]: [origin#1539, seat#1540]
Arguments: 0

(6) AQEShuffleRead
Input [2]: [origin#1539, seat#1540]
Arguments: skewed

(7) Sort [codegen id : 3]
Input [2]: [origin#1539, seat#1540]
Arguments: [origin#1539 ASC NULLS FIRST], false, 0

(8) Scan parquet 
Output [2]: [code#1562, country#1564]
Batched: true
Location: InMemoryFileIndex [file:RUN/airports]
PushedFilters: [IsNotNull(code)]
ReadSchema: struct<code:string,country:string>

(9) ColumnarToRow [codegen id : 2]
Input [2]: [code#1562, country#1564]

(10) Filter [codegen id : 2]
Input [2]: [code#1562, country#1564]
Condition : isnotnull(code#1562)

(11) Project [codegen id : 2]
Output [2]: [code#1562 AS origin#2128, country#1564]
Input [2]: [code#1562, country#1564]

(12) Exchange
Input [2]: [origin#2128, country#1564]
Arguments: hashpartitioning(origin#2128, 8), ENSURE_REQUIREMENTS, [plan_id=1936]

(13) ShuffleQueryStage
Output [2]: [origin#2128, country#1564]
Arguments: 1

(14) AQEShuffleRead
Input [2]: [origin#2128, country#1564]

(15) Sort [codegen id : 4]
Input [2]: [origin#2128, country#1564]
Arguments: [origin#2128 ASC NULLS FIRST], false, 0

(16) SortMergeJoin(skew=true) [codegen id : 5]
Left keys [1]: [origin#1539]
Right keys [1]: [origin#2128]
Join type: Inner
Join condition: None

(17) Project [codegen id : 5]
Output [2]: [seat#1540, country#1564]
Input [4]: [origin#1539, seat#1540, origin#2128, country#1564]

(18) HashAggregate [codegen id : 5]
Input [2]: [seat#1540, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2149L, sum#2150L]
Results [3]: [country#1564, count#2151L, sum#2152L]

(19) Exchange
Input [3]: [country#1564, count#2151L, sum#2152L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=2055]

(20) ShuffleQueryStage
Output [3]: [country#1564, count#2151L, sum#2152L]
Arguments: 2

(21) HashAggregate [codegen id : 6]
Input [3]: [country#1564, count#2151L, sum#2152L]
Keys [1]: [country#1564]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2142L, sum(seat#1540)#2144L]
Results [3]: [country#1564, count(1)#2142L AS passengers#2143L, sum(seat#1540)#2144L AS seatSum#2145L]

(22) Filter
Input [2]: [origin#1539, seat#1540]
Condition : isnotnull(origin#1539)

(23) Exchange
Input [2]: [origin#1539, seat#1540]
Arguments: hashpartitioning(origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=1876]

(24) Sort
Input [2]: [origin#1539, seat#1540]
Arguments: [origin#1539 ASC NULLS FIRST], false, 0

(25) Filter
Input [2]: [code#1562, country#1564]
Condition : isnotnull(code#1562)

(26) Project
Output [2]: [code#1562 AS origin#2128, country#1564]
Input [2]: [code#1562, country#1564]

(27) Exchange
Input [2]: [origin#2128, country#1564]
Arguments: hashpartitioning(origin#2128, 8), ENSURE_REQUIREMENTS, [plan_id=1877]

(28) Sort
Input [2]: [origin#2128, country#1564]
Arguments: [origin#2128 ASC NULLS FIRST], false, 0

(29) SortMergeJoin
Left keys [1]: [origin#1539]
Right keys [1]: [origin#2128]
Join type: Inner
Join condition: None

(30) Project
Output [2]: [seat#1540, country#1564]
Input [4]: [origin#1539, seat#1540, origin#2128, country#1564]

(31) HashAggregate
Input [2]: [seat#1540, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2149L, sum#2150L]
Results [3]: [country#1564, count#2151L, sum#2152L]

(32) Exchange
Input [3]: [country#1564, count#2151L, sum#2152L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=1884]

(33) HashAggregate
Input [3]: [country#1564, count#2151L, sum#2152L]
Keys [1]: [country#1564]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2142L, sum(seat#1540)#2144L]
Results [3]: [country#1564, count(1)#2142L AS passengers#2143L, sum(seat#1540)#2144L AS seatSum#2145L]

(34) AdaptiveSparkPlan
Output [3]: [country#1564, passengers#2143L, seatSum#2145L]
Arguments: isFinalPlan=true
```

## salt

```text
== Physical Plan ==
* HashAggregate (18)
+- Exchange (17)
   +- * HashAggregate (16)
      +- * Project (15)
         +- * SortMergeJoin Inner (14)
            :- * Sort (6)
            :  +- Exchange (5)
            :     +- * Project (4)
            :        +- * Filter (3)
            :           +- * ColumnarToRow (2)
            :              +- Scan parquet  (1)
            +- * Sort (13)
               +- Exchange (12)
                  +- * Generate (11)
                     +- * Project (10)
                        +- * Filter (9)
                           +- * ColumnarToRow (8)
                              +- Scan parquet  (7)


(1) Scan parquet 
Output [3]: [eventId#1538L, origin#1539, seat#1540]
Batched: true
Location: InMemoryFileIndex [file:RUN/flat]
PushedFilters: [IsNotNull(origin)]
ReadSchema: struct<eventId:bigint,origin:string,seat:int>

(2) ColumnarToRow [codegen id : 1]
Input [3]: [eventId#1538L, origin#1539, seat#1540]

(3) Filter [codegen id : 1]
Input [3]: [eventId#1538L, origin#1539, seat#1540]
Condition : (isnotnull(origin#1539) AND CASE WHEN (origin#1539 = KUL) THEN isnotnull(pmod(eventId#1538L, 16)) ELSE true END)

(4) Project [codegen id : 1]
Output [3]: [origin#1539, seat#1540, CASE WHEN (origin#1539 = KUL) THEN pmod(eventId#1538L, 16) ELSE 0 END AS salt#2092L]
Input [3]: [eventId#1538L, origin#1539, seat#1540]

(5) Exchange
Input [3]: [origin#1539, seat#1540, salt#2092L]
Arguments: hashpartitioning(origin#1539, salt#2092L, 8), ENSURE_REQUIREMENTS, [plan_id=1775]

(6) Sort [codegen id : 2]
Input [3]: [origin#1539, seat#1540, salt#2092L]
Arguments: [origin#1539 ASC NULLS FIRST, salt#2092L ASC NULLS FIRST], false, 0

(7) Scan parquet 
Output [2]: [code#1562, country#1564]
Batched: true
Location: InMemoryFileIndex [file:RUN/airports]
PushedFilters: [IsNotNull(code)]
ReadSchema: struct<code:string,country:string>

(8) ColumnarToRow [codegen id : 3]
Input [2]: [code#1562, country#1564]

(9) Filter [codegen id : 3]
Input [2]: [code#1562, country#1564]
Condition : isnotnull(code#1562)

(10) Project [codegen id : 3]
Output [2]: [code#1562 AS origin#2086, country#1564]
Input [2]: [code#1562, country#1564]

(11) Generate [codegen id : 3]
Input [2]: [origin#2086, country#1564]
Arguments: explode(sequence(0, CASE WHEN (origin#2086 = KUL) THEN 15 ELSE 0 END, None, Some(UTC))), [origin#2086, country#1564], false, [salt#2098L]

(12) Exchange
Input [3]: [origin#2086, country#1564, salt#2098L]
Arguments: hashpartitioning(origin#2086, salt#2098L, 8), ENSURE_REQUIREMENTS, [plan_id=1786]

(13) Sort [codegen id : 4]
Input [3]: [origin#2086, country#1564, salt#2098L]
Arguments: [origin#2086 ASC NULLS FIRST, salt#2098L ASC NULLS FIRST], false, 0

(14) SortMergeJoin [codegen id : 5]
Left keys [2]: [origin#1539, salt#2092L]
Right keys [2]: [origin#2086, salt#2098L]
Join type: Inner
Join condition: None

(15) Project [codegen id : 5]
Output [2]: [seat#1540, country#1564]
Input [6]: [origin#1539, seat#1540, salt#2092L, origin#2086, country#1564, salt#2098L]

(16) HashAggregate [codegen id : 5]
Input [2]: [seat#1540, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2119L, sum#2120L]
Results [3]: [country#1564, count#2121L, sum#2122L]

(17) Exchange
Input [3]: [country#1564, count#2121L, sum#2122L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=1795]

(18) HashAggregate [codegen id : 6]
Input [3]: [country#1564, count#2121L, sum#2122L]
Keys [1]: [country#1564]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2112L, sum(seat#1540)#2114L]
Results [3]: [country#1564, count(1)#2112L AS passengers#2113L, sum(seat#1540)#2114L AS seatSum#2115L]
```

## preaggregate

```text
== Physical Plan ==
* HashAggregate (18)
+- Exchange (17)
   +- * HashAggregate (16)
      +- * Project (15)
         +- * SortMergeJoin Inner (14)
            :- * Sort (7)
            :  +- * HashAggregate (6)
            :     +- Exchange (5)
            :        +- * HashAggregate (4)
            :           +- * Filter (3)
            :              +- * ColumnarToRow (2)
            :                 +- Scan parquet  (1)
            +- * Sort (13)
               +- Exchange (12)
                  +- * Project (11)
                     +- * Filter (10)
                        +- * ColumnarToRow (9)
                           +- Scan parquet  (8)


(1) Scan parquet 
Output [2]: [origin#1539, seat#1540]
Batched: true
Location: InMemoryFileIndex [file:RUN/flat]
PushedFilters: [IsNotNull(origin)]
ReadSchema: struct<origin:string,seat:int>

(2) ColumnarToRow [codegen id : 1]
Input [2]: [origin#1539, seat#1540]

(3) Filter [codegen id : 1]
Input [2]: [origin#1539, seat#1540]
Condition : isnotnull(origin#1539)

(4) HashAggregate [codegen id : 1]
Input [2]: [origin#1539, seat#1540]
Keys [1]: [origin#1539]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2073L, sum#2074L]
Results [3]: [origin#1539, count#2075L, sum#2076L]

(5) Exchange
Input [3]: [origin#1539, count#2075L, sum#2076L]
Arguments: hashpartitioning(origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=1644]

(6) HashAggregate [codegen id : 2]
Input [3]: [origin#1539, count#2075L, sum#2076L]
Keys [1]: [origin#1539]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2047L, sum(seat#1540)#2049L]
Results [3]: [origin#1539, count(1)#2047L AS n#2048L, sum(seat#1540)#2049L AS seats#2050L]

(7) Sort [codegen id : 2]
Input [3]: [origin#1539, n#2048L, seats#2050L]
Arguments: [origin#1539 ASC NULLS FIRST], false, 0

(8) Scan parquet 
Output [2]: [code#1562, country#1564]
Batched: true
Location: InMemoryFileIndex [file:RUN/airports]
PushedFilters: [IsNotNull(code)]
ReadSchema: struct<code:string,country:string>

(9) ColumnarToRow [codegen id : 3]
Input [2]: [code#1562, country#1564]

(10) Filter [codegen id : 3]
Input [2]: [code#1562, country#1564]
Condition : isnotnull(code#1562)

(11) Project [codegen id : 3]
Output [2]: [code#1562 AS origin#2038, country#1564]
Input [2]: [code#1562, country#1564]

(12) Exchange
Input [2]: [origin#2038, country#1564]
Arguments: hashpartitioning(origin#2038, 8), ENSURE_REQUIREMENTS, [plan_id=1655]

(13) Sort [codegen id : 4]
Input [2]: [origin#2038, country#1564]
Arguments: [origin#2038 ASC NULLS FIRST], false, 0

(14) SortMergeJoin [codegen id : 5]
Left keys [1]: [origin#1539]
Right keys [1]: [origin#2038]
Join type: Inner
Join condition: None

(15) Project [codegen id : 5]
Output [3]: [n#2048L, seats#2050L, country#1564]
Input [5]: [origin#1539, n#2048L, seats#2050L, origin#2038, country#1564]

(16) HashAggregate [codegen id : 5]
Input [3]: [n#2048L, seats#2050L, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_sum(n#2048L), partial_sum(seats#2050L)]
Aggregate Attributes [2]: [sum#2069L, sum#2070L]
Results [3]: [country#1564, sum#2071L, sum#2072L]

(17) Exchange
Input [3]: [country#1564, sum#2071L, sum#2072L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=1664]

(18) HashAggregate [codegen id : 6]
Input [3]: [country#1564, sum#2071L, sum#2072L]
Keys [1]: [country#1564]
Functions [2]: [sum(n#2048L), sum(seats#2050L)]
Aggregate Attributes [2]: [sum(n#2048L)#2062L, sum(seats#2050L)#2064L]
Results [3]: [country#1564, sum(n#2048L)#2062L AS passengers#2063L, sum(seats#2050L)#2064L AS seatSum#2065L]
```

## broadcast

```text
== Physical Plan ==
* HashAggregate (13)
+- Exchange (12)
   +- * HashAggregate (11)
      +- * Project (10)
         +- * BroadcastHashJoin Inner BuildRight (9)
            :- * Filter (3)
            :  +- * ColumnarToRow (2)
            :     +- Scan parquet  (1)
            +- BroadcastExchange (8)
               +- * Project (7)
                  +- * Filter (6)
                     +- * ColumnarToRow (5)
                        +- Scan parquet  (4)


(1) Scan parquet 
Output [2]: [origin#1539, seat#1540]
Batched: true
Location: InMemoryFileIndex [file:RUN/flat]
PushedFilters: [IsNotNull(origin)]
ReadSchema: struct<origin:string,seat:int>

(2) ColumnarToRow [codegen id : 2]
Input [2]: [origin#1539, seat#1540]

(3) Filter [codegen id : 2]
Input [2]: [origin#1539, seat#1540]
Condition : isnotnull(origin#1539)

(4) Scan parquet 
Output [2]: [code#1562, country#1564]
Batched: true
Location: InMemoryFileIndex [file:RUN/airports]
PushedFilters: [IsNotNull(code)]
ReadSchema: struct<code:string,country:string>

(5) ColumnarToRow [codegen id : 1]
Input [2]: [code#1562, country#1564]

(6) Filter [codegen id : 1]
Input [2]: [code#1562, country#1564]
Condition : isnotnull(code#1562)

(7) Project [codegen id : 1]
Output [2]: [code#1562 AS origin#2008, country#1564]
Input [2]: [code#1562, country#1564]

(8) BroadcastExchange
Input [2]: [origin#2008, country#1564]
Arguments: HashedRelationBroadcastMode(List(input[0, string, true]),false), [plan_id=1533]

(9) BroadcastHashJoin [codegen id : 2]
Left keys [1]: [origin#1539]
Right keys [1]: [origin#2008]
Join type: Inner
Join condition: None

(10) Project [codegen id : 2]
Output [2]: [seat#1540, country#1564]
Input [4]: [origin#1539, seat#1540, origin#2008, country#1564]

(11) HashAggregate [codegen id : 2]
Input [2]: [seat#1540, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2029L, sum#2030L]
Results [3]: [country#1564, count#2031L, sum#2032L]

(12) Exchange
Input [3]: [country#1564, count#2031L, sum#2032L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=1539]

(13) HashAggregate [codegen id : 3]
Input [3]: [country#1564, count#2031L, sum#2032L]
Keys [1]: [country#1564]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2022L, sum(seat#1540)#2024L]
Results [3]: [country#1564, count(1)#2022L AS passengers#2023L, sum(seat#1540)#2024L AS seatSum#2025L]
```

