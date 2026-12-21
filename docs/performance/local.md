# Spark benchmark evidence

The counters below come from the run with the median elapsed time. Task times include scheduling overhead. Bytes are Spark task metrics.

| Workload | Variant | Median ms | Tasks | Input B | Shuffle read B | Shuffle write B | Disk spill B | Memory spill B | Max task ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| window | expanded | 1,468.28 | 20 | 637,590 | 245,752 | 245,752 | 0 | 0 | 401 |
| window | grouped | 422.92 | 20 | 637,590 | 6,898 | 6,898 | 0 | 0 | 96 |
| scan | flat | 276.23 | 12 | 1,788,888 | 1,311 | 1,311 | 0 | 0 | 55 |
| scan | pruned | 204.19 | 9 | 148,952 | 329 | 329 | 0 | 0 | 50 |
| format | csv | 1,145.19 | 16 | 33,618,131 | 12,969 | 12,969 | 0 | 0 | 285 |
| format | parquet | 272.84 | 12 | 637,590 | 6,568 | 6,568 | 0 | 0 | 57 |
| refresh | full | 169.42 | 12 | 637,590 | 6,568 | 6,568 | 0 | 0 | 45 |
| refresh | incremental | 290.95 | 19 | 143,206 | 5,612 | 5,612 | 0 | 0 | 29 |
| join | merge | 705.17 | 21 | 679,152 | 2,108,472 | 2,108,472 | 0 | 0 | 385 |
| join | adaptive | 704.66 | 24 | 679,152 | 2,108,958 | 2,108,712 | 0 | 0 | 168 |
| join | salt | 1,068.54 | 21 | 4,906,740 | 5,333,045 | 5,333,045 | 0 | 0 | 202 |
| join | preaggregate | 318.40 | 21 | 679,152 | 2,123 | 2,123 | 0 | 0 | 39 |
| join | broadcast | 421.40 | 13 | 679,152 | 1,256 | 1,256 | 0 | 0 | 109 |

## Most heavily loaded shuffle stage per join strategy

The two lists align by task partition. The stage with the largest single shuffle input is shown. A broadcast join shuffles aggregate results only.

| Variant | Stage | Shuffle records per task | Duration per task in ms |
|---|---:|---|---|
| merge | 129 | 854423 · 0 · 45731 · 49292 · 0 · 50560 · 0 · 0 | 385 · 12 · 52 · 47 · 8 · 43 · 11 · 8 |
| adaptive | 166 | 213446 · 213595 · 213789 · 213596 · 0 · 45731 · 49292 · 0 · 50560 · 0 · 0 | 144 · 140 · 168 · 165 · 11 · 42 · 46 · 11 · 45 · 10 · 9 |
| salt | 74 | 103940 · 206089 · 106914 · 0 · 106779 · 209243 · 106687 · 160372 | 107 · 200 · 111 · 11 · 109 · 202 · 105 · 169 |
| preaggregate | 70 | 5 · 0 · 6 · 6 · 0 · 5 · 0 · 0 | 14 · 10 · 14 · 13 · 18 · 13 · 10 · 17 |
| broadcast | 153 | 4 · 0 · 4 · 0 · 4 · 4 · 0 · 0 | 6 · 4 · 6 · 4 · 5 · 5 · 4 · 4 |

## Run details

```text
v1-medium-42-skewed-KUL-clean
rows=1000000 warmups=1 runs=3
spark=3.5.7 master=local[2] parallelism=2
java=17.0.21.1 os=Mac OS X arch=aarch64
driverProcessors=8 maxHeap=1577058304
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
flat	8	9143297
months	12	8747301
csv	8	33357415
base	1	1874
delta	2	303918
airports	1	1465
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
Arguments: [count(1) windowspecdefinition(origin#1539, period#1541, specifiedwindowframe(RowFrame, unboundedpreceding$(), unboundedfollowing$())) AS passengers#2395L], [origin#1539, period#1541]

(6) HashAggregate [codegen id : 3]
Input [3]: [origin#1539, period#1541, passengers#2395L]
Keys [3]: [origin#1539, period#1541, passengers#2395L]
Functions: []
Aggregate Attributes: []
Results [3]: [origin#1539, period#1541, passengers#2395L]

(7) HashAggregate [codegen id : 3]
Input [3]: [origin#1539, period#1541, passengers#2395L]
Keys [3]: [origin#1539, period#1541, passengers#2395L]
Functions: []
Aggregate Attributes: []
Results [3]: [origin#1539, period#1541, passengers#2395L]

(8) Sort [codegen id : 3]
Input [3]: [origin#1539, period#1541, passengers#2395L]
Arguments: [origin#1539 ASC NULLS FIRST, passengers#2395L DESC NULLS LAST, period#1541 ASC NULLS FIRST], false, 0

(9) WindowGroupLimit
Input [3]: [origin#1539, period#1541, passengers#2395L]
Arguments: [origin#1539], [passengers#2395L DESC NULLS LAST, period#1541 ASC NULLS FIRST], row_number(), 1, Partial

(10) Exchange
Input [3]: [origin#1539, period#1541, passengers#2395L]
Arguments: hashpartitioning(origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=2615]

(11) Sort [codegen id : 4]
Input [3]: [origin#1539, period#1541, passengers#2395L]
Arguments: [origin#1539 ASC NULLS FIRST, passengers#2395L DESC NULLS LAST, period#1541 ASC NULLS FIRST], false, 0

(12) WindowGroupLimit
Input [3]: [origin#1539, period#1541, passengers#2395L]
Arguments: [origin#1539], [passengers#2395L DESC NULLS LAST, period#1541 ASC NULLS FIRST], row_number(), 1, Final

(13) Window
Input [3]: [origin#1539, period#1541, passengers#2395L]
Arguments: [row_number() windowspecdefinition(origin#1539, passengers#2395L DESC NULLS LAST, period#1541 ASC NULLS FIRST, specifiedwindowframe(RowFrame, unboundedpreceding$(), currentrow$())) AS rank#2407], [origin#1539], [passengers#2395L DESC NULLS LAST, period#1541 ASC NULLS FIRST]

(14) Filter [codegen id : 5]
Input [4]: [origin#1539, period#1541, passengers#2395L, rank#2407]
Condition : (rank#2407 = 1)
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
Aggregate Attributes [1]: [count#2387L]
Results [3]: [origin#1539, period#1541, count#2388L]

(4) Exchange
Input [3]: [origin#1539, period#1541, count#2388L]
Arguments: hashpartitioning(origin#1539, period#1541, 8), ENSURE_REQUIREMENTS, [plan_id=2512]

(5) HashAggregate [codegen id : 2]
Input [3]: [origin#1539, period#1541, count#2388L]
Keys [2]: [origin#1539, period#1541]
Functions [1]: [count(1)]
Aggregate Attributes [1]: [count(1)#2376L]
Results [3]: [origin#1539, period#1541, count(1)#2376L AS passengers#2377L]

(6) Sort [codegen id : 2]
Input [3]: [origin#1539, period#1541, passengers#2377L]
Arguments: [origin#1539 ASC NULLS FIRST, passengers#2377L DESC NULLS LAST, period#1541 ASC NULLS FIRST], false, 0

(7) WindowGroupLimit
Input [3]: [origin#1539, period#1541, passengers#2377L]
Arguments: [origin#1539], [passengers#2377L DESC NULLS LAST, period#1541 ASC NULLS FIRST], row_number(), 1, Partial

(8) Exchange
Input [3]: [origin#1539, period#1541, passengers#2377L]
Arguments: hashpartitioning(origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=2518]

(9) Sort [codegen id : 3]
Input [3]: [origin#1539, period#1541, passengers#2377L]
Arguments: [origin#1539 ASC NULLS FIRST, passengers#2377L DESC NULLS LAST, period#1541 ASC NULLS FIRST], false, 0

(10) WindowGroupLimit
Input [3]: [origin#1539, period#1541, passengers#2377L]
Arguments: [origin#1539], [passengers#2377L DESC NULLS LAST, period#1541 ASC NULLS FIRST], row_number(), 1, Final

(11) Window
Input [3]: [origin#1539, period#1541, passengers#2377L]
Arguments: [row_number() windowspecdefinition(origin#1539, passengers#2377L DESC NULLS LAST, period#1541 ASC NULLS FIRST, specifiedwindowframe(RowFrame, unboundedpreceding$(), currentrow$())) AS rank#2382], [origin#1539], [passengers#2377L DESC NULLS LAST, period#1541 ASC NULLS FIRST]

(12) Filter [codegen id : 4]
Input [4]: [origin#1539, period#1541, passengers#2377L, rank#2382]
Condition : (rank#2382 = 1)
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
Aggregate Attributes [2]: [count#2360L, sum#2361L]
Results [4]: [period#1541, origin#1539, count#2362L, sum#2363L]

(5) Exchange
Input [4]: [period#1541, origin#1539, count#2362L, sum#2363L]
Arguments: hashpartitioning(period#1541, origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=2447]

(6) HashAggregate [codegen id : 2]
Input [4]: [period#1541, origin#1539, count#2362L, sum#2363L]
Keys [2]: [period#1541, origin#1539]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2352L, sum(seat#1540)#2354L]
Results [4]: [period#1541, origin#1539, count(1)#2352L AS passengers#2353L, sum(seat#1540)#2354L AS seatSum#2355L]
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
Aggregate Attributes [2]: [count#2336L, sum#2337L]
Results [4]: [period#1555, origin#1551, count#2338L, sum#2339L]

(5) Exchange
Input [4]: [period#1555, origin#1551, count#2338L, sum#2339L]
Arguments: hashpartitioning(period#1555, origin#1551, 8), ENSURE_REQUIREMENTS, [plan_id=2405]

(6) HashAggregate [codegen id : 2]
Input [4]: [period#1555, origin#1551, count#2338L, sum#2339L]
Keys [2]: [period#1555, origin#1551]
Functions [2]: [count(1), sum(seat#1552)]
Aggregate Attributes [2]: [count(1)#2328L, sum(seat#1552)#2330L]
Results [4]: [period#1555, origin#1551, count(1)#2328L AS passengers#2329L, sum(seat#1552)#2330L AS seatSum#2331L]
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
Aggregate Attributes [2]: [count#2309L, sum#2310L]
Results [4]: [period#1573, origin#1571, count#2311L, sum#2312L]

(3) Exchange
Input [4]: [period#1573, origin#1571, count#2311L, sum#2312L]
Arguments: hashpartitioning(period#1573, origin#1571, 8), ENSURE_REQUIREMENTS, [plan_id=2366]

(4) HashAggregate [codegen id : 2]
Input [4]: [period#1573, origin#1571, count#2311L, sum#2312L]
Keys [2]: [period#1573, origin#1571]
Functions [2]: [count(1), sum(seat#1572)]
Aggregate Attributes [2]: [count(1)#2301L, sum(seat#1572)#2303L]
Results [4]: [period#1573, origin#1571, count(1)#2301L AS passengers#2302L, sum(seat#1572)#2303L AS seatSum#2304L]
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
Aggregate Attributes [2]: [count#2285L, sum#2286L]
Results [4]: [period#1541, origin#1539, count#2287L, sum#2288L]

(4) Exchange
Input [4]: [period#1541, origin#1539, count#2287L, sum#2288L]
Arguments: hashpartitioning(period#1541, origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=2339]

(5) HashAggregate [codegen id : 2]
Input [4]: [period#1541, origin#1539, count#2287L, sum#2288L]
Keys [2]: [period#1541, origin#1539]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2277L, sum(seat#1540)#2279L]
Results [4]: [period#1541, origin#1539, count(1)#2277L AS passengers#2278L, sum(seat#1540)#2279L AS seatSum#2280L]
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
Aggregate Attributes [2]: [count#2261L, sum#2262L]
Results [4]: [period#1541, origin#1539, count#2263L, sum#2264L]

(4) Exchange
Input [4]: [period#1541, origin#1539, count#2263L, sum#2264L]
Arguments: hashpartitioning(period#1541, origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=2307]

(5) HashAggregate [codegen id : 2]
Input [4]: [period#1541, origin#1539, count#2263L, sum#2264L]
Keys [2]: [period#1541, origin#1539]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2253L, sum(seat#1540)#2255L]
Results [4]: [period#1541, origin#1539, count(1)#2253L AS passengers#2254L, sum(seat#1540)#2255L AS seatSum#2256L]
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
Aggregate Attributes [2]: [count#2233L, sum#2234L]
Results [4]: [period#1593, origin#1591, count#2235L, sum#2236L]

(6) Exchange
Input [4]: [period#1593, origin#1591, count#2235L, sum#2236L]
Arguments: hashpartitioning(period#1593, origin#1591, 8), ENSURE_REQUIREMENTS, [plan_id=2252]

(7) HashAggregate [codegen id : 3]
Input [4]: [period#1593, origin#1591, count#2235L, sum#2236L]
Keys [2]: [period#1593, origin#1591]
Functions [2]: [count(1), sum(seat#1592)]
Aggregate Attributes [2]: [count(1)#2205L, sum(seat#1592)#2207L]
Results [4]: [period#1593, origin#1591, count(1)#2205L AS passengers#2206L, sum(seat#1592)#2207L AS seatSum#2208L]

(8) Union

(9) HashAggregate [codegen id : 4]
Input [4]: [period#1582, origin#1583, passengers#1584L, seatSum#1585L]
Keys [2]: [period#1582, origin#1583]
Functions [2]: [partial_sum(passengers#1584L), partial_sum(seatSum#1585L)]
Aggregate Attributes [2]: [sum#2229L, sum#2230L]
Results [4]: [period#1582, origin#1583, sum#2231L, sum#2232L]

(10) Exchange
Input [4]: [period#1582, origin#1583, sum#2231L, sum#2232L]
Arguments: hashpartitioning(period#1582, origin#1583, 8), ENSURE_REQUIREMENTS, [plan_id=2260]

(11) HashAggregate [codegen id : 5]
Input [4]: [period#1582, origin#1583, sum#2231L, sum#2232L]
Keys [2]: [period#1582, origin#1583]
Functions [2]: [sum(passengers#1584L), sum(seatSum#1585L)]
Aggregate Attributes [2]: [sum(passengers#1584L)#2221L, sum(seatSum#1585L)#2223L]
Results [4]: [period#1582, origin#1583, sum(passengers#1584L)#2221L AS passengers#2222L, sum(seatSum#1585L)#2223L AS seatSum#2224L]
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
Output [2]: [code#1562 AS origin#2169, country#1564]
Input [2]: [code#1562, country#1564]

(10) Exchange
Input [2]: [origin#2169, country#1564]
Arguments: hashpartitioning(origin#2169, 8), ENSURE_REQUIREMENTS, [plan_id=2154]

(11) Sort [codegen id : 4]
Input [2]: [origin#2169, country#1564]
Arguments: [origin#2169 ASC NULLS FIRST], false, 0

(12) SortMergeJoin [codegen id : 5]
Left keys [1]: [origin#1539]
Right keys [1]: [origin#2169]
Join type: Inner
Join condition: None

(13) Project [codegen id : 5]
Output [2]: [seat#1540, country#1564]
Input [4]: [origin#1539, seat#1540, origin#2169, country#1564]

(14) HashAggregate [codegen id : 5]
Input [2]: [seat#1540, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2190L, sum#2191L]
Results [3]: [country#1564, count#2192L, sum#2193L]

(15) Exchange
Input [3]: [country#1564, count#2192L, sum#2193L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=2163]

(16) HashAggregate [codegen id : 6]
Input [3]: [country#1564, count#2192L, sum#2193L]
Keys [1]: [country#1564]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2183L, sum(seat#1540)#2185L]
Results [3]: [country#1564, count(1)#2183L AS passengers#2184L, sum(seat#1540)#2185L AS seatSum#2186L]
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
Output [2]: [code#1562 AS origin#2136, country#1564]
Input [2]: [code#1562, country#1564]

(12) Exchange
Input [2]: [origin#2136, country#1564]
Arguments: hashpartitioning(origin#2136, 8), ENSURE_REQUIREMENTS, [plan_id=1936]

(13) ShuffleQueryStage
Output [2]: [origin#2136, country#1564]
Arguments: 1

(14) AQEShuffleRead
Input [2]: [origin#2136, country#1564]

(15) Sort [codegen id : 4]
Input [2]: [origin#2136, country#1564]
Arguments: [origin#2136 ASC NULLS FIRST], false, 0

(16) SortMergeJoin(skew=true) [codegen id : 5]
Left keys [1]: [origin#1539]
Right keys [1]: [origin#2136]
Join type: Inner
Join condition: None

(17) Project [codegen id : 5]
Output [2]: [seat#1540, country#1564]
Input [4]: [origin#1539, seat#1540, origin#2136, country#1564]

(18) HashAggregate [codegen id : 5]
Input [2]: [seat#1540, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2157L, sum#2158L]
Results [3]: [country#1564, count#2159L, sum#2160L]

(19) Exchange
Input [3]: [country#1564, count#2159L, sum#2160L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=2055]

(20) ShuffleQueryStage
Output [3]: [country#1564, count#2159L, sum#2160L]
Arguments: 2

(21) HashAggregate [codegen id : 6]
Input [3]: [country#1564, count#2159L, sum#2160L]
Keys [1]: [country#1564]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2150L, sum(seat#1540)#2152L]
Results [3]: [country#1564, count(1)#2150L AS passengers#2151L, sum(seat#1540)#2152L AS seatSum#2153L]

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
Output [2]: [code#1562 AS origin#2136, country#1564]
Input [2]: [code#1562, country#1564]

(27) Exchange
Input [2]: [origin#2136, country#1564]
Arguments: hashpartitioning(origin#2136, 8), ENSURE_REQUIREMENTS, [plan_id=1877]

(28) Sort
Input [2]: [origin#2136, country#1564]
Arguments: [origin#2136 ASC NULLS FIRST], false, 0

(29) SortMergeJoin
Left keys [1]: [origin#1539]
Right keys [1]: [origin#2136]
Join type: Inner
Join condition: None

(30) Project
Output [2]: [seat#1540, country#1564]
Input [4]: [origin#1539, seat#1540, origin#2136, country#1564]

(31) HashAggregate
Input [2]: [seat#1540, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2157L, sum#2158L]
Results [3]: [country#1564, count#2159L, sum#2160L]

(32) Exchange
Input [3]: [country#1564, count#2159L, sum#2160L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=1884]

(33) HashAggregate
Input [3]: [country#1564, count#2159L, sum#2160L]
Keys [1]: [country#1564]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2150L, sum(seat#1540)#2152L]
Results [3]: [country#1564, count(1)#2150L AS passengers#2151L, sum(seat#1540)#2152L AS seatSum#2153L]

(34) AdaptiveSparkPlan
Output [3]: [country#1564, passengers#2151L, seatSum#2153L]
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
Output [3]: [origin#1539, seat#1540, CASE WHEN (origin#1539 = KUL) THEN pmod(eventId#1538L, 16) ELSE 0 END AS salt#2100L]
Input [3]: [eventId#1538L, origin#1539, seat#1540]

(5) Exchange
Input [3]: [origin#1539, seat#1540, salt#2100L]
Arguments: hashpartitioning(origin#1539, salt#2100L, 8), ENSURE_REQUIREMENTS, [plan_id=1775]

(6) Sort [codegen id : 2]
Input [3]: [origin#1539, seat#1540, salt#2100L]
Arguments: [origin#1539 ASC NULLS FIRST, salt#2100L ASC NULLS FIRST], false, 0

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
Output [2]: [code#1562 AS origin#2094, country#1564]
Input [2]: [code#1562, country#1564]

(11) Generate [codegen id : 3]
Input [2]: [origin#2094, country#1564]
Arguments: explode(sequence(0, CASE WHEN (origin#2094 = KUL) THEN 15 ELSE 0 END, None, Some(UTC))), [origin#2094, country#1564], false, [salt#2106L]

(12) Exchange
Input [3]: [origin#2094, country#1564, salt#2106L]
Arguments: hashpartitioning(origin#2094, salt#2106L, 8), ENSURE_REQUIREMENTS, [plan_id=1786]

(13) Sort [codegen id : 4]
Input [3]: [origin#2094, country#1564, salt#2106L]
Arguments: [origin#2094 ASC NULLS FIRST, salt#2106L ASC NULLS FIRST], false, 0

(14) SortMergeJoin [codegen id : 5]
Left keys [2]: [origin#1539, salt#2100L]
Right keys [2]: [origin#2094, salt#2106L]
Join type: Inner
Join condition: None

(15) Project [codegen id : 5]
Output [2]: [seat#1540, country#1564]
Input [6]: [origin#1539, seat#1540, salt#2100L, origin#2094, country#1564, salt#2106L]

(16) HashAggregate [codegen id : 5]
Input [2]: [seat#1540, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2127L, sum#2128L]
Results [3]: [country#1564, count#2129L, sum#2130L]

(17) Exchange
Input [3]: [country#1564, count#2129L, sum#2130L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=1795]

(18) HashAggregate [codegen id : 6]
Input [3]: [country#1564, count#2129L, sum#2130L]
Keys [1]: [country#1564]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2120L, sum(seat#1540)#2122L]
Results [3]: [country#1564, count(1)#2120L AS passengers#2121L, sum(seat#1540)#2122L AS seatSum#2123L]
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
Aggregate Attributes [2]: [count#2081L, sum#2082L]
Results [3]: [origin#1539, count#2083L, sum#2084L]

(5) Exchange
Input [3]: [origin#1539, count#2083L, sum#2084L]
Arguments: hashpartitioning(origin#1539, 8), ENSURE_REQUIREMENTS, [plan_id=1644]

(6) HashAggregate [codegen id : 2]
Input [3]: [origin#1539, count#2083L, sum#2084L]
Keys [1]: [origin#1539]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2055L, sum(seat#1540)#2057L]
Results [3]: [origin#1539, count(1)#2055L AS n#2056L, sum(seat#1540)#2057L AS seats#2058L]

(7) Sort [codegen id : 2]
Input [3]: [origin#1539, n#2056L, seats#2058L]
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
Output [2]: [code#1562 AS origin#2046, country#1564]
Input [2]: [code#1562, country#1564]

(12) Exchange
Input [2]: [origin#2046, country#1564]
Arguments: hashpartitioning(origin#2046, 8), ENSURE_REQUIREMENTS, [plan_id=1655]

(13) Sort [codegen id : 4]
Input [2]: [origin#2046, country#1564]
Arguments: [origin#2046 ASC NULLS FIRST], false, 0

(14) SortMergeJoin [codegen id : 5]
Left keys [1]: [origin#1539]
Right keys [1]: [origin#2046]
Join type: Inner
Join condition: None

(15) Project [codegen id : 5]
Output [3]: [n#2056L, seats#2058L, country#1564]
Input [5]: [origin#1539, n#2056L, seats#2058L, origin#2046, country#1564]

(16) HashAggregate [codegen id : 5]
Input [3]: [n#2056L, seats#2058L, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_sum(n#2056L), partial_sum(seats#2058L)]
Aggregate Attributes [2]: [sum#2077L, sum#2078L]
Results [3]: [country#1564, sum#2079L, sum#2080L]

(17) Exchange
Input [3]: [country#1564, sum#2079L, sum#2080L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=1664]

(18) HashAggregate [codegen id : 6]
Input [3]: [country#1564, sum#2079L, sum#2080L]
Keys [1]: [country#1564]
Functions [2]: [sum(n#2056L), sum(seats#2058L)]
Aggregate Attributes [2]: [sum(n#2056L)#2070L, sum(seats#2058L)#2072L]
Results [3]: [country#1564, sum(n#2056L)#2070L AS passengers#2071L, sum(seats#2058L)#2072L AS seatSum#2073L]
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
Output [2]: [code#1562 AS origin#2016, country#1564]
Input [2]: [code#1562, country#1564]

(8) BroadcastExchange
Input [2]: [origin#2016, country#1564]
Arguments: HashedRelationBroadcastMode(List(input[0, string, true]),false), [plan_id=1533]

(9) BroadcastHashJoin [codegen id : 2]
Left keys [1]: [origin#1539]
Right keys [1]: [origin#2016]
Join type: Inner
Join condition: None

(10) Project [codegen id : 2]
Output [2]: [seat#1540, country#1564]
Input [4]: [origin#1539, seat#1540, origin#2016, country#1564]

(11) HashAggregate [codegen id : 2]
Input [2]: [seat#1540, country#1564]
Keys [1]: [country#1564]
Functions [2]: [partial_count(1), partial_sum(seat#1540)]
Aggregate Attributes [2]: [count#2037L, sum#2038L]
Results [3]: [country#1564, count#2039L, sum#2040L]

(12) Exchange
Input [3]: [country#1564, count#2039L, sum#2040L]
Arguments: hashpartitioning(country#1564, 8), ENSURE_REQUIREMENTS, [plan_id=1539]

(13) HashAggregate [codegen id : 3]
Input [3]: [country#1564, count#2039L, sum#2040L]
Keys [1]: [country#1564]
Functions [2]: [count(1), sum(seat#1540)]
Aggregate Attributes [2]: [count(1)#2030L, sum(seat#1540)#2032L]
Results [3]: [country#1564, count(1)#2030L AS passengers#2031L, sum(seat#1540)#2032L AS seatSum#2033L]
```

