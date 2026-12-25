#!/bin/bash
# Run the driver's test matrix in $1 and print one line per configuration, then the failed tests.
cd "$1"; t=$2
r() { n=$1 ssl=$2 cmp=$3; shift 3; SSL=$ssl COMPRESS=$cmp cargo test --no-fail-fast "$@" > ../$t-$n.log 2>&1; echo "RESULT $t $n rc=$? $(grep -E '^test result' ../$t-$n.log | awk '{p+=$4;f+=$6;i+=$8} END{print p" passed "f" failed "i" ignored"}')"; grep -hE '\.\.\. FAILED|^error' ../$t-$n.log | sort -u | head -12; }
r native true false --features native-tls
r native-z true true --features native-tls
r rustls true false --no-default-features --features rustls-tls,minimal-rust,time,frunk,binlog
r rustls-ring-z true true --no-default-features --features rustls-tls-ring,minimal-rust,time,frunk,binlog
r plain false false --no-default-features --features minimal,time,frunk,binlog
r plain-z false true --no-default-features --features minimal,time,frunk,binlog
