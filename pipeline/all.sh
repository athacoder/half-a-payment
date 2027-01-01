#!/bin/sh
for n in 1 2 3; do for rate in 2 10 100 1000; do sh pipeline/run.sh $rate 40 r${rate}_$n; done; done
