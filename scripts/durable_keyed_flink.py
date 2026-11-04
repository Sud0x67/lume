#!/usr/bin/env python3
"""Pinned Flink comparisons of every released durable Worker32 test cut."""
import sys
from keyed_worker_flink import run

if __name__=='__main__':run(sys.argv[1],sys.argv[2:])
