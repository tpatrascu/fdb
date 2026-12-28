# FRT improvements 8

Work starts from `9b9ef3e`. FI-50 (P7) is excluded. FRT integration follows the merge to main.

## P0. Baseline

Release binaries, seven processors, local ext4 under /var/tmp. The workspace itself is on NFS.
The guard estimates 9,765 MiB for ten million rows, more than half of all physical RAM here.
Use four million as the larger case for both comparisons. Measurements use a frozen copy of
the P0 sources. The log breakdown counts encoded records at append time across rotations,
excluding checkpoint replacement frames. The peak log size with log=N is sampled every 5 ms
between checkpoints. Disk latency is for 200 small writes followed individually by fdatasync.
