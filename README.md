# Real-Time Data Packet Simulator (C++)

Simulates real-time packets flowing through a thread-safe processing pipeline:

`ingest → encode → process → decode → sink`

## What it demonstrates

- Packet queues with bounded capacity
- Thread-safe pipeline stages (mutex + condition variable)
- Back-pressure handling when downstream is congested
- Performance under load (throughput + latency)

## Build & Run

```bash
cmake -S . -B build
cmake --build build -j

# Example: 3 stages, bounded queues of 256, 50000 packets
./build/packet_sim --packets 50000 --queue 256
```

## Notes

- Each stage simulates work by sleeping for a configured microsecond budget.
- The sink records end-to-end latency stats.
